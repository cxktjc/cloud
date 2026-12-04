"""Authenticated private or source-pinned public depth5 ingress into the bid0 owner."""
from __future__ import annotations
import asyncio
from collections import Counter, deque
import contextlib
import hmac
import logging
import os
import sys
import threading
import time
import uuid

from collectors import depth_wire as wire
from collectors.ws_diagnostics import RECEIVE_SLICE_SECONDS
from .. import config as cfg

LOG = logging.getLogger('v9711.ws_direct.depth_relay')


class DepthRelayServer:
    def __init__(self, market, *, host='10.7.0.16', port=wire.PORT, secret=None,
                 shards=2, max_age_ms=None, heartbeat_timeout=3., allowed_peers=()):
        if not wire.private_address(host):
            raise ValueError('depth relay must bind a private/loopback IP, not a public/wildcard address')
        if not 0 <= port < 65536 or not 1 <= shards <= 8:
            raise ValueError('invalid depth relay port/shards')
        self.market, self.host, self.port = market, host, port
        self.allowed_peers = wire.peer_addresses(allowed_peers)
        self.secret = wire.secret_from_env() if secret is None else secret
        if not isinstance(self.secret, bytes) or len(self.secret) < 32:
            raise ValueError('depth relay secret must contain at least 32 bytes')
        self.shards = shards
        self.max_age_ms = cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000 if max_age_ms is None else max_age_ms
        if not 0 < self.max_age_ms <= cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000:
            raise ValueError('relay age limit cannot exceed the existing entry quote budget')
        self.heartbeat_timeout = heartbeat_timeout
        self.group_hash = wire.fingerprint(market.book.groups)
        self.session, self.active, self.clients = None, {}, set()
        self._connections = {}
        self.counts, self.timings = Counter(), deque(maxlen=4096)
        self.server = None
        self._last_frame_ns = self._last_accepted_ns = None
        self.last_stale_quote = self.last_disconnect = None
        self.last_reconnect = None
        self.ready = asyncio.Event()
        self._leases = asyncio.Semaphore(shards+4)
        self.receiver_thread_id = self.receiver_thread_name = None
        self.receiver_loop_lag_max_ms = 0.

    @classmethod
    def configured(cls, market):
        return cls(market, host=os.environ.get('V9711_DEPTH_RELAY_BIND', '10.7.0.16'),
            port=int(os.environ.get('V9711_DEPTH_RELAY_PORT', wire.PORT)),
            shards=int(os.environ.get('V9711_DEPTH_RELAY_SHARDS', '2')),
            allowed_peers=os.environ.get('V9711_DEPTH_RELAY_ALLOWED_PEERS', ''))

    def groups_for(self, shard):
        return tuple(g for g in self.market.book.generation if (g-1) % self.shards == shard)

    def invalidate(self, groups, reason):
        for group in groups:
            # Revoke queued events too, rather than just hiding the last quote.
            with self.market.book._lock:
                self.market.book.generation[group] += 1
            self.market.book.group_failed(group, reason)

    def receiver_stack(self):
        """Feedback-side sample only; copy code locations, never frame locals."""
        receiver = next((thread for thread in self.market._threads
                         if thread.ident == self.receiver_thread_id), None)
        receiver = receiver or next((thread for thread in self.market._threads
                         if thread.name == 'direct-market-ws' and thread.ident is not None), None)
        if receiver is None:
            return None
        frame = None
        try:
            frame = sys._current_frames().get(receiver.ident)
            locations = []
            while frame is not None and len(locations) < 32:
                locations.append(dict(file=frame.f_code.co_filename,
                                      function=frame.f_code.co_name, line=frame.f_lineno))
                frame = frame.f_back
            return dict(thread_id=receiver.ident, sampled_at_epoch=time.time(), frames=locations)
        finally:
            del frame  # Do not retain a live frame or its local object graph.

    def metrics(self):
        values = tuple(self.timings)
        now = time.monotonic_ns()
        def elapsed(stamp):
            return round(max(0,now-stamp)/1e6,3) if stamp is not None else None
        def percentile(column, p):
            ordered = sorted(row[column] for row in values)
            return round(ordered[int((len(ordered)-1)*p)],3) if ordered else None
        channels = []
        for shard, task in tuple(self.active.items()):
            connection = self._connections.get(task)
            if connection is None:
                continue
            reader, writer = connection['reader'], connection['writer']
            # Diagnostic only: this is asyncio's TCP stream buffer, not kernel Recv-Q.
            buffer = getattr(reader, '_buffer', None)
            transport = writer.transport
            channels.append(dict(shard=shard, peer=connection['peer'],
                phase=connection['phase'], last_frame_age_ms=elapsed(connection['last_frame_ns']),
                stream_buffer_bytes=len(buffer) if buffer is not None else None,
                transport_reading=transport.is_reading()))
        backpressured = any(c['transport_reading'] is False and
                            (c['stream_buffer_bytes'] or 0) > wire.LIMIT for c in channels)
        return dict(self.counts, active_shards=sorted(self.active), expected_shards=self.shards,
            bind=f'{self.host}:{self.port}', source='depth5@100ms', max_age_ms=self.max_age_ms,
            allowed_peers=sorted(self.allowed_peers),
            listening=bool(self.server is not None and self.server.is_serving()),
            last_frame_age_ms=elapsed(self._last_frame_ns),
            last_accepted_age_ms=elapsed(self._last_accepted_ns),
            last_stale_quote=self.last_stale_quote, last_disconnect=self.last_disconnect,
            last_reconnect=self.last_reconnect, channels=channels,
            receiver_thread=self.receiver_thread_name, receiver_loop_lag_max_ms=self.receiver_loop_lag_max_ms,
            receiver_stack=self.receiver_stack() if backpressured else None,
            forward_clock_warning=any(row[1] < 0 for row in values),
            event_to_receiver_ms_p50=percentile(0,.5), event_to_receiver_ms_p99=percentile(0,.99),
            forward_ms_p50=percentile(1,.5), forward_ms_p99=percentile(1,.99),
            receiver_processing_us_p99=percentile(2,.99))

    def apply(self, row, groups, states, last_u, received_ns, received_us):
        kind = row.get('t')
        if kind == 'ping':
            return
        group = wire.integer(row.get('g'), 'group')
        if group not in groups:
            raise ValueError('relay group belongs to another shard')
        epoch = wire.integer(row.get('epoch'), 'generation', zero=kind=='state')
        if kind == 'state':
            up = row.get('up')
            if type(up) is not bool or (up and epoch == 0):
                raise ValueError('invalid upstream state')
            previous = states.get(group)
            if previous and (epoch < previous[0] or (up and previous == (epoch,True))):
                raise ValueError('upstream generation went backwards/repeated UP')
            states[group] = epoch, up
            if up:
                self.market.book.group_connected(group)
            else:
                self.invalidate((group,), 'relay upstream down: '+str(row.get('reason',''))[:300])
            self.counts['upstream_up' if up else 'upstream_down'] += 1
            return
        if kind != 'q' or states.get(group) != (epoch,True):
            raise ValueError('quote has no matching live upstream generation')
        symbol = row.get('s')
        if self.market.book.group_for.get(symbol) != group:
            raise ValueError('relay symbol/group mismatch')
        update_id = wire.integer(row.get('u'), 'update id')
        previous = last_u.get(symbol)
        if previous and previous[0] == epoch and update_id <= previous[1]:
            self.counts['duplicate_or_old'] += 1
            self.market.book.record_quote_rejection(symbol, row.get('T'), received_ns,
                'duplicate_or_old_update', event_ms=row.get('E'))
            return
        event, transaction = wire.integer(row.get('E'),'E'), wire.integer(row.get('T'),'T')
        origin, sent = wire.integer(row.get('r'),'origin time'), wire.integer(row.get('x'),'send time')
        if (max(event*1000, transaction*1000, origin, sent) > received_us+20000
                or event*1000 > origin+20000 or transaction*1000 > origin+20000
                or origin > sent+20000):
            self.counts['clock_rejected'] += 1
            raise ValueError('relay clock offset/invalid time order exceeds 20ms')
        bid, quantity, ask, aqty = (wire.number(row.get(k)) for k in ('b','B','a','A'))
        if bid > 0 and ask > 0 and bid >= ask:
            raise ValueError('crossed relay book')
        age_us = max(0, received_us-min(event*1000, transaction*1000, origin))
        stale = age_us > self.max_age_ms*1000
        if stale:
            self.counts['stale_received'] += 1
            self.last_stale_quote = dict(symbol=symbol, age_ms=round(age_us/1000,3),
                                         received_epoch_ms=received_us/1000)
            touch = (quantity > 0 and aqty > 0 and ask > 0 and
                self.market.events.touch_plan(symbol,bid,transaction,received_us/1000))
            self.market.book.record_quote_rejection(symbol, transaction, received_ns,
                'late_touch' if touch else 'source_age_exceeded', event_ms=event,
                relay_timing=(origin/1000,sent/1000,received_us/1000,age_us))
            if not touch:
                self.counts['stale_rejected'] += 1
                last_u[symbol] = epoch, update_id
                # Slow frames must remain in latency statistics, even when
                # they cannot supply a current entry quote.
                if received_us < sent:
                    self.counts['negative_forward_delay'] += 1
                self.timings.append((age_us/1000,(received_us-sent)/1000,
                                     (time.monotonic_ns()-received_ns)/1000))
                return
            self.counts['late_touches'] += 1
        if ask <= 0 or aqty <= 0:
            quantity = 0.
        # Keep the real B receive clock for honest queue/processing measurements.
        # Source age is carried separately and charged again by live quote guards.
        self.market.book._last_wire_ns = received_ns
        try:
            accepted = self.market.update_book(symbol, row['b'], str(quantity), transaction, update_id,
                event_time_ms=event, ask=row['a'], ask_quantity=row['A'],
                relay_timing=(origin/1000, sent/1000, received_us/1000, age_us),
                observation_only=stale)
        except BufferError:
            self.counts['owner_overflow'] += 1
            accepted = False  # Existing owner overflow revokes quotes; keep draining TCP.
        last_u[symbol] = epoch, update_id
        self.counts['quotes'] += 1
        self.counts['accepted'] += int(accepted)
        if accepted and not stale:
            self._last_accepted_ns = received_ns
        if received_us < sent:
            self.counts['negative_forward_delay'] += 1
        self.timings.append((age_us/1000, (received_us-sent)/1000,
                             (time.monotonic_ns()-received_ns)/1000))

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        self.clients.add(task)
        shard, claimed, watchdog = None, False, None
        peer = writer.get_extra_info('peername')
        try:
            if not peer or not wire.peer_permitted(peer[0], self.allowed_peers):
                self.counts['peer_rejected'] += 1
                raise ValueError('relay peer not permitted; configure exact V9711_DEPTH_RELAY_ALLOWED_PEERS for public ingress')
            async with self._leases:
                wire.tune_socket(writer)
                nonce = uuid.uuid4().hex+uuid.uuid4().hex
                writer.write(wire.encode(dict(v=wire.VERSION, nonce=nonce))+b'\n')
                await writer.drain()
                auth = await wire.read_control(reader)
                hello = auth.get('hello')
                if not isinstance(hello, dict):
                    raise ValueError('relay HELLO missing')
                proof, key = wire.keys(self.secret, nonce, hello)
                if not isinstance(auth.get('proof'), str) or not hmac.compare_digest(proof, auth['proof']):
                    raise ValueError('relay HELLO authentication failed')
                shard = wire.integer(hello.get('shard'), 'shard', zero=True)
                session = hello.get('session')
                if (hello.get('v') != wire.VERSION or hello.get('shards') != self.shards
                        or hello.get('groups') != self.group_hash or shard >= self.shards
                        or not isinstance(session,str) or len(session) != 32):
                    raise ValueError('relay version/grouping/session mismatch')
                if self.active and self.session != session:
                    raise ValueError('another producer already owns this relay shard/session')
                previous = self.active.get(shard)
                old = self._connections.get(previous)
                connection = dict(reader=reader, writer=writer, peer=peer,
                                  phase='acknowledging', last_frame_ns=None)
                # No await until ownership and generation have moved together. A sender
                # retries with the same session after abandoning its old TCP socket;
                # waiting for that socket's buffered EOF can otherwise block recovery.
                self.session, self.active[shard], claimed = session, task, True
                self._connections[task] = connection
                groups = self.groups_for(shard)
                self.invalidate(groups, 'relay connected; waiting for current depth5')
                if previous is not None:
                    self.counts['reconnect_handoffs'] += 1
                    self.last_reconnect = dict(shard=shard, session=session, peer=peer,
                        old_peer=old['peer'] if old else None, epoch_ms=time.time()*1000,
                        old_stream_buffer_bytes=len(getattr(old['reader'], '_buffer', b'')) if old else None)
                    if old is not None:
                        old['writer'].transport.abort()
                    previous.cancel()
                    LOG.info('depth relay reconnect handoff shard=%s session=%s old_peer=%s peer=%s',
                             shard,session,self.last_reconnect['old_peer'],peer)
                writer.write(wire.encode(dict(ok=True))+b'\n')
                await writer.drain()
                LOG.info('depth relay authenticated peer=%s shard=%s session=%s groups=%s',peer,shard,session,groups)
                self.counts['connections'] += 1
                states, last_u, sequence = {}, {}, 0
                last_wire = [time.monotonic()]
                async def watch():
                    while True:
                        await asyncio.sleep(.5)
                        if time.monotonic()-last_wire[0] > self.heartbeat_timeout:
                            self.counts['heartbeat_timeouts'] += 1
                            writer.transport.abort()
                            return
                watchdog = asyncio.create_task(watch())
                slice_clock = time.perf_counter
                yield_deadline = slice_clock()+RECEIVE_SLICE_SECONDS
                while True:
                    connection['phase'] = 'waiting_frame'
                    raw = await reader.readline()
                    received_ns, received_us = time.monotonic_ns(), time.time_ns()//1000
                    if self.active.get(shard) is not task:
                        return
                    if not raw:
                        raise ConnectionError('relay peer EOF')
                    connection['phase'] = 'validating_frame'
                    row = wire.unframe(raw,key)
                    current = wire.integer(row.get('seq'),'sequence')
                    if current != sequence+1:
                        raise ValueError('relay sequence gap/replay; old source revoked')
                    sequence, last_wire[0] = current, time.monotonic()
                    self._last_frame_ns = received_ns
                    connection['last_frame_ns'] = received_ns
                    connection['phase'] = 'applying_frame'
                    self.apply(row,groups,states,last_u,received_ns,received_us)
                    if sequence % 64 == 0 or slice_clock() >= yield_deadline:
                        await asyncio.sleep(0)
                        yield_deadline = slice_clock()+RECEIVE_SLICE_SECONDS
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.counts['disconnects' if claimed else 'handshake_rejected'] += 1
            self.last_disconnect = dict(peer=peer, shard=shard, error=f'{type(exc).__name__}: {exc}',
                                        epoch_ms=time.time()*1000)
            LOG.warning('depth relay closed peer=%s shard=%s error=%s: %s',peer,shard,type(exc).__name__,exc)
        finally:
            # A superseded socket must not revoke the replacement or its quotes.
            if claimed and self.active.get(shard) is task:
                self.invalidate(self.groups_for(shard),'relay disconnected')
                self.active.pop(shard, None)
            self._connections.pop(task, None)
            if watchdog is not None:
                watchdog.cancel()
                await asyncio.gather(watchdog,return_exceptions=True)
            writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(writer.wait_closed(),1.)
            self.clients.discard(task)

    async def run(self, stop):
        self.receiver_thread_id = threading.get_ident()
        self.receiver_thread_name = threading.current_thread().name
        self.server = await asyncio.start_server(self.handle,self.host,self.port,limit=wire.LIMIT,backlog=16)
        self.port = self.server.sockets[0].getsockname()[1]
        self.ready.set()
        LOG.info('depth relay listening tcp://%s:%s shards=%s age_limit_ms=%.1f allowed_peers=%s',
                 self.host,self.port,self.shards,self.max_age_ms,
                 sorted(self.allowed_peers) if self.allowed_peers else 'private-only')
        stopping = asyncio.create_task(stop.wait())
        accepting = asyncio.create_task(self.server.serve_forever())
        async def monitor():
            samples = deque(maxlen=100)
            while not stop.is_set():
                expected = time.perf_counter()+.1
                await asyncio.sleep(.1)
                lag = max(0.,time.perf_counter()-expected)
                samples.append(lag*1000)
                self.receiver_loop_lag_max_ms = max(samples)
                self.market.book._ws_loop_lag_ms = self.receiver_loop_lag_max_ms
                if self.market.request_activity is not None:
                    self.market.request_activity.observe_loop_lag(lag)
        monitoring = asyncio.create_task(monitor())
        try:
            done, _ = await asyncio.wait((stopping,accepting),return_when=asyncio.FIRST_COMPLETED)
            if accepting in done and not stop.is_set():
                if not accepting.cancelled():
                    await accepting
                raise ConnectionError('relay listening socket stopped unexpectedly; rebind required')
        finally:
            stopping.cancel()
            accepting.cancel()
            monitoring.cancel()
            await asyncio.gather(stopping,accepting,monitoring,return_exceptions=True)
            self.server.close()
            await self.server.wait_closed()
            clients = tuple(self.clients)
            for task in clients:
                task.cancel()
            await asyncio.gather(*clients,return_exceptions=True)

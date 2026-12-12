"""Event-driven subscription changes, shared by one socket's fixed symbol shard."""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager

LOG = logging.getLogger('v9711.ws.subscriptions')
CONTROL_INTERVAL = .5  # At most two subscription requests/second/socket.
ACK_TIMEOUT = 10.


class DynamicSubscriptions:
    def __init__(self, symbols=()):
        self.desired = frozenset(symbols)
        self.changed = asyncio.Event()

    def update(self, symbols):
        """Called on the socket loop, never from the owner thread."""
        symbols = frozenset(symbols)
        if symbols != self.desired:
            self.desired = symbols
            self.changed.set()

    async def wait_nonempty(self):
        while not self.desired:
            self.changed.clear()
            await self.changed.wait()

    @asynccontextmanager
    async def session(self, socket, allowed, stream, group_index):
        session = SubscriptionSession(self, socket, allowed, stream, group_index)
        task = asyncio.create_task(session.run())
        try:
            await session.started.wait()
            if task.done():
                await task
            yield session
        finally:
            session.closing = True
            if session.pending is not None:
                session.pending[2].cancel()
            self.changed.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class SubscriptionSession:
    def __init__(self, policy, socket, allowed, stream, group_index):
        self.policy, self.socket, self.allowed = policy, socket, allowed
        self.stream, self.group_index = stream, group_index
        self.started = asyncio.Event()
        self.request_id = group_index - 1
        self.pending = None
        self.active = set()
        self.closing = False

    def acknowledge(self, message):
        if 'result' not in message or self.pending is None:
            return False
        request_id, method, future = self.pending
        if message.get('id') != request_id:
            return False
        if message['result'] is not None:
            raise ValueError(f'unexpected {method} result={str(message["result"])[:200]}')
        if not future.done():
            future.set_result(None)
        return True

    async def run(self):
        try:
            loop = asyncio.get_running_loop()
            next_send = 0.
            while not self.closing:
                self.policy.changed.clear()
                desired = self.policy.desired
                # Reject in-flight frames from removed symbols immediately.
                self.allowed.intersection_update(desired)
                self.allowed.update(self.active & desired)  # Re-added during control pacing.
                removed = self.active - desired
                added = desired - self.active
                if removed or added:
                    # Subscribe newly eligible opportunities before retiring old
                    # symbols. Local ingress has already fenced removed symbols.
                    method, symbols = ('SUBSCRIBE', added) if added else ('UNSUBSCRIBE', removed)
                    if loop.time() < next_send:
                        await asyncio.sleep(next_send - loop.time())
                        continue  # Coalesce any newer Signal policy during pacing.
                    self.request_id += 1
                    future = loop.create_future()
                    self.pending = self.request_id, method, future
                    if method == 'SUBSCRIBE':
                        self.allowed.update(symbols)
                    await asyncio.wait_for(self.socket.send(json.dumps(dict(method=method,
                        params=[f'{s.lower()}@{self.stream}' for s in sorted(symbols)],
                        id=self.request_id))), timeout=ACK_TIMEOUT)
                    next_send = loop.time() + CONTROL_INTERVAL
                    self.started.set()  # Receive loop must run to consume the ACK.
                    if self.closing:
                        return
                    await asyncio.wait_for(future, timeout=ACK_TIMEOUT)
                    self.pending = None
                    if method == 'SUBSCRIBE':
                        self.active.update(symbols)
                    else:
                        self.active.difference_update(symbols)
                    LOG.info('market stream=%s group=%s %s acknowledged changed=%d active=%d',
                             self.stream, self.group_index, method, len(symbols), len(self.active))
                    continue
                self.started.set()
                await self.policy.changed.wait()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception('market subscription control failed stream=%s group=%s; reconnecting',
                          self.stream, self.group_index)
            # Unblock an idle recv as well as a busy socket; no per-frame Tasks.
            await self.socket.close(code=1011, reason='subscription control failed')
            raise
        finally:
            self.started.set()

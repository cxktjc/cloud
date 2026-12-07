"""Small authenticated depth5 relay protocol; no trading or account imports."""
from __future__ import annotations
import asyncio
import binascii
import hashlib
import hmac
import ipaddress
import math
import os
from pathlib import Path
import socket

from . import json_codec

VERSION = 1
PORT = 18765
LIMIT = 16384


def encode(row):
    return json_codec.dumps(row)


def fingerprint(groups):
    return hashlib.sha256(encode(groups)).hexdigest()


def secret_from_env(path=None):
    path = path or os.environ.get('V9711_DEPTH_RELAY_SECRET_FILE')
    secret = Path(path).read_bytes().strip() if path else os.environ.get('V9711_DEPTH_RELAY_SECRET', '').encode()
    if len(secret) < 32:
        raise ValueError('depth relay requires the same >=32-byte secret file on both hosts; set V9711_DEPTH_RELAY_SECRET_FILE')
    return secret


def private_address(host):
    address = ipaddress.ip_address(host)
    return address.is_loopback or any(address in net for net in (
        ipaddress.ip_network('10.0.0.0/8'), ipaddress.ip_network('172.16.0.0/12'),
        ipaddress.ip_network('192.168.0.0/16')) if net.version == address.version)


def relay_address(host):
    """Literal private/loopback or public unicast destination, without DNS."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return not address.is_multicast and (private_address(host) or address.is_global)


def peer_addresses(values):
    """Normalize exact permitted source IPs; empty preserves private-only ingress."""
    values = values.split(',') if isinstance(values, str) else values
    result = set()
    for value in values:
        if not isinstance(value, str):
            raise ValueError('relay allowed peers must be exact literal IP addresses')
        value = value.strip()
        if not value:
            continue
        if not relay_address(value):
            raise ValueError('invalid relay allowed peer IP: '+value)
        result.add(str(ipaddress.ip_address(value)))
    return frozenset(result)


def peer_permitted(host, allowed_peers):
    try:
        address = str(ipaddress.ip_address(host))
    except ValueError:
        return False
    return address in allowed_peers if allowed_peers else private_address(address)


def tune_socket(writer):
    sock = writer.get_extra_info('socket')
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    writer.transport.set_write_buffer_limits(high=65536, low=16384)


async def read_control(reader):
    raw = await asyncio.wait_for(reader.readline(), 5.)
    if not raw or len(raw) > LIMIT:
        raise ValueError('missing/oversized relay handshake')
    row = json_codec.loads(raw)
    if not isinstance(row, dict):
        raise ValueError('relay handshake must be an object')
    return row


def keys(secret, nonce, hello):
    material = nonce.encode('ascii')+b'/'+encode(hello)
    proof = hmac.digest(secret, b'hello/'+material, 'sha256').hex()
    data_key = hmac.digest(secret, b'data/'+material, 'sha256')
    return proof, data_key


def frame(row, key):
    body = encode(row)
    return body+b'\t'+hmac.digest(key, body, 'sha256').hex().encode('ascii')+b'\n'


def unframe(raw, key):
    if not raw or len(raw) > LIMIT or not raw.endswith(b'\n'):
        raise ValueError('missing/oversized relay frame')
    body, sep, signature = raw[:-1].rpartition(b'\t')
    if not sep:
        raise ValueError('missing relay frame signature')
    try:
        supplied = binascii.unhexlify(signature)
    except (binascii.Error, ValueError):
        raise ValueError('invalid relay frame signature') from None
    if (len(supplied) != 32 or signature != signature.lower()
            or not hmac.compare_digest(hmac.digest(key, body, 'sha256'), supplied)):
        raise ValueError('relay frame authentication failed')
    row = json_codec.loads(body)
    if not isinstance(row, dict):
        raise ValueError('relay frame must be an object')
    return row


def integer(value, name, *, zero=False):
    if type(value) is not int or value < (0 if zero else 1):
        raise ValueError('invalid relay '+name)
    return value


def number(value):
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError('relay price/quantity must be decimal text')
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ValueError('invalid relay price/quantity')
    return result


def top(levels, *, bid):
    if not isinstance(levels, list) or len(levels) > 5:
        raise ValueError('expected a depth5 snapshot, not an incremental book')
    best, price, qty = None, '0', '0'
    for level in levels:
        if not isinstance(level, list) or len(level) != 2:
            raise ValueError('invalid depth5 price level')
        value, quantity = number(level[0]), number(level[1])
        if value <= 0:
            raise ValueError('nonpositive depth5 price')
        if best is None or (value > best if bid else value < best):
            best, price, qty = value, level[0], level[1]
    return price, qty


def depth5_quote(message, allowed, group, generation, received_us):
    data = message.get('data', message)
    if not isinstance(data, dict) or data.get('e') != 'depthUpdate' or data.get('st', 1) != 1:
        return None
    symbol = data.get('s')
    if symbol not in allowed:
        return None
    stream = message.get('stream')
    if stream is not None and stream != symbol.lower()+'@depth5@100ms':
        raise ValueError('unexpected depth subscription')
    bid, bqty = top(data.get('b'), bid=True)
    ask, aqty = top(data.get('a'), bid=False)
    if float(bid) > 0 and float(ask) > 0 and float(bid) >= float(ask):
        raise ValueError('crossed depth5 book')
    return dict(t='q', g=group, epoch=generation, s=symbol,
        u=integer(data.get('u'), 'u'), E=integer(data.get('E'), 'E'),
        T=integer(data.get('T'), 'T'), b=bid, B=bqty, a=ask, A=aqty, r=received_us)

import hmac
import unittest
from unittest.mock import patch

from collectors import depth_wire
from collectors.json_codec import dumps, loads
from collectors.ticker_ws import raw_receiver


class JsonCodecTests(unittest.TestCase):
    def test_loads_bytes_and_text_to_same_objects(self):
        row = {'e': 'depthUpdate', 's': 'BTCUSDT', 'b': [['1.25', '3']]}
        encoded = dumps(row)
        self.assertIsInstance(encoded, bytes)
        self.assertEqual(loads(encoded), row)
        self.assertEqual(loads(encoded.decode('utf-8')), row)

    def test_stdlib_fallback_preserves_the_codec_contract(self):
        from collectors import json_codec
        row = {'unicode': '币安', 'price': '1.2300', 'id': 2**60}
        with patch.object(json_codec, '_orjson', None):
            self.assertEqual(json_codec.loads(json_codec.dumps(row)), row)

    def test_depth_wire_frame_keeps_hex_hmac_authentication(self):
        key, row = b'k'*32, {'t': 'q', 's': 'BTCUSDT', 'b': '1.25'}
        framed = depth_wire.frame(row, key)
        body, signature = framed[:-1].rsplit(b'\t', 1)
        self.assertEqual(signature, hmac.digest(key, body, 'sha256').hex().encode('ascii'))
        self.assertEqual(depth_wire.unframe(framed, key), row)
        with self.assertRaisesRegex(ValueError, 'authentication'):
            depth_wire.unframe(body+b'\t'+b'0'*64+b'\n', key)
        with self.assertRaisesRegex(ValueError, 'authentication'):
            depth_wire.unframe(body+b'\t'+signature.upper()+b'\n', key)


class RawWebSocketReceiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_receiver_binds_bytes_mode_once(self):
        class Socket:
            async def recv(self, *, decode=True):
                self.decode = decode
                return b'{"e":"aggTrade"}'

        socket = Socket()
        recv = raw_receiver(socket)
        self.assertEqual(await recv(), b'{"e":"aggTrade"}')
        self.assertFalse(socket.decode)

    async def test_receiver_supports_legacy_test_doubles(self):
        class Socket:
            async def recv(self):
                return '{"e":"aggTrade"}'

        self.assertEqual(await raw_receiver(Socket())(), '{"e":"aggTrade"}')


if __name__ == '__main__':
    unittest.main()

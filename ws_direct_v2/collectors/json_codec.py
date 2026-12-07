"""Small JSON codec used on high-rate market-data boundaries."""
from __future__ import annotations

import json as _stdlib_json

try:  # Production installs the optional accelerator through requirements.txt.
    import orjson as _orjson
except ImportError:  # Keep local tests and recovery tools usable without it.
    _orjson = None

USING_ORJSON = _orjson is not None


def loads(value):
    """Decode JSON text or UTF-8 bytes into ordinary Python objects."""
    return _orjson.loads(value) if _orjson is not None else _stdlib_json.loads(value)


def dumps(value) -> bytes:
    """Encode compact UTF-8 JSON for the authenticated relay protocol."""
    if _orjson is not None:
        return _orjson.dumps(value)
    return _stdlib_json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')

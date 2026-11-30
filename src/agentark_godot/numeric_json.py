"""Bounded, lossless numerical JSON boundary for protocol 0.2.

This is deliberately not a replacement for record canonicalization. Every logical
float is an IEEE-754 bit tag, every logical array is escaped, and only canonical
signed32 integers are raw wire numbers. The public wire decoder always scans the
*original* bytes before JSON parsing; a parsed tree is never a decoding API.

The prescan bounds allocation and validates lexical numbers/strings. Wire
containers then use a private strict parser around stdlib strings/scalars,
preserving Python trailing-comma rejection and last-key-wins duplicate semantics.
Ordinary parse_json remains a distinct, non-tag-decoding stdlib JSON route.
"""
from __future__ import annotations

import codecs
from dataclasses import dataclass
import json
import math
import re
import struct
from typing import Any

PROTOCOL = "agentark-godot/0.2"
CODEC = "agentark.numeric_json/0.1"
MAX_FRAME_BYTES = 16 * 1024 * 1024
MAX_FRAME_NODES = 1_048_576
MAX_SNAPSHOT_BYTES = 160 * 1024 * 1024
MAX_SNAPSHOT_NODES = 10_485_760
MAX_LOGICAL_DEPTH = 64
MAX_PHYSICAL_DEPTH = 132
_CHUNK = 16 * 1024
_I32_MIN, _I32_MAX = -(1 << 31), (1 << 31) - 1
_I64_MIN, _I64_MAX = -(1 << 63), (1 << 63) - 1
_INVALID_STRING = re.compile("[\x00\ud800-\udfff]")
_STRING_SPECIAL = re.compile(rb'["\\\x00-\x1f]')
_TOKEN_END = re.compile(rb'[ \t\r\n,\[\]{}:"]')
_WHITESPACE = re.compile(rb'[ \t\r\n]+')
_INTEGER = re.compile(rb'(?:0|-?[1-9][0-9]*)\Z')
_ORDINARY_NUMBER = re.compile(rb'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\Z')
_HEX = re.compile(r'[0-9a-f]{16}\Z')
_NON_ASCII = re.compile(r"[^\x00-\x7f]+")
_HEX4 = re.compile(rb'[0-9a-fA-F]{4}\Z')
_FRAME_HEAD = b'{"codec":"agentark.numeric_json/0.1","payload":'
_FRAME_TAIL = b',"protocol":"agentark-godot/0.2"}'
_MESSAGES = {
    "unsupported_numeric_value": "Unsupported numeric value",
    "json_value_too_deep": "JSON value exceeds nesting limit",
    "json_value_too_large": "JSON value exceeds byte or node limit",
    "invalid_json_value": "Invalid JSON value",
    "invalid_json_text": "Invalid JSON text",
    "invalid_unicode": "Invalid Unicode in JSON",
    "unsupported_json_nul": "NUL is unsupported in JSON",
    "invalid_numeric_token": "Invalid numeric JSON token",
    "invalid_numeric_tag": "Invalid numeric codec tag",
    "incompatible_numeric_profile": "Incompatible numeric codec profile",
}


class NumericCodecError(ValueError):
    """Safe bounded diagnostic, containing no repr of the offending input."""

    def __init__(self, code: str = "invalid_json_value", *, close_code: int = 1002):
        # Even accidental callers cannot inject an unbounded/attacker diagnostic.
        self.code = code if code in _MESSAGES else "invalid_json_value"
        self.close_code = close_code if close_code in (1002, 1007, 1009) else 1002
        super().__init__(_MESSAGES[self.code])


@dataclass(frozen=True, slots=True)
class Measurement:
    """Exact encoded bytes/nodes and maximum attained depths (root depth is 0)."""

    byte_length: int
    nodes: int
    logical_depth: int
    physical_depth: int

    @property
    def bytes(self) -> int:
        return self.byte_length


def _limits(max_bytes: int, max_nodes: int, root_depth: int = 0) -> None:
    if (type(max_bytes) is not int or max_bytes < 0 or
            type(max_nodes) is not int or max_nodes < 0 or
            type(root_depth) is not int or not 0 <= root_depth <= MAX_LOGICAL_DEPTH):
        raise NumericCodecError()
    if max_bytes > MAX_SNAPSHOT_BYTES or max_nodes > MAX_SNAPSHOT_NODES:
        raise NumericCodecError("json_value_too_large", close_code=1009)


class _Sink:
    __slots__ = ("max_bytes", "max_nodes", "byte_length", "nodes", "logical_depth",
                 "physical_depth", "output", "active")

    def __init__(self, max_bytes: int, max_nodes: int, emit: bool):
        self.max_bytes = max_bytes
        self.max_nodes = max_nodes
        self.byte_length = self.nodes = self.logical_depth = self.physical_depth = 0
        self.output = bytearray() if emit else None
        self.active: set[int] = set()

    def write(self, value: bytes) -> None:
        length = self.byte_length + len(value)
        if length > self.max_bytes:
            raise NumericCodecError("json_value_too_large", close_code=1009)
        self.byte_length = length
        if self.output is not None:
            self.output.extend(value)

    def count(self, nodes: int, physical: int) -> None:
        if self.nodes + nodes > self.max_nodes:
            raise NumericCodecError("json_value_too_large")
        if physical > MAX_PHYSICAL_DEPTH:
            raise NumericCodecError("json_value_too_deep")
        self.nodes += nodes
        if physical > self.physical_depth:
            self.physical_depth = physical

    def string(self, value: str) -> None:
        # UTF-8/escaping cannot shorten text. Reject huge strings before slicing
        # or allocating their possibly sixfold escaped representation.
        if len(value) + 2 > self.max_bytes - self.byte_length:
            raise NumericCodecError("json_value_too_large", close_code=1009)
        invalid = _INVALID_STRING.search(value)
        if invalid is not None:
            raise NumericCodecError("unsupported_json_nul" if invalid.group() == "\x00" else
                                    "invalid_unicode", close_code=1007)
        self.write(b'"')
        for offset in range(0, len(value), _CHUNK):
            # Only this bounded chunk, never the complete logical string, is
            # escaped by the C implementation. Each chunk is at most 6*16KiB.
            escaped = json.encoder.encode_basestring(value[offset:offset + _CHUNK])
            self.write(escaped[1:-1].encode("utf-8"))
        self.write(b'"')

    def walk(self, value: Any, depth: int, physical: int) -> None:
        if depth > MAX_LOGICAL_DEPTH:
            raise NumericCodecError("json_value_too_deep")
        if depth > self.logical_depth:
            self.logical_depth = depth
        kind = type(value)
        if value is None:
            self.count(1, physical)
            self.write(b"null")
        elif kind is bool:
            self.count(1, physical)
            self.write(b"true" if value else b"false")
        elif kind is str:
            self.count(1, physical)
            self.string(value)
        elif kind is int:
            # Range-check before decimal conversion: enormous ints never reach
            # str/repr or Python's configurable decimal-conversion digit guard.
            if not _I64_MIN <= value <= _I64_MAX:
                raise NumericCodecError("unsupported_numeric_value")
            if _I32_MIN <= value <= _I32_MAX:
                self.count(1, physical)
                self.write(str(value).encode("ascii"))
            else:
                self.count(3, physical + 1)
                self.write(b'["i64","' + struct.pack(">q", value).hex().encode("ascii") + b'"]')
        elif kind is float:
            if not math.isfinite(value):
                raise NumericCodecError("unsupported_numeric_value")
            self.count(3, physical + 1)
            self.write(b'["f64","' + struct.pack(">d", value).hex().encode("ascii") + b'"]')
        elif kind in (list, dict):
            identity = id(value)
            if identity in self.active:
                raise NumericCodecError()
            self.active.add(identity)
            try:
                if kind is list:
                    self.count(3, physical + 2)
                    # Each child is at least one node; reject impossible floods
                    # without walking them or constructing another container.
                    if len(value) > self.max_nodes - self.nodes:
                        raise NumericCodecError("json_value_too_large")
                    self.write(b'["array",[')
                    for index, child in enumerate(value):
                        if index:
                            self.write(b",")
                        self.walk(child, depth + 1, physical + 2)
                    self.write(b"]]")
                else:
                    # Reserve all key nodes BEFORE sorting. This bounds the sum
                    # of sorted key slots on every active ancestor path, not
                    # merely the largest individual dictionary.
                    self.count(1 + len(value), physical + 1)
                    if len(value) > self.max_nodes - self.nodes:
                        raise NumericCodecError("json_value_too_large")
                    minimum_bytes = 1 if value else 2
                    for key in value:
                        if type(key) is not str:
                            raise NumericCodecError()
                        minimum_bytes += len(key) + 5
                        if minimum_bytes > self.max_bytes - self.byte_length:
                            raise NumericCodecError("json_value_too_large", close_code=1009)
                        invalid = _INVALID_STRING.search(key)
                        if invalid is not None:
                            raise NumericCodecError("unsupported_json_nul" if invalid.group() == "\x00" else
                                                    "invalid_unicode", close_code=1007)
                    self.write(b"{")
                    for index, key in enumerate(sorted(value)):
                        if index:
                            self.write(b",")
                        self.string(key)
                        self.write(b":")
                        self.walk(value[key], depth + 1, physical + 1)
                    self.write(b"}")
            finally:
                self.active.remove(identity)
        else:
            raise NumericCodecError()

    def stats(self) -> Measurement:
        return Measurement(self.byte_length, self.nodes, self.logical_depth, self.physical_depth)


def _encode(value: Any, *, root_depth: int, max_bytes: int, max_nodes: int,
            frame: bool, emit: bool) -> _Sink:
    _limits(max_bytes, max_nodes, root_depth)
    sink = _Sink(max_bytes, max_nodes, emit)
    if frame:
        # Object + three keys + the two fixed profile string values.
        sink.count(6, 1)
        sink.write(_FRAME_HEAD)
    sink.walk(value, root_depth, 1 if frame else 0)
    if frame:
        sink.write(_FRAME_TAIL)
    return sink


def encode_frame(value: Any, *, max_bytes: int = MAX_FRAME_BYTES,
                 max_nodes: int = MAX_FRAME_NODES) -> bytes:
    """Encode one logical payload into the mandatory sorted three-key frame."""
    sink = _encode(value, root_depth=0, max_bytes=max_bytes, max_nodes=max_nodes,
                   frame=True, emit=True)
    return bytes(sink.output)


def encode_fragment(value: Any, *, root_depth: int = 0,
                    max_bytes: int = MAX_FRAME_BYTES,
                    max_nodes: int = MAX_FRAME_NODES) -> bytes:
    """Encode E(value), for exact event/artifact/identity accounting, not ingress."""
    sink = _encode(value, root_depth=root_depth, max_bytes=max_bytes, max_nodes=max_nodes,
                   frame=False, emit=True)
    return bytes(sink.output)


def measure(value: Any, *, root_depth: int = 0,
            max_bytes: int = MAX_FRAME_BYTES, max_nodes: int = MAX_FRAME_NODES,
            frame: bool = False) -> Measurement:
    """Validate and count using exactly the emitting traversal and string rules."""
    return _encode(value, root_depth=root_depth, max_bytes=max_bytes, max_nodes=max_nodes,
                   frame=frame, emit=False).stats()


validate = measure


def _raw_bytes(raw: bytes | str, max_bytes: int) -> bytes:
    if type(raw) is bytes:
        if len(raw) > max_bytes:
            raise NumericCodecError("json_value_too_large", close_code=1009)
        data = raw
    elif type(raw) is str:
        if len(raw) > max_bytes:
            raise NumericCodecError("json_value_too_large", close_code=1009)
        buffer = bytearray()
        try:
            for offset in range(0, len(raw), _CHUNK):
                chunk = raw[offset:offset + _CHUNK].encode("utf-8", "strict")
                if len(buffer) + len(chunk) > max_bytes:
                    raise NumericCodecError("json_value_too_large", close_code=1009)
                buffer.extend(chunk)
        except UnicodeError:
            raise NumericCodecError("invalid_unicode", close_code=1007) from None
        data = bytes(buffer)
    else:
        raise NumericCodecError("invalid_json_text")
    if b"\x00" in data:
        raise NumericCodecError("unsupported_json_nul", close_code=1007)
    # Validate all UTF-8 before json.loads sees any bytes. Chunking bounds the
    # temporary text allocation, even on 160MiB snapshots. ASCII needs no copy.
    if not data.isascii():
        decoder = codecs.getincrementaldecoder("utf-8")("strict")
        try:
            for offset in range(0, len(data), _CHUNK):
                decoder.decode(data[offset:offset + _CHUNK], final=False)
            decoder.decode(b"", final=True)
        except UnicodeError:
            raise NumericCodecError("invalid_unicode", close_code=1007) from None
    return data


def _integer_token(data: bytes, start: int, end: int, *, bits: int) -> None:
    negative = data[start] == 45
    digits = end - start - negative
    limit = (b"2147483648" if negative else b"2147483647") if bits == 32 else (
        b"9223372036854775808" if negative else b"9223372036854775807")
    # First bound length: no decimal parsing, full enormous-token copy or regex
    # traversal is needed to reject an arbitrarily long integer.
    if not 1 <= digits <= len(limit):
        raise NumericCodecError("invalid_numeric_token")
    token = data[start:end]
    if _INTEGER.fullmatch(token) is None and not (bits == 64 and token == b"-0"):
        raise NumericCodecError("invalid_numeric_token")
    magnitude = token[1:] if negative else token
    if len(magnitude) == len(limit) and magnitude > limit:
        raise NumericCodecError("invalid_numeric_token")


def _prescan(data: bytes, max_nodes: int, *, ordinary: bool = False) -> tuple[int, int]:
    """Allocation/lexical gate on original bytes, before any JSON tree exists."""
    size = len(data)
    pos = nodes = physical_depth = 0
    stack: list[int] = []
    while pos < size:
        char = data[pos]
        if char in (32, 9, 10, 13):
            pos = _WHITESPACE.match(data, pos).end()
            continue
        if char in (123, 91):
            stack.append(char)
            if len(stack) > MAX_PHYSICAL_DEPTH:
                raise NumericCodecError("json_value_too_deep")
            nodes += 1
            pos += 1
        elif char in (125, 93):
            if not stack or stack.pop() != (123 if char == 125 else 91):
                raise NumericCodecError("invalid_json_text")
            pos += 1
            continue
        elif char in (44, 58):
            pos += 1
            continue
        elif char == 34:
            nodes += 1
            pos += 1
            while True:
                special = _STRING_SPECIAL.search(data, pos)
                if special is None:
                    raise NumericCodecError("invalid_json_text")
                pos = special.start()
                char = data[pos]
                if char == 34:
                    pos += 1
                    break
                if char != 92:
                    raise NumericCodecError("unsupported_json_nul" if char == 0 else "invalid_json_text",
                                            close_code=1007 if char == 0 else 1002)
                pos += 1
                if pos >= size:
                    raise NumericCodecError("invalid_json_text")
                escape = data[pos]
                if escape in (34, 92, 47, 98, 102, 110, 114, 116):
                    pos += 1
                    continue
                if escape != 117 or pos + 5 > size:
                    raise NumericCodecError("invalid_json_text")
                digits = data[pos + 1:pos + 5]
                if _HEX4.fullmatch(digits) is None:
                    raise NumericCodecError("invalid_json_text")
                scalar = int(digits, 16)
                pos += 5
                if scalar == 0:
                    raise NumericCodecError("unsupported_json_nul", close_code=1007)
                if 0xD800 <= scalar <= 0xDBFF:
                    if data[pos:pos + 2] != b"\\u" or pos + 6 > size:
                        raise NumericCodecError("invalid_unicode", close_code=1007)
                    low = data[pos + 2:pos + 6]
                    if _HEX4.fullmatch(low) is None or not 0xDC00 <= int(low, 16) <= 0xDFFF:
                        raise NumericCodecError("invalid_unicode", close_code=1007)
                    pos += 6
                elif 0xDC00 <= scalar <= 0xDFFF:
                    raise NumericCodecError("invalid_unicode", close_code=1007)
        else:
            end_match = _TOKEN_END.search(data, pos)
            end = end_match.start() if end_match is not None else size
            if end == pos:
                raise NumericCodecError("invalid_json_text")
            if char in (110, 116, 102) and end - pos in (4, 5) and data[pos:end] in (b"null", b"true", b"false"):
                pass
            elif char == 45 or 48 <= char <= 57:
                if ordinary and any(data.find(mark, pos, end) != -1 for mark in (b".", b"e", b"E")):
                    if _ORDINARY_NUMBER.fullmatch(data, pos, end) is None:
                        raise NumericCodecError("invalid_numeric_token")
                else:
                    _integer_token(data, pos, end, bits=64 if ordinary else 32)
            else:
                raise NumericCodecError("unsupported_json_nul" if char == 0 else "invalid_json_text",
                                        close_code=1007 if char == 0 else 1002)
            nodes += 1
            pos = end
        physical_depth = max(physical_depth, len(stack) - (char in (123, 91)))
        if nodes > max_nodes:
            raise NumericCodecError("json_value_too_large")
    if stack:
        raise NumericCodecError("invalid_json_text")
    return nodes, physical_depth


def _parser_source(data: bytes) -> bytes | bytearray:
    """Private memory optimization AFTER scanning the same original bytes.

    A tiny astral field otherwise makes json.loads widen a complete 160MiB
    mostly-ASCII source to four-byte Python characters. Escape only raw non-ASCII
    scalar runs in bounded chunks, leaving original ASCII lexemes/escapes intact.
    At most one alternate byte buffer is retained, capped at 1.25x original
    bytes. Dense UTF-8 falls back to direct parsing; no wire/hash/size changes.
    """
    if data.isascii():
        return data
    limit = len(data) + len(data) // 4
    alternate = bytearray()
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    for offset in range(0, len(data), _CHUNK):
        chunk = decoder.decode(data[offset:offset + _CHUNK], final=False)
        if not chunk.isascii():
            chunk = _NON_ASCII.sub(
                lambda match: json.encoder.encode_basestring_ascii(match.group())[1:-1], chunk)
        encoded = chunk.encode("ascii")
        if len(alternate) + len(encoded) > limit:
            return data
        alternate.extend(encoded)
    # UTF-8 completeness was already checked before prescan. final=True is still
    # explicit here rather than relying on an assumption about chunk boundaries.
    remainder = decoder.decode(b"", final=True)
    if remainder:
        raise NumericCodecError("invalid_unicode", close_code=1007)
    return alternate


# Private sentinels defer semantic (not JSON-syntax) failures until after normal
# last-key-wins object assignment. Neither may escape decode_frame.
_BAD_TAG = object()
_BAD_NUMBER = object()
_SOURCE_WHITESPACE = re.compile(r"[ \t\r\n]+")
_KEY_CACHE_ENTRIES = 4096
_KEY_CACHE_UTF8_BYTES = 64 * 1024
_KEY_CACHE_SCALARS = 128
_STRING_SCANNER = getattr(json.decoder, "scanstring", None)


class _LogicalParser:
    """Parse scanned wire JSON directly into logical values, not a tag tree.

    The stdlib scanstring name includes its Python fallback if no C accelerator
    is available. Scalar-only JSONDecoder.raw_decode is a public stdlib API.
    Physical depth/nodes/UTF-8/numeric spelling were bounded on ORIGINAL bytes;
    strict punctuation is checked here and surviving logical depth afterwards.
    """
    __slots__ = ("source", "pos", "length", "scalar", "scanstring", "keys", "key_bytes")

    def __init__(self, source: str):
        self.source = source
        self.pos = 0
        self.length = len(source)
        self.scalar = json.JSONDecoder().raw_decode
        self.scanstring = _STRING_SCANNER
        self.keys: dict[str, str] = {}
        self.key_bytes = 0

    def _space(self) -> str:
        if self.pos < self.length and self.source[self.pos] in " \t\r\n":
            self.pos = _SOURCE_WHITESPACE.match(self.source, self.pos).end()
        return self.source[self.pos] if self.pos < self.length else ""

    def _expect(self, char: str) -> None:
        if self._space() != char:
            raise NumericCodecError("invalid_json_text")
        self.pos += 1

    def _string(self) -> str:
        # Call sites establish an opening quote; prescan validated Unicode.
        if self.scanstring is None:
            # Portable public-API fallback if this stdlib exposes no accelerator
            # alias. The normal alias itself also has a pure-Python fallback.
            value, self.pos = self.scalar(self.source, self.pos)
        else:
            value, self.pos = self.scanstring(self.source, self.pos + 1, True)
        return value

    def _key(self) -> str:
        if self._space() != '"':
            raise NumericCodecError("invalid_json_text")
        key = self._string()
        if len(key) > _KEY_CACHE_SCALARS:
            return key
        cached = self.keys.get(key)
        if cached is not None:
            return cached
        if len(self.keys) < _KEY_CACHE_ENTRIES:
            byte_length = len(key.encode("utf-8"))  # <=512 temporary bytes
            if self.key_bytes + byte_length <= _KEY_CACHE_UTF8_BYTES:
                self.keys[key] = key
                self.key_bytes += byte_length
        return key

    def _atom(self) -> Any:
        # Called ONLY for a scalar opening, never for an object/array. The
        # original-byte scan already excluded decimal/nonfinite number tokens.
        value, self.pos = self.scalar(self.source, self.pos)
        return value

    def _skip(self) -> None:
        """Consume strict physical JSON syntax without retaining containers."""
        char = self._space()
        if char == "{":
            self.pos += 1
            if self._space() == "}":
                self.pos += 1
                return
            while True:
                if self._space() != '"':
                    raise NumericCodecError("invalid_json_text")
                self._string()  # Do not populate cache for discarded keys.
                self._expect(":")
                self._skip()
                char = self._space()
                if char == "}":
                    self.pos += 1
                    return
                self._expect(",")
        elif char == "[":
            self.pos += 1
            if self._space() == "]":
                self.pos += 1
                return
            while True:
                self._skip()
                char = self._space()
                if char == "]":
                    self.pos += 1
                    return
                self._expect(",")
        elif char == '"':
            self._string()
        else:
            self._atom()

    def _object(self) -> dict[str, Any]:
        self.pos += 1
        result: dict[str, Any] = {}
        if self._space() == "}":
            self.pos += 1
            return result
        while True:
            key = self._key()
            self._expect(":")
            result[key] = self._value()  # Same last-wins and first key order.
            char = self._space()
            if char == "}":
                self.pos += 1
                return result
            self._expect(",")

    def _carrier(self) -> list[Any]:
        # This physical array is NOT an encoded value/tag. Parse its members.
        self.pos += 1
        values: list[Any] = []
        if self._space() == "]":
            self.pos += 1
            return values
        while True:
            values.append(self._value())
            char = self._space()
            if char == "]":
                self.pos += 1
                return values
            self._expect(",")

    @staticmethod
    def _number(tag: str, payload: str) -> Any:
        if _HEX.fullmatch(payload) is None:
            return _BAD_TAG
        raw = bytes.fromhex(payload)
        if tag == "f64":
            if raw[0] & 0x7F == 0x7F and raw[1] & 0xF0 == 0xF0:
                return _BAD_NUMBER
            return struct.unpack(">d", raw)[0]
        result = struct.unpack(">q", raw)[0]
        return _BAD_TAG if _I32_MIN <= result <= _I32_MAX else result

    def _tag(self) -> Any:
        self.pos += 1
        char = self._space()
        if char == "]":
            self.pos += 1
            return _BAD_TAG
        if char == '"':
            tag = self._string()
            if tag not in ("array", "f64", "i64"):
                tag = None  # Release an arbitrarily long unknown tag string.
        else:
            self._skip()
            tag = None
        char = self._space()
        if char == "]":
            self.pos += 1
            return _BAD_TAG
        self._expect(",")
        char = self._space()
        if tag == "array" and char == "[":
            value = self._carrier()
        elif tag in ("f64", "i64") and char == '"':
            value = self._number(tag, self._string())
        else:
            self._skip()
            value = _BAD_TAG
        char = self._space()
        if char == "]":
            self.pos += 1
            return value
        # More than two items is a semantic tag error, but all the remaining
        # JSON syntax must still be valid even if this value is overwritten.
        value = _BAD_TAG
        while True:
            self._expect(",")
            self._skip()
            if self._space() == "]":
                self.pos += 1
                return value

    def _value(self) -> Any:
        char = self._space()
        if char == "{":
            return self._object()
        if char == "[":
            return self._tag()
        if char == '"':
            return self._string()
        return self._atom()

    def _profile(self, expected: str) -> bool:
        if self._space() == '"':
            return self._string() == expected
        self._skip()
        return False

    def _end(self) -> None:
        if self._space() != "":
            raise NumericCodecError("invalid_json_text")

    def frame(self) -> Any:
        if self._space() != "{":
            self._skip()
            self._end()
            raise NumericCodecError("incompatible_numeric_profile")
        self.pos += 1
        seen = 0
        extra = protocol_ok = codec_ok = False
        payload = _BAD_TAG
        if self._space() == "}":
            self.pos += 1
        else:
            while True:
                key = self._key()
                self._expect(":")
                if key == "payload":
                    payload = self._value()
                    seen |= 4
                elif key == "protocol":
                    protocol_ok = self._profile(PROTOCOL)
                    seen |= 1
                elif key == "codec":
                    codec_ok = self._profile(CODEC)
                    seen |= 2
                else:
                    self._skip()
                    extra = True
                char = self._space()
                if char == "}":
                    self.pos += 1
                    break
                self._expect(",")
        self._end()
        if seen != 7 or extra or not protocol_ok or not codec_ok:
            raise NumericCodecError("incompatible_numeric_profile")
        return payload


def _validate_decoded(value: Any, depth: int) -> int:
    # Preserve the old depth-before-tag validation order on surviving values.
    if depth > MAX_LOGICAL_DEPTH:
        raise NumericCodecError("json_value_too_deep")
    if value is _BAD_TAG:
        raise NumericCodecError("invalid_numeric_tag")
    if value is _BAD_NUMBER:
        raise NumericCodecError("unsupported_numeric_value")
    maximum = depth
    if type(value) is list:
        for child in value:
            maximum = max(maximum, _validate_decoded(child, depth + 1))
    elif type(value) is dict:
        for child in value.values():
            maximum = max(maximum, _validate_decoded(child, depth + 1))
    return maximum


def decode_frame(raw: bytes | str, *, max_bytes: int = MAX_FRAME_BYTES,
                 max_nodes: int = MAX_FRAME_NODES) -> Any:
    """Decode scanned raw wire into logical values without a physical tag tree."""
    return decode_frame_with_metrics(raw, max_bytes=max_bytes, max_nodes=max_nodes)[0]


def decode_frame_with_metrics(raw: bytes | str, *, max_bytes: int = MAX_FRAME_BYTES,
                              max_nodes: int = MAX_FRAME_NODES) -> tuple[Any, Measurement]:
    """Return logical value and ORIGINAL scanned byte/node/physical-depth metrics.

    Shadowed duplicate-key values still count. Logical depth describes only the
    surviving value, preserving the existing last-key-wins decoding semantics.
    """
    _limits(max_bytes, max_nodes)
    data = _raw_bytes(raw, max_bytes)
    nodes, physical_depth = _prescan(data, max_nodes)
    try:
        # Complete this expression before parsing: a sparse-Unicode alternate
        # bytearray must not remain live beside its decoded source string.
        source = _parser_source(data).decode("utf-8")
        value = _LogicalParser(source).frame()
    except NumericCodecError:
        raise
    except (ValueError, RecursionError, UnicodeError):
        raise NumericCodecError("invalid_json_text") from None
    logical_depth = _validate_decoded(value, 0)
    return value, Measurement(len(data), nodes, logical_depth, physical_depth)


def _ordinary_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        raise NumericCodecError("unsupported_numeric_value")
    return value


def _ordinary_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise NumericCodecError("invalid_json_text")
        result[key] = value
    return result


def parse_json(raw: bytes | str, *, root_depth: int = 0,
               max_bytes: int = MAX_FRAME_BYTES, max_nodes: int = MAX_FRAME_NODES,
               reject_duplicates: bool = False) -> Any:
    """Parse ordinary manifest/model JSON, never auto-decode numeric tags.

    Raw bytes/depth/nodes/Unicode/integer magnitudes are checked before parsing;
    Python's correctly rounded finite decimal floats are then admitted through
    the same logical domain and encoded-size gate. ``max_bytes`` bounds both the
    input bytes and the encoded fragment (their sizes need not be equal).
    Duplicate rejection is optional for existing provider-specific policies.
    """
    _limits(max_bytes, max_nodes, root_depth)
    data = _raw_bytes(raw, max_bytes)
    _prescan(data, max_nodes, ordinary=True)
    try:
        value = json.loads(_parser_source(data), parse_float=_ordinary_float,
                           object_pairs_hook=_ordinary_pairs if reject_duplicates else None)
    except NumericCodecError:
        raise
    except (ValueError, RecursionError, UnicodeError):
        raise NumericCodecError("invalid_json_text") from None
    measure(value, root_depth=root_depth, max_bytes=max_bytes, max_nodes=max_nodes)
    return value


def self_test() -> None:
    """Unconditional startup golden check, including under ``python -O``."""
    floats = ("0000000000000000", "8000000000000000", "0000000000000001",
              "7fefffffffffffff", "405edd3c07fb4c98")
    for bits in floats:
        value = struct.unpack(">d", bytes.fromhex(bits))[0]
        encoded = encode_frame(value)
        if encoded != _FRAME_HEAD + b'["f64","' + bits.encode("ascii") + b'"]' + _FRAME_TAIL:
            raise NumericCodecError("invalid_numeric_tag")
        decoded = decode_frame(encoded)
        if type(decoded) is not float or struct.pack(">d", decoded).hex() != bits:
            raise NumericCodecError("invalid_numeric_tag")
    for value in (_I64_MIN, _I32_MIN - 1, _I32_MIN, 0, _I32_MAX, _I32_MAX + 1, _I64_MAX):
        decoded = decode_frame(encode_frame(value))
        if type(decoded) is not int or decoded != value:
            raise NumericCodecError("invalid_numeric_tag")
    for token in (b"-0", b"1.0", b"1e0", b"2147483648"):
        try:
            decode_frame(_FRAME_HEAD + token + _FRAME_TAIL)
        except NumericCodecError:
            continue
        raise NumericCodecError("invalid_numeric_token")

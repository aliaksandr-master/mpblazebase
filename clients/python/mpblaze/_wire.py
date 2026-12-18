"""Checked little-endian conversions for Trade bridge v1."""

import sys
from array import array
from dataclasses import dataclass
from decimal import Decimal
from struct import iter_unpack, pack, unpack, unpack_from
from typing import ClassVar

_MAX_ROWS = 200_000
_MAX_KEYS = 8192


class Error(Exception):
    """Bridge status, or a local conversion/transport failure."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class Trade:
    id: int
    price: Decimal | None
    timestamp_ns: int
    revision: int | None = None


@dataclass(frozen=True, slots=True)
class Token:
    revision: int
    commit_seq: int
    op_index: int


@dataclass(frozen=True, slots=True)
class ColumnBatch:
    """Owned reply with native 64-bit views and signed little-endian i128 prices."""

    ids: memoryview
    coefficients: memoryview
    validity: memoryview
    timestamps_ns: memoryview | None
    worker_ns: int
    scale: ClassVar[int] = 4

    def __post_init__(self):
        size = len(self.ids)
        views = [(self.ids, "Q", size), (self.coefficients, "B", 16 * size),
                 (self.validity, "B", (size + 7) // 8)]
        if self.timestamps_ns is not None:
            views.append((self.timestamps_ns, "q", size))
        for view, kind, length in views:
            if (not isinstance(view, memoryview) or view.format != kind
                    or view.ndim != 1 or view.strides != (view.itemsize,)
                    or not view.readonly or len(view) != length):
                raise ValueError("Invalid column shape")

    def price(self, index: int) -> Decimal | None:
        if type(index) is not int or not 0 <= index < len(self.ids):
            raise IndexError(index)
        present = self.validity[index >> 3] >> (index & 7) & 1
        return _price(self.coefficients[16 * index:16 * (index + 1)], present)


def _native64(data: memoryview, kind: str) -> memoryview:
    if sys.byteorder == "little":
        return data.cast(kind)
    converted = array(kind)
    converted.frombytes(data)
    converted.byteswap()
    return memoryview(converted).toreadonly()


def columns(data: bytes, limit: int, timestamps: bool, previous: int) -> tuple[int, ColumnBatch]:
    token, count, width, worker = unpack_from("<QIIQ", data)
    if (count > limit or (not count and (token or previous))
            or (token and token <= previous) or width != (32 if timestamps else 24)):
        raise ValueError("Invalid column header")
    bitmap = 24 + width * count
    if len(data) != bitmap + (count + 7) // 8 or (count % 8 and data[-1] >> (count % 8)):
        raise ValueError("Invalid column length or padding")
    view = memoryview(data)
    prices = 24 + count * 8
    times = prices + count * 16
    validity = view[bitmap:]
    for offset, byte in enumerate(validity):
        if byte != 255:
            for i in range(offset * 8, min(count, offset * 8 + 8)):
                pos = prices + i * 16
                if not byte & (1 << (i % 8)) and any(view[pos:pos + 16]):
                    raise ValueError("Nonzero null price")
    return token, ColumnBatch(
        _native64(view[24:prices], "Q"), view[prices:times], validity,
        _native64(view[times:bitmap], "q") if timestamps else None, worker,
    )


def integer(value: int, width: int = 8, *, signed: bool = False) -> bytes:
    if type(value) is not int:
        raise Error("InvalidSchema")
    try:
        return value.to_bytes(width, "little", signed=signed)
    except OverflowError as exc:
        raise Error("InvalidSchema") from exc


def coefficient(value: Decimal) -> int:
    """Rescale exactly without consulting decimal context or expanding exponents."""
    if type(value) is not Decimal or not value.is_finite():
        raise Error("InvalidSchema")
    if value.is_zero():
        return 0
    sign, digits, exponent = value.as_tuple()
    shift = exponent + 4
    length = len(digits) + shift
    if not 1 <= length <= 39:
        raise Error("InvalidSchema")
    if shift < 0 and any(digits[length:]):
        raise Error("InvalidSchema")
    result = 0
    for digit in digits[:length]:
        result = result * 10 + digit
    result *= 10 ** max(shift, 0)
    if sign:
        result = -result
    if not -(1 << 127) <= result < (1 << 127):
        raise Error("InvalidSchema")
    return result


def minimum_price(value: Decimal) -> bytes:
    raw = coefficient(value)
    if abs(raw) >= 10**38:
        raise Error("InvalidSchema")
    return integer(raw, 16, signed=True)


def _price(raw: bytes | memoryview, present: int) -> Decimal | None:
    value = int.from_bytes(raw, "little", signed=True)
    if present == 0:
        if value:
            raise ValueError("Nonzero null price")
        return None
    if present != 1:
        raise ValueError("Invalid presence")
    return Decimal(f"{value}e-4")


def encode_rows(rows: list[Trade], mutable: bool) -> bytes:
    if type(rows) is not list or not 1 <= (size := len(rows)) <= _MAX_ROWS:
        raise Error("InvalidSchema")
    # Freeze the list before deriving column offsets or count.
    snapshot = tuple(rows)
    if len(snapshot) != size:
        raise Error("InvalidSchema")
    ids, prices, timestamps, revisions = (bytearray() for _ in range(4))
    validity = bytearray((len(snapshot) + 7) // 8)
    for index, row in enumerate(snapshot):
        if type(row) is not Trade or (row.revision is not None) != mutable:
            raise Error("InvalidSchema")
        ids.extend(integer(row.id))
        if row.price is None:
            prices.extend(bytes(16))
        else:
            prices.extend(integer(coefficient(row.price), 16, signed=True))
            validity[index // 8] |= 1 << (index % 8)
        timestamps.extend(integer(row.timestamp_ns, signed=True))
        if mutable:
            revisions.extend(integer(row.revision))
    return b"".join((pack("<I", len(snapshot)), ids, prices, timestamps, revisions, validity))


def decode_rows(data: bytes, mutable: bool) -> list[Trade]:
    n, = unpack_from("<I", data)
    prices = 4 + n * 8
    times = prices + n * 16
    revisions = times + n * 8
    bitmap = revisions + (n * 8 if mutable else 0)
    if n > _MAX_ROWS or len(data) != bitmap + (n + 7) // 8:
        raise ValueError("Invalid column sizes")
    if n % 8 and data[-1] >> (n % 8):
        raise ValueError("Invalid validity padding")
    ids = unpack_from(f"<{n}Q", data, 4)
    timestamps = unpack_from(f"<{n}q", data, times)
    versions = unpack_from(f"<{n}Q", data, revisions) if mutable else None
    result = []
    for i in range(n):
        pos = prices + i * 16
        present = data[bitmap + i // 8] >> (i % 8) & 1
        result.append(Trade(
            ids[i],
            _price(data[pos:pos + 16], present),
            timestamps[i],
            versions[i] if mutable else None,
        ))
    return result


def page(data: bytes, mutable: bool, projected: bool) -> tuple[bool, list]:
    more, n = unpack_from("<BI", data)
    if more > 1 or n > 8192 or (more and not n):
        raise ValueError("Invalid cursor page")
    if projected:
        ids = unpack(f"<{n}Q", data[5:])
        return bool(more), list(ids)
    return bool(more), decode_rows(data[1:], mutable)


def point(data: bytes, mutable: bool, key: int) -> tuple[Trade, Token | None] | None:
    if not data:
        return None
    if unpack_from("<I", data)[0] != 1:
        raise ValueError("Invalid point count")
    row, = decode_rows(data[:-12] if mutable else data, mutable)
    if row.id != key:
        raise ValueError("Invalid point key")
    token = Token(row.revision, *unpack("<QI", data[-12:])) if mutable else None
    return row, token


def encode_ids(ids: list[int]) -> bytes:
    if type(ids) is not list:
        raise Error("InvalidSchema")
    snapshot = ids[:_MAX_KEYS + 1]
    if len(snapshot) > _MAX_KEYS:
        raise Error("Backpressure")
    return pack("<I", len(snapshot)) + b"".join(map(integer, snapshot))


def points(
    data: bytes, mutable: bool, request: bytes, codes: tuple[str, ...],
) -> list[tuple[Trade, Token | None] | None | Error]:
    # Match the count and keys against the bytes sent, even if the caller changed the list.
    if data[:4] != request[:4]:
        raise ValueError("Invalid result count")
    size = 57 if mutable else 37
    offset = 4
    results = []
    seen = {}
    for key, in iter_unpack("<Q", memoryview(request)[4:]):
        tag, = unpack_from("<B", data, offset)
        first = seen.setdefault(key, offset)
        if first != offset:
            length = 1 + (size if tag == 255 else 0)
            if data[first:first + length] != data[offset:offset + length]:
                raise ValueError("Inconsistent repeated key")
        offset += 1
        if tag == 0:
            results.append(None)
        elif tag < len(codes):
            results.append(Error(codes[tag]))
        elif tag == 255:
            hit = point(data[offset:offset + size], mutable, key)
            if hit is None or (hit[1] is not None and not hit[1].commit_seq):
                raise ValueError("Invalid point result")
            results.append(hit)
            offset += size
        else:
            raise ValueError("Unknown result tag")
    if offset != len(data):
        raise ValueError("Unexpected trailing results")
    return results


def total(data: bytes) -> tuple[int, Decimal | None]:
    count, present, price = unpack("<QB16s", data)
    if not count and present:
        raise ValueError("Non-null sum for empty input")
    return count, _price(price, present)

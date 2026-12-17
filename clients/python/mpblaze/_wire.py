"""Checked little-endian conversions for Trade bridge v1."""

from dataclasses import dataclass
from decimal import Decimal
from struct import pack, unpack, unpack_from

_MAX_ROWS = 200_000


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


def _price(raw: bytes, present: int) -> Decimal | None:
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


def total(data: bytes) -> tuple[int, Decimal | None]:
    count, present, price = unpack("<QB16s", data)
    if not count and present:
        raise ValueError("Non-null sum for empty input")
    return count, _price(price, present)

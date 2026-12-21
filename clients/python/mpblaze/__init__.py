"""Experimental, synchronous Trade client for the local mpblaze bridge."""

import re
import subprocess
import threading
import weakref
from collections.abc import Callable, Iterator
from contextlib import closing, suppress
from decimal import Decimal
from os import PathLike
from struct import Struct, error as StructError, unpack
from typing import Self

from . import _wire
from ._wire import ColumnBatch, Error, Token, Trade, integer

__version__ = "1.1.0"
__all__ = ["Client", "ColumnBatch", "Error", "Token", "Trade", "__version__"]

_HEADER = Struct("<4sII")
_MAX_PAYLOAD = 32 * 1024 * 1024
_CODES = (
    "OK", "InvalidSchema", "ContractMismatch", "Unsupported", "Corrupt",
    "Conflict", "Backpressure", "OutOfSpace", "Sealed", "StaleOwner",
    "InvalidSnapshot", "UnknownOutcome", "Io",
)
_OPERATIONS = {
    "hello": 1, "insert": 2, "sync": 3, "scan": 4, "get": 5, "patch": 6,
    "total": 7, "above": 8, "barrier": 9, "open": 10, "next": 11,
    "finish": 12, "ids_above": 13, "multi_get": 14,
    "stream": 15, "resume": 16, "cancel": 17,
}
_STREAM = {"stream", "resume", "cancel"}
_PROFILE = _OPERATIONS.keys() - _STREAM - {"multi_get"}
_WRITE = {"insert", "sync", "barrier"}


def _stop(process: subprocess.Popen) -> None:
    # A worker may still be writing a large reply. Break both pipes before waiting.
    for stream in (process.stdout, process.stdin):
        with suppress(OSError):
            stream.close()
    process.wait()


def _exchange(process: subprocess.Popen, opcode: int, data: bytes) -> tuple[int, bytes]:
    stream = process.stdin
    for part in (_HEADER.pack(b"MPB2", opcode, len(data)), data):
        if stream.write(part) != len(part):
            raise OSError("Short request write")
    stream.flush()
    reply = process.stdout
    magic, status, size = _HEADER.unpack(reply.read(_HEADER.size))
    if (magic != b"MPR2" or status >= len(_CODES) or size > _MAX_PAYLOAD
            or (status and size)):
        raise ValueError("Invalid response header")
    payload = reply.read(size)
    if len(payload) != size:
        raise ValueError("Incomplete response")
    return status, payload


def _names(raw: str) -> frozenset[str]:
    names = raw.split(",")
    unique = frozenset(names)
    if len(names) != len(unique) or not all(re.fullmatch(r"[a-z][a-z0-9_]*", n) for n in names):
        raise Error("Unsupported")
    return unique


def _ticket(data: bytes, minimum: int = 1) -> int:
    value = unpack("<Q", data)[0]
    if value < minimum:
        raise ValueError("Invalid ticket or durable prefix")
    return value


def _empty(data: bytes) -> None:
    if data:
        raise ValueError("Expected empty acknowledgement")


class Client:
    """One local worker per file. Use a context manager for deterministic shutdown."""

    def __init__(
        self, path: str | PathLike, *, binary: str | PathLike,
        mutable: bool = False, create: bool = False, read_only: bool = False,
    ):
        flags = (mutable, create, read_only)
        if any(type(flag) is not bool for flag in flags) or (create and read_only):
            raise Error("InvalidSchema")
        self._mutable = mutable
        self._lock = threading.Lock()
        self._finish_pending: tuple[str, bytes] | None = None
        mode = "create" if create else "read" if read_only else "open"
        profile = "mutable" if mutable else "append"
        try:
            self._process = subprocess.Popen(
                [binary, "bridge", mode, profile, path],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            )
        except (ValueError, OSError, TypeError) as exc:
            raise Error("Io") from exc
        self._stop = weakref.finalize(self, _stop, self._process)
        try:
            self._negotiate(self._call("hello"), profile, read_only)
            self._call("open", decode=_empty)
        except BaseException:
            self.close()
            raise

    def _negotiate(self, payload: bytes, profile: str, read_only: bool) -> None:
        try:
            version, registry, actual, ops, functions = payload.decode("ascii").split("\n")
        except ValueError as exc:
            raise Error("Unsupported") from exc
        if (not re.fullmatch(r"[12]\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version)
                or registry != "1" or actual != profile):
            raise Error("Unsupported")
        self.core_version = version
        self.registry_version = int(registry)
        self.functions = _names(functions)
        self.operations = _names(ops)
        required = _PROFILE - {"open", "patch"} - _WRITE
        if not read_only:
            required.update(_WRITE)
            if self._mutable:
                required.add("patch")
        if (self.operations.intersection(_PROFILE) != required
                or not {"gt", "count", "sum"} <= self.functions):
            raise Error("Unsupported")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._stop()

    def _drain_cursor(self) -> None:
        # Called only between frames under the transport lock.
        if self._finish_pending and self._stop.alive:
            try:
                name, data = self._finish_pending
                status, payload = _exchange(self._process, _OPERATIONS[name], data)
                if status or payload:
                    raise ValueError("Invalid cursor acknowledgement")
                self._finish_pending = None
            except BaseException as exc:
                self._stop()
                if isinstance(exc, (OSError, ValueError, StructError)):
                    raise Error("UnknownOutcome") from exc
                raise

    def _release_cursor(self, token: int = 0) -> None:
        # GC may finalize an abandoned iterator during an unrelated exchange.
        # Never wait on that exchange or interleave frames in its channel.
        self._finish_pending = ("cancel", integer(token)) if token else ("finish", b"")
        if self._lock.acquire(blocking=False):
            try:
                self._drain_cursor()
            finally:
                self._lock.release()

    def _call[T](
        self, operation: str, data: bytes = b"", decode: Callable[[bytes], T] = bytes,
    ) -> T:
        if len(data) > _MAX_PAYLOAD:
            raise Error("InvalidSchema")
        with self._lock:
            if not self._stop.alive:
                raise Error("Io")
            self._drain_cursor()
            if operation not in ("hello", "open") and operation not in self.operations:
                raise Error("Unsupported")
            try:
                status, payload = _exchange(self._process, _OPERATIONS[operation], data)
                if status == 0:
                    return decode(payload)
            except BaseException as exc:
                # A partially consumed frame can never be reused, even on cancellation.
                self._stop()
                if isinstance(exc, (OSError, ValueError, StructError)):
                    raise Error("UnknownOutcome") from exc
                raise
            raise Error(_CODES[status])

    def insert(self, rows: list[Trade]) -> int:
        return self._call("insert", _wire.encode_rows(rows, self._mutable), _ticket)

    def sync(self) -> int:
        return self._call("sync", decode=lambda data: _ticket(data, 0))

    def barrier(self, ticket: int) -> int:
        return self._call("barrier", integer(ticket), lambda data: _ticket(data, max(1, ticket)))

    def get(self, id: int) -> tuple[Trade, Token | None] | None:
        return self._call("get", integer(id), lambda data: _wire.point(data, self._mutable, id))

    def multi_get(self, ids: list[int]) -> list[tuple[Trade, Token | None] | None | Error]:
        """Return ordered get results or per-key errors from one snapshot."""
        if "multi_get" not in self.operations:
            raise Error("Unsupported")
        request = _wire.encode_ids(ids)
        return self._call(
            "multi_get", request, lambda data: _wire.points(data, self._mutable, request, _CODES),
        )

    def patch(self, id: int, base: Token, revision: int, price: Decimal) -> int:
        if type(base) is not Token:
            raise Error("InvalidSchema")
        payload = (
            integer(id) + integer(base.revision) + integer(base.commit_seq)
            + integer(base.op_index, 4) + integer(revision)
            + integer(_wire.coefficient(price), 16, signed=True)
        )
        return self._call("patch", payload, _ticket)

    def total(self) -> tuple[int, Decimal | None]:
        return self._call("total", decode=_wire.total)

    def _pages(self, operation: str, data: bytes = b"") -> Iterator[list]:
        more = False
        projected = operation == "ids_above"

        def decode(payload: bytes) -> list:
            nonlocal more
            more, rows = _wire.page(payload, self._mutable, projected)
            return rows

        try:
            yield self._call(operation, data, decode)
            while more:
                yield self._call("next", decode=decode)
        finally:
            # Conflict on a second iterator must not release the first iterator.
            if more:
                self._release_cursor()

    def batches(self, size: int = 1024) -> Iterator[list[Trade]]:
        """Yield owned batches from one snapshot. Close early to release its cursor."""
        if type(size) is not int or size < 1:
            raise Error("InvalidSchema")
        pending = []
        with closing(self._pages("scan")) as pages:
            for page in pages:
                for row in page:
                    pending.append(row)
                    if len(pending) == size:
                        yield pending
                        pending = []
            if pending:
                yield pending

    def column_batches(self, size: int = 1024, *, timestamps: bool = True) -> Iterator[ColumnBatch]:
        """Stream ordered append-only Trade columns. Late failures terminate iteration."""
        if self._mutable or not _STREAM <= self.operations:
            raise Error("Unsupported")
        if type(size) is not int or not 1024 <= size <= 8192 or type(timestamps) is not bool:
            raise Error("InvalidSchema")
        operation, request = "stream", integer(size, 4) + bytes([timestamps])
        token = 0

        def decode(data: bytes) -> ColumnBatch:
            nonlocal token
            token, batch = _wire.columns(data, size, timestamps, token)
            return batch

        try:
            while True:
                try:
                    batch = self._call(operation, request, decode)
                except Error:
                    # A failed resume consumes the cursor or retires the worker.
                    token = 0
                    raise
                if batch.ids:
                    yield batch
                if not token:
                    return
                operation, request = "resume", integer(token)
        finally:
            # Also release on interruption while waiting for the transport lock.
            if token:
                self._release_cursor(token)

    def stream(self, size: int = 1024) -> Iterator[list[Trade]]:
        """Yield ordered append-only pages. Consume through EOF to verify the whole scan."""
        with closing(self.column_batches(size)) as pages:
            for page in pages:
                yield [Trade(key, page.price(i), page.timestamps_ns[i])
                       for i, key in enumerate(page.ids)]

    def scan(self) -> list[Trade]:
        return [row for page in self._pages("scan") for row in page]

    def above(self, minimum: Decimal) -> list[Trade]:
        pages = self._pages("above", _wire.minimum_price(minimum))
        return [row for page in pages for row in page]

    def ids_above(self, minimum: Decimal) -> list[int]:
        pages = self._pages("ids_above", _wire.minimum_price(minimum))
        return [key for page in pages for key in page]

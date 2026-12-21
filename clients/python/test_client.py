"""Contract checks for the Python Trade adapter."""

import asyncio
import gc
import os
import subprocess
import unittest
from decimal import Decimal, localcontext
from dataclasses import replace
from functools import partial
from io import BytesIO
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock, patch

from mpblaze import Client, Error, Token, Trade, __version__
from mpblaze import _wire


class ContractCase(unittest.TestCase):
    def assert_error(self, code, function, *args, **kwargs):
        with self.assertRaises(Error) as caught:
            function(*args, **kwargs)
        self.assertEqual(caught.exception.code, code)


class ValueTest(ContractCase):
    def test_exact(self):
        for coefficient in [-2**127, 2**127 - 1, 0, 123400, -1]:
            with localcontext(prec=1):
                value = Decimal(f"{coefficient}e-4")
                row = Trade(2**64 - 1, value, -2**63, 2**64 - 1)
                encoded = _wire.encode_rows([row], True)
                self.assertEqual(encoded[12:28], coefficient.to_bytes(16, "little", signed=True))
                actual, = _wire.decode_rows(encoded, True)
                self.assertEqual(actual, row)
                self.assertEqual(actual.price.as_tuple().exponent, -4)
        self.assertEqual(_wire.coefficient(Decimal("0E+999999999")), 0)
        self.assertEqual(_wire.coefficient(Decimal("-123.45670000")), -1234567)

    def test_no_lossy_coercions(self):
        for value in ["NaN", "sNaN", "Inf", "-Infinity", "0.00001", "1.00001",
                      "1E+999999999", "1E-999999999", f"{2**127}e-4", f"{-2**127 - 1}e-4"]:
            self.assert_error("InvalidSchema", _wire.coefficient, Decimal(value))
        for value in [False, True, 1, 1.0, "0.0", None]:
            self.assert_error("InvalidSchema", _wire.coefficient, value)


_HELLO = (b"1.17.0\n1\nappend\nhello,scan,get,total,above,next,finish,ids_above,"
          b"insert,sync,barrier\ngt,count,sum")
_MULTI = _HELLO.replace(b"get,", b"get,multi_get,")
_STREAM = _HELLO.replace(b"get,", b"get,stream,resume,cancel,")
_MUTABLE = _MULTI.replace(b"append", b"mutable").replace(b"insert,", b"patch,insert,")


def response(payload=b"", code=0):
    return pack("<4sII", b"MPR2", code, len(payload)) + payload


class Recorder(BytesIO):
    def close(self):
        self.sent = self.getvalue()
        super().close()


class ProtocolTest(ContractCase):
    def worker(self, replies):
        process = Mock(stdin=Recorder(), stdout=BytesIO(replies))
        mock = patch("mpblaze.subprocess.Popen", return_value=process)
        mock.start()
        self.addCleanup(mock.stop)
        return process

    def assert_closed(self, process):
        process.wait.assert_called_once_with()
        self.assertTrue(process.stdin.closed)
        self.assertTrue(process.stdout.closed)

    def test_supported_worker_versions(self):
        for version in (b"1.17.0", b"1.23.0", b"2.0.0", b"2.1.3"):
            with self.subTest(version=version):
                process = self.worker(response(_HELLO.replace(b"1.17.0", version)) + response())
                with Client("unused", binary="mock") as client:
                    self.assertEqual(client.core_version, version.decode("ascii"))
                self.assert_closed(process)

    def test_incompatible_before_create(self):
        for old, new in [
            (b"1.17.0", b"3.0.0"), (b"1.17.0", b"2.00.0"),
            (b"1.17.0", b"2.0.0-rc.1"), (b"1.17.0", b"1.x"), (b"\n1\n", b"\n2\n"),
            (b"append", b"mutable"), (b"get,", b""), (b"finish,", b""),
            (b"sync,", b""), (b"sum", b"avg"), (b"sum", b"\xff"),
            (b"gt", b"gt,gt"), (b"gt", b"gt,"), (b"gt", b"gt\n"),
            (b"barrier", b"barrier,patch"),
        ]:
            with self.subTest(old=old, new=new):
                process = self.worker(response(_HELLO.replace(old, new)))
                self.assert_error("Unsupported", Client, "unused", binary="mock", create=True)
                self.assert_closed(process)
                self.assertEqual(process.stdin.sent, pack("<4sII", b"MPB2", 1, 0))

    def test_open_error_and_unexpected_ack(self):
        for reply, code in [(response(code=4), "Corrupt"), (response(b"x"), "UnknownOutcome")]:
            process = self.worker(response(_HELLO) + reply)
            self.assert_error(code, Client, "unused", binary="mock")
            self.assert_closed(process)

    def test_multi_get_optional_and_checked_before_send(self):
        process = self.worker(response(_HELLO) + response() + response())
        with Client("unused", binary="mock") as client:
            self.assert_error("Unsupported", client.multi_get, [7])
            self.assert_error("Unsupported", next, client.column_batches())
            self.assertIsNone(client.get(7))
        self.assert_closed(process)

        process = self.worker(response(_MULTI) + response() + response(code=4) + response(bytes(4)))
        with Client("unused", binary="mock") as client:
            sent = process.stdin.tell()
            for bad in [None, (1,), [1, False], [-1], [2**64], [1.0], ["1"]]:
                self.assert_error("InvalidSchema", client.multi_get, bad)
            self.assert_error("Backpressure", client.multi_get, [0] * 8193)
            self.assertEqual(process.stdin.tell(), sent)
            self.assert_error("Corrupt", client.multi_get, [1])
            self.assertEqual(client.multi_get([]), [])
        self.assert_closed(process)

    def test_multi_get_uses_sent_ids_and_preserves_slot_errors(self):
        row = Trade(2**64 - 1, None, -1, 0)
        point = _wire.encode_rows([row], True) + pack("<QI", 2**64 - 1, 2**32 - 1)
        reply = pack("<IB", 4, 255) + point + bytes([0, 5, 12])
        process = self.worker(response(_MUTABLE) + response() + response(reply))
        ids = [row.id, 0, 7, 8]
        request = pack("<I4Q", 4, *ids)
        with Client("unused", binary="mock", mutable=True) as client:
            sent = process.stdin.tell()
            with patch.object(process.stdin, "flush", side_effect=ids.clear):
                hit, miss, conflict, io = client.multi_get(ids)
            frame = pack("<4sII", b"MPB2", 14, len(request)) + request
            self.assertEqual(process.stdin.getvalue()[sent:], frame)
            self.assertEqual(hit, (row, Token(0, 2**64 - 1, 2**32 - 1)))
            self.assertIsNone(miss)
            self.assertIsInstance(conflict, Error)
            self.assertEqual((conflict.code, io.code), ("Conflict", "Io"))
        self.assert_closed(process)

    def test_multi_get_rejects_inconsistent_repeated_ids(self):
        hit = bytes([255]) + _wire.encode_rows([Trade(1, None, 2, 0)], True)
        reply = pack("<I", 2) + hit + pack("<QI", 1, 0)
        for second in [bytes([0]), hit + pack("<QI", 2, 0)]:
            process = self.worker(response(_MUTABLE) + response() + response(reply + second))
            with Client("unused", binary="mock", mutable=True) as client:
                self.assert_error("UnknownOutcome", client.multi_get, [1, 1])
                self.assert_error("Io", client.get, 1)
            self.assert_closed(process)

    def test_multi_get_malformed_slot_retires_worker(self):
        one = pack("<I", 1)
        hit = one + b"\xff"
        row = _wire.encode_rows([Trade(1, None, 2)], False)
        mutable = _wire.encode_rows([Trade(1, None, 2, 0)], True)
        for hello, payload in [
            (_MULTI, b""), (_MULTI, bytes(4)), (_MULTI, one), (_MULTI, one + b"\x0d"),
            (_MULTI, one + b"\x00x"), (_MULTI, hit), (_MULTI, hit + row[:-1]),
            (_MULTI, hit + row + b"x"), (_MULTI, hit + bytes(4) + row[4:]),
            (_MULTI, hit + pack("<IQ", 1, 2) + row[12:]), (_MULTI, hit + row[:-1] + b"\x02"),
            (_MUTABLE, hit + mutable + bytes(11)), (_MUTABLE, hit + mutable + bytes(12)),
        ]:
            with self.subTest(payload=payload):
                process = self.worker(response(hello) + response() + response(payload))
                with Client("unused", binary="mock", mutable=hello == _MUTABLE) as client:
                    self.assert_error("UnknownOutcome", client.multi_get, [1])
                    self.assert_error("Io", client.get, 1)
                self.assert_closed(process)

    def test_invalid_framing_stops_session(self):
        for reply in [
            b"", b"MPR2", pack("<4sII", b"MPR2", 0, 100) + b"x",
            pack("<4sII", b"MPR2", 0, 32 * 1024**2 + 1),
            response().replace(b"MPR2", b"MPB2"), response(code=13),
            response(b"x", code=1), response(b"x"),
        ]:
            process = self.worker(response(_HELLO) + response() + reply)
            with Client("unused", binary="mock") as client:
                self.assert_error("UnknownOutcome", client.insert, [Trade(1, None, 2)])
                self.assert_error("Io", client.sync)
            self.assert_closed(process)

    def test_malformed_data(self):
        row = _wire.encode_rows([Trade(1, None, 2)], False)
        for method, args, data in [
            ("get", [1], pack("<I", 2)), ("get", [2], row),
            ("scan", [], b"\x00" + row[:-1]), ("scan", [], b"\x00" + row[:-1] + b"\x80"),
            ("scan", [], b"\x00" + row[:12] + b"\x01" + row[13:]),
            ("scan", [], b"\x02" + row), ("scan", [], pack("<BI", 1, 0)),
            ("scan", [], pack("<BI", 0, 8193)), ("ids_above", [Decimal(0)], b"\x00" + row),
            ("total", [], pack("<QB16x", 1, 2)), ("total", [], pack("<QB16x", 0, 1)),
        ]:
            with self.subTest(method=method, data=data):
                process = self.worker(response(_HELLO) + response() + response(data))
                with Client("unused", binary="mock") as client:
                    self.assert_error("UnknownOutcome", getattr(client, method), *args)
                self.assert_closed(process)

    def test_interrupted_stream(self):
        process = self.worker(response(_HELLO) + response())
        with Client("unused", binary="mock") as client:
            process.stdout.read = Mock(side_effect=KeyboardInterrupt)
            with self.assertRaises(KeyboardInterrupt):
                client.sync()
            self.assert_error("Io", client.sync)
        self.assert_closed(process)

    def test_short_write(self):
        process = self.worker(response(_HELLO) + response())
        with Client("unused", binary="mock") as client:
            process.stdin.write = Mock(return_value=4)
            self.assert_error("UnknownOutcome", client.sync)
            self.assert_error("Io", client.sync)
        self.assert_closed(process)

    def test_invalid_write_and_barrier_tickets(self):
        for op, args, reply in [
            ("insert", ([Trade(1, None, 2)],), 0),
            ("barrier", (5,), 4),
        ]:
            process = self.worker(response(_HELLO) + response() + response(pack("<Q", reply)))
            with Client("unused", binary="mock") as client:
                self.assert_error("UnknownOutcome", getattr(client, op), *args)
                self.assert_error("Io", client.sync)
            self.assert_closed(process)

    def test_bad_cursor_acknowledgement_retires_worker(self):
        page = bytes([1]) + _wire.encode_rows([Trade(1, None, 2)], False)
        process = self.worker(response(_HELLO) + response() + response(page) + response(b"bad"))
        with Client("unused", binary="mock") as client:
            pages = client.batches(1)
            next(pages)
            self.assert_error("UnknownOutcome", pages.close)
            self.assert_error("Io", client.sync)
        self.assert_closed(process)

    def test_stream_malformed_frames_retire_worker(self):
        body = _wire.encode_rows([Trade(17, Decimal(-1), -5)], False)[4:]
        head = pack("<QIIQ", 9, 1, 32, 1)
        for invalid in [b"", head, head + body[:-1], head + body + bytes(1),
                        head + body[:-1] + b"\x00", head + body[:-1] + b"\x81",
                        pack("<QIIQ", 1, 0, 32, 0), pack("<QIIQ", 0, 1025, 32, 0),
                        pack("<QIIQ", 0, 1, 24, 0) + body]:
            process = self.worker(response(_STREAM) + response() + response(invalid))
            with Client("unused", binary="mock") as client:
                self.assert_error("UnknownOutcome", next, client.column_batches())
            self.assert_closed(process)
        replies = response(head + body) * 2
        process = self.worker(response(_STREAM) + response() + replies)
        with Client("unused", binary="mock") as client:
            pages = client.column_batches()
            page = next(pages)
            self.assertEqual(page.worker_ns, 1)
            self.assert_error("UnknownOutcome", next, pages)
        self.assert_closed(process)

    def test_stream_crash_no_replay(self):
        body = _wire.encode_rows([Trade(17, None, -5)], False)[4:]
        first = response(pack("<QIIQ", 9, 1, 32, 1) + body)
        process = self.worker(response(_STREAM) + response() + first + first[:14])
        with Client("unused", binary="mock") as client:
            pages = client.column_batches()
            held = next(pages)
            self.assert_error("UnknownOutcome", next, pages)
            self.assert_error("Io", client.scan)
            self.assertEqual(held.ids[0], 17)
        self.assert_closed(process)
        self.assertTrue(process.stdin.sent.endswith(pack("<4sIIQ", b"MPB2", 16, 8, 9)))

    def test_typed_status_and_reuse(self):
        statuses = [
            "InvalidSchema", "ContractMismatch", "Unsupported", "Corrupt", "Conflict",
            "Backpressure", "OutOfSpace", "Sealed", "StaleOwner", "InvalidSnapshot",
            "UnknownOutcome", "Io",
        ]
        errors = b"".join(response(code=i) for i in range(1, 13))
        process = self.worker(response(_HELLO) + response() + errors + response(bytes(8)))
        with Client("unused", binary="mock") as client:
            for status in statuses:
                self.assert_error(status, client.sync)
            self.assertEqual(client.sync(), 0)
        self.assert_closed(process)


class FileTest(ContractCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "trades sample.mpart"
        self.binary = os.environ["MPB_BIN"]

    def open(self, **options):
        return Client(self.path, binary=self.binary, **options)

    def test_append_and_read_only(self):
        self.assertEqual(__version__, "1.1.0")
        rows = [Trade(9007199254740993, Decimal("12.3400"), 1700000000000000001),
                Trade(9007199254740994, None, -1), Trade(9007199254740995, Decimal(0), 0)]
        with self.open(create=True) as client:
            self.assertTrue(client.core_version.startswith("2."))
            self.assertEqual(client.registry_version, 1)
            self.assertTrue({"gt", "sum", "count"} <= client.functions)
            self.assertNotIn("patch", client.operations)
            self.assertEqual(client.scan(), [])
            self.assertEqual(list(client.batches()), [])
            self.assertEqual(client.total(), (0, None))
            ticket = client.insert(rows)
            self.assertEqual(client.barrier(ticket), ticket)
            self.assertEqual(client.sync(), ticket)
            self.assertIsNone(client.get(7))
            self.assertEqual(client.get(rows[0].id), (rows[0], None))
            self.assert_error("Unsupported", client.patch, 7, Token(1, 1, 0), 2, Decimal(1))
        with self.open(read_only=True) as client:
            self.assertEqual(client.scan(), rows)
            self.assertEqual(list(client.batches(2)), [rows[:2], rows[2:]])
            self.assertEqual(client.above(Decimal(0)), rows[:1])
            self.assertEqual(client.ids_above(Decimal("-1")), [rows[0].id, rows[2].id])
            self.assertEqual(client.total(), (len(rows), rows[0].price))
            self.assertFalse({"insert", "barrier", "sync"} & client.operations)
            self.assert_error("Unsupported", client.insert, rows)
            self.assert_error("Unsupported", client.barrier, ticket)
            self.assert_error("Unsupported", client.sync)
        self.assert_error("Io", client.scan)

    def test_mutable(self):
        row = Trade(9007199254740993, Decimal("12.3400"), 1700000000000000001, 4)
        with self.open(mutable=True, create=True) as client:
            self.assertIn("patch", client.operations)
            self.assert_error("InvalidSchema", client.insert, [Trade(1, None, 2)])
            ticket = client.insert([row])
            token = Token(4, ticket, 0)
            self.assertEqual(client.get(row.id), (row, token))
            self.assertEqual(client.multi_get([row.id]), [(row, token)])
            price = Decimal("-12.3456")
            updated = client.patch(row.id, token, 5, price)
            self.assertGreater(updated, ticket)
            self.assert_error("Conflict", client.patch, row.id, token, 6, Decimal(0))
            self.assertEqual(client.sync(), updated)
        with self.open(mutable=True, read_only=True) as client:
            self.assertNotIn("patch", client.operations)
            current = Trade(row.id, price, row.timestamp_ns, 5)
            self.assertEqual(client.get(row.id), (current, Token(5, updated, 0)))
            hit = (current, Token(5, updated, 0))
            self.assertEqual(client.multi_get([row.id, 0, row.id]), [hit, None, hit])
            self.assertEqual(client.scan(), [current])
            self.assertEqual(client.total(), (1, price))

    def test_multi_get_append_order_duplicates_and_limit(self):
        row = Trade(2**64 - 1, None, -1)
        duplicate = Trade(9, Decimal("1.2345"), 0)
        with self.open(create=True) as client:
            self.assertEqual(client.multi_get([]), [])
            client.insert([duplicate, duplicate, row])
            self.assertEqual(client.multi_get([0] * 8192), [None] * 8192)
        with self.open(read_only=True) as client:
            first, miss, again, conflict = client.multi_get([row.id, 8, row.id, 9])
            self.assertEqual((first, miss, again), ((row, None), None, (row, None)))
            self.assertEqual(conflict.code, "Conflict")

    def test_validate_before_admission(self):
        self.assert_error("InvalidSchema", self.open, create=True, read_only=True)
        self.assert_error("InvalidSchema", self.open, mutable=1)
        self.assert_error("Io", Client, self.path, binary=self.path)
        self.assertFalse(self.path.exists())
        with self.open(create=True) as client:
            first = Trade(1, None, -1)
            for bad in [
                Trade(2, None, 1, 0), Trade(-1, None, 2), Trade(2**64, None, 2),
                Trade(True, None, 2), Trade(2, None, 2**63), Trade(2, None, -2**63 - 1),
                Trade(2, 1.0, 1), Trade(2, Decimal("NaN"), 1), None,
            ]:
                self.assert_error("InvalidSchema", client.insert, [first, bad])
            for bad in [None, [], [first] * 200001]:
                self.assert_error("InvalidSchema", client.insert, bad)
            for value in [False, -1, 0, "1"]:
                self.assert_error("InvalidSchema", next, client.batches(value))
            for value in [Decimal("1e34"), Decimal("-1e34")]:
                self.assert_error("InvalidSchema", client.above, value)
            for bad in [None, Token(0, 1, 2**32)]:
                self.assert_error("InvalidSchema", client.patch, 1, bad, 2, Decimal(1))
            self.assertEqual(client.scan(), [])
            client.insert([first])
            self.assertEqual(client.total(), (1, None))

    def test_stream_ownership_projection_and_order(self):
        prices = [None, Decimal(0), Decimal(f"{-2**127}e-4"), Decimal(f"{2**127-1}e-4")]
        rows = [Trade(2**63 + i // 2, prices[i % 4], -2**63 + i) for i in range(2051)]
        with self.open(create=True) as client:
            self.assertEqual(list(client.column_batches()), [])
            for size in (True, None, 1023, 8193, 1024.0):
                self.assert_error("InvalidSchema", next, client.stream(size))
            self.assert_error("InvalidSchema", next, client.column_batches(timestamps=1))
            client.insert(rows)
            pages = client.column_batches()
            held = next(pages)
            self.assertEqual(len(held.ids), 1024)
            self.assert_error("Conflict", next, client.stream())
            self.assert_error("Conflict", client.scan)
            client.insert([rows[-1]])
            rest = list(pages)
            self.assertEqual([len(page.ids) for page in rest], [1024, 3])
            self.assertEqual(rest[-1].validity.tobytes(), b"\x06")
            self.assertEqual([row for batch in client.stream() for row in batch], client.scan())
            projected, = client.column_batches(8192, timestamps=False)
            self.assertIsNone(projected.timestamps_ns)
            self.assertEqual(projected.ids.tolist(), [row.id for row in rows] + [rows[-1].id])
            self.assertEqual(projected.ids.strides, (8,))
            self.assertEqual(projected.coefficients.strides, (1,))
            self.assertEqual(projected.coefficients.nbytes, 16 * len(projected.ids))
            self.assertTrue(projected.coefficients.readonly)
            for bad in (projected.coefficients[::2], projected.coefficients[::-1],
                        projected.coefficients[:-1], memoryview(bytearray(16 * 2052))):
                with self.assertRaises(ValueError):
                    replace(projected, coefficients=bad)
            self.assertIs(projected.coefficients.obj, projected.validity.obj)
            self.assertEqual(projected.scale, 4)
            self.assertEqual(projected.coefficients[:16].tobytes(), bytes(16))
            for i, price in enumerate(prices):
                self.assertEqual(projected.price(i), price)
            for i in (-1, 2052, True):
                with self.assertRaises(IndexError):
                    projected.price(i)
            cursor = client.stream()
            next(cursor)
            cursor.close()
            cursor = client.column_batches()
            next(cursor)
            del cursor
            gc.collect()
            self.assertEqual(len(client.scan()), 2052)
            hanging = client.column_batches()
            next(hanging)
        hanging.close()
        gc.collect()
        self.assertEqual(held.timestamps_ns.tolist(), [row.timestamp_ns for row in rows[:1024]])
        self.assertEqual(held.price(2), prices[2])
        self.assertEqual(projected.ids[-1], rows[-1].id)
        with self.open(read_only=True) as client:
            self.assertEqual(next(client.stream())[0], rows[0])

    def test_interrupted_resume_before_exchange(self):
        with self.open(create=True) as client:
            rows = [Trade(i, None, i) for i in range(1, 1026)]
            client.insert(rows)
            pages = client.column_batches()
            self.assertEqual(len(next(pages).ids), 1024)
            with client._lock, patch.object(client, "_call", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    next(pages)
            self.assertEqual(client.scan(), rows)
            self.assertIsNone(client._finish_pending)

    def test_stream_late_inversion_preserves_collector(self):
        with self.open(create=True) as client:
            client.insert([Trade(2, None, 0)])
            client.insert([Trade(1, None, 0)])
            pages = client.stream()
            self.assertEqual(next(pages)[0].id, 2)
            self.assert_error("ContractMismatch", next, pages)
            self.assertEqual([row.id for row in client.scan()], [1, 2])

    def test_stream_excludes_mutable(self):
        with self.open(create=True, mutable=True) as client:
            self.assert_error("Unsupported", next, client.stream())

    def test_cursor_ownership(self):
        rows = [Trade(i, Decimal("1.2"), i) for i in range(8193)]
        with self.open(create=True) as client:
            client.insert(rows)
            batches = client.batches(1000)
            self.assertEqual(next(batches), rows[:1000])
            self.assert_error("Conflict", client.scan)
            self.assert_error("Conflict", client.above, Decimal(0))
            client.insert([Trade(8193, None, 0)])
            self.assertEqual([row for batch in batches for row in batch], rows[1000:])
            self.assertEqual(client.above(Decimal(1)), rows)
            self.assertEqual(client.ids_above(Decimal(1)), list(range(len(rows))))
            first = client.batches()
            held = next(first)
            first.close()
            second = client.batches(8193)
            self.assertEqual(next(second), rows)
            third = client.batches()
            next(third)
            second.close()
            self.assert_error("Conflict", client.scan)
            del third
            gc.collect()
            self.assertEqual(len(client.scan()), 8194)
            last = client.batches()
            next(last)
        last.close()
        self.assertEqual(held, rows[:1024])

    def test_gc_inside_point_read_defers_cursor_release(self):
        with self.open(create=True) as client:
            client.insert([Trade(i, None, i) for i in range(8193)])
            point = _wire.point

            def collect(*args):
                self.assertTrue(client._lock.locked())
                gc.collect()
                self.assertTrue(client._finish_pending)
                return point(*args)

            with patch("mpblaze._wire.point", collect):
                gc.disable()
                try:
                    pages = client.batches()
                    held = next(pages)
                    cycle = [pages]
                    cycle.append(cycle)
                    del pages, cycle
                    self.assertEqual(client.get(42), (held[42], None))
                finally:
                    gc.enable()
            self.assertEqual(len(client.scan()), 8193)
            self.assertFalse(client._finish_pending)

    def test_gc_with_unread_response(self):
        # Closing the response pipe mid-frame can produce a CLI broken-pipe diagnostic.
        launch = partial(subprocess.Popen, stderr=subprocess.DEVNULL)
        with patch("mpblaze.subprocess.Popen", launch):
            client = self.open(create=True)
        client.insert([Trade(i, None, i) for i in range(8192)])
        process = client._process
        process.stdin.write(pack("<4sII", b"MPB2", 4, 0))
        process.stdin.flush()
        self.assertEqual(process.stdout.read(4), b"MPR2")
        del client
        gc.collect()
        self.assertIsNotNone(process.poll())
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stdin.closed)

    def test_cancel_wait(self):
        import mpblaze

        async def run(client, ticket):
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            resume = Event()
            exchange = mpblaze._exchange

            def pause(*args):
                loop.call_soon_threadsafe(started.set)
                resume.wait(timeout=10)
                return exchange(*args)

            with patch("mpblaze._exchange", pause):
                task = asyncio.create_task(asyncio.to_thread(client.barrier, ticket))
                try:
                    await asyncio.wait_for(started.wait(), timeout=10)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                finally:
                    resume.set()
            self.assertEqual(await asyncio.to_thread(client.barrier, ticket), ticket)

        with self.open(create=True) as client:
            row = Trade(1, None, -1)
            ticket = client.insert([row])
            asyncio.run(run(client, ticket))
            self.assertEqual(client.scan(), [row])
        with self.open() as client:
            self.assertEqual(client.scan(), [row])

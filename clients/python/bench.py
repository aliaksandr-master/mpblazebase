"""Separate native work, small pipe round trips, bulk transport and conversion."""
import os
import resource
import subprocess
import sys
import tracemalloc
from contextlib import closing
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from mpblaze import Client, _wire


def micros(operation, samples=11):
    operation()
    timings = []
    for _ in range(samples):
        start = perf_counter_ns()
        value = operation()
        timings.append(perf_counter_ns() - start)
        del value
    return median(timings) / 1000


def retained(operation):
    tracemalloc.start()
    try:
        result = operation()
        current, peak = tracemalloc.get_traced_memory()
        assert result
        return current, peak
    finally:
        tracemalloc.stop()


def measure_pages(client, rows, size, timestamps):
    def consume(short):
        start = perf_counter_ns()
        count = worker = 0
        with closing(client.column_batches(size, timestamps=timestamps)) as batches:
            for batch in batches:
                count += len(batch.ids)
                worker += batch.worker_ns
                if short:
                    first = perf_counter_ns() - start
                    break
        elapsed = perf_counter_ns() - start
        assert count == (size if short else len(rows))
        return (first, elapsed) if short else (elapsed, worker)

    sample = list(client.column_batches(size, timestamps=timestamps))
    assert [key for batch in sample for key in batch.ids] == [row.id for row in rows]
    assert [batch.price(i) for batch in sample for i in range(len(batch.ids))] == [
        row.price for row in rows
    ]
    first = []
    complete = []
    # Alternate early cancellation and full consumption. Early exit includes cleanup.
    for i in range(101):
        for short in (i % 2 == 0, i % 2 != 0):
            (first if short else complete).append(consume(short))
    totals = sorted(elapsed for elapsed, _ in complete)
    worker = median(ns for _, ns in complete)
    residual = median(elapsed - ns for elapsed, ns in complete)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    print(f"python pipes size={size} timestamps={timestamps} samples={len(totals)} "
          f"first_us={median(ns for ns, _ in first) / 1000:.1f} "
          f"first_close_us={median(ns for _, ns in first) / 1000:.1f} "
          f"full_us={totals[50] / 1000:.1f} p95_us={totals[95] / 1000:.1f} "
          f"p99_us={totals[99] / 1000:.1f} "
          f"worker_us={worker / 1000:.1f} nonworker_us={residual / 1000:.1f} "
          f"rows_s={len(rows) * 10**9 // totals[50]} process_peak_bytes={rss_bytes} "
          f"reply_bytes={len(sample) * 24 + len(rows) * (32 if timestamps else 24) + len(rows) // 8}")


with TemporaryDirectory() as root:
    path = Path(root) / "bench.mpart"
    subprocess.run([os.environ["MPB_FIXTURE"], "bench", "append", path], check=True)
    binary = os.environ["MPB_BIN"]
    with Client(path, binary=binary) as client:
        page = client._call("scan")
        assert page[0] == 0
        data = page[1:]
        rows = _wire.decode_rows(data, False)
        assert len(rows) == 8192 and _wire.encode_rows(rows, False) == data
        assert rows == client.scan()
        if "stream" in client.operations:
            def pages():
                return list(client.column_batches(8192))

            assert [row for batch in client.stream() for row in batch] == rows
            print(f"python retained_peak_bytes rows={retained(client.scan)} columns={retained(pages)}")
            for size in (1024, 4096, 8192):
                for timestamps in (False, True):
                    measure_pages(client, rows, size, timestamps)
        if "multi_get" in client.operations:
            ids = list(range(128)) * 2

            def individual():
                return [client.get(key) for key in ids]

            assert client.multi_get(ids) == individual()
            print(f"python keys={len(ids)} unique=128 "
                  f"individual_us={micros(individual, 7)} "
                  f"multi_get_us={micros(lambda: client.multi_get(ids), 7)}")
        print(f"python rows={len(rows)} bytes={len(data)} "
              f"finish_us={micros(lambda: client._call('finish'), 101)} "
              f"scan_wire_us={micros(lambda: client._call('scan'))} "
              f"decode_us={micros(lambda: _wire.decode_rows(data, False))} "
              f"encode_us={micros(lambda: _wire.encode_rows(rows, False))} "
              f"scan_us={micros(client.scan)}")
    output = Path(root) / "write.mpart"
    with Client(output, binary=binary, create=True) as client:
        start = perf_counter_ns()
        ticket = client.insert(rows)
        print(f"python insert_us={(perf_counter_ns() - start) / 1000}")
        assert client.barrier(ticket) == ticket
        assert client.scan() == rows

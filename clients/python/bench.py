"""Separate native work, small pipe round trips, bulk transport and conversion."""
import os
import subprocess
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

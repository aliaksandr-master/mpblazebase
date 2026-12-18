"""Offline cross-version and SQLite comparison. See docs/performance-plan.md."""

from collections import defaultdict
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
from random import Random
import sqlite3
from statistics import median
import struct
import subprocess
import sys
import tarfile
import tempfile
from time import perf_counter_ns

BASE = "mpblaze-base-1.21.0"
DIGEST = "c2133436f6e117929664f222802460141e59183bb6d1208cd05985a451c48b0c"
TICK = struct.Struct("<Qqqq")
PYTHON = ["uv", "run", "--no-sync", "python", "-B", "-P", "-W", "error", __file__]


def baseline():
    default = f"target/mpb-release-main/target/registry/target/package/{BASE}.crate"
    archive = Path(os.environ.get("BASELINE_CRATE") or default)
    if not archive.is_file():
        sys.exit(f"Set BASELINE_CRATE to an existing {BASE}.crate beside its unpacked directory")
    if sha256(archive.read_bytes()).hexdigest() != DIGEST:
        sys.exit(f"Unexpected SHA-256 for {archive}")
    root = archive.parent / BASE
    with tarfile.open(archive, "r:gz") as crate:
        for member in crate:
            if member.isfile():
                path = archive.parent / member.name
                if path.is_symlink() or path.read_bytes() != crate.extractfile(member).read():
                    sys.exit(f"Archive member differs from {path}")
    return root / "Cargo.toml"


def build(manifest, executable, candidate):
    # Never share a Cargo target between two sources with the same package and
    # version. The unversioned candidate can still have the published version.
    target = executable.with_suffix(".build")
    artifacts = subprocess.check_output([
        "cargo", "build", "--frozen", "--locked", "--offline", "--lib",
        "--manifest-path", str(manifest), "--target-dir", str(target),
        "--profile", "dist", "-p", "mpblaze-base", "--message-format=json-render-diagnostics",
    ], text=True, env={**os.environ, "CARGO_BUILD_BUILD_DIR": str(target)})
    deps = set()
    libraries = []
    for line in artifacts.splitlines():
        item = json.loads(line)
        for name in item.get("filenames", []):
            path = Path(name)
            if path.suffix in {".rlib", ".dylib", ".so"}:
                deps.add(path.parent)
                if item["target"]["name"] == "mpblaze_base" and path.suffix == ".rlib":
                    assert Path(item["target"]["src_path"]).samefile(Path(manifest).parent / "src/lib.rs")
                    libraries.append(path)
    library, = libraries
    subprocess.run([
        "rustc", "--edition=2024", "-Dwarnings", "-Copt-level=3",
        "-Clto=thin", "-Coverflow-checks=yes", "--extern", f"mpblaze_base={library}",
        *(f"-Ldependency={directory}" for directory in sorted(deps)),
        *(["--cfg", "candidate"] if candidate else []),
        "scripts/compare.rs", "-o", str(executable),
    ], check=True)


def timed(name, run):
    start = perf_counter_ns()
    result = run()
    print(name, perf_counter_ns() - start)
    return result


def sqlite_worker(source, directory, count):
    ticks = list(TICK.iter_unpack(source.read_bytes()))
    ordered = sorted(ticks, key=lambda row: row[2])
    prices = [row[1] for row in ordered]
    expected = (len(ticks), prices[0], max(prices), min(prices), prices[-1],
                sum(row[3] for row in ticks))
    # Accept only a fresh subdirectory, including for direct worker invocations.
    database = directory / "sqlite"
    database.mkdir()
    path = database / "ticks.db"

    def reader():
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        return db

    for _ in range(count):
        with closing(sqlite3.connect(path, isolation_level=None)) as db:
            assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            for pragma, value in (("synchronous", 2), ("fullfsync", 1),
                                  ("checkpoint_fullfsync", 1), ("wal_autocheckpoint", 0)):
                db.execute(f"PRAGMA {pragma}={value}")
                assert db.execute(f"PRAGMA {pragma}").fetchone() == (value,)
            db.execute("CREATE TABLE ticks(id INTEGER,price INTEGER,ts INTEGER,volume INTEGER)")

            def commit():
                db.execute("BEGIN IMMEDIATE")
                db.executemany("INSERT INTO ticks VALUES (?,?,?,?)", ticks)
                db.execute("COMMIT")

            timed("ack", commit)

        with closing(timed("open", reader)) as db:
            def scan():
                return db.execute("SELECT * FROM ticks ORDER BY rowid").fetchall()

            assert timed("first", scan) == ticks
            assert timed("warm", scan) == ticks
            assert timed("sort", lambda: db.execute(
                "SELECT * FROM ticks ORDER BY ts,id").fetchall()) == ordered

        def ohlcv():
            with closing(reader()) as db:
                return db.execute("""
                    SELECT count(*), (SELECT price FROM ticks ORDER BY ts,id LIMIT 1),
                           max(price), min(price),
                           (SELECT price FROM ticks ORDER BY ts DESC,id DESC LIMIT 1),
                           sum(volume) FROM ticks
                """).fetchone()

        assert timed("ohlcv", ohlcv) == expected
        for suffix in ("", "-wal", "-shm"):
            Path(str(path) + suffix).unlink(missing_ok=True)


def run_worker(command, directory):
    # wait4 gives one process's high-water mark, unlike cumulative RUSAGE_CHILDREN.
    output = directory / "times"
    with output.open("wb") as stream:
        args = list(map(str, command))
        pid = os.posix_spawnp(args[0], args, os.environ,
                              file_actions=[(os.POSIX_SPAWN_DUP2, stream.fileno(), 1)])
        _, status, usage = os.wait4(pid, 0)
    if os.waitstatus_to_exitcode(status):
        raise SystemExit(f"Comparison worker failed: {args[0]}")
    rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    print(f"cpu_user_s={usage.ru_utime:.4f} cpu_system_s={usage.ru_stime:.4f} "
          f"peak_rss_bytes={rss} inblock={usage.ru_inblock} oublock={usage.ru_oublock}")
    for line in output.read_text().splitlines():
        name, nanos = line.split()
        yield name, int(nanos)


def compare(work):
    size = int(os.environ.get("ROWS") or 8192)
    count = int(os.environ.get("SAMPLES") or 101)
    if not 2048 <= size <= 250_000 or not 1 <= count <= 10000:
        sys.exit("Expected ROWS in 2048..250000 and SAMPLES in 1..10000")
    source = work / "ticks.bin"
    # Permute timestamps within each four-job range. No page is visited over
    # eight times, so the scattered case exercises workers, not serial fallback.
    random = Random(42)
    with source.open("wb") as stream:
        for i in range(size):
            if i % 4096 == 0:
                times = list(range(i, i + 4096))
                random.shuffle(times)
            ts = times[i % 4096]
            stream.write(TICK.pack(i, 100 + i * 19 % 101, ts, 1 + i % 23))
    old, new = work / "published", work / "candidate"
    build(baseline(), old, False)
    build("Cargo.toml", new, True)
    for creator, writer in ((old, new), (new, old)):
        path = work / f"{creator.name}.mpart"
        for binary, action in ((creator, "create"), (writer, "extend"), (creator, "verify")):
            subprocess.run([binary, source, path, action], check=True)

    print(f"cross_read_append=ok baseline_sha256={DIGEST} rows={size} samples={count} "
          f"input_sha256={sha256(source.read_bytes()).hexdigest()}")
    print(f"platform={platform.system()} {platform.release()} {platform.machine()} "
          f"python={platform.python_version()} sqlite={sqlite3.sqlite_version} "
          f"rust={subprocess.check_output(['rustc', '-V'], text=True).strip()} profile=dist")
    print("MPB=strict raw append-only SQLite=WAL FULL fullfsync=1 wal_autocheckpoint=0 "
          "OS_cache=uncontrolled first=fresh_handle warm=same_snapshot_or_connection")
    print("Resource counters cover entire worker incl. setup, verification and runtime. "
          "Physical device traffic and sync counts unavailable. Zero blocks can mean unavailable.")
    engines = {"1.21.0": [old], "candidate": [new], "SQLite": PYTHON}
    suites = {
        "common": (list(engines), ["ack", "open", "first", "warm", "sort", "ohlcv"]),
        "prefetch": (["1.21.0", "candidate"], ["seq_off", "seq_on", "scatter_off", "scatter_on"]),
        "managed": (["candidate"], ["managed_first", "managed_warm", "bounded_ohlcv", "spill_sort"]),
    }
    results = defaultdict(list)
    for part, runs in enumerate(((count + 1) // 2, count // 2)):
        if not runs:
            continue
        for suite, (participants, operations) in suites.items():
            for engine in participants[::1 if part == 0 else -1]:
                directory = work / f"{engine}-{suite}-{part}"
                directory.mkdir()
                print(f"engine={engine} suite={suite} runs={runs}", flush=True)
                command = [*engines[engine], source, directory, runs]
                if engine != "SQLite":
                    command.append(suite)
                for name, nanos in run_worker(command, directory):
                    assert name in operations
                    results[engine, name].append(nanos)
    print("engine operation n median_us p95_us p99_us")
    for participants, operations in suites.values():
        for engine in participants:
            for operation in operations:
                samples = sorted(results[engine, operation])
                assert len(samples) == count
                tails = [samples[(count * p + 99) // 100 - 1] for p in (95, 99)]
                print(engine, operation, count,
                      *(f"{value / 1000:.2f}" for value in [median(samples), *tails]))


if __name__ == "__main__":
    if not __debug__ or sys.version_info[:3] != (3, 12, 14):
        sys.exit("Use the configured CPython 3.12.14 with assertions enabled")
    if len(sys.argv) == 4:
        sqlite_worker(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]))
    else:
        with tempfile.TemporaryDirectory(dir="target", prefix="comparison-") as workdir:
            compare(Path(workdir).resolve())

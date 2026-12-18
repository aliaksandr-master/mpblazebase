"""Cross-reader checks on actual files, also usable by another adapter's suite."""
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from mpblaze import Client, Error, Token, Trade

ID = 9007199254740993
NS = 1700000000000000001
BINARY = os.environ["MPB_BIN"]
REFERENCE = os.environ["MPB_FIXTURE"]
BASE = Token(4, 1, 0)
NEW = Token(5, 2, 0)


def fixture(mutable, patched):
    price = Decimal("12.3500" if patched else "12.3400")
    revision = 4 if mutable else None
    return [
        Trade(ID, price, NS, 5 if patched else revision),
        Trade(ID + 1, None, -1, revision),
        Trade(ID + (2 if mutable else 1), Decimal("0.0000"), 0, revision),
    ]


def run(action, profile, path):
    assert profile in ("append", "mutable")
    mutable = profile == "mutable"
    patched = action == "patched"
    expected = fixture(mutable, patched)
    with Client(path, binary=BINARY, mutable=mutable, create=action == "create") as db:
        if action == "create":
            assert db.insert(expected) == 1
            assert db.sync() == 1
        assert db.scan() == expected
        assert db.total() == (3, expected[0].price)
        assert db.ids_above(Decimal(0)) == [ID]
        assert db.above(Decimal(0)) == expected[:1]
        point = db.get(ID)
        assert point == (expected[0], (NEW if patched else BASE) if mutable else None)
        assert point[0].price.as_tuple().exponent == -4
        if "multi_get" in db.operations:
            slots = db.multi_get([ID, ID + 3, ID, ID + 1])
            assert slots[:3] == [point, None, point]
            if mutable:
                assert slots[3] == db.get(ID + 1)
            else:
                assert isinstance(slots[3], Error) and slots[3].code == "Conflict"
        else:
            try:
                db.multi_get([ID])
            except Error as exc:
                assert exc.code == "Unsupported"
            else:
                raise AssertionError("Unexpected batch support")
        if action == "patch":
            assert mutable
            assert db.patch(ID, BASE, 5, Decimal("12.3500")) == 2
            assert db.barrier(2) == 2
        if action == "patch" or patched or not mutable:
            try:
                db.patch(ID, BASE, 5, Decimal("12.3500"))
            except Error as exc:
                assert exc.code == ("Conflict" if mutable else "Unsupported")
            else:
                raise AssertionError("Unexpected patch success")
            assert db.scan() == fixture(mutable, mutable)
    print("python", db.core_version, action, profile, flush=True)


def matrix(root):
    for profile in ("append", "mutable"):
        for producer in ("rust", "python"):
            path = root / f"{producer}-{profile}.mpart"

            def rust(action):
                subprocess.run([REFERENCE, action, profile, path], check=True)

            def python(action):
                run(action, profile, path)

            write, read = (rust, python) if producer == "rust" else (python, rust)
            write("create")
            read("verify")
            if profile == "mutable":
                read("patch")
                write("patched")
                read("patched")
            subprocess.run([BINARY, "check", path], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    if len(sys.argv) == 4:
        run(*sys.argv[1:])
    else:
        with TemporaryDirectory() as directory:
            matrix(Path(directory))

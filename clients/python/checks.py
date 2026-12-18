"""Repository-only checks. Run from the root with the approved interpreter."""
import dis
import os
import sys
import threading
import tomllib
import types
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SOURCES = sorted((ROOT / "mpblaze").glob("*.py"))


def executable(code):
    lines = {line for _, line in dis.findlinestarts(code) if line and line > 0}
    for child in code.co_consts:
        if isinstance(child, types.CodeType):
            lines.update(executable(child))
    return lines


def check():
    if sys.version_info[:3] != (3, 12, 14) or Path(sys.prefix) != Path(".venv").resolve():
        raise SystemExit("Expected project CPython 3.12.14")
    if not __debug__:
        raise SystemExit("Assertions are required")
    for path in [*SOURCES, *ROOT.glob("*.py")]:
        compile(path.read_bytes(), str(path), "exec")
    if [p.name for p in SOURCES] != ["__init__.py", "_wire.py"]:
        raise SystemExit("Review package contents and Cargo include list")


def coverage():
    hits = {str(path): set() for path in SOURCES}

    def trace(frame, event, arg):
        seen = hits.get(frame.f_code.co_filename)
        if seen is None:
            return None
        if event == "line":
            seen.add(frame.f_lineno)
        return trace

    threading.settrace(trace)
    sys.settrace(trace)
    try:
        suite = unittest.defaultTestLoader.discover(str(ROOT))
        result = unittest.TextTestRunner().run(suite)
    finally:
        sys.settrace(None)
        threading.settrace(None)
    success = result.wasSuccessful() and result.testsRun > 0 and not result.skipped
    for path in SOURCES:
        lines = executable(compile(path.read_bytes(), str(path), "exec"))
        missed = lines - hits[str(path)]
        rate = 100 * (len(lines) - len(missed)) / len(lines)
        print(f"{path.name} {rate:.2f}% of {len(lines)} lines, missed {sorted(missed)}")
        success &= rate >= 95
    if not success:
        raise SystemExit(1)


def package():
    import mpblaze

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["version"] == mpblaze.__version__
    assert project["license"] == "Apache-2.0"
    archive = Path(os.environ["MPB_PY_ZIP"])
    assert archive.name == f'mpblaze-{project["version"]}.zip'
    archive.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive, "w") as out:
        for path in [*SOURCES, ROOT / "README.md", ROOT / "pyproject.toml"]:
            out.write(path, str(path.relative_to(ROOT)))
        out.write("LICENSE")
        out.write("NOTICE")
    with zipfile.ZipFile(archive) as package_zip:
        for name in ("LICENSE", "NOTICE"):
            assert package_zip.read(name) == Path(name).read_bytes()
    print(archive)


if __name__ == "__main__":
    check()
    {"coverage": coverage, "package": package, "lint": lambda: None}[sys.argv[1]]()

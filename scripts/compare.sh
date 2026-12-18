#!/usr/bin/env bash
# The Python driver only uses the standard library, including SQLite.
set -euo pipefail
export CARGO_NET_OFFLINE=true RUSTUP_AUTO_INSTALL=0 UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never
grep -Eq '^home = .*/uv/python/cpython-3\.12\.14-.*/bin$' .venv/pyvenv.cfg
uv run --no-sync python -B -P -W error scripts/compare.py

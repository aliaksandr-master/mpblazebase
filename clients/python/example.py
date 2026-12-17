"""Create, persist and reopen a trade with exact values."""
import os
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from mpblaze import Client, Trade, __version__

binary = os.environ["MPB_BIN"]
with TemporaryDirectory() as root:
    path = Path(root) / "trades.mpart"
    trade = Trade(9007199254740993, Decimal("12.3400"), 1700000000000000001)
    with Client(path, binary=binary, create=True) as db:
        ticket = db.insert([trade])
        assert db.barrier(ticket) >= ticket
        print(__version__, db.core_version, db.registry_version, sorted(db.operations))
    with Client(path, binary=binary, read_only=True) as db:
        assert db.above(Decimal("12.33")) == [trade]
        assert db.total() == (1, trade.price)
        print(db.scan())

"""Run a trusted earlier Python adapter against a newly built worker."""
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import mpblaze

assert mpblaze.__file__.startswith(os.environ["OLD_PYTHON"] + "/")
assert not hasattr(mpblaze.Client, "multi_get")
with TemporaryDirectory() as root:
    for profile in ("append", "mutable"):
        path = Path(root) / profile
        subprocess.run([os.environ["MPB_FIXTURE"], "create", profile, path], check=True)
        new = mpblaze.Trade(9007199254740999, None, -7, 1 if profile == "mutable" else None)
        for read_only in (False, True):
            with mpblaze.Client(
                path, binary=os.environ["MPB_BIN"], mutable=profile == "mutable", read_only=read_only,
            ) as client:
                assert "multi_get" in client.operations
                assert client.get(9007199254740993)[0] == client.scan()[0]
                if read_only:
                    assert client.get(new.id)[0] == new
                else:
                    ticket = client.insert([new])
                    assert client.barrier(ticket) == ticket
                print("prior Python", mpblaze.__version__, profile, "read_only", read_only)

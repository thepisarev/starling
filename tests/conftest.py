"""No test may discover the host's real starling through PATH."""
import os
import tempfile
from pathlib import Path

import pytest

# The compatibility suite pins the original Russian interface, including
# subprocesses and module-level menu initialization in the standalone build.
os.environ["BOT_LANG"] = "ru"


@pytest.fixture(scope="session", autouse=True)
def empty_starling_on_path():
    previous = os.environ.get("PATH", "")
    with tempfile.TemporaryDirectory(prefix="bridge-test-starling-") as directory:
        executable = Path(directory) / "starling"
        executable.write_text("#!/bin/sh\nprintf '[]\\n'\n", encoding="utf-8")
        executable.chmod(0o700)
        os.environ["PATH"] = directory + os.pathsep + previous
        try:
            yield executable
        finally:
            os.environ["PATH"] = previous

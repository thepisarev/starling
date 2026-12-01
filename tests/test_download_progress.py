import os
import time
from pathlib import Path

from starling.bot import _telegram_download_progress


def test_progress_is_the_growing_temp_file_of_the_local_bot_api(tmp_path: Path) -> None:
    # 30.11: a 940 MiB archive took ~4 min to reach the local Bot API; the
    # owner saw "Telegram не отдал файл" the whole time.
    temp = tmp_path / "123:token" / "temp"
    temp.mkdir(parents=True)
    old = temp / "old.part"
    old.write_bytes(b"x" * 10)
    os.utime(old, (time.time() - 600, time.time() - 600))
    (temp / "live.part").write_bytes(b"x" * (3 * 1048576))
    assert _telegram_download_progress(tmp_path, "123:token") == 3 * 1048576


def test_no_progress_without_a_live_download(tmp_path: Path) -> None:
    assert _telegram_download_progress(tmp_path, "123:token") is None
    temp = tmp_path / "123:token" / "temp"
    temp.mkdir(parents=True)
    stale = temp / "stale.part"
    stale.write_bytes(b"x")
    os.utime(stale, (time.time() - 600, time.time() - 600))
    assert _telegram_download_progress(tmp_path, "123:token") is None

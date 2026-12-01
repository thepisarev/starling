"""Locate scripts in the bridge source tree or the standalone distribution."""
from pathlib import Path


def bridge_script(relative: str) -> Path:
    root = Path(__file__).resolve().parents[1]
    location = Path(relative)
    if (root / location.parent).is_dir():
        return root / location
    if location.name == "starling":
        return root.parents[1] / "shells" / location.name
    if location.name in {"starling-telegram-send", "starling-session-run"}:
        return root.parent / location.name
    return root / location.name

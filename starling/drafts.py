"""Read MessageDisplay frames without consuming the reply-recovery spool."""
from collections import defaultdict
import hashlib

from .display import _display_frames
from .events import redact


def display_activity(directory, session, generation, since, now, clean):
    session_key = hashlib.sha256(session.encode()).hexdigest()[:16]
    paths = sorted(directory.glob(f"*-{session_key}-*.display.json"))[-256:]
    frames = _display_frames(directory, session, generation, "", now, 0, paths=paths)
    blocks = defaultdict(dict)
    rows = []
    # Count fresh frames individually and assemble only the latest preview for each block.
    for stamp, _, frame in sorted(frames, key=lambda entry: (entry[0], entry[1])):
        key = frame["turn_id"], frame["message_id"]
        chunks = blocks[key]
        prior, _ = chunks.get(frame["index"], ({}, None))
        if prior.get("delta") == frame["delta"] and prior.get("final") == frame["final"]:
            continue
        row = {"_created_at": stamp, "turn_id": frame["turn_id"], "hook_event_name": "MessageDisplay"}
        chunks[frame["index"]] = frame, row
        if stamp > since:
            rows.append(row)
    for chunks in blocks.values():
        _, latest = max(chunks.values(), key=lambda entry: entry[1]["_created_at"])
        if latest["_created_at"] <= since or len(chunks) != max(chunks) + 1:
            continue
        last, _ = chunks[max(chunks)]
        latest["body"] = "" if last["final"] else redact(clean("".join(
            chunks[index][0]["delta"] for index in range(len(chunks)))))[-4096:]
        latest["started"] = min(row["_created_at"] for _, row in chunks.values())
    return rows

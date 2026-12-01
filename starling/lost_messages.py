"""Pure message-number gap detection; no database, transport or wall clock."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterable

from .i18n import tr


@dataclass(frozen=True)
class KnownMessage:
    message_id: int
    observed_at: float
    message_time: float
    incoming: bool = True
    time_known: bool = True


@dataclass(frozen=True)
class UncertainSend:
    lower_id: int
    upper_id: int | None
    count: int


@dataclass(frozen=True)
class MessageGap:
    first_id: int
    last_id: int
    message_time: float
    uncertain_count: int = 0
    missing_count: int | None = None


def detect_gaps(
    known: Iterable[KnownMessage], *, floor: int, now: float,
    announced: Iterable[tuple[int, int]] = (), grace: float = 5.0,
    uncertain: Iterable[UncertainSend] = (),
) -> list[MessageGap]:
    """Return adjacent missing ranges above floor, without expanding the IDs.

    A lower late receipt must not restart the grace period. Only a higher
    original incoming message from the owner establishes a missing interval. Telegram's historical message date is only used in
    the notice; elapsed grace is measured from our first observation.
    """
    rows = sorted((row for row in known if row.message_id > floor),
                  key=lambda row: row.message_id)
    earliest = float('inf')
    higher_seen = []
    for row in reversed(rows):
        if row.incoming:
            earliest = min(earliest, row.observed_at)
        higher_seen.append(earliest)
    higher_seen.reverse()
    excluded = sorted(announced)
    result = []
    previous = floor
    for row, seen in zip(rows, higher_seen):
        first, last = previous + 1, row.message_id - 1
        if first <= last and now - seen >= grace:
            for left, right in excluded:
                if right < first:
                    continue
                if left > last:
                    break
                if first < left:
                    result.append(MessageGap(first, left - 1, row.message_time))
                first = max(first, right + 1)
                if first > last:
                    break
            if first <= last:
                result.append(MessageGap(first, last, row.message_time))
        previous = max(previous, row.message_id)
    # Join ranges that share a possible outgoing send. Its capacity is spent
    # once across that component, never once per hole. Keep intervals compact,
    # including a billion-ID gap; no individual missing IDs are materialized.
    windows = tuple(uncertain)
    parents = list(range(len(result)))
    def root(index):
        while parents[index] != index:
            parents[index] = parents[parents[index]]
            index = parents[index]
        return index
    window_gaps = []
    for window in windows:
        matches = []
        for index, gap in enumerate(result):
            overlap = max(0, min(gap.last_id, window.upper_id if window.upper_id is not None else gap.last_id)
                          - max(gap.first_id, window.lower_id + 1) + 1)
            if overlap:
                matches.append((index, overlap))
        if matches:
            for index, _ in matches[1:]:
                parents[root(index)] = root(matches[0][0])
        window_gaps.append(matches)
    groups = {}
    for index, gap in enumerate(result):
        groups.setdefault(root(index), []).append(gap)
    capacities = {}
    for window, matches in zip(windows, window_gaps):
        if matches:
            group = root(matches[0][0])
            capacities[group] = capacities.get(group, 0) + min(window.count, sum(n for _, n in matches))
    certain = []
    for group, gaps in groups.items():
        count = sum(gap.last_id - gap.first_id + 1 for gap in gaps)
        capacity = capacities.get(group, 0)
        if capacity < count:
            certain.append(MessageGap(gaps[0].first_id, gaps[-1].last_id, gaps[0].message_time,
                                      capacity, count))
    return certain


def loss_notice(gap: MessageGap) -> str:
    stamp = datetime.fromtimestamp(gap.message_time, timezone(timedelta(hours=3))).strftime('%H:%M')
    count = (gap.missing_count if gap.missing_count is not None else gap.last_id - gap.first_id + 1) - gap.uncertain_count
    if count == 1:
        key = "lost_at_least_one" if gap.uncertain_count else "lost_one"
        return tr(key, stamp=stamp)
    key = "lost_at_least_many" if gap.uncertain_count else "lost_many"
    return tr(key, count=count, stamp=stamp)

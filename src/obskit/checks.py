from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Result:
    check_id: str
    subject: str
    value: float
    limit: float
    ok: bool


def _within(check_id: str, subject: str, value: float, limit: float) -> Result:
    return Result(check_id, subject, value, limit, value <= limit)


def _pct(part: int, whole: int) -> float:
    return 100.0 * part / whole if whole else 0.0


def freshness(subject: str, newest_ms: int | None, now_ms: int, max_age_s: int) -> Result:
    age_s = float("inf") if newest_ms is None else (now_ms - newest_ms) / 1000
    return _within("freshness", subject, age_s, max_age_s)


def null_rate(subject: str, nulls: int, total: int, max_pct: float) -> Result:
    return _within("null_rate", subject, _pct(nulls, total), max_pct)


def violation_rate(subject: str, n_dlq: int, n_in: int, max_pct: float) -> Result:
    return _within("violation_rate", subject, _pct(n_dlq, n_in), max_pct)


def gaps(ranges: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    holes: list[tuple[int, int]] = []
    covered_to: int | None = None
    for start, end in sorted(ranges):
        if covered_to is not None and start > covered_to:
            holes.append((covered_to, start))
        covered_to = end if covered_to is None else max(covered_to, end)
    return holes


def dlq_age(subject: str, oldest_failed_ms: int | None, now_ms: int, max_age_s: int) -> Result:
    age_s = 0.0 if oldest_failed_ms is None else (now_ms - oldest_failed_ms) / 1000
    return _within("dlq_age", subject, age_s, max_age_s)


def dlq_depth(subject: str, depth: int, max_depth: int) -> Result:
    return _within("dlq_depth", subject, float(depth), max_depth)


def missing_values(subject: str, expected: set[str], seen: set[str]) -> Result:
    return _within("missing_values", subject, float(len(expected - seen)), 0.0)


def gap_count(subject: str, ranges: Sequence[tuple[int, int]]) -> Result:
    missing = sum(end - start for start, end in gaps(ranges))
    return _within("gaps", subject, float(missing), 0.0)

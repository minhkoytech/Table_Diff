"""Compare two tables: checksums first, then only the rows whose checksums disagree."""

import math
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import groupby

from tablediff.sources import Source, SourceError, common_kind

ROWS_PER_BUCKET = 1000
MAX_BUCKETS = 65_536


@dataclass
class Difference:
    change: str  # "only_left", "only_right", "changed" or "duplicate_key"
    key: dict
    columns: dict = field(default_factory=dict)  # {name: (left, right)}, for "changed"


@dataclass
class Report:
    left_rows: int
    right_rows: int
    columns_only_left: list[str]
    columns_only_right: list[str]
    buckets: int
    buckets_read: int = 0
    rows_read: int = 0
    only_left: int = 0
    only_right: int = 0
    changed: int = 0
    duplicate_keys: int = 0
    changed_by_column: dict[str, int] = field(default_factory=dict)
    examples: list[Difference] = field(default_factory=list)

    @property
    def same(self) -> bool:
        return not (
            self.columns_only_left
            or self.columns_only_right
            or self.only_left
            or self.only_right
            or self.changed
            or self.duplicate_keys
        )


def _match_columns(left: Source, right: Source, key, columns, exclude) -> tuple[dict, dict, list, list]:
    exclude = set(exclude or ())
    for name in [*key, *(columns or ())]:
        for side, source in (("left", left), ("right", right)):
            if name not in source.columns:
                raise SourceError(f"no column {name!r} on the {side}")
    if columns:
        wanted = set(columns) - set(key)
        only_left, only_right = [], []
    else:
        wanted = (left.columns.keys() & right.columns.keys()) - set(key) - exclude
        only_left = [n for n in left.columns if n not in right.columns and n not in exclude]
        only_right = [n for n in right.columns if n not in left.columns and n not in exclude]
    kinds = {}
    for name in [*key, *(n for n in left.columns if n in wanted)]:
        kind = common_kind(left.columns[name], right.columns[name])
        if kind is None:
            raise SourceError(
                f"cannot compare column {name!r}: {left.columns[name]} on the left, "
                f"{right.columns[name]} on the right (leave it out with --exclude)"
            )
        kinds[name] = kind
    if any(kinds[name] == "float" for name in key):
        raise SourceError("a float column cannot be a key")
    return {n: kinds[n] for n in key}, {n: k for n, k in kinds.items() if n not in key}, only_left, only_right


def _equal(left, right, kind: str, tolerance: float) -> bool:
    if kind != "float" or left is None or right is None:
        return left == right
    left, right = float(left), float(right)
    return left == right or (math.isnan(left) and math.isnan(right)) or abs(left - right) <= tolerance


def _readable(value, kind: str):
    if value is None or kind not in ("timestamp", "timestamptz") or not value.lstrip("-").isdigit():
        return value
    moment = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=int(value))
    return moment.isoformat() if kind == "timestamptz" else moment.replace(tzinfo=None).isoformat()


def _bucket_pairs(left: Iterator[tuple], right: Iterator[tuple]) -> Iterator[tuple[list, list]]:
    """Walk two streams sorted by bucket together, holding one bucket of each in memory."""
    sides = [groupby(stream, key=lambda row: row[0]) for stream in (left, right)]
    heads = [next(side, None) for side in sides]
    while any(heads):
        bucket = min(head[0] for head in heads if head)
        pair = []
        for i, side in enumerate(sides):
            if heads[i] and heads[i][0] == bucket:
                pair.append([row[1:] for row in heads[i][1]])
                heads[i] = next(side, None)
            else:
                pair.append([])
        yield pair[0], pair[1]


def compare(
    left: Source,
    right: Source,
    key: list[str],
    columns: list[str] | None = None,
    exclude: list[str] | None = None,
    float_digits: int = 6,
    buckets: int | None = None,
    limit: int = 20,
) -> Report:
    key_kinds, value_kinds, only_left, only_right = _match_columns(left, right, key, columns, exclude)
    left_rows, right_rows = left.count(), right.count()
    buckets = buckets or min(max(max(left_rows, right_rows) // ROWS_PER_BUCKET, 1), MAX_BUCKETS)
    report = Report(left_rows, right_rows, only_left, only_right, buckets)

    left_sums = left.checksums(key_kinds, value_kinds, buckets, float_digits)
    right_sums = right.checksums(key_kinds, value_kinds, buckets, float_digits)
    suspects = sorted(
        b for b in left_sums.keys() | right_sums.keys() if left_sums.get(b) != right_sums.get(b)
    )
    report.buckets_read = len(suspects)
    if not suspects:
        return report

    width = len(key)
    tolerance = 10.0**-float_digits
    kinds = key_kinds | value_kinds

    def note(change: str, key_values: tuple, changed: dict | None = None) -> None:
        if len(report.examples) < limit:
            shown = {n: _readable(v, kinds[n]) for n, v in zip(key, key_values, strict=True)}
            report.examples.append(Difference(change, shown, changed or {}))

    def by_key(rows: list[tuple]) -> dict[tuple, list[tuple]]:
        grouped: dict[tuple, list[tuple]] = {}
        for row in rows:
            grouped.setdefault(row[:width], []).append(row[width:])
        return grouped

    arguments = (key_kinds, value_kinds, buckets, suspects, float_digits)
    for left_bucket, right_bucket in _bucket_pairs(left.fetch(*arguments), right.fetch(*arguments)):
        report.rows_read += len(left_bucket) + len(right_bucket)
        lefts, rights = by_key(left_bucket), by_key(right_bucket)
        for key_values in [*lefts, *(k for k in rights if k not in lefts)]:
            ours, theirs = lefts.get(key_values, []), rights.get(key_values, [])
            if len(ours) > 1 or len(theirs) > 1:
                # Which copy belongs to which is unknowable, so say so rather than guess.
                if sorted(map(repr, ours)) != sorted(map(repr, theirs)):
                    report.duplicate_keys += 1
                    note("duplicate_key", key_values)
            elif not theirs:
                report.only_left += 1
                note("only_left", key_values)
            elif not ours:
                report.only_right += 1
                note("only_right", key_values)
            else:
                changed = {
                    name: (_readable(a, kind), _readable(b, kind))
                    for (name, kind), a, b in zip(value_kinds.items(), ours[0], theirs[0], strict=True)
                    if not _equal(a, b, kind, tolerance)
                }
                if changed:
                    report.changed += 1
                    for name in changed:
                        report.changed_by_column[name] = report.changed_by_column.get(name, 0) + 1
                    note("changed", key_values, changed)
    return report

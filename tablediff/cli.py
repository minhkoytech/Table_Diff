import argparse
import json
import sys
from dataclasses import asdict

from tablediff.diff import Report, compare
from tablediff.sources import SourceError, open_source


def render(report: Report) -> str:
    lines = [f"rows: {report.left_rows:,} left, {report.right_rows:,} right"]
    for side, names in (("left", report.columns_only_left), ("right", report.columns_only_right)):
        if names:
            lines.append(f"columns only on the {side}: {', '.join(names)}")
    lines.append(
        f"checked {report.buckets:,} buckets, "
        f"read {report.buckets_read:,} of them ({report.rows_read:,} rows)"
    )
    if report.same:
        return "\n".join([*lines, "SAME"])
    lines.append(
        f"DIFFERENT: {report.only_left:,} only left, {report.only_right:,} only right, "
        f"{report.changed:,} changed, {report.duplicate_keys:,} keys repeated unequally"
    )
    for name, count in sorted(report.changed_by_column.items(), key=lambda item: -item[1]):
        lines.append(f"  {name}: {count:,} changed")
    signs = {"only_left": "-", "only_right": "+", "changed": "~", "duplicate_key": "!"}
    for example in report.examples:
        key = ", ".join(f"{name}={value}" for name, value in example.key.items())
        changes = "; ".join(f"{name}: {a!r} -> {b!r}" for name, (a, b) in example.columns.items())
        lines.append(f"{signs[example.change]} {key}{'  ' + changes if changes else ''}")
    hidden = (
        report.only_left + report.only_right + report.changed + report.duplicate_keys - len(report.examples)
    )
    if hidden > 0:
        lines.append(f"... and {hidden:,} more (raise --limit to see them)")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tablediff",
        description="Find the rows that differ between two tables.",
        epilog="An address is postgresql://user@host/db#schema.table, file.duckdb#table or file.parquet. "
        "Exit status: 0 same, 1 different, 2 could not compare.",
    )
    parser.add_argument("left")
    parser.add_argument("right")
    parser.add_argument("--key", required=True, nargs="+", help="columns that identify a row")
    parser.add_argument("--columns", nargs="+", help="compare only these columns")
    parser.add_argument("--exclude", nargs="+", help="leave these columns out")
    parser.add_argument(
        "--float-digits", type=int, default=6, help="decimals that count in floats (default 6)"
    )
    parser.add_argument("--limit", type=int, default=20, help="differences to print (default 20)")
    parser.add_argument("--json", action="store_true", help="print the report as JSON")
    args = parser.parse_args(argv)

    opened = []
    try:
        for address in (args.left, args.right):
            opened.append(open_source(address))
        report = compare(*opened, args.key, args.columns, args.exclude, args.float_digits, limit=args.limit)
    except SourceError as error:
        print(f"tablediff: {error}", file=sys.stderr)
        return 2
    finally:
        for source in opened:
            source.close()
    print(json.dumps({"same": report.same, **asdict(report)}, default=str) if args.json else render(report))
    return 0 if report.same else 1


if __name__ == "__main__":
    sys.exit(main())

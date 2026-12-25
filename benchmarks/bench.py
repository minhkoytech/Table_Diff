"""Time tablediff on a Postgres table against a Parquet copy with a few rows changed.

    TABLEDIFF_TEST_PG=postgresql://postgres@127.0.0.1:55432/postgres python benchmarks/bench.py 2000000

The baseline reads both tables whole and compares them in Python, which is the simplest thing that works.
"""

import os
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import psycopg

from tablediff import compare, open_source


def main() -> None:
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    address = os.environ["TABLEDIFF_TEST_PG"]
    with tempfile.TemporaryDirectory() as folder:
        make = (
            "select i::bigint as id, 'customer ' || (i % 5000) as name, "
            "((i % 100000) / 100.0)::decimal(12, 2) as amount, "
            "timestamp '2026-01-01' + i * interval '1 second' as created from {series}"
        )
        with psycopg.connect(address) as connection:
            connection.execute("drop table if exists tablediff_bench")
            series = f"generate_series(1, {rows}) as t(i)"
            connection.execute(f"create table tablediff_bench as {make.format(series=series)}")
        original = make.format(series=f"range(1, {rows + 1}) as t(i)")
        for changed in (0, 10, 1000):
            path = Path(folder) / f"{changed}.parquet"
            step = rows // changed if changed else rows + 1
            edited = f"select * replace (if(id % {step} = 0, 'edited', name) as name) from ({original})"
            duckdb.sql(f"copy ({edited}) to '{path}'")
            left, right = open_source(f"{address}#tablediff_bench"), open_source(str(path))
            started = time.perf_counter()
            report = compare(left, right, ["id"])
            seconds = time.perf_counter() - started
            assert report.changed == changed, report
            print(
                f"tablediff, {changed:>5} changed: {seconds:6.1f} s, {report.rows_read:>9,} rows fetched",
                flush=True,
            )
            left.close()
            right.close()

        started = time.perf_counter()
        with psycopg.connect(address) as connection:
            ours = {row[0]: row for row in connection.execute("select * from tablediff_bench")}
        theirs = {row[0]: row for row in duckdb.sql(f"select * from '{path}'").fetchall()}
        found = sum(ours.get(key) != theirs.get(key) for key in ours.keys() | theirs.keys())
        assert found == 1000, found
        print(
            f"baseline,   1000 changed: {time.perf_counter() - started:6.1f} s, {2 * rows:>9,} rows fetched"
        )
        with psycopg.connect(address) as connection:
            connection.execute("drop table tablediff_bench")


if __name__ == "__main__":
    main()

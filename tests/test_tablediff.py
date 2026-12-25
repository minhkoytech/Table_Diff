"""Every case runs on DuckDB, and also on Postgres against DuckDB when TABLEDIFF_TEST_PG holds an address."""

import json
import os
import random

import duckdb
import psycopg
import pytest

from tablediff import SourceError, compare, open_source
from tablediff.cli import main

PG = os.environ.get("TABLEDIFF_TEST_PG")
COLUMNS = """id bigint, name varchar, amount decimal(12, 3), ratio double precision, happened timestamp,
             seen timestamp with time zone, day date, ok boolean, raw {bytes}"""
DUCKDB_COLUMNS = COLUMNS.format(bytes="blob")
POSTGRES_COLUMNS = COLUMNS.format(bytes="bytea")
ROWS = [
    (1, "Hà Nội", "1.500", 0.1, "2026-01-01 00:00:00", "2026-01-01 07:00:00+07", "2026-01-01", True, "00ff"),
    (2, "", "100", 1e20, "1969-12-31 23:59:59.999999", "2026-01-01 00:00:00+00", "0099-01-01", False, ""),
    (3, None, None, None, None, None, None, None, None),
    (4, "n", "-0.010", -2.5, "2026-06-01 12:00:00.5", "2026-06-01 12:00:00.5+00", "2026-06-01", True, "0a"),
    (5, "🙂 'quoted' \"x\"", "0", float("nan"), "2000-02-29 00:00:00", None, None, None, "61"),
    (6, "inf", "999999999.999", float("inf"), None, None, None, None, None),
    (7, "-inf", "0.001", float("-inf"), None, None, None, None, None),
]


def insert(table, rows, mark, from_hex):
    marks = [mark] * len(rows[0])
    if len(marks) == 9:
        marks[8] = from_hex
    return f"insert into {table} values ({', '.join(marks)})"


def make_duckdb(path, rows, columns=DUCKDB_COLUMNS):
    with duckdb.connect(str(path)) as connection:
        connection.execute(f"create table t ({columns})")
        connection.execute("begin")
        if rows:
            connection.executemany(insert("t", rows, "?", "unhex(?)"), rows)
        connection.execute("commit")
    return f"{path}#t"


def make_postgres(rows, columns=POSTGRES_COLUMNS):
    with psycopg.connect(PG) as connection, connection.cursor() as cursor:
        cursor.execute("drop table if exists tablediff_test")
        cursor.execute(f"create table tablediff_test ({columns})")
        if rows:
            cursor.executemany(insert("tablediff_test", rows, "%s", "decode(%s, 'hex')"), rows)
    return f"{PG}#tablediff_test"


@pytest.fixture(params=["duckdb", "postgres"])
def pair(request, tmp_path):
    """A function giving (left, right) sources for two lists of rows. The right one is always DuckDB."""
    if request.param == "postgres" and not PG:
        pytest.skip("TABLEDIFF_TEST_PG is not set")
    opened = []

    def build(left, right, left_columns=None, right_columns=None):
        first = [left_columns] if left_columns else []
        second = [right_columns] if right_columns else []
        if request.param == "postgres":
            addresses = [make_postgres(left, *first)]
        else:
            addresses = [make_duckdb(tmp_path / "left.duckdb", left, *first)]
        addresses.append(make_duckdb(tmp_path / "right.duckdb", right, *second))
        opened.extend(open_source(address) for address in addresses)
        return opened

    yield build
    for source in opened:
        source.close()


def test_same_values_hash_the_same_in_both_databases(pair):
    report = compare(*pair(ROWS, ROWS[::-1]), ["id"])
    assert report.same
    # Not merely judged equal after a closer look: the checksums themselves agree.
    assert report.buckets_read == 0


@pytest.mark.parametrize("column", range(1, 9))
def test_a_change_in_any_column_is_found(pair, column):
    changed = list(ROWS[0])
    changed[column] = [None, "Ha Noi", "1.501", 0.2, "2026-01-01 00:00:00.000001", "2026-01-01 07:00:01+07",
                       "2026-01-02", False, "00fe"][column]  # fmt: skip
    report = compare(*pair(ROWS, [tuple(changed), *ROWS[1:]]), ["id"])
    name = ["id", "name", "amount", "ratio", "happened", "seen", "day", "ok", "raw"][column]
    assert (report.changed, report.changed_by_column) == (1, {name: 1})
    assert report.examples[0].key == {"id": "1"}


@pytest.mark.parametrize("column", range(1, 9))
def test_null_is_not_the_same_as_a_value(pair, column):
    blank = list(ROWS[1])
    blank[column] = None
    assert compare(*pair(ROWS, [ROWS[0], tuple(blank), *ROWS[2:]]), ["id"]).changed == 1


def test_missing_and_extra_rows(pair):
    report = compare(*pair(ROWS[:-1], ROWS[1:]), ["id"])
    assert (report.only_left, report.only_right, report.changed) == (1, 1, 0)


def test_number_types_and_scales_may_differ(pair):
    left, right = "id integer, n numeric(10, 2)", "id decimal(20, 4), n bigint"
    assert compare(*pair([(1, 100), (2, -5), (3, 0)], [(1, 100), (2, -5), (3, 0)], left, right), ["id"]).same


def test_moving_text_between_columns_is_a_change(pair):
    columns = "id integer, a varchar, b varchar"
    assert compare(*pair([(1, "xy", "z")], [(1, "x", "yz")], columns, columns), ["id"]).changed == 1


def test_a_two_column_key(pair):
    columns = "a integer, b varchar, v integer"
    report = compare(
        *pair([(1, "x", 1), (1, "y", 2)], [(1, "x", 1), (1, "y", 3)], columns, columns), ["a", "b"]
    )
    assert report.examples[0].key == {"a": "1", "b": "y"}


def test_repeated_keys(pair):
    columns = "id integer, v integer"
    same = [(1, 10), (1, 11), (2, 5)]
    report = compare(*pair(same, [(1, 10), (2, 5)], columns, columns), ["id"])
    assert (report.duplicate_keys, report.changed, report.only_left) == (1, 0, 0)


def test_empty_tables(pair):
    left, right = pair([], ROWS)
    assert compare(left, right, ["id"]).only_right == len(ROWS)
    assert compare(left, left, ["id"]).same


def test_float_noise_below_the_digits_is_ignored(pair):
    columns = "id integer, v double precision"
    # 0.0000005 sits on a rounding edge: the two sides may hash differently and must still end up equal.
    left, right = [(1, 0.1 + 0.2), (2, 0.0000005)], [(1, 0.3), (2, 0.00000049999)]
    assert compare(*pair(left, right, columns, columns), ["id"]).same


def test_floats_too_big_for_a_decimal(pair):
    columns = "id integer, v double precision"
    left, right = pair([(1, 1e300), (2, 1e300)], [(1, 1e300), (2, 2e300)], columns, columns)
    assert compare(left, right, ["id"]).changed == 1
    assert compare(right, right, ["id"]).same


def test_columns_on_one_side_only(pair):
    left, right = pair([(1, 2)], [(1,)], "id integer, extra integer", "id integer")
    report = compare(left, right, ["id"])
    assert not report.same and report.columns_only_left == ["extra"]
    assert compare(left, right, ["id"], exclude=["extra"]).same


def test_against_a_plain_python_comparison(pair):
    """Random edits, checked against the obvious way of doing it, across many buckets."""
    chance = random.Random(7)
    left = {i: chance.randrange(100) for i in range(3000)}
    right = dict(left)
    for i in chance.sample(range(3000), 40):
        del right[i]
    for i in chance.sample(sorted(right), 60):
        right[i] += 1000
    right |= {i: 0 for i in range(5000, 5030)}
    columns = "id integer, v integer"
    report = compare(*pair(list(left.items()), list(right.items()), columns, columns), ["id"], buckets=500)
    assert (report.only_left, report.only_right, report.changed) == (40, 30, 60)
    assert 0 < report.buckets_read <= 130


def test_unsupported_and_mismatched_types(pair):
    left, right = pair([(1, "a")], [(1, 5)], "id integer, v varchar", "id integer, v integer")
    with pytest.raises(SourceError, match="'v'"):
        compare(left, right, ["id"])


def test_cli_on_parquet(tmp_path, capsys):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    duckdb.sql(f"copy (select range as id, range * 2 as v from range(10)) to '{a}'")
    duckdb.sql(f"copy (select range as id, if(range = 3, 0, range * 2) as v from range(10)) to '{b}'")
    assert main([str(a), str(a), "--key", "id"]) == 0
    assert main([str(a), str(b), "--key", "id"]) == 1
    assert "~ id=3  v: '6' -> '0'" in capsys.readouterr().out
    assert main([str(a), str(b), "--key", "id", "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["changed_by_column"] == {"v": 1}
    assert main([str(a), str(b), "--key", "nope"]) == 2
    assert main([str(tmp_path / "none.duckdb#t"), str(b), "--key", "id"]) == 2


def test_errors_do_not_show_the_password(capsys):
    assert main(["postgresql://u:hunter2@127.0.0.1:1/db#t", "x.parquet", "--key", "id"]) == 2
    assert "hunter2" not in capsys.readouterr().err


def test_choosing_columns(pair):
    columns = "id integer, a integer, b integer"
    left, right = pair([(1, 1, 1)], [(1, 1, 2)], columns, columns)
    assert compare(left, right, ["id"], columns=["a"]).same
    assert compare(left, right, ["id"], exclude=["b"]).same
    assert compare(left, right, ["id"], columns=["b"]).changed_by_column == {"b": 1}

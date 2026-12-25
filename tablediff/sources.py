"""Postgres and DuckDB behind one small interface.

Both databases must turn the same value into the same text, or equal rows would get different hashes.
`text_of` is where each one's own habits are ironed out.
"""

import re
from collections.abc import Iterator
from pathlib import Path

import duckdb
import psycopg
from psycopg import sql


class SourceError(Exception):
    """Something the user can fix: a wrong address, table, column or type."""


KINDS = {
    "int": "smallint integer bigint tinyint hugeint utinyint usmallint uinteger ubigint uhugeint",
    "decimal": "numeric decimal",
    "float": "real float double",
    "text": "text varchar char character bpchar uuid",
    "bool": "boolean",
    "date": "date",
    "timestamp": "timestamp timestamp_s timestamp_ms timestamp_ns",
    "timestamptz": "timestamptz",
    "bytes": "bytea blob",
}
KIND_OF = {name: kind for kind, names in KINDS.items() for name in names.split()}


def kind_of(type_name: str) -> str:
    name = type_name.lower()
    if name.endswith("[]"):
        return "unsupported"
    if name.startswith("timestamp") and name.endswith("with time zone"):
        return "timestamptz"
    return KIND_OF.get(re.split(r"[ (]", name)[0], "unsupported")


def common_kind(left: str, right: str) -> str | None:
    """The kind to compare two columns as, or None if they cannot be compared."""
    if left == right:
        return None if left == "unsupported" else left
    numbers = {"int": 0, "decimal": 1, "float": 2}
    if left in numbers and right in numbers:
        return max(left, right, key=numbers.get)
    return None


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Source:
    """Subclasses set `table` (SQL text for FROM), `columns` ({name: kind}) and the methods below."""

    table: str
    columns: dict[str, str]

    def text_of(self, column: str, kind: str, digits: int) -> str:
        raise NotImplementedError

    def hash_of(self, text: str) -> str:
        """SQL for the first 60 bits of the text's MD5, as a bigint."""
        raise NotImplementedError

    def rows(self, query: str) -> Iterator[tuple]:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def _packed(self, columns: dict[str, str], digits: int) -> str:
        """Join values so that no two different rows read the same: each has its length, NULL has none."""
        parts = []
        for name, kind in columns.items():
            text = self.text_of(quote(name), kind, digits)
            parts.append(f"coalesce('v' || length({text}) || ':' || {text}, 'n')")
        return " || ".join(parts)

    def _bucket(self, key: dict[str, str], buckets: int, digits: int) -> str:
        return f"({self.hash_of(self._packed(key, digits))} % {int(buckets)})"

    def count(self) -> int:
        return next(self.rows(f"select count(*) from {self.table}"))[0]

    def checksums(self, key: dict, values: dict, buckets: int, digits: int) -> dict[int, tuple[int, int]]:
        """{bucket: (rows, sum of row hashes)}. A sum does not depend on the order rows are read in."""
        row = self.hash_of(self._packed(key | values, digits))
        query = (
            f"select {self._bucket(key, buckets, digits)}, count(*), sum({row}) from {self.table} group by 1"
        )
        return {bucket: (count, int(total)) for bucket, count, total in self.rows(query)}

    def fetch(self, key: dict, values: dict, buckets: int, wanted: list[int], digits: int) -> Iterator[tuple]:
        """Rows of the wanted buckets as (bucket, key..., values...), in bucket order."""
        fields = [
            quote(name) if kind == "float" else self.text_of(quote(name), kind, digits)
            for name, kind in (key | values).items()
        ]
        bucket = self._bucket(key, buckets, digits)
        chosen = "" if len(wanted) == buckets else f"where {bucket} in ({', '.join(map(str, wanted))})"
        return self.rows(f"select {bucket}, {', '.join(fields)} from {self.table} {chosen} order by 1")


class DuckDB(Source):
    def __init__(self, path: str, table: str | None):
        if table is None:
            self.connection = duckdb.connect()
            self.table = f"read_parquet('{path.replace(chr(39), chr(39) * 2)}')"
        else:
            if not Path(path).exists():
                raise SourceError(f"no such file: {path}")
            self.connection = duckdb.connect(path, read_only=True)
            self.table = ".".join(quote(part) for part in table.split("."))
        try:
            described = self.connection.execute(f"describe select * from {self.table}").fetchall()
        except duckdb.Error as error:
            self.close()
            raise SourceError(f"cannot read {path}: {str(error).splitlines()[0]}") from error
        self.columns = {row[0]: kind_of(row[1]) for row in described}

    def text_of(self, column, kind, digits):
        if kind == "float":
            # Through text, because a direct cast shows binary noise (1e20 gains 4764.73).
            # Numbers too big for a decimal keep their own text: a failed cast alone would read as NULL.
            number = self._trimmed(f"try_cast({column}::varchar as decimal(38, {digits}))")
            infinity = f"case when {column} > 0 then 'Infinity' else '-Infinity' end"
            return (
                f"case when isnan({column}::double) then 'NaN' when isinf({column}::double) then {infinity} "
                f"else coalesce({number}, {column}::varchar) end"
            )
        if kind == "decimal":
            return self._trimmed(column)
        if kind in ("timestamp", "timestamptz"):
            return f"case when isfinite({column}) then epoch_us({column})::varchar else {column}::varchar end"
        if kind == "bytes":
            return f"lower(hex({column}))"
        return f"{column}::varchar"

    @staticmethod
    def _trimmed(number: str) -> str:
        """1.500 -> 1.5 and 2.00 -> 2, but 100 stays 100."""
        return (
            f"case when contains({number}::varchar, '.') "
            f"then rtrim(rtrim({number}::varchar, '0'), '.') else {number}::varchar end"
        )

    def hash_of(self, text):
        return f"('0x' || substr(md5({text}), 1, 15))::bigint"

    def rows(self, query):
        cursor = self.connection.cursor().execute(query)
        while batch := cursor.fetchmany(10_000):
            yield from batch

    def close(self):
        self.connection.close()


class Postgres(Source):
    def __init__(self, address: str, table: str):
        try:
            self.connection = psycopg.connect(address, connect_timeout=10)
        except psycopg.Error as error:
            raise SourceError(f"cannot connect to Postgres: {str(error).splitlines()[0]}") from error
        # One snapshot for every query, so rows written meanwhile cannot look like differences.
        self.connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        self.connection.read_only = True
        self.connection.execute("set local datestyle to 'ISO, YMD'")
        self.table = ".".join(quote(part) for part in table.split("."))
        try:
            found = self.connection.execute(
                "select attname, format_type(atttypid, atttypmod) from pg_attribute "
                "where attrelid = %s::regclass and attnum > 0 and not attisdropped order by attnum",
                [self.table],
            ).fetchall()
        except psycopg.Error as error:
            self.close()
            raise SourceError(f"cannot read table {table}: {str(error).splitlines()[0]}") from error
        self.columns = {name: kind_of(type_name) for name, type_name in found}

    def text_of(self, column, kind, digits):
        if kind == "float":
            # Through text, because a direct cast from float to numeric keeps only 15 digits.
            return f"trim_scale(round({column}::text::numeric, {digits}))::text"
        if kind == "decimal":
            return f"trim_scale({column}::numeric)::text"
        if kind in ("timestamp", "timestamptz"):
            micros = f"(extract(epoch from {column}) * 1000000)::bigint::text"
            return f"case when isfinite({column}) then {micros} else {column}::text end"
        if kind == "bytes":
            return f"encode({column}, 'hex')"
        return f"{column}::text"

    def hash_of(self, text):
        return f"('x' || substr(md5({text}), 1, 15))::bit(60)::bigint"

    def rows(self, query):
        # A named cursor keeps the result on the server and sends it in pieces.
        with self.connection.cursor(name="tablediff") as cursor:
            cursor.itersize = 10_000
            cursor.execute(sql.SQL(query))
            yield from cursor

    def close(self):
        self.connection.close()


def open_source(address: str) -> Source:
    """`postgresql://user@host/db#schema.table`, `file.duckdb#table` or `file.parquet` (`*` allowed)."""
    place, _, table = address.partition("#")
    if place.startswith(("postgresql://", "postgres://")):
        if not table:
            raise SourceError("a Postgres address needs a table: postgresql://user@host/db#schema.table")
        return Postgres(place, table)
    if place.endswith(".parquet"):
        return DuckDB(place, None)
    if table:
        return DuckDB(place, table)
    raise SourceError(
        f"cannot tell what {place!r} is: expected postgresql://...#table, file.duckdb#table or .parquet"
    )

# tablediff

Finds the rows that differ between two tables, when the two may live in different databases: Postgres, DuckDB or
Parquet files. It answers the question that follows every copy, migration or CDC pipeline: is the copy right, and if
not, which rows are wrong?

```
$ tablediff postgresql://me@localhost/shop#public.orders orders.parquet --key id
rows: 200,000 left, 200,000 right
checked 2,000 buckets, read 3 of them (610 rows)
DIFFERENT: 1 only left, 1 only right, 1 changed, 0 keys repeated unequally
  status: 1 changed
+ id=200001
- id=777
~ id=120345  status: 'paid' -> 'sent'
```

The exit status is 0 for the same, 1 for different and 2 when the tables could not be compared, so it can guard a CI
job. `--json` prints the report for other programs.

## How it works

1. Each database puts its rows into buckets by a hash of the key, and returns a row count and a sum of row hashes per
   bucket. Only these numbers travel.
2. Rows are fetched only from buckets whose numbers disagree. Both sides send them sorted by bucket, so one bucket at a
   time is in memory.
3. Python compares the fetched rows. The hashes only pick candidates; they never decide that a row changed.

The hard part is that equal values must give equal text in both databases before hashing. `1.500` and `1.5`,
`1e20`, NaN, time zones and binary data are all written differently by Postgres and DuckDB. The rules are in
`text_of` in [sources.py](tablediff/sources.py), and a test checks that the checksums agree for every type.

## Speed

Postgres 16 in Docker against a Parquet file on the same laptop, 2 million rows of 4 columns, one run each
(`benchmarks/bench.py`):

| Rows changed | Time | Rows fetched |
|---:|---:|---:|
| 0 | 6.9 s | 0 |
| 10 | 9.5 s | 1,972 |
| 1,000, spread evenly | 10.3 s | 194,148 |
| 1,000, reading both tables whole | 7.9 s | 4,000,000 |

On one machine, reading everything is about as fast. What this saves is rows sent and memory used, which matters
when the databases are far away or the table does not fit in memory. I have not measured it over a real network.

Buckets first held about 1,000 rows. With 1,000 scattered changes that meant fetching 1,566,544 rows in 15.7 s, so they
now hold about 100.

## Limits

- Floats are compared to 6 decimals; set `--float-digits` to change that.
- JSON, arrays and other nested types are refused, not guessed at. Leave them out with `--exclude`.
- If a key repeats and its rows differ between the sides, the key is reported, but not which copy changed.
- The checksum step reads both tables in full. It uses no index.
- At most 65,536 buckets, so above about 6.5 million rows each bucket holds more than 100 rows.

## Development

```
python -m pip install --editable . --group dev
pytest
```

Tests against Postgres run when `TABLEDIFF_TEST_PG` holds the address of a throwaway database. They create and drop
the table `tablediff_test` there.

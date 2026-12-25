"""Column types, sorted into the few kinds that matter for comparing."""

import re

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

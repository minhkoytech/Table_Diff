import pytest

from tablediff.sources import common_kind, kind_of


@pytest.mark.parametrize(
    "name, kind",
    [
        ("BIGINT", "int"),
        ("DECIMAL(12,3)", "decimal"),
        ("numeric(10,2)", "decimal"),
        ("double precision", "float"),
        ("character varying(20)", "text"),
        ("timestamp without time zone", "timestamp"),
        ("timestamp(3) without time zone", "timestamp"),
        ("TIMESTAMP WITH TIME ZONE", "timestamptz"),
        ("timestamp(3) with time zone", "timestamptz"),
        ("INTEGER[]", "unsupported"),
        ("jsonb", "unsupported"),
    ],
)
def test_type_names_of_both_databases(name, kind):
    assert kind_of(name) == kind


def test_numbers_meet_at_the_wider_kind():
    assert common_kind("int", "decimal") == "decimal"
    assert common_kind("float", "int") == "float"
    assert common_kind("int", "text") is None
    assert common_kind("timestamp", "timestamptz") is None
    assert common_kind("unsupported", "unsupported") is None

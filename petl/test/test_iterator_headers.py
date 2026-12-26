import pytest

import petl as etl


@pytest.fixture(
    params=["fromcolumns", "rowmap", "rowmapmany", "rowgroupmap", "rowreduce"]
)
def make_table(request):
    source = etl.wrap([("key", "value"), ("a", 3)])

    def build(header):
        if request.param == "fromcolumns":
            return etl.fromcolumns([["a"], [3]], header=header)
        if request.param == "rowmap":
            return source.rowmap(tuple, header=header)
        if request.param == "rowmapmany":
            return source.rowmapmany(lambda row: [row], header=header)
        if request.param == "rowgroupmap":
            return source.rowgroupmap("key", lambda key, rows: rows, header=header)
        return source.rowreduce(
            "key", lambda key, rows: next(iter(rows)), header=header
        )

    return build


def test_iterator_header_survives_inspection(make_table):
    fields = ["old", "amount"]
    table = make_table(iter(fields))
    fields[0] = "id"  # No reads before the header is needed.
    assert table.header() == ("id", "amount")
    assert list(table.dicts()) == [{"id": "a", "amount": 3}]
    assert table.header() == ("id", "amount")


def test_repeatable_header_stays_live(make_table):
    fields = ["id", "amount"]
    table = make_table(fields)
    assert table.header() == ("id", "amount")
    fields[1] = "total"
    assert table.header() == ("id", "total")

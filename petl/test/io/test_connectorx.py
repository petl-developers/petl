import sqlite3
import sys
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import petl as etl


@pytest.fixture
def cx(monkeypatch):
    cx = MagicMock()
    monkeypatch.setitem(sys.modules, "connectorx", cx)
    monkeypatch.setitem(sys.modules, "pyarrow", MagicMock())
    reader = cx.read_sql.return_value
    reader.__enter__.return_value = reader
    return cx


def test_fromconnectorx_stream(cx):
    def batches():
        yield SimpleNamespace(columns=[SimpleNamespace(to_pylist=lambda: [7])])
        raise RuntimeError("read failed")

    reader = cx.read_sql.return_value
    reader.schema.names = ["id"]
    reader.__iter__.side_effect = batches

    table = etl.fromconnectorx(
        "sqlite://cities.db",
        "SELECT id FROM cities",
        partition_on="id",
        partition_num=2,
        batch_size=1,
    )
    first = iter(table)
    cx.read_sql.assert_not_called()
    assert next(first) == ("id",)
    cx.read_sql.assert_called_once_with(
        "sqlite://cities.db",
        "SELECT id FROM cities",
        return_type="arrow_stream",
        partition_on="id",
        partition_num=2,
        batch_size=1,
    )
    reader.__iter__.assert_not_called()
    assert next(first) == (7,)
    first.close()
    reader.__exit__.assert_called_once()
    assert reader.__exit__.call_args[0][0] is GeneratorExit

    with pytest.raises(RuntimeError, match="read failed"):
        table.list()
    assert cx.read_sql.call_count == 2
    assert reader.__exit__.call_count == 2


def test_fromconnectorx_no_columns(cx):
    reader = cx.read_sql.return_value
    reader.schema.names = []
    reader.__iter__.return_value = [SimpleNamespace(columns=[], num_rows=2)]
    table = etl.fromconnectorx("sqlite://cities.db", "SELECT * FROM cities")
    assert table.list() == [(), (), ()]
    reader.__exit__.assert_called_once_with(None, None, None)


def test_fromconnectorx_missing_pyarrow(cx, monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    table = etl.fromconnectorx("sqlite://cities.db", "SELECT 1")
    with pytest.raises(ImportError):
        table.header()
    cx.read_sql.assert_not_called()


def test_fromconnectorx_requires_connection_url():
    with pytest.raises(TypeError, match="connection URL"):
        etl.fromconnectorx({}, "SELECT 1").header()


@pytest.mark.parametrize(
    "url, query",
    [("", "SELECT 1"), ("sqlite://cities.db", " \t"), ("sqlite://cities.db", " ; ")],
)
def test_fromconnectorx_blank_input(cx, url, query):
    with pytest.raises(ValueError):
        etl.fromconnectorx(url, query).header()
    cx.read_sql.assert_not_called()


@pytest.mark.parametrize(
    "options",
    [
        {"partition_on": "id"},
        {"partition_num": 2},
        {"partition_on": "id", "partition_num": 0},
        {"partition_on": "id", "partition_num": True},
        {"partition_on": "   ", "partition_num": 2},
        {"batch_size": 0},
        {"batch_size": True},
    ],
)
def test_fromconnectorx_invalid_options(cx, options):
    with pytest.raises(ValueError):
        etl.fromconnectorx("sqlite://cities.db", "SELECT 1", **options).header()
    cx.read_sql.assert_not_called()


def test_fromconnectorx_sqlite(tmp_path, monkeypatch):
    pytest.importorskip("connectorx", minversion="0.4.6")
    pytest.importorskip("pyarrow")
    monkeypatch.chdir(tmp_path)
    url = "sqlite://cities.db"
    with closing(sqlite3.connect("cities.db")) as db:
        with db:
            db.execute("CREATE TABLE cities (id INTEGER PRIMARY KEY, city TEXT)")
        parallel = etl.fromconnectorx(
            url, "SELECT id, city FROM cities", partition_on="id", partition_num=2
        )
        assert parallel.list() == [("id", "city")]
        with db:
            db.executemany("INSERT INTO cities VALUES (?, ?)", [(1, "Lima"), (2, None)])

        query = 'SELECT id AS x, city AS x, id AS "" FROM cities ORDER BY id'
        table = etl.fromconnectorx(url, query, batch_size=1)
        expected = [("x", "x", ""), (1, "Lima", 1), (2, None, 2)]
        assert table.list() == expected
        with db:
            db.execute("INSERT INTO cities VALUES (3, 'Montréal')")
        assert table.list() == expected + [(3, "Montréal", 3)]

        empty = etl.fromconnectorx(url, "SELECT id, city FROM cities WHERE 0")
        assert empty.list() == [("id", "city")]
        assert sorted(parallel.data()) == [(1, "Lima"), (2, None), (3, "Montréal")]

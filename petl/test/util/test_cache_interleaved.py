import pytest

import petl as etl
from petl.util.materialise import cache


def test_cache_one_shot_after_header():
    table = [('id',), (1,), (2,), (3,)]
    consumed = []

    def rows():
        for row in table:
            consumed.append(row)
            yield row

    view = etl.wrap(rows()).cache()

    assert view.header() == table[0]
    assert consumed == table[:1]
    assert view.list() == table
    assert view.list() == table
    assert consumed == table


def test_clearcache_during_one_shot_read():
    table = [('id',), (1,), (2,)]
    view = cache(iter(table))
    reader = iter(view)
    assert next(reader) == table[0]
    view.clearcache()
    assert list(reader) == []
    assert view.list() == table[1:]


def test_cache_one_shot_interleaved():
    table = [('id',), (1,), (2,), (3,)]
    view = cache(iter(table))
    first = iter(view)
    second = iter(view)

    assert next(first) == table[0]
    assert next(second) == table[0]
    assert next(second) == table[1]
    assert next(first) == table[1]
    assert list(first) == table[2:]
    assert list(second) == table[2:]
    assert list(view) == table


@pytest.mark.parametrize('limit', [None, 2, 3, 10])
def test_interleaved_reads_do_not_duplicate_cached_rows(limit):
    table = [('id',), (1,), (2,), (3,)]
    view = etl.wrap(table).cache(n=limit)
    first = iter(view)
    second = iter(view)

    assert next(first) == table[0]
    assert next(second) == table[0]
    assert next(second) == table[1]
    assert list(first) == table[1:]
    assert list(second) == table[2:]
    assert list(view) == table
    assert list(view) == table


def test_completed_second_reader_keeps_suspended_reader_independent():
    table = [('id',), (1,), (2,)]
    view = etl.wrap(table).cache()
    first = iter(view)
    assert next(first) == table[0]

    assert list(view) == table
    assert list(first) == table[1:]
    assert list(view) == table
    view.clearcache()
    assert list(view) == table

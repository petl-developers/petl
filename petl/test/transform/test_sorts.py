import gc
import logging
import os
import platform
from datetime import datetime

import pytest

from petl import config
from petl.errors import FieldSelectionError
from petl.test.helpers import eq_, ieq
from petl.transform.basics import cat, cutout
from petl.transform.sorts import issorted, mergesort, sort
from petl.util import nrows

logger = logging.getLogger(__name__)
debug = logger.debug


def test_sort_1():

    table = (('foo', 'bar'),
             ('C', '2'),
             ('A', '9'),
             ('A', '6'),
             ('F', '1'),
             ('D', '10'))

    result = sort(table, 'foo')
    expectation = (('foo', 'bar'),
                   ('A', '9'),
                   ('A', '6'),
                   ('C', '2'),
                   ('D', '10'),
                   ('F', '1'))
    ieq(expectation, result)


def test_sort_2():

    table = (('foo', 'bar'),
             ('C', '2'),
             ('A', '9'),
             ('A', '6'),
             ('F', '1'),
             ('D', '10'))

    result = sort(table, key=('foo', 'bar'))
    expectation = (('foo', 'bar'),
                   ('A', '6'),
                   ('A', '9'),
                   ('C', '2'),
                   ('D', '10'),
                   ('F', '1'))
    ieq(expectation, result)

    result = sort(table)  # default is lexical sort
    expectation = (('foo', 'bar'),
                   ('A', '6'),
                   ('A', '9'),
                   ('C', '2'),
                   ('D', '10'),
                   ('F', '1'))
    ieq(expectation, result)


def test_sort_3():

    table = (('foo', 'bar'),
             ('C', '2'),
             ('A', '9'),
             ('A', '6'),
             ('F', '1'),
             ('D', '10'))

    result = sort(table, 'bar')
    expectation = (('foo', 'bar'),
                   ('F', '1'),
                   ('D', '10'),
                   ('C', '2'),
                   ('A', '6'),
                   ('A', '9'))
    ieq(expectation, result)


def test_sort_4():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))

    result = sort(table, 'bar')
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('C', 2),
                   ('A', 6),
                   ('A', 9),
                   ('D', 10))
    ieq(expectation, result)


def test_sort_5():

    table = (('foo', 'bar'),
             (2.3, 2),
             (1.2, 9),
             (2.3, 6),
             (3.2, 1),
             (1.2, 10))

    expectation = (('foo', 'bar'),
                   (1.2, 9),
                   (1.2, 10),
                   (2.3, 2),
                   (2.3, 6),
                   (3.2, 1))

    # can use either field names or indices (from 1) to specify sort key
    result = sort(table, key=('foo', 'bar'))
    ieq(expectation, result)
    result = sort(table, key=(0, 1))
    ieq(expectation, result)
    result = sort(table, key=('foo', 1))
    ieq(expectation, result)
    result = sort(table, key=(0, 'bar'))
    ieq(expectation, result)


def test_sort_6():

    table = (('foo', 'bar'),
             (2.3, 2),
             (1.2, 9),
             (2.3, 6),
             (3.2, 1),
             (1.2, 10))

    expectation = (('foo', 'bar'),
                   (3.2, 1),
                   (2.3, 6),
                   (2.3, 2),
                   (1.2, 10),
                   (1.2, 9))

    result = sort(table, key=('foo', 'bar'), reverse=True)
    ieq(expectation, result)


def test_sort_chained_mixed_directions():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10),
             ('A', 2))

    # foo descending, then bar ascending
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('D', 10),
                   ('C', 2),
                   ('A', 2),
                   ('A', 6),
                   ('A', 9))

    result = sort(sort(table, 'bar'), 'foo', reverse=True)
    ieq(expectation, result)
    result = sort(sort(table, 'bar', buffersize=2), 'foo', reverse=True,
                  buffersize=2)
    ieq(expectation, result)

    # foo ascending, then bar descending
    expectation = (('foo', 'bar'),
                   ('A', 9),
                   ('A', 6),
                   ('A', 2),
                   ('C', 2),
                   ('D', 10),
                   ('F', 1))

    result = sort(sort(table, 'bar', reverse=True), 'foo')
    ieq(expectation, result)
    result = sort(sort(table, 'bar', reverse=True, buffersize=2), 'foo',
                  buffersize=2)
    ieq(expectation, result)


@pytest.mark.parametrize("buffersize", [2, 10])
@pytest.mark.parametrize("reverse", [False, True])
def test_sort_callable_key(buffersize, reverse):
    table = [["name", "value"], ["B", 2], ["a", 1], ["b", 1], ["A", 2]]

    def key(row):
        return row["name"].lower()

    # Equal keys span chunks and must keep their input order in either direction.
    a = [("a", 1), ("A", 2)]
    b = [("B", 2), ("b", 1)]
    expected = [("name", "value")] + (b + a if reverse else a + b)
    result = sort(table, key=key, buffersize=buffersize, reverse=reverse)
    assert list(result) == expected
    assert list(result) == expected
    assert result.issorted(key=key, reverse=reverse)
    assert not result.issorted(key=key, reverse=reverse, strict=True)
    assert not issorted(table, key=key, reverse=reverse)


@pytest.mark.parametrize("reverse", [False, True])
def test_sort_callable_key_early_exit(tmp_path, reverse):
    data = [("name",), ("a",), ("B",), ("A",), ("b",)]

    def key(row):
        return row.name.lower()

    result = sort(
        data, key=key, reverse=reverse, buffersize=2, cache=False, tempdir=str(tmp_path)
    )
    # A strict check stops at the first tie while both chunks are open.
    assert not result.issorted(key=key, reverse=reverse, strict=True)
    gc.collect()
    assert not list(tmp_path.iterdir())


def test_reverse_sort_callable_key_equal_rows():
    table = [("value",), (1,), (True,)]
    result = sort(
        table, key=lambda row: isinstance(row.value, bool), reverse=True, buffersize=1
    )
    # Tuple equality cannot tell the two rows apart.
    for _ in range(2):
        assert [type(row[0]) for row in result.data()] == [bool, int]


@pytest.mark.parametrize("reverse", [False, True])
def test_sort_callable_key_ordering_ties(reverse):
    table = [("value",), ("a",), ("b",), ("c",)]

    def key(row):
        # Distinct dictionaries tie under petl's fallback ordering.
        return {"name": row.value}

    result = sort(table, key=key, buffersize=1, reverse=reverse)
    assert list(result) == table
    assert issorted(table, key=key, reverse=reverse)
    assert not issorted(table, key=key, reverse=reverse, strict=True)


def test_sort_callable_key_mixed_types():
    table = [("label", "n"), ("text", "2"), ("short",), ("number", 2)]

    def key(row):
        return row[1], row[0]

    result = sort(table, key=key, cache=False, buffersize=1)
    assert list(result) == [table[0], table[2], table[3], table[1]]
    assert issorted(result, key=key, strict=True)


@pytest.mark.parametrize("table", [[], [("name",)]])
def test_sort_callable_key_without_data(table):
    def key(row):
        pytest.fail("the key should only be called for data rows")

    assert list(sort(table, key=key)) == table
    assert issorted(table, key=key)


def test_sort_buffered():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))

    # test sort forwards
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('C', 2),
                   ('A', 6),
                   ('A', 9),
                   ('D', 10))
    result = sort(table, 'bar')
    ieq(expectation, result)
    result = sort(table, 'bar', buffersize=2)
    ieq(expectation, result)

    # sort in reverse
    expectation = (('foo', 'bar'),
                   ('D', 10),
                   ('A', 9),
                   ('A', 6),
                   ('C', 2),
                   ('F', 1))

    result = sort(table, 'bar', reverse=True)
    ieq(expectation, result)
    result = sort(table, 'bar', reverse=True, buffersize=2)
    ieq(expectation, result)

    # no key
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('D', 10),
                   ('C', 2),
                   ('A', 9),
                   ('A', 6))
    result = sort(table, reverse=True)
    ieq(expectation, result)
    result = sort(table, reverse=True, buffersize=2)
    ieq(expectation, result)


def test_sort_buffered_tempdir():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))

    # test sort forwards
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('C', 2),
                   ('A', 6),
                   ('A', 9),
                   ('D', 10))
    result = sort(table, 'bar')
    ieq(expectation, result)
    tempdir = 'tmp'
    if not os.path.exists(tempdir):
        os.mkdir(tempdir)
    result = sort(table, 'bar', buffersize=2, tempdir=tempdir)
    ieq(expectation, result)


@pytest.mark.parametrize('override', [False, True])
def test_sort_configured_temp_dir(tmp_path, monkeypatch, override):
    default = tmp_path / 'default'
    explicit = tmp_path / 'explicit'
    default.mkdir()
    explicit.mkdir()
    monkeypatch.setattr(config, 'temp_dir', default)
    table = sort([('value',), (2,), (1,)], buffersize=1,
                 tempdir=explicit if override else None)
    monkeypatch.setattr(config, 'temp_dir', None)

    assert list(table) == [('value',), (1,), (2,)]
    assert any(default.iterdir()) == (not override)
    assert any(explicit.iterdir()) == override


def test_sort_buffered_independent():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))
    expectation = (('foo', 'bar'),
                   ('F', 1),
                   ('C', 2),
                   ('A', 6),
                   ('A', 9),
                   ('D', 10))

    result = sort(table, 'bar', buffersize=4)
    nrows(result)  # cause data to be cached
    # check that two row iterators are independent, i.e., consuming rows
    # from one does not affect the other
    it1 = iter(result)
    it2 = iter(result)
    eq_(expectation[0], next(it1))
    eq_(expectation[1], next(it1))
    eq_(expectation[0], next(it2))
    eq_(expectation[1], next(it2))
    eq_(expectation[2], next(it2))
    eq_(expectation[2], next(it1))


def _get_names(l):
    return [x.name for x in l]


def test_sort_buffered_cleanup():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))
    result = sort(table, 'bar', buffersize=2)
    debug('initially filecache should be empty')
    eq_(None, result._filecache)
    debug('pull rows through, should populate file cache')
    eq_(5, nrows(result))
    eq_(3, len(result._filecache))
    debug('check all files exist')
    filenames = _get_names(result._filecache)
    for fn in filenames:
        assert os.path.exists(fn), fn
    debug('delete object and garbage collect')
    del result
    gc.collect()
    debug('check all files have been deleted')
    for fn in filenames:
        assert not os.path.exists(fn), fn


@pytest.mark.skipif(platform.python_implementation() == 'PyPy', reason='SKIP sort cleanup test (PyPy)')
def test_sort_buffered_cleanup_open_iterator():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', 6),
             ('F', 1),
             ('D', 10))
    # check if cleanup is robust against open iterators
    result = sort(table, 'bar', buffersize=2)
    debug('pull rows through, should populate file cache')
    eq_(5, nrows(result))
    eq_(3, len(result._filecache))
    debug('check all files exist')
    filenames = _get_names(result._filecache)
    for fn in filenames:
        assert os.path.exists(fn), fn
    debug(filenames)
    debug('open an iterator')
    it = iter(result)
    next(it)
    next(it)
    debug('delete objects and garbage collect')
    del result
    del it
    gc.collect()
    for fn in filenames:
        assert not os.path.exists(fn), fn


def test_sort_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = sort(table)
    ieq(expect, actual)


def test_sort_none():

    table = (('foo', 'bar'),
             ('C', 2),
             ('A', 9),
             ('A', None),
             ('F', 1),
             ('D', 10))

    result = sort(table, 'bar')
    print(list(result))
    expectation = (('foo', 'bar'),
                   ('A', None),
                   ('F', 1),
                   ('C', 2),
                   ('A', 9),
                   ('D', 10))
    ieq(expectation, result)

    dt = datetime.now().replace

    table = (('foo', 'bar'),
             ('C', dt(hour=5)),
             ('A', dt(hour=1)),
             ('A', None),
             ('F', dt(hour=9)),
             ('D', dt(hour=17)))

    result = sort(table, 'bar')
    expectation = (('foo', 'bar'),
                   ('A', None),
                   ('A', dt(hour=1)),
                   ('C', dt(hour=5)),
                   ('F', dt(hour=9)),
                   ('D', dt(hour=17)))
    ieq(expectation, result)


def test_sort_headerless_no_keys():
    """
    Sorting a headerless table without specifying cols should be a no-op.
    """
    table = []
    result = sort(table)
    expectation = []
    ieq(expectation, result)


def test_sort_headerless_explicit():
    """
    But if you specify keys, they must exist.
    """
    table = []
    with pytest.raises(FieldSelectionError):
        for i in sort(table, 'foo'):
            pass

# TODO test sort with native comparison


def test_mergesort_1():

    table1 = (('foo', 'bar'),
              ('A', 6),
              ('C', 2),
              ('D', 10),
              ('A', 9),
              ('F', 1))

    table2 = (('foo', 'bar'),
              ('B', 3),
              ('D', 10),
              ('A', 10),
              ('F', 4))

    # should be same as concatenate then sort (but more efficient, esp. when
    # presorted)
    expect = sort(cat(table1, table2))

    actual = mergesort(table1, table2)
    ieq(expect, actual)
    ieq(expect, actual)

    actual = mergesort(sort(table1), sort(table2), presorted=True)
    ieq(expect, actual)
    ieq(expect, actual)


def test_mergesort_2():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2),
              ('D', 10),
              ('A', 6),
              ('F', 1))

    table2 = (('foo', 'baz'),
              ('B', 3),
              ('D', 10),
              ('A', 10),
              ('F', 4))

    # should be same as concatenate then sort (but more efficient, esp. when
    # presorted)
    expect = sort(cat(table1, table2), key='foo')

    actual = mergesort(table1, table2, key='foo')
    ieq(expect, actual)
    ieq(expect, actual)

    actual = mergesort(sort(table1, key='foo'), sort(table2, key='foo'),
                       key='foo', presorted=True)
    ieq(expect, actual)
    ieq(expect, actual)


def test_mergesort_3():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2),
              ('D', 10),
              ('A', 6),
              ('F', 1))

    table2 = (('foo', 'baz'),
              ('B', 3),
              ('D', 10),
              ('A', 10),
              ('F', 4))

    # should be same as concatenate then sort (but more efficient, esp. when
    # presorted)
    expect = sort(cat(table1, table2), key='foo', reverse=True)

    actual = mergesort(table1, table2, key='foo', reverse=True)
    ieq(expect, actual)
    ieq(expect, actual)

    actual = mergesort(sort(table1, key='foo', reverse=True),
                       sort(table2, key='foo', reverse=True),
                       key='foo', reverse=True, presorted=True)
    ieq(expect, actual)
    ieq(expect, actual)


def test_mergesort_4():

    table1 = (('foo', 'bar', 'baz'),
              (1, 'A', True),
              (2, 'B', None),
              (4, 'C', True))
    table2 = (('bar', 'baz', 'quux'),
              ('A', True, 42.0),
              ('B', False, 79.3),
              ('C', False, 12.4))

    expect = sort(cat(table1, table2), key='bar')

    actual = mergesort(table1, table2, key='bar')
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('presorted', [True, False])
def test_mergesort_repeated_fields(presorted):

    left = (('id', 'value', 'value'),
            (1, 'a', 'b'),
            (3, 'd'))
    right = (('value', 'id'),
             ('c', 2))
    actual = mergesort(left, right, key='id', presorted=presorted, missing='-')
    expect = (('id', 'value', 'value'),
              (1, 'a', 'b'),
              (2, 'c', '-'),
              (3, 'd', '-'))
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, mergesort(right, left, key='id', presorted=presorted,
                          missing='-', header=expect[0]))


def test_mergesort_repeated_fields_explicit_header():

    left = (('x', 'x', 'id'), (1, 2, 0))
    right = (('id', 'x', 'x'), (1, 3, 4))
    actual = mergesort(left, right, key='id', header=('x', 'id', 'x', 'x'))
    ieq((('x', 'id', 'x', 'x'), (1, 0, 2, None), (3, 1, 4, None)), actual)


def test_mergesort_repeated_fields_positional_key():

    left = (('x', 'x', 'y'), (0, 2, 'a'))
    right = (('y', 'x', 'x'), ('b', 1, 3), ('c', 2, 1))
    actual = mergesort(left, right, key=1)
    ieq((('x', 'x', 'y'), (2, 1, 'c'), (0, 2, 'a'), (1, 3, 'b')), actual)


def test_mergesort_later_repeated_fields():

    left = (('id', 'x'), (2, 3))
    right = (('x', 'id', 'x'), (1, 1, 2))
    ieq((('id', 'x', 'x'), (1, 1, 2), (2, 3, None)),
        mergesort(left, right, key='id'))


def test_mergesort_empty():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2),
              ('D', 10),
              ('F', 1))

    table2 = (('foo', 'bar'),)

    expect = table1
    actual = mergesort(table1, table2, key='foo')
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('kwargs', [
    {},
    {'reverse': True},
    {'buffersize': 2},
    {'cache': False},
    {'header': ['bar', 'foo']},
    {'header': ['baz', 'bar']},
    {'header': {'bar': int, 'foo': str}, 'key': 'foo'},
    {'key': 0},
    {'key': (1, 0)},
    {'key': -3},
])
def test_mergesort_field_order(kwargs):

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2))

    table2 = (('bar', 'foo'),
              (1, 'Z'),
              (5, 'B'),
              (9, 'A'))

    # should be same as concatenate then sort, whatever the order of the
    # fields in each table
    expect = sort(cat(table1, table2, header=kwargs.get('header')),
                  key=kwargs.get('key'), reverse=kwargs.get('reverse', False))

    actual = mergesort(table1, table2, **kwargs)
    ieq(expect, actual)
    ieq(expect, actual)

    # should not need to read a table twice
    actual = mergesort(iter(table1), iter(table2), **kwargs)
    ieq(expect, iter(actual))


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("buffersize", [None, 1])
def test_mergesort_missing_sort_key(reverse, buffersize):
    tasks = (("job", "priority"), ("unrated",), ("rush", 1))
    other = (("job", "priority"), ("normal", 5))
    expected = sort(cat(tasks, other, missing=99), key="priority", reverse=reverse)
    actual = mergesort(
        tasks, other, key="priority", missing=99, reverse=reverse, buffersize=buffersize
    )
    ieq(expected, actual)
    ieq(expected, actual)


def test_issorted():

    table1 = (('foo', 'bar', 'baz'),
              ('a', 1, True),
              ('b', 3, True),
              ('b', 2))
    assert issorted(table1, key='foo')
    assert not issorted(table1, key='foo', reverse=True)
    assert not issorted(table1, key='foo', strict=True)

    table2 = (('foo', 'bar', 'baz'),
              ('b', 2, True),
              ('a', 1, True),
              ('b', 3))
    assert not issorted(table2, key='foo')

    table3 = (('foo', 'bar', 'baz'),
              ('a', 1, True),
              ('b', 2, True),
              ('b', 3))
    assert issorted(table3, key=('foo', 'bar'))
    assert issorted(table3)

    table4 = (('foo', 'bar', 'baz'),
              ('a', 1, True),
              ('b', 3, True),
              ('b', 2))
    assert not issorted(table4, key=('foo', 'bar'))
    assert not issorted(table4)

    table5 = (('foo', 'bar', 'baz'),
              ('b', 3, True),
              ('b', 2),
              ('a', 1, True))
    assert not issorted(table5, key='foo')
    assert issorted(table5, key='foo', reverse=True)
    assert not issorted(table5, key='foo', reverse=True, strict=True)


def test_issorted_empty():

    table = (('foo', 'bar'),)
    assert issorted(table)
    assert issorted(table, key='foo')
    assert issorted(table, key='foo', reverse=True, strict=True)
    assert issorted([])


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('strict', [False, True])
@pytest.mark.parametrize('header, rows', [
    (('foo',), [(None,), (1,), (b'b',), ('a',)]),
    (('foo', 'bar'), [('a', None), ('a', 1), ('a', 'x'), ('b', None)]),
    (('foo', 'bar'), [('a',), ('a', 1), ('b',)]),
])
def test_issorted_default_order(header, rows, reverse, strict):
    if reverse:
        rows = rows[::-1]
    table = [header] + rows
    assert issorted(table, reverse=reverse, strict=strict)
    assert issorted(sort(table, reverse=reverse), reverse=reverse, strict=strict)
    assert not issorted([header] + rows[::-1], reverse=reverse, strict=strict)


@pytest.mark.parametrize('reverse', [False, True])
def test_issorted_default_equal_missing_cells(reverse):
    table = [('foo', 'bar'), ('a',), ('a', None)]
    assert issorted(table, reverse=reverse)
    assert not issorted(table, reverse=reverse, strict=True)


@pytest.mark.parametrize('reverse', [False, True])
def test_issorted_zero_columns(reverse):
    table = [(), (), ()]
    assert issorted(table, reverse=reverse)
    assert not issorted(table, reverse=reverse, strict=True)


@pytest.mark.parametrize('buffersize', [1, 100])
@pytest.mark.parametrize('reverse', [False, True])
def test_sort_zero_columns(buffersize, reverse, tmp_path):
    table = cutout([('value',), (2,), (1,)], 'value')
    result = sort(table, reverse=reverse, buffersize=buffersize, tempdir=tmp_path)
    ieq([(), (), ()], result)
    assert issorted(result, reverse=reverse)
    assert not issorted(result, reverse=reverse, strict=True)


@pytest.mark.parametrize('reverse', [False, True])
def test_mergesort_zero_columns(reverse):
    left = cutout([('value',), (2,)], 'value')
    right = cutout([('value',), (1,)], 'value')
    ieq([(), (), ()], mergesort(left, right, reverse=reverse))


def test_sort_missing_cell_numeric():
    """ Sorting table with missing values raises IndexError #385 """
    tbl = (('a', 'b'), ('4',), ('2', '1'), ('1',))
    expect = (('a', 'b'), ('1',), ('2', '1'), ('4',))

    tbl_sorted = sort(tbl)
    ieq(expect, tbl_sorted)


def test_sort_missing_cell_text():
    """ Sorting table with missing values raises IndexError #385 """
    tbl = (('a', 'b', 'c'), ('C',), ('A', '4', '5'))
    expect = (('a', 'b', 'c'), ('A', '4', '5'), ('C',))

    tbl_sorted = sort(tbl)
    ieq(expect, tbl_sorted)


@pytest.mark.parametrize('cache', [False, True])
def test_external_reverse_sort_is_stable_across_chunks(cache):
    table = [('key', 'value'), (2, 'first'), (1, 'low'),
             (2, 'second'), (3, 'high'), (2, 'third')]
    result = sort(table, key='key', reverse=True, buffersize=1, cache=cache)
    expected = [('key', 'value'), (3, 'high'), (2, 'first'),
                (2, 'second'), (2, 'third'), (1, 'low')]
    assert list(result) == expected
    assert list(result) == expected


def test_reverse_merge_keeps_keys_for_queued_records():
    from petl.transform.sorts import _mergesorted

    calls = []

    def key(row):
        calls.append(row)
        return row

    inputs = [range(start, -1, -16) for start in range(31, 15, -1)]
    assert list(_mergesorted(key, True, *inputs)) == list(range(31, -1, -1))
    assert len(calls) <= 32

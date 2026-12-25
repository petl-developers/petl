import gc
import logging
import os
import platform
from datetime import datetime

import pytest

from petl import config
from petl.errors import FieldSelectionError
from petl.test.helpers import eq_, ieq
from petl.transform import sorts
from petl.transform.basics import cat
from petl.transform.sorts import issorted, mergesort, sort
from petl.util import nrows

logger = logging.getLogger(__name__)
debug = logger.debug


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('cache', [False, True])
def test_sort_limits_open_chunks(tmp_path, monkeypatch, reverse, cache):
    # Three readers and 22 runs force several passes with a trailing singleton.
    monkeypatch.setattr(sorts, '_MAX_MERGE_INPUTS', 3)
    read = sorts._iterchunk
    active = 0
    peak = 0

    def track_readers(name):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            yield from read(name)
        finally:
            active -= 1

    monkeypatch.setattr(sorts, '_iterchunk', track_readers)
    rows = [(i % 5, i) for i in range(43)]
    table = [('key', 'index')] + rows
    result = sort(table, 'key', buffersize=2, tempdir=str(tmp_path),
                  reverse=reverse, cache=cache)
    expected = [table[0]] + sorted(rows, key=lambda row: row[0], reverse=reverse)
    for _ in range(2):
        assert list(result) == expected
        assert active == 0
        assert 0 < peak <= 3

    it = iter(result)
    next(it)
    next(it)
    it.close()
    assert active == 0
    if not cache:
        assert not list(tmp_path.iterdir())
    result.clearcache()
    gc.collect()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('limit, count, extra', [(3, 9, 3), (4, 5, 2)])
def test_sort_reclaims_disk_space_between_groups(
    tmp_path, monkeypatch, limit, count, extra
):
    monkeypatch.setattr(sorts, '_MAX_MERGE_INPUTS', limit)
    write = sorts._writechunk
    row_size = len(sorts.pickle.dumps((0,), protocol=-1))
    budget = (count + extra) * row_size

    def write_with_quota(rows, tempdir, pending):
        chunk = write(rows, tempdir, pending)
        used = sum(path.stat().st_size for path in tmp_path.iterdir())
        assert used <= budget
        return chunk

    monkeypatch.setattr(sorts, '_writechunk', write_with_quota)
    rows = [(i,) for i in reversed(range(count))]
    result = sort([('key',)] + rows, buffersize=1, tempdir=str(tmp_path))
    expected = [('key',)] + sorted(rows)
    assert list(result) == expected
    assert list(result) == expected
    result.clearcache()
    gc.collect()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('fail_at', [1, 6, 8])
def test_sort_releases_intermediate_files_on_write_error(
    tmp_path, monkeypatch, fail_at
):
    monkeypatch.setattr(sorts, '_MAX_MERGE_INPUTS', 2)
    dump = sorts.pickle.dump
    written = 0

    def fail_once(*args, **kwargs):
        nonlocal written
        written += 1
        # Four initial runs, then two groups of two rows each.
        if written == fail_at:
            raise OSError('out of space')
        return dump(*args, **kwargs)

    monkeypatch.setattr(sorts.pickle, 'dump', fail_once)
    result = sort([('a',), (4,), (1,), (2,), (3,)], buffersize=1,
                  tempdir=str(tmp_path))
    with pytest.raises(OSError, match='out of space') as error:
        list(result)
    # Logging or collecting failures can keep the traceback alive during
    # a retry. The failed sort must have released its disk space by then.
    assert error.traceback
    assert not list(tmp_path.iterdir())
    assert result._filecache is None
    assert list(result) == [('a',), (1,), (2,), (3,), (4,)]
    result.clearcache()
    gc.collect()
    assert not list(tmp_path.iterdir())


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

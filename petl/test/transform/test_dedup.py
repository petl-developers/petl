from itertools import permutations

import pytest

from petl.errors import FieldSelectionError
from petl.test.helpers import ieq
from petl.transform.dedup import conflicts, distinct, duplicates, isunique, unique


def test_duplicates():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('D', 'xyz', 9.0),
             ('B', '3', '7.8', True),
             ('B', '2', 42),
             ('E', None),
             ('D', 4, 12.3))

    result = duplicates(table, 'foo')
    expectation = (('foo', 'bar', 'baz'),
                   ('B', '2', '3.4'),
                   ('B', '3', '7.8', True),
                   ('B', '2', 42),
                   ('D', 'xyz', 9.0),
                   ('D', 4, 12.3))
    ieq(expectation, result)

    # test with compound key
    result = duplicates(table, key=('foo', 'bar'))
    expectation = (('foo', 'bar', 'baz'),
                   ('B', '2', '3.4'),
                   ('B', '2', 42))
    ieq(expectation, result)


def test_duplicates_headerless_no_keys():
    """Removing the duplicates from an empty table without specifying which
    columns shouldn't be a problem.
    """
    table = []
    actual = duplicates(table)
    expect = []
    ieq(expect, actual)


def test_duplicates_headerless_explicit():
    table = []
    with pytest.raises(FieldSelectionError):
        for i in duplicates(table, 'foo'):
            pass


def test_duplicates_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = duplicates(table, key='foo')
    ieq(expect, actual)


def test_duplicates_wholerow():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '3.4'),
             ('D', 4, 12.3))

    result = duplicates(table)
    expectation = (('foo', 'bar', 'baz'),
                   ('B', '2', '3.4'),
                   ('B', '2', '3.4'))
    ieq(expectation, result)


def test_unique():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('D', 'xyz', 9.0),
             ('B', '3', '7.8', True),
             ('B', '2', 42),
             ('E', None),
             ('D', 4, 12.3),
             ('F', 7, 2.3))

    result = unique(table, 'foo')
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('E', None),
                   ('F', 7, 2.3))
    ieq(expectation, result)
    ieq(expectation, result)

    # test with compound key
    result = unique(table, key=('foo', 'bar'))
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('B', '3', '7.8', True),
                   ('D', 4, 12.3),
                   ('D', 'xyz', 9.0),
                   ('E', None),
                   ('F', 7, 2.3))
    ieq(expectation, result)
    ieq(expectation, result)


def test_unique_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = unique(table, key='foo')
    ieq(expect, actual)


def test_unique_wholerow():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '3.4'),
             ('D', 4, 12.3))

    result = unique(table)
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('D', 4, 12.3))
    ieq(expectation, result)


def test_conflicts():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', None),
             ('D', 'xyz', 9.4),
             ('B', None, '7.8', True),
             ('E', None),
             ('D', 'xyz', 12.3),
             ('A', 2, None))

    result = conflicts(table, 'foo', missing=None)
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('A', 2, None),
                   ('D', 'xyz', 9.4),
                   ('D', 'xyz', 12.3))
    ieq(expectation, result)
    ieq(expectation, result)

    result = conflicts(table, 'foo', missing=None, exclude='baz')
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('A', 2, None))
    ieq(expectation, result)
    ieq(expectation, result)

    result = conflicts(table, 'foo', missing=None, exclude=('bar', 'baz'))
    expectation = (('foo', 'bar', 'baz'),)
    ieq(expectation, result)
    ieq(expectation, result)

    result = conflicts(table, 'foo', missing=None, include='bar')
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('A', 2, None))
    print(expectation)
    print(list(result))
    ieq(expectation, result)
    ieq(expectation, result)

    result = conflicts(table, 'foo', missing=None, include=('bar', 'baz'))
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('A', 2, None),
                   ('D', 'xyz', 9.4),
                   ('D', 'xyz', 12.3))
    ieq(expectation, result)
    ieq(expectation, result)


def test_conflicts_not_adjacent():
    # 'x' and 'y' conflict, with rows between them that conflict with neither
    table = (('foo', 'bar', 'baz'),
             ('A', 'x', None),
             ('A', None, 1),
             ('A',),
             ('A', 'y', 1),
             ('B', 'x', None),
             ('B', None, 1))
    expect = (('foo', 'bar', 'baz'),
              ('A', 'x', None),
              ('A', 'y', 1))
    ieq(expect, conflicts(table, 'foo'))
    ieq(expect, conflicts(table, 'foo', presorted=True))
    ieq(expect, conflicts(table, 'foo', include='bar'))
    ieq(expect, conflicts(table, 'foo', exclude='baz'))
    ieq(expect[:1], conflicts(table, 'foo', exclude='bar'))


def test_conflicts_missing_value_anywhere():
    for values in permutations((1, 2, None, None)):
        table = [('foo', 'bar')] + [('A', v) for v in values]
        expect = [row for row in table if row[1] is not None]
        ieq(expect, conflicts(table, 'foo'))


def test_conflicts_reads_no_further_than_needed():
    def rows():
        yield ('foo', 'bar')
        yield ('A', 1)
        yield ('A', None)
        yield ('A', 2)
        raise AssertionError('read too far')

    it = iter(conflicts(rows(), 'foo', presorted=True))
    assert [('foo', 'bar'), ('A', 1), ('A', 2)] == [next(it) for _ in range(3)]


def test_conflicts_nan_key():
    # not equal to itself, so it is never the same key
    nan = float('nan')
    table = (('foo', 'bar'), (nan, 1), (nan, 2))
    ieq(table[:1], conflicts(table, 'foo', presorted=True))


def test_conflicts_other_missing_value():
    table = (('foo', 'bar'), ('A', 1), ('A', ''), ('A', 2))
    ieq((('foo', 'bar'), ('A', 1), ('A', 2)), conflicts(table, 'foo', missing=''))


def test_conflicts_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = conflicts(table, key='foo')
    ieq(expect, actual)


def test_distinct():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '3.4'),
             ('D', 4, 12.3),
             (None, None, None))

    result = distinct(table)
    expect = (('foo', 'bar', 'baz'),
              (None, None, None),
              ('A', 1, 2),
              ('B', '2', '3.4'),
              ('D', 4, 12.3))
    ieq(expect, result)


def test_distinct_count():

    table = (('foo', 'bar', 'baz'),
             (None, None, None),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '3.4'),
             ('D', 4, 12.3))

    result = distinct(table, count='count')
    expect = (('foo', 'bar', 'baz', 'count'),
              (None, None, None, 1),
              ('A', 1, 2, 1),
              ('B', '2', '3.4', 2),
              ('D', 4, 12.3, 1))
    ieq(expect, result)


@pytest.mark.parametrize("presorted", [True, False])
def test_distinct_count_extra_cells(presorted):
    table = (("id", "name"), ("A", "Ann", 99), ("A", "Ann"), ("B", "Ben", 42))
    result = distinct(table, key="id", count="n", presorted=presorted)
    ieq((("id", "name", "n"), ("A", "Ann", 2), ("B", "Ben", 1)), result)
    # Without a count, keep each representative row intact.
    ieq((table[0], table[1], table[3]), distinct(table, key="id", presorted=presorted))


def test_distinct_count_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar', 'count'),)
    actual = distinct(table, count='count')
    ieq(expect, actual)


def test_key_distinct():

    table = (('foo', 'bar', 'baz'),
             (None, None, None),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '5'),
             ('D', 4, 12.3))

    result = distinct(table, key='foo')
    expect = (('foo', 'bar', 'baz'),
              (None, None, None),
              ('A', 1, 2),
              ('B', '2', '3.4'),
              ('D', 4, 12.3))
    ieq(expect, result)


def test_key_distinct_2():
    # test for https://github.com/alimanfoo/petl/issues/318

    tbl = (('a', 'b'),
           ('x', '1'),
           ('x', '3'),
           ('y', '1'),
           (None, None))

    result = distinct(tbl, key='b')
    expect = (('a', 'b'),
              (None, None),
              ('x', '1'),
              ('x', '3'))
    ieq(expect, result)


def test_key_distinct_count():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '2', '5'),
             ('D', 4, 12.3),
             (None, None, None))

    result = distinct(table, key='foo', count='count')
    expect = (('foo', 'bar', 'baz', 'count'),
              (None, None, None, 1),
              ('A', 1, 2, 1),
              ('B', '2', '3.4', 2),
              ('D', 4, 12.3, 1))
    ieq(expect, result)


def test_zero_column_rows():
    table = [(), (), ()]
    assert list(duplicates(table)) == table
    assert list(unique(table)) == [()]
    assert list(distinct(table)) == [(), ()]
    assert list(distinct(table, count='n')) == [('n',), (2,)]


def test_short_rows():
    # a value missing from a short row is compared as None, as the sort
    # that comes first does

    table = (('foo', 'bar'),
             ('A', 1),
             ('B',),
             ('A', 1),
             ('B',),
             ('C', None))

    ieq((('foo', 'bar'), ('A', 1), ('A', 1), ('B',), ('B',)),
        duplicates(table))
    ieq((('foo', 'bar'), ('C', None)), unique(table))
    ieq((('foo', 'bar'), ('A', 1), ('B',), ('C', None)), distinct(table))
    # the count goes under its own field
    ieq((('foo', 'bar', 'n'), ('A', 1, 2), ('B', None, 2), ('C', None, 1)),
        distinct(table, count='n'))

    # keyed on the field the short rows lack
    ieq((('foo', 'bar'), ('B',), ('B',), ('C', None), ('A', 1), ('A', 1)),
        duplicates(table, 'bar'))
    ieq((('foo', 'bar'),), unique(table, 'bar'))
    ieq((('foo', 'bar'), ('B',), ('A', 1)), distinct(table, 'bar'))
    ieq((('foo', 'bar'), ('B',), ('C', None)), conflicts(table, 'bar'))


def test_short_rows_with_negative_key():
    # a negative index counts from the end of each row, and the sort reads it
    # that way

    table = (('foo', 'bar'),
             ('x',),
             (),
             ('x', None),
             ())

    ieq((('foo', 'bar'), (), ('x',)), distinct(table, -1))
    ieq((('foo', 'bar'), (), ('x', None), ()), duplicates(table, (-1, 1)))
    ieq((('foo', 'bar'), ('x',)), unique(table, (-1, 1)))

def test_isunique():

    table = (('foo', 'bar'), ('a', 1), ('b',), ('b', 2), ('c', 3, True))
    assert not isunique(table, 'foo')
    assert isunique(table, 'bar')

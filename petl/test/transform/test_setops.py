from datetime import datetime

import pytest

from petl.test.helpers import ieq
from petl.transform.setops import (
    complement,
    diff,
    hashcomplement,
    hashintersection,
    intersection,
    recordcomplement,
    recorddiff,
)
from petl.transform.sorts import sort


def _test_complement_1(complement_impl):

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 7))

    table2 = (('foo', 'bar'),
              ('A', 9),
              ('B', 2),
              ('B', 3))

    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('C', 7))

    result = complement_impl(table1, table2)
    ieq(expectation, result)


def _test_complement_2(complement_impl):

    tablea = (('foo', 'bar', 'baz'),
              ('A', 1, True),
              ('C', 7, False),
              ('B', 2, False),
              ('C', 9, True))

    tableb = (('x', 'y', 'z'),
              ('B', 2, False),
              ('A', 9, False),
              ('B', 3, True),
              ('C', 9, True))

    aminusb = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('C', 7, False))

    result = complement_impl(tablea, tableb)
    ieq(aminusb, result)

    bminusa = (('x', 'y', 'z'),
               ('A', 9, False),
               ('B', 3, True))

    result = complement_impl(tableb, tablea)
    ieq(bminusa, result)


def _test_complement_3(complement_impl):

    # make sure we deal with empty tables

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2))

    table2 = (('foo', 'bar'),)

    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('B', 2))
    result = complement_impl(table1, table2)
    ieq(expectation, result)
    ieq(expectation, result)

    expectation = (('foo', 'bar'),)
    result = complement_impl(table2, table1)
    ieq(expectation, result)
    ieq(expectation, result)


def _test_complement_4(complement_impl):

    # test behaviour with duplicate rows

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('B', 2),
              ('C', 7))

    table2 = (('foo', 'bar'),
              ('B', 2))

    result = complement_impl(table1, table2)
    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('B', 2),
                   ('C', 7))
    ieq(expectation, result)
    ieq(expectation, result)

    # strict behaviour
    result = complement_impl(table1, table2, strict=True)
    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('C', 7))
    ieq(expectation, result)
    ieq(expectation, result)


def _test_complement_none(complement_impl):
    # test behaviour with unsortable types
    now = datetime.now()

    ta = [['a', 'b'], [None, None]]
    tb = [['a', 'b'], [None, now]]

    expectation = (('a', 'b'), (None, None))
    result = complement_impl(ta, tb)
    ieq(expectation, result)

    ta = [['a'], [now], [None]]
    tb = [['a'], [None], [None]]

    expectation = (('a',), (now,))
    result = complement_impl(ta, tb)
    ieq(expectation, result)


def _test_complement_rows_unlike_header(complement_impl):
    # rows are compared whole, also when they are shorter or longer than the
    # header, and whatever order they arrive in
    short = (('foo', 'bar'), ('x', None), ('x',))
    oneshort = (('foo', 'bar'), ('x',))
    ieq((('foo', 'bar'), ('x', None)), complement_impl(short, oneshort))
    ieq((('foo', 'bar'),), complement_impl(oneshort, short))

    long = (('foo', 'bar'), (1, 'a', 'z'), (1, 'a', 'b'))
    onelong = (('foo', 'bar'), (1, 'a', 'b'))
    ieq((('foo', 'bar'), (1, 'a', 'z')), complement_impl(long, onelong))
    ieq((('foo', 'bar'),), complement_impl(onelong, long))


def _test_complement(f):
    _test_complement_1(f)
    _test_complement_2(f)
    _test_complement_3(f)
    _test_complement_4(f)
    _test_complement_none(f)
    _test_complement_rows_unlike_header(f)


def test_complement():
    _test_complement(complement)


def test_complement_seqtypes():
    # test complement isn't confused by list vs tuple
    ta = [['a', 'b'], ['A', 1], ['B', 2]]
    tb = [('a', 'b'), ('A', 1), ('B', 2)]
    expectation = (('a', 'b'),)
    actual = complement(ta, tb, presorted=True)
    ieq(expectation, actual)


def test_hashcomplement_seqtypes():
    # test complement isn't confused by list vs tuple
    ta = [['a', 'b'], ['A', 1], ['B', 2]]
    tb = [('a', 'b'), ('A', 1), ('B', 2)]
    expectation = (('a', 'b'),)
    actual = hashcomplement(ta, tb)
    ieq(expectation, actual)


def test_diff():

    tablea = (('foo', 'bar', 'baz'),
              ('A', 1, True),
              ('C', 7, False),
              ('B', 2, False),
              ('C', 9, True))

    tableb = (('x', 'y', 'z'),
              ('B', 2, False),
              ('A', 9, False),
              ('B', 3, True),
              ('C', 9, True))

    aminusb = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('C', 7, False))

    bminusa = (('x', 'y', 'z'),
               ('A', 9, False),
               ('B', 3, True))

    added, subtracted = diff(tablea, tableb)
    ieq(bminusa, added)
    ieq(aminusb, subtracted)


def test_recordcomplement_1():

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 7))

    table2 = (('bar', 'foo'),
              (9, 'A'),
              (2, 'B'),
              (3, 'B'))

    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('C', 7))

    result = recordcomplement(table1, table2)
    ieq(expectation, result)


def test_recordcomplement_2():

    tablea = (('foo', 'bar', 'baz'),
              ('A', 1, True),
              ('C', 7, False),
              ('B', 2, False),
              ('C', 9, True))

    tableb = (('bar', 'foo', 'baz'),
              (2, 'B', False),
              (9, 'A', False),
              (3, 'B', True),
              (9, 'C', True))

    aminusb = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('C', 7, False))

    result = recordcomplement(tablea, tableb)
    ieq(aminusb, result)

    bminusa = (('bar', 'foo', 'baz'),
               (3, 'B', True),
               (9, 'A', False))

    result = recordcomplement(tableb, tablea)
    ieq(bminusa, result)


def test_recordcomplement_3():

    # make sure we deal with empty tables

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2))

    table2 = (('bar', 'foo'),)

    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('B', 2))
    result = recordcomplement(table1, table2)
    ieq(expectation, result)
    ieq(expectation, result)

    expectation = (('bar', 'foo'),)
    result = recordcomplement(table2, table1)
    ieq(expectation, result)
    ieq(expectation, result)


def test_recordcomplement_4():

    # test behaviour with duplicate rows

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('B', 2),
              ('C', 7))

    table2 = (('bar', 'foo'),
              (2, 'B'))

    result = recordcomplement(table1, table2)
    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('B', 2),
                   ('C', 7))
    ieq(expectation, result)
    ieq(expectation, result)

    # strict behaviour
    result = recordcomplement(table1, table2, strict=True)
    expectation = (('foo', 'bar'),
                   ('A', 1),
                   ('C', 7))
    ieq(expectation, result)
    ieq(expectation, result)


def test_diff_sort_options(tmpdir):
    a = [['foo'], [3], [1], [2]]
    b = [['foo'], [2]]
    added, subtracted = diff(a, b, buffersize=1, tempdir=str(tmpdir))
    ieq((('foo',),), added)
    ieq((('foo',), (1,), (3,)), subtracted)
    assert len(tmpdir.listdir()) == 4  # one chunk for each data row


def test_diff_without_cache():
    a = [['foo'], [1]]
    b = [['foo'], [1]]
    added, subtracted = diff(a, b, cache=False)
    ieq((('foo',),), added)
    ieq((('foo',),), subtracted)
    a.append([2])
    b.append([3])
    ieq((('foo',), (3,)), added)
    ieq((('foo',), (2,)), subtracted)


def test_recorddiff():

    tablea = (('foo', 'bar', 'baz'),
              ('A', 1, True),
              ('C', 7, False),
              ('B', 2, False),
              ('C', 9, True))

    tableb = (('bar', 'foo', 'baz'),
              (2, 'B', False),
              (9, 'A', False),
              (3, 'B', True),
              (9, 'C', True))

    aminusb = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('C', 7, False))

    bminusa = (('bar', 'foo', 'baz'),
               (3, 'B', True),
               (9, 'A', False))

    added, subtracted = recorddiff(tablea, tableb)
    ieq(aminusb, subtracted)
    ieq(bminusa, added)


def _test_intersection_1(intersection_impl):

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 7))

    table2 = (('foo', 'bar'),
              ('A', 9),
              ('B', 2),
              ('B', 3))

    expectation = (('foo', 'bar'),
                   ('B', 2))

    result = intersection_impl(table1, table2)
    ieq(expectation, result)


def _test_intersection_2(intersection_impl):

    table1 = (('foo', 'bar', 'baz'),
              ('A', 1, True),
              ('C', 7, False),
              ('B', 2, False),
              ('C', 9, True))

    table2 = (('x', 'y', 'z'),
              ('B', 2, False),
              ('A', 9, False),
              ('B', 3, True),
              ('C', 9, True))

    expect = (('foo', 'bar', 'baz'),
              ('B', 2, False),
              ('C', 9, True))

    table3 = intersection_impl(table1, table2)
    ieq(expect, table3)


def _test_intersection_3(intersection_impl):

    # empty table
    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 7))

    table2 = (('foo', 'bar'),)

    expectation = (('foo', 'bar'),)
    result = intersection_impl(table1, table2)
    ieq(expectation, result)
    ieq(expectation, result)


def _test_intersection_4(intersection_impl):

    # duplicate rows

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('B', 2),
              ('B', 2),
              ('C', 7))

    table2 = (('foo', 'bar'),
              ('A', 9),
              ('B', 2),
              ('B', 2),
              ('B', 3))

    expectation = (('foo', 'bar'),
                   ('B', 2),
                   ('B', 2))

    result = intersection_impl(table1, table2)
    ieq(expectation, result)
    ieq(expectation, result)


def _test_intersection_empty(intersection_impl):

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 7))
    table2 = (('foo', 'bar'),)
    expectation = (('foo', 'bar'),)
    result = intersection_impl(table1, table2)
    ieq(expectation, result)


def _test_intersection_rows_unlike_header(intersection_impl):
    # rows are compared whole, also when they are shorter or longer than the
    # header, and whatever order they arrive in
    short = (('foo', 'bar'), ('x', None), ('x',))
    oneshort = (('foo', 'bar'), ('x',))
    ieq(oneshort, intersection_impl(short, oneshort))
    ieq(oneshort, intersection_impl(oneshort, short))

    long = (('foo', 'bar'), (1, 'a', 'z'), (1, 'a', 'b'))
    onelong = (('foo', 'bar'), (1, 'a', 'b'))
    ieq(onelong, intersection_impl(long, onelong))
    ieq(onelong, intersection_impl(onelong, long))


def _test_intersection(intersection_impl):
    _test_intersection_1(intersection_impl)
    _test_intersection_2(intersection_impl)
    _test_intersection_3(intersection_impl)
    _test_intersection_4(intersection_impl)
    _test_intersection_empty(intersection_impl)
    _test_intersection_rows_unlike_header(intersection_impl)


def test_presorted_rows_unlike_header():
    # tables sorted by petl are in the order of their header's fields only
    short = sort((('foo', 'bar'), ('x', None), ('x',)))
    oneshort = (('foo', 'bar'), ('x',))
    ieq((('foo', 'bar'), ('x', None)),
        complement(short, oneshort, presorted=True))
    ieq(oneshort, intersection(short, oneshort, presorted=True))


def test_intersection():
    _test_intersection(intersection)


def test_rows_unlike_header_with_list_and_tuple_values():
    # the sort takes a list and a tuple with the same items as equal
    table = (('foo',), ([1], 'z'), ((1,), 'a'))
    one = (('foo',), ((1,), 'a'))
    ieq((('foo',), ([1], 'z')), complement(table, one))
    ieq(one, intersection(table, one))


def test_rows_unlike_header_among_duplicates():
    # each of the rows that are the same is still counted
    table = (('foo', 'bar'),
             ('x', None), ('x',), ('x', None), ('x', None), ('x',))
    other = (('foo', 'bar'), ('x', None), ('x',))
    for buffersize in None, 2:
        ieq((('foo', 'bar'), ('x',), ('x', None), ('x', None)),
            complement(table, other, buffersize=buffersize))
        ieq((('foo', 'bar'), ('x',), ('x', None)),
            intersection(table, other, buffersize=buffersize))

def test_hashcomplement():
    _test_complement(hashcomplement)


def test_hashintersection():
    _test_intersection(hashintersection)


def test_recorddiff_reordered_integer_labels():
    a = [(0, 1), ("a", "b"), ("c", "d")]
    b = [(1, 0), ("b", "a"), ("e", "c")]
    added, subtracted = recorddiff(a, b)
    ieq([(1, 0), ("e", "c")], added)
    ieq([(0, 1), ("c", "d")], subtracted)


def test_recordcomplement_non_positional_labels():
    a = [(2, "2"), ("a", "b")]
    b = [("2", 2), ("b", "a")]
    ieq([(2, "2")], recordcomplement(a, b))


def test_recordcomplement_repeated_labels():
    a = [("x", "y", "x"), (1, 2, 3)]
    b = [("x", "x", "y"), (1, 3, 2)]
    ieq([a[0]], recordcomplement(a, b))


def test_recordcomplement_mismatched_field_counts():
    with pytest.raises(AssertionError, match="same set of fields"):
        recordcomplement([("x", "x", "y")], [("x", "y", "y")])


def test_recordcomplement_aligns_each_uncached_read():
    a = [("foo", "bar"), ("A", "1")]
    b = [("bar", "foo"), ("1", "A")]
    view = recordcomplement(a, b, cache=False)
    b[:] = a
    ieq([a[0]], view)
    b[:] = [("bar", "foo"), ("1", "A")]
    ieq([a[0]], view)
    b[0] = ("bar", "bar")
    with pytest.raises(AssertionError, match="same set of fields"):
        list(view)


def test_recordcomplement_aligns_short_rows():
    a = [(2, 5), (None, "A")]
    b = [(5, 2), ("A",)]
    ieq([a[0]], recordcomplement(a, b))

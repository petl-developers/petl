from collections import OrderedDict

import pytest

from petl.errors import FieldSelectionError
from petl.test.helpers import ieq
from petl.transform.basics import (
    addcolumn,
    addfield,
    addfields,
    addfieldusingcontext,
    addrownumbers,
    annex,
    cat,
    cut,
    cutout,
    head,
    movefield,
    rowslice,
    skipcomments,
    stack,
    tail,
)
from petl.util import coalesce, empty, expr


def test_cut():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', 'xyz', 9.0),
             ('E', None))

    cut1 = cut(table, 'foo')
    expectation = (('foo',),
                   ('A',),
                   ('B',),
                   ('B',),
                   ('D',),
                   ('E',))
    ieq(expectation, cut1)

    cut2 = cut(table, 'foo', 'baz')
    expectation = (('foo', 'baz'),
                   ('A', 2),
                   ('B', '3.4'),
                   ('B', '7.8'),
                   ('D', 9.0),
                   ('E', None))
    ieq(expectation, cut2)

    cut3 = cut(table, 0, 2)
    expectation = (('foo', 'baz'),
                   ('A', 2),
                   ('B', '3.4'),
                   ('B', '7.8'),
                   ('D', 9.0),
                   ('E', None))
    ieq(expectation, cut3)

    cut4 = cut(table, 'bar', 0)
    expectation = (('bar', 'foo'),
                   (1, 'A'),
                   ('2', 'B'),
                   ('3', 'B'),
                   ('xyz', 'D'),
                   (None, 'E'))
    ieq(expectation, cut4)

    cut5 = cut(table, ('foo', 'baz'))
    expectation = (('foo', 'baz'),
                   ('A', 2),
                   ('B', '3.4'),
                   ('B', '7.8'),
                   ('D', 9.0),
                   ('E', None))
    ieq(expectation, cut5)


def test_cut_empty():
    table = (('foo', 'bar'),)
    expect = (('bar',),)
    actual = cut(table, 'bar')
    ieq(expect, actual)


def test_cut_headerless():
    table = ()
    with pytest.raises(FieldSelectionError):
        for i in cut(table, 'bar'):
            pass


def test_cutout():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', 'xyz', 9.0),
             ('E', None))

    cut1 = cutout(table, 'bar', 'baz')
    expectation = (('foo',),
                   ('A',),
                   ('B',),
                   ('B',),
                   ('D',),
                   ('E',))
    ieq(expectation, cut1)

    cut2 = cutout(table, 'bar')
    expectation = (('foo', 'baz'),
                   ('A', 2),
                   ('B', '3.4'),
                   ('B', '7.8'),
                   ('D', 9.0),
                   ('E', None))
    ieq(expectation, cut2)

    cut3 = cutout(table, 1)
    expectation = (('foo', 'baz'),
                   ('A', 2),
                   ('B', '3.4'),
                   ('B', '7.8'),
                   ('D', 9.0),
                   ('E', None))
    ieq(expectation, cut3)


def test_cutout_headerless():
    table = ()
    with pytest.raises(FieldSelectionError):
        for i in cutout(table, 'bar'):
            pass


@pytest.mark.parametrize('fields', [('bar', 'baz'), ['bar', 'baz']])
def test_cutout_field_sequence(fields):
    table = (('foo', 'bar', 'baz'), ('A', 1, 2))
    ieq((('foo',), ('A',)), cutout(table, fields))


@pytest.mark.parametrize('fields, expected', [
    ((-1,), (('foo', 'bar'), ('A', 1), ('B', None))),
    ((-3,), (('bar', 'baz'), (1, 2), (None, None))),
    ((-1, 2), (('foo', 'bar'), ('A', 1), ('B', None))),
    ((0, -1), (('bar',), (1,), (None,))),
    (([-1, 'foo'],), (('bar',), (1,), (None,))),
    (((-1, 'foo'),), (('bar',), (1,), (None,))),
])
def test_cutout_negative_indices(fields, expected):
    table = (('foo', 'bar', 'baz'), ('A', 1, 2), ('B',))
    ieq(expected, cutout(table, *fields))


@pytest.mark.parametrize('fields, invalid', [
    ((-4,), -4),
    ((-5,), -5),
    (('foo', -4), -4),
    (([-5, 'bar'],), -5),
    (((-4, 'bar'),), -4),
    ((3,), 3),
])
def test_cutout_out_of_range_indices(fields, invalid):
    table = (('foo', 'bar', 'baz'), ('A', 1, 2))
    with pytest.raises(FieldSelectionError) as error:
        list(cutout(table, *fields))
    assert error.value.value == invalid


@pytest.mark.parametrize('table', [(), ((),)])
def test_cutout_empty_header_negative_index(table):
    with pytest.raises(FieldSelectionError) as error:
        list(cutout(table, -1))
    assert error.value.value == -1


def test_cat():

    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))

    table2 = (('bar', 'baz'),
              ('C', True),
              ('D', False))

    cat1 = cat(table1, table2, missing=None)
    expectation = (('foo', 'bar', 'baz'),
                   (1, 'A', None),
                   (2, 'B', None),
                   (None, 'C', True),
                   (None, 'D', False))
    ieq(expectation, cat1)

    # how does cat cope with uneven rows?

    table3 = (('foo', 'bar', 'baz'),
              ('A', 1, 2),
              ('B', '2', '3.4'),
              ('B', '3', '7.8', True),
              ('D', 'xyz', 9.0),
              ('E', None))

    cat3 = cat(table3, missing=None)
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('B', '2', '3.4'),
                   ('B', '3', '7.8'),
                   ('D', 'xyz', 9.0),
                   ('E', None, None))
    ieq(expectation, cat3)

    # cat more than two tables?
    cat4 = cat(table1, table2, table3)
    expectation = (('foo', 'bar', 'baz'),
                   (1, 'A', None),
                   (2, 'B', None),
                   (None, 'C', True),
                   (None, 'D', False),
                   ('A', 1, 2),
                   ('B', '2', '3.4'),
                   ('B', '3', '7.8'),
                   ('D', 'xyz', 9.0),
                   ('E', None, None))
    ieq(expectation, cat4)


def test_cat_with_header():

    table1 = (('bar', 'foo'),
              ('A', 1),
              ('B', 2))

    table2 = (('bar', 'baz'),
              ('C', True),
              ('D', False))

    actual = cat(table1, header=['A', 'foo', 'B', 'bar', 'C'])
    expect = (('A', 'foo', 'B', 'bar', 'C'),
              (None, 1, None, 'A', None),
              (None, 2, None, 'B', None))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = cat(table1, table2, header=['A', 'foo', 'B', 'bar', 'C'])
    expect = (('A', 'foo', 'B', 'bar', 'C'),
              (None, 1, None, 'A', None),
              (None, 2, None, 'B', None),
              (None, None, None, 'C', None),
              (None, None, None, 'D', None))
    ieq(expect, actual)
    ieq(expect, actual)


def test_cat_empty():
    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))
    table2 = (('bar', 'baz'),)
    expect = (('foo', 'bar', 'baz'),
              (1, 'A', None),
              (2, 'B', None))
    actual = cat(table1, table2)
    ieq(expect, actual)


def test_cat_headerless():
    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))
    table2 = ()
    expect = table1  # basically does nothing
    actual = cat(table1, table2)
    ieq(expect, actual)


def test_cat_dupfields():
    table1 = (('foo', 'foo'),
              (1, 'A'),
              (2,),
              (3, 'B', True))

    # duplicate field names are matched positionally, in order, so the
    # second 'foo' column keeps its own values (see issue #561)
    actual = cat(table1)
    expect = (('foo', 'foo'),
              (1, 'A'),
              (2, None),
              (3, 'B'))
    ieq(expect, actual)

    table2 = (('foo', 'foo', 'bar'),
              (4, 'C', True),
              (5, 'D', False))
    actual = cat(table1, table2)
    expect = (('foo', 'foo', 'bar'),
              (1, 'A', None),
              (2, None, None),
              (3, 'B', None),
              (4, 'C', True),
              (5, 'D', False))
    ieq(expect, actual)


def test_cat_duplicate_columns_issue561():
    # concatenating two tables with non-unique column names must not copy
    # the first duplicate column's values into the later ones
    table1 = (('foo', 'header2', 'foo', 'bar'),
              ('1', '2', '3', '4'),
              ('5', '6', '7'),
              ('', '8', '9', '10'))
    table2 = (('foo', 'header2', 'foo', 'bar'),
              ('0', '2', '0', '0'),
              ('1', '1', '0'))
    actual = cat(table1, table2)
    expect = (('foo', 'header2', 'foo', 'bar'),
              ('1', '2', '3', '4'),
              ('5', '6', '7', None),
              ('', '8', '9', '10'),
              ('0', '2', '0', '0'),
              ('1', '1', '0', None))
    ieq(expect, actual)


def test_cat_duplicate_fields_in_later_tables():
    first = (("id", "amount"), (1, 10))
    second = (("amount", "id", "amount"), (20, 2, 5))
    third = (("id", "amount", "amount"), (3, 30, 7))

    expect = (("id", "amount", "amount"), (1, 10, "-"), (2, 20, 5), (3, 30, 7))
    ieq(expect, cat(first, second, third, missing="-"))


def test_cat_reordered_duplicate_fields_with_fixed_header():
    table = (("x", "y", "x", "y"), (1, 2, 3, 4), (5, 6))
    header = ("y", "x", "y", "y", "x")
    expected = (header, (2, 1, 4, "-", 3), (6, 5, "-", "-", "-"))
    ieq(expected, cat(table, header=header, missing="-"))


def test_cat_unhashable_field_names():
    first = ((["x"], "y"), (1, 2))
    second = (("y", ["x"], ["x"]), (3, 4, 5))
    expected = ((["x"], "y", ["x"]), (1, 2, None), (4, 3, 5))
    ieq(expected, cat(first, second))


def test_cat_reversed_header_comparisons():
    class Name(str):
        comparisons = 0
        __hash__ = str.__hash__

        def __eq__(self, other):
            Name.comparisons += 1
            return super().__eq__(other)

    size = 100
    names = tuple(Name(i) for i in range(size))
    values = tuple(range(size))
    first = (names, values)
    second = (names[::-1], values[::-1])
    assert list(iter(cat(first, second))) == [names, values, values]
    assert Name.comparisons < 10 * size


def test_stack_dupfields():
    table1 = (('foo', 'foo'),
              (1, 'A'),
              (2,),
              (3, 'B', True))

    actual = stack(table1)
    expect = (('foo', 'foo'),
              (1, 'A'),
              (2, None),
              (3, 'B'))
    ieq(expect, actual)

    table2 = (('foo', 'foo', 'bar'),
              (4, 'C', True),
              (5, 'D', False))
    actual = stack(table1, table2)
    expect = (('foo', 'foo'),
              (1, 'A'),
              (2, None),
              (3, 'B'),
              (4, 'C'),
              (5, 'D'))
    ieq(expect, actual)


def test_stack_headerless():
    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))
    table2 = ()
    expect = table1  # basically does nothing
    actual = stack(table1, table2)
    ieq(expect, actual)


def test_stack_leading_empty_tables():
    source = iter([("id", "name"), (1, "Ana"), (2,)])
    result = stack([], iter(()), source, [("x", "y"), (3, "Ben", "extra")], missing="-")
    ieq([("id", "name"), (1, "Ana"), (2, "-"), (3, "Ben")], result)


def test_stack_all_empty_tables():
    ieq([()], stack([], []))


def test_stack_explicit_empty_header():
    ieq([(), ()], stack([()], [("id",), (1,)]))


def test_addfield():
    table = (('foo', 'bar'),
             ('M', 12),
             ('F', 34),
             ('-', 56))

    result = addfield(table, 'baz', 42)
    expectation = (('foo', 'bar', 'baz'),
                   ('M', 12, 42),
                   ('F', 34, 42),
                   ('-', 56, 42))
    ieq(expectation, result)
    ieq(expectation, result)

    result = addfield(table, 'baz', lambda row: '%s,%s' % (row.foo, row.bar))
    expectation = (('foo', 'bar', 'baz'),
                   ('M', 12, 'M,12'),
                   ('F', 34, 'F,34'),
                   ('-', 56, '-,56'))
    ieq(expectation, result)
    ieq(expectation, result)

    result = addfield(table, 'baz', lambda rec: rec['bar'] * 2)
    expectation = (('foo', 'bar', 'baz'),
                   ('M', 12, 24),
                   ('F', 34, 68),
                   ('-', 56, 112))
    ieq(expectation, result)
    ieq(expectation, result)

    result = addfield(table, 'baz', expr('{bar} * 2'))
    expectation = (('foo', 'bar', 'baz'),
                   ('M', 12, 24),
                   ('F', 34, 68),
                   ('-', 56, 112))
    ieq(expectation, result)
    ieq(expectation, result)

    result = addfield(table, 'baz', 42, index=0)
    expectation = (('baz', 'foo', 'bar'),
                   (42, 'M', 12),
                   (42, 'F', 34),
                   (42, '-', 56))
    ieq(expectation, result)
    ieq(expectation, result)


def test_addfield_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar', 'baz'),)
    actual = addfield(table, 'baz', 42)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addfield_headerless():
    """When adding a field to a headerless table, implicitly add a header."""
    table = ()
    expect = (('foo',),)
    actual = addfield(table, 'foo', 1)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addfield_coalesce():
    table = (('foo', 'bar', 'baz', 'quux'),
             ('M', 12, 23, 44),
             ('F', None, 23, 11),
             ('-', None, None, 42))

    result = addfield(table, 'spong', coalesce('bar', 'baz', 'quux'))
    expect = (('foo', 'bar', 'baz', 'quux', 'spong'),
              ('M', 12, 23, 44, 12),
              ('F', None, 23, 11, 23),
              ('-', None, None, 42, 42))
    ieq(expect, result)
    ieq(expect, result)

    result = addfield(table, 'spong', coalesce(1, 2, 3))
    expect = (('foo', 'bar', 'baz', 'quux', 'spong'),
              ('M', 12, 23, 44, 12),
              ('F', None, 23, 11, 23),
              ('-', None, None, 42, 42))
    ieq(expect, result)
    ieq(expect, result)


def test_addfield_uneven_rows():
    table = (('foo', 'bar'),
             ('M',),
             ('F', 34),
             ('-', 56, 'spong'))
    result = addfield(table, 'baz', 42)
    expectation = (('foo', 'bar', 'baz'),
                   ('M', None, 42),
                   ('F', 34, 42),
                   ('-', 56, 42))
    ieq(expectation, result)
    ieq(expectation, result)


def test_addfield_dupfield():
    table = (('foo', 'foo'),
             ('M', 12),
             ('F', 34),
             ('-', 56))

    result = addfield(table, 'bar', 42)
    expectation = (('foo', 'foo', 'bar'),
                   ('M', 12, 42),
                   ('F', 34, 42),
                   ('-', 56, 42))
    ieq(expectation, result)
    ieq(expectation, result)


def test_addfields():
    table = (('foo', 'bar'),
             ('M', 12),
             ('F', 34),
             ('-', 56))

    result = addfields(table, [('baz', 42),
                               ('qux', lambda row: '%s,%s' % (row.foo, row.bar)),
                               ('fiz', lambda rec: rec['bar'] * 2, 0)])
    expectation = (('fiz', 'foo', 'bar', 'baz', 'qux'),
                   (24, 'M', 12, 42, 'M,12'),
                   (68, 'F', 34, 42, 'F,34'),
                   (112, '-', 56, 42, '-,56'))
    ieq(expectation, result)
    ieq(expectation, result)


def test_addfields_uneven_rows():
    table = (('foo', 'bar'),
             ('M',),
             ('F', 34),
             ('-', 56, 'spong'))

    result = addfields(table, [('baz', 42),
                               ('qux', 100),
                               ('qux', 200)])
    expectation = (('foo', 'bar', 'baz', 'qux', 'qux'),
                   ('M', None, 42, 100, 200),
                   ('F', 34, 42, 100, 200),
                   ('-', 56, 42, 100, 200))
    ieq(expectation, result)
    ieq(expectation, result)

    result = addfields(table, [('baz', 42),
                               ('qux', 100, 0),
                               ('qux', 200, 0)])
    expectation = (('qux', 'qux', 'foo', 'bar', 'baz'),
                   (200, 100, 'M', None, 42),
                   (200, 100, 'F', 34, 42),
                   (200, 100, '-', 56, 42))
    ieq(expectation, result)
    ieq(expectation, result)


def test_rowslice():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', 'xyz', 9.0),
             ('E', None))

    result = rowslice(table, 2)
    expectation = (('foo', 'bar', 'baz'),
                   ('A', 1, 2),
                   ('B', '2', '3.4'))
    ieq(expectation, result)

    result = rowslice(table, 1, 2)
    expectation = (('foo', 'bar', 'baz'),
                   ('B', '2', '3.4'))
    ieq(expectation, result)

    result = rowslice(table, 1, 5, 2)
    expectation = (('foo', 'bar', 'baz'),
                   ('B', '2', '3.4'),
                   ('D', 'xyz', 9.0))
    ieq(expectation, result)


@pytest.mark.parametrize('sliceargs,error', [
    ((1, 2, 3, 4), TypeError),
    ((1.5,), TypeError),
    ((-1,), ValueError),
    ((-1, 2), ValueError),
    ((0, -1), ValueError),
    ((0, 2, 0), ValueError),
    ((0, 2, -1), ValueError),
])
def test_rowslice_invalid(sliceargs, error):
    table = (('foo',), ('A',))
    with pytest.raises(error):
        rowslice(table, *sliceargs)


def test_rowslice_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = rowslice(table, 1, 2)
    ieq(expect, actual)


def test_rowslice_headerless():
    table = ()
    expect = ()
    actual = rowslice(table, 1, 2)
    ieq(expect, actual)


def test_head():

    table1 = (('foo', 'bar'),
              ('a', 1),
              ('b', 2),
              ('c', 5),
              ('d', 7),
              ('f', 42),
              ('f', 3),
              ('h', 90),
              ('k', 12),
              ('l', 77),
              ('q', 2))

    table2 = head(table1, 4)
    expect = (('foo', 'bar'),
              ('a', 1),
              ('b', 2),
              ('c', 5),
              ('d', 7))
    ieq(expect, table2)


def test_head_raises_stop_iteration_for_empty_table():
    table = iter(head([]))
    with pytest.raises(StopIteration):
        next(table)  # header


def test_head_raises_stop_iteration_for_header_only():
    table1 = (('foo', 'bar', 'baz'),)
    table = iter(head(table1))
    next(table)  # header
    with pytest.raises(StopIteration):
        next(table)


def test_tail():

    table1 = (('foo', 'bar'),
              ('a', 1),
              ('b', 2),
              ('c', 5),
              ('d', 7),
              ('f', 42),
              ('f', 3),
              ('h', 90),
              ('k', 12),
              ('l', 77),
              ('q', 2))

    table2 = tail(table1, 4)
    expect = (('foo', 'bar'),
              ('h', 90),
              ('k', 12),
              ('l', 77),
              ('q', 2))
    ieq(expect, table2)


def test_tail_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = tail(table)
    ieq(expect, actual)


def test_tail_headerless():
    table = ()
    expect = ()
    actual = tail(table)
    ieq(expect, actual)


@pytest.mark.parametrize('func', [head, tail])
@pytest.mark.parametrize(
    'n,error', [(-1, ValueError), (1.5, TypeError)]
)
def test_head_tail_invalid_row_count(func, n, error):
    table = (('foo', 'bar'), ('A', 1), ('B', 2))
    with pytest.raises(error):
        list(func(table, n))


def test_skipcomments():

    table1 = (('##aaa', 'bbb', 'ccc'),
              ('##mmm',),
              ('#foo', 'bar'),
              ('##nnn', 1),
              ('a', 1),
              ('b', 2))
    table2 = skipcomments(table1, '##')
    expect2 = (('#foo', 'bar'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_skipcomments_empty():

    table1 = (('##aaa', 'bbb', 'ccc'),
              ('##mmm',),
              ('#foo', 'bar'),
              ('##nnn', 1))
    table2 = skipcomments(table1, '##')
    expect2 = (('#foo', 'bar'),)
    ieq(expect2, table2)


def test_annex():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2),
              ('F', 1))
    table2 = (('foo', 'baz'),
              ('B', 3),
              ('D', 10))
    expect = (('foo', 'bar', 'foo', 'baz'),
              ('A', 9, 'B', 3),
              ('C', 2, 'D', 10),
              ('F', 1, None, None))
    actual = annex(table1, table2)
    ieq(expect, actual)
    ieq(expect, actual)

    expect21 = (('foo', 'baz', 'foo', 'bar'),
                ('B', 3, 'A', 9),
                ('D', 10, 'C', 2),
                (None, None, 'F', 1))
    actual21 = annex(table2, table1)
    ieq(expect21, actual21)
    ieq(expect21, actual21)


def test_annex_uneven_rows():

    table1 = (('foo', 'bar'),
              ('A', 9, True),
              ('C', 2),
              ('F',))
    table2 = (('foo', 'baz'),
              ('B', 3),
              ('D', 10))
    expect = (('foo', 'bar', 'foo', 'baz'),
              ('A', 9, 'B', 3),
              ('C', 2, 'D', 10),
              ('F', None, None, None))
    actual = annex(table1, table2)
    ieq(expect, actual)
    ieq(expect, actual)


def test_annex_headerless():
    table1 = (('foo', 'bar'),
              ('C', 2))
    table2 = ()  # does nothing
    expect = table1
    actual = annex(table1, table2)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addrownumbers():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2),
              ('F', 1))

    expect = (('row', 'foo', 'bar'),
              (1, 'A', 9),
              (2, 'C', 2),
              (3, 'F', 1))
    actual = addrownumbers(table1)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addrownumbers_field_name():

    table1 = (('foo', 'bar'),
              ('A', 9),
              ('C', 2))

    expect = (('id', 'foo', 'bar'),
              (1, 'A', 9),
              (2, 'C', 2))
    actual = addrownumbers(table1, field='id')
    ieq(expect, actual)
    ieq(expect, actual)


def test_addrownumbers_headerless():
    """Adds a column row if there is none."""
    table = ()
    expect = (('id',),)
    actual = addrownumbers(table, field='id')
    ieq(expect, actual)
    ieq(expect, actual)


def test_addcolumn():

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2))

    col = [True, False]

    expect2 = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('B', 2, False))
    table2 = addcolumn(table1, 'baz', col)
    ieq(expect2, table2)
    ieq(expect2, table2)

    # test short column
    table3 = (('foo', 'bar'),
              ('A', 1),
              ('B', 2),
              ('C', 2))
    expect4 = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('B', 2, False),
               ('C', 2, None))
    table4 = addcolumn(table3, 'baz', col)
    ieq(expect4, table4)

    # test short table
    col = [True, False, False]
    expect5 = (('foo', 'bar', 'baz'),
               ('A', 1, True),
               ('B', 2, False),
               (None, None, False))
    table5 = addcolumn(table1, 'baz', col)
    ieq(expect5, table5)


def test_empty_addcolumn():

    table1 = empty()
    table2 = addcolumn(table1, 'foo', ['A', 'B'])
    table3 = addcolumn(table2, 'bar', [1, 2])
    expect = (('foo', 'bar'),
              ('A', 1),
              ('B', 2))
    ieq(expect, table3)
    ieq(expect, table3)


def test_addcolumn_headerless():
    """Adds a header row if none exists."""
    table1 = ()
    expect = (('foo',),
              ('A',),
              ('B',))
    actual = addcolumn(table1, 'foo', ['A', 'B'])
    ieq(expect, actual)
    ieq(expect, actual)


def test_addfieldusingcontext():

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 4),
              ('C', 5),
              ('D', 9))

    expect = (('foo', 'bar', 'baz', 'quux'),
              ('A', 1, None, 3),
              ('B', 4, 3, 1),
              ('C', 5, 1, 4),
              ('D', 9, 4, None))

    def upstream(prv, cur, nxt):
        if prv is None:
            return None
        else:
            return cur.bar - prv.bar

    def downstream(prv, cur, nxt):
        if nxt is None:
            return None
        else:
            return nxt.bar - cur.bar

    table2 = addfieldusingcontext(table1, 'baz', upstream)
    table3 = addfieldusingcontext(table2, 'quux', downstream)
    ieq(expect, table3)
    ieq(expect, table3)

def test_addfieldusingcontext_stateful():

    table1 = (('foo', 'bar'),
              ('A', 1),
              ('B', 4),
              ('C', 5),
              ('D', 9))

    expect = (('foo', 'bar', 'baz', 'quux'),
              ('A', 1, 1, 5),
              ('B', 4, 5, 10),
              ('C', 5, 10, 19),
              ('D', 9, 19, 19))

    def upstream(prv, cur, nxt):
        if prv is None:
            return cur.bar
        else:
            return cur.bar + prv.baz

    def downstream(prv, cur, nxt):
        if nxt is None:
            return prv.quux
        elif prv is None:
            return nxt.bar + cur.bar
        else:
            return nxt.bar + prv.quux

    table2 = addfieldusingcontext(table1, 'baz', upstream)
    table3 = addfieldusingcontext(table2, 'quux', downstream)
    ieq(expect, table3)
    ieq(expect, table3)


def test_addfieldusingcontext_uneven_rows():
    table = [("amount", "note"), (3,), (4, "x", 99), (5, "y")]

    def running_total(prv, cur, nxt):
        return cur.amount + (prv.total if prv is not None else 0)

    actual = addfieldusingcontext(table, "total", running_total)
    expected = [("amount", "note", "total"), (3, None, 3), (4, "x", 7), (5, "y", 12)]
    assert list(actual) == expected
    assert list(actual) == expected


def test_addfieldusingcontext_iterator_header():
    table = [iter(["amount"]), (3,)]
    actual = addfieldusingcontext(table, "double", lambda prv, cur, nxt: cur.amount * 2)
    assert list(iter(actual)) == [("amount", "double"), (3, 6)]


def test_addfieldusingcontext_empty():
    table = empty()
    expect = (('foo',),)

    def query(prv, cur, nxt):
        return 0

    actual = addfieldusingcontext(table, 'foo', query)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addfieldusingcontext_headerless():
    table = ()
    expect = (('foo',),)

    def query(prv, cur, nxt):
        return 0

    actual = addfieldusingcontext(table, 'foo', query)
    ieq(expect, actual)
    ieq(expect, actual)


def test_movefield():

    table1 = (('foo', 'bar', 'baz'),
              (1, 'A', True),
              (2, 'B', False))

    expect = (('bar', 'foo', 'baz'),
              ('A', 1, True),
              ('B', 2, False))

    actual = movefield(table1, 'bar', 0)
    ieq(expect, actual)
    ieq(expect, actual)

    actual = movefield(table1, 'foo', 1)
    ieq(expect, actual)
    ieq(expect, actual)


def test_movefield_duplicate_field_names():

    table1 = (('foo', 'bar', 'foo'),
              (1, 'A', True),
              (2, 'B', False))

    expect = (('foo', 'foo', 'bar'),
              (1, True, 'A'),
              (2, False, 'B'))

    actual = movefield(table1, 'foo', 0)
    ieq(expect, actual)
    ieq(expect, actual)


def test_movefield_mixed_type_field_names():

    table1 = (('foo', '1', 1),
              ('A', 'B', 'C'))

    expect = ((1, 'foo', '1'),
              ('C', 'A', 'B'))

    actual = movefield(table1, 1, 0)
    ieq(expect, actual)
    ieq(expect, actual)


def test_movefield_by_index():

    table1 = (('foo', 'bar', 'baz'),
              (1, 'A', True),
              (2, 'B', False))

    expect = (('bar', 'baz', 'foo'),
              ('A', True, 1),
              ('B', False, 2))

    actual = movefield(table1, 0, 2)
    ieq(expect, actual)
    ieq(expect, actual)


def test_movefield_by_negative_index():

    table1 = (('foo', 'bar', 'baz'),
              (1, 'A', True),
              (2, 'B', False))

    expect = (('baz', 'foo', 'bar'),
              (True, 1, 'A'),
              (False, 2, 'B'))

    actual = movefield(table1, -1, 0)
    ieq(expect, actual)
    ieq(expect, actual)

    with pytest.raises(FieldSelectionError):
        list(movefield(table1, -4, 0))


def test_movefield_iterable_header():

    # a header that can be iterated but not indexed by position
    table1 = (OrderedDict([('foo', None), ('bar', None)]),
              (1, 'A'),
              (2, 'B'))

    expect = (('bar', 'foo'),
              ('A', 1),
              ('B', 2))

    actual = movefield(table1, 'bar', 0)
    ieq(expect, actual)
    ieq(expect, actual)


def test_addcolumn_accepts_iterable_header():
    source = [iter(['id', 'amount']), ['a', 2]]
    result = addcolumn(source, 'region', ['east'], index=0)
    ieq([('region', 'id', 'amount'), ('east', 'a', 2)], result)


def test_addcolumn_preserves_row_equal_to_missing():
    missing = ('a', 2)
    source = [('id', 'amount'), ['a', 2]]
    result = addcolumn(source, 'region', ['east', 'west'], missing=missing)
    ieq([('id', 'amount', 'region'), ('a', 2, 'east'), (missing, missing, 'west')], result)


def test_addcolumn_keeps_values_in_their_header_column():
    source = [('id', 'amount'), ('a',), ('b', 42), ('c', 30, 'extra')]
    result = addcolumn(source, 'region', ['east', 'west', 'north'], missing='NA')
    ieq([('id', 'amount', 'region'), ('a', 'NA', 'east'),
         ('b', 42, 'west'), ('c', 30, 'north')], result)

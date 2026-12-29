import pytest

import petl as etl
from petl.errors import FieldSelectionError
from petl.test.helpers import ieq
from petl.transform.headers import (
    extendheader,
    prefixheader,
    pushheader,
    rename,
    setheader,
    skip,
    sortheader,
    suffixheader,
)
from petl.util import fieldnames


def test_setheader():

    table1 = (('foo', 'bar'),
              ('a', 1),
              ('b', 2))
    table2 = setheader(table1, ['foofoo', 'barbar'])
    expect2 = (('foofoo', 'barbar'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_setheader_iterator():
    consumed = []

    def header():
        for field in ('new_foo', 'new_bar'):
            consumed.append(field)
            yield field

    table = setheader([('foo', 'bar'), ('a', 1)], header())
    assert consumed == []
    first = iter(table)
    second = iter(table)
    assert consumed == []
    assert next(first) == ('new_foo', 'new_bar')
    assert next(second) == ('new_foo', 'new_bar')
    assert list(first) == [('a', 1)]
    assert list(second) == [('a', 1)]
    ieq([('new_foo', 'new_bar'), ('a', 1)], table)
    assert consumed == ['new_foo', 'new_bar']


def test_setheader_callable():

    table1 = (('foo', 'Bar'),
              ('a', 1),
              ('b', 2))
    table2 = setheader(table1, lambda field: field.upper())
    expect2 = (('FOO', 'BAR'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_setheader_callable_method():

    table1 = setheader((('foo', 'Bar'),
                        ('a', 1)),
                       lambda field: field.upper())
    table2 = table1.setheader(lambda field: field.lower())
    expect2 = (('foo', 'bar'),
               ('a', 1))
    ieq(expect2, table2)


def test_setheader_callable_iterable():

    class CallableHeader:

        def __iter__(self):
            return iter(('new_foo', 'new_bar'))

        def __call__(self, field):
            raise AssertionError('callable iterable should remain a header')

    table1 = (('foo', 'bar'),
              ('a', 1))
    table2 = setheader(table1, CallableHeader())
    expect2 = (('new_foo', 'new_bar'),
               ('a', 1))
    ieq(expect2, table2)


def test_setheader_empty():

    table1 = (('foo', 'bar'),)
    table2 = setheader(table1, ['foofoo', 'barbar'])
    expect2 = (('foofoo', 'barbar'),)
    ieq(expect2, table2)


def test_setheader_headerless():
    table = []
    actual = setheader(table, ['foo', 'bar'])
    expect = [('foo', 'bar')]
    ieq(expect, actual)


def test_extendheader():

    table1 = (('foo',),
              ('a', 1, True),
              ('b', 2, False))
    table2 = extendheader(table1, ['bar', 'baz'])
    expect2 = (('foo', 'bar', 'baz'),
               ('a', 1, True),
               ('b', 2, False))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_extendheader_empty():

    table1 = (('foo',),)
    table2 = extendheader(table1, ['bar', 'baz'])
    expect2 = (('foo', 'bar', 'baz'),)
    ieq(expect2, table2)


def test_extendheader_headerless():
    table = []
    actual = extendheader(table, ['foo', 'bar'])
    expect = [('foo', 'bar')]
    ieq(expect, actual)
    ieq(expect, actual)


def test_pushheader():

    table1 = (('a', 1),
              ('b', 2))
    table2 = pushheader(table1, ['foo', 'bar'])
    expect2 = (('foo', 'bar'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_pushheader_empty():

    table1 = (('a', 1),)
    table2 = pushheader(table1, ['foo', 'bar'])
    expect2 = (('foo', 'bar'),
               ('a', 1))
    ieq(expect2, table2)

    table1 = tuple()
    table2 = pushheader(table1, ['foo', 'bar'])
    expect2 = (('foo', 'bar'),)
    ieq(expect2, table2)

    table1 = tuple()
    table2 = pushheader(table1, 'foo', 'bar')
    expect2 = (('foo', 'bar'),)
    ieq(expect2, table2)


def test_pushheader_headerless():
    table = []
    actual = pushheader(table, ['foo', 'bar'])
    expect = [('foo', 'bar')]
    ieq(expect, actual)
    ieq(expect, actual)


def test_pushheader_positional():

    table1 = (('a', 1),
              ('b', 2))
    # positional arguments instead of list
    table2 = pushheader(table1, 'foo', 'bar')
    expect2 = (('foo', 'bar'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?

    # test with many fields
    table1 = (('a', 1, 11, 111, 1111),
              ('b', 2, 22, 222, 2222))
    # positional arguments instead of list
    table2 = pushheader(table1, 'foo', 'bar', 'foo1', 'foo2', 'foo3')
    expect2 = (('foo', 'bar', 'foo1', 'foo2', 'foo3'),
               ('a', 1, 11, 111, 1111),
               ('b', 2, 22, 222, 2222))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?

    # test with too few fields in header
    table1 = (('a', 1, 11, 111, 1111),
              ('b', 2, 22, 222, 2222))
    # positional arguments instead of list
    table2 = pushheader(table1, 'foo', 'bar', 'foo1', 'foo2')
    expect2 = (('foo', 'bar', 'foo1', 'foo2'),
               ('a', 1, 11, 111, 1111),
               ('b', 2, 22, 222, 2222))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?

    # test with too many fields in header
    table1 = (('a', 1, 11, 111, 1111),
              ('b', 2, 22, 222, 2222))
    # positional arguments instead of list
    table2 = pushheader(table1, 'foo', 'bar', 'foo1', 'foo2', 'foo3', 'foo4')
    expect2 = (('foo', 'bar', 'foo1', 'foo2', 'foo3', 'foo4'),
               ('a', 1, 11, 111, 1111),
               ('b', 2, 22, 222, 2222))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_skip():

    table1 = (('#aaa', 'bbb', 'ccc'),
              ('#mmm',),
              ('foo', 'bar'),
              ('a', 1),
              ('b', 2))
    table2 = skip(table1, 2)
    expect2 = (('foo', 'bar'),
               ('a', 1),
               ('b', 2))
    ieq(expect2, table2)
    ieq(expect2, table2)  # can iterate twice?


def test_skip_empty():

    table1 = (('#aaa', 'bbb', 'ccc'),
              ('#mmm',),
              ('foo', 'bar'))
    table2 = skip(table1, 2)
    expect2 = (('foo', 'bar'),)
    ieq(expect2, table2)


@pytest.mark.parametrize(
    'n,error', [(-1, ValueError), (1.5, TypeError)]
)
def test_skip_invalid_row_count(n, error):
    table = (('foo', 'bar'), ('A', 1), ('B', 2))
    with pytest.raises(error):
        list(skip(table, n))


def test_skip_headerless():
    table = []
    actual = skip(table, 2)
    expect = []
    ieq(expect, actual)


@pytest.mark.parametrize('n', [0, 1, 2, 3, 4, 10])
def test_skiplast(n):
    table = [('foo', 'bar'), ('a', 1), ('b', 2), ('footer',)]
    result = etl.skiplast(table, n)
    expected = table[:len(table) - n] if n < len(table) else []
    ieq(expected, result)
    ieq(expected, result)
    ieq(expected, etl.wrap(table).skiplast(n))


def test_skiplast_empty():
    ieq([], etl.skiplast([], 2))


def test_skiplast_streams_single_pass_input():
    source = iter(range(100))
    result = iter(etl.skiplast(source, 2))
    assert next(result) == 0
    # Only the emitted row and two pending rows have been consumed.
    assert next(source) == 3


@pytest.mark.parametrize('n, error', [(-1, ValueError), (1.5, TypeError)])
def test_skiplast_invalid_count(n, error):
    with pytest.raises(error):
        list(etl.skiplast([('foo',), ('bar',)], n))


def test_rename():

    table = (('foo', 'bar'),
             ('M', 12),
             ('F', 34),
             ('-', 56))

    result = rename(table, 'foo', 'foofoo')
    assert fieldnames(result) == ('foofoo', 'bar')

    result = rename(table, 0, 'foofoo')
    assert fieldnames(result) == ('foofoo', 'bar')

    result = rename(table, {'foo': 'foofoo', 'bar': 'barbar'})
    assert fieldnames(result) == ('foofoo', 'barbar')

    result = rename(table, {0: 'baz', 1: 'quux'})
    assert fieldnames(result) == ('baz', 'quux')

    result = rename(table)
    result['foo'] = 'spong'
    assert fieldnames(result) == ('spong', 'bar')


def test_rename_strict():

    table = (('foo', 'bar'),
             ('M', 12),
             ('F', 34),
             ('-', 56))

    result = rename(table, 'baz', 'quux')
    try:
        fieldnames(result)
    except FieldSelectionError:
        pass
    else:
        assert False, 'exception expected'

    result = rename(table, 2, 'quux')
    try:
        fieldnames(result)
    except FieldSelectionError:
        pass
    else:
        assert False, 'exception expected'

    result = rename(table, 'baz', 'quux', strict=False)
    assert fieldnames(result) == ('foo', 'bar')
    result = rename(table, 2, 'quux', strict=False)
    assert fieldnames(result) == ('foo', 'bar')


def test_rename_empty():
    table = (('foo', 'bar'),)
    expect = (('foofoo', 'bar'),)
    actual = rename(table, 'foo', 'foofoo')
    ieq(expect, actual)


def test_rename_headerless():
    table = []
    with pytest.raises(FieldSelectionError):
        for i in rename(table, 'foo', 'foofoo'):
            pass


def test_prefixheader():

    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))

    expect = (('pre_foo', 'pre_bar'),
              (1, 'A'),
              (2, 'B'))

    actual = prefixheader(table1, 'pre_')
    ieq(expect, actual)
    ieq(expect, actual)


def test_prefixheader_headerless():
    table = []
    actual = prefixheader(table, 'pre_')
    expect = []
    ieq(expect, actual)


def test_suffixheader():

    table1 = (('foo', 'bar'),
              (1, 'A'),
              (2, 'B'))

    expect = (('foo_suf', 'bar_suf'),
              (1, 'A'),
              (2, 'B'))

    actual = suffixheader(table1, '_suf')
    ieq(expect, actual)
    ieq(expect, actual)


def test_suffixheader_headerless():
    table = []
    actual = suffixheader(table, '_suf')
    expect = []
    ieq(expect, actual)


def test_sortheaders():
    table1 = (
        ('id', 'foo', 'bar', 'baz'),
        ('a', 1, 2, 3),
        ('b', 4, 5, 6))

    expect = (
        ('bar', 'baz', 'foo', 'id'),
        (2, 3, 1, 'a'),
        (5, 6, 4, 'b'),
    )

    actual = sortheader(table1)
    ieq(expect, actual)


def test_sortheaders_reverse():
    table1 = (
        ('id', 'foo', 'bar', 'baz'),
        ('a', 1, 2, 3),
        ('b', 4, 5, 6))

    expect = (
        ('id', 'foo', 'baz', 'bar'),
        ('a', 1, 3, 2),
        ('b', 4, 6, 5),
    )

    actual = sortheader(table1, reverse=True)
    ieq(expect, actual)


def test_sortheaders_duplicate_headers():
    """ Failing test case provided in sortheader()
    with duplicate column names overlays values #392 """
    table1 = (
        ('id', 'foo', 'foo', 'foo'),
        ('a', 1, 2, 3),
        ('b', 4, 5, 6))

    expect = (
        ('foo', 'foo', 'foo', 'id'),
        (1, 2, 3, 'a'),
        (4, 5, 6, 'b'),
    )

    actual = sortheader(table1)
    ieq(expect, actual)


def test_sortheader_headerless():
    table = []
    actual = sortheader(table)
    expect = []
    ieq(expect, actual)

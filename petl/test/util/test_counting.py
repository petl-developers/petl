import pickle

import pytest

from petl.errors import FieldSelectionError
from petl.io.json import fromdicts
from petl.test.helpers import eq_, ieq
from petl.util.counting import (
    nrows,
    parsecounter,
    parsecounts,
    rowlengths,
    stringpatterns,
    typecounts,
    valuecount,
    valuecounter,
    valuecounts,
)


def test_nrows():
    table = (('foo', 'bar'), ('a', 1), ('b',))
    actual = nrows(table)
    expect = 2
    eq_(expect, actual)


def test_valuecount():

    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 7))
    n, f = valuecount(table, 'foo', 'b')
    eq_(2, n)
    eq_(2./3, f)


def test_valuecounter():

    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 7))
    actual = valuecounter(table, 'foo')
    expect = {'b': 2, 'a': 1}
    eq_(expect, actual)


def test_valuecounter_shortrows():

    table = (('foo', 'bar'), ('a', 7), ('b',), ('b', 7))
    actual = valuecounter(table, 'foo')
    expect = {'b': 2, 'a': 1}
    eq_(expect, actual)
    actual = valuecounter(table, 'bar')
    expect = {7: 2, None: 1}
    eq_(expect, actual)
    actual = valuecounter(table, 'foo', 'bar')
    expect = {('a', 7): 1, ('b', None): 1, ('b', 7): 1}
    eq_(expect, actual)


def test_valuecounter_single_tuple_field():

    # passing a tuple or list of fields as a single argument is supported
    # like values() does, not only via unpacking (#641)
    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 7))
    actual = valuecounter(table, ('foo', 'bar'))
    expect = {('a', 1): 1, ('b', 2): 1, ('b', 7): 1}
    eq_(expect, actual)
    actual = valuecounter(table, ['foo', 'bar'])
    eq_(expect, actual)


def test_valuecounts_single_tuple_field():

    # counts are distinct so most_common()'s ordering is deterministic on
    # Python 2, where Counter does not preserve insertion order
    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 2), ('c', 3),
             ('c', 3), ('c', 3))
    actual = valuecounts(table, ('foo', 'bar'))
    expect = (('foo', 'bar', 'count', 'frequency'),
              ('c', 3, 3, 3./6),
              ('b', 2, 2, 2./6),
              ('a', 1, 1, 1./6))
    ieq(expect, actual)
    ieq(expect, actual)
    actual = valuecounts(table, ['foo', 'bar'])
    ieq(expect, actual)


def test_valuecounts_nested_field_selection_raises():

    # a tuple or list nested inside the single tuple argument names no field;
    # valuecounts() must reject it like valuecounter() does, not unwrap it
    # once and yield a malformed table (#641)
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    with pytest.raises(FieldSelectionError):
        list(valuecounts(table, (('foo', 'bar'),)))
    with pytest.raises(FieldSelectionError):
        list(valuecounts(table, [['foo', 'bar']]))


def test_valuecounts():

    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 7))
    actual = valuecounts(table, 'foo')
    expect = (('foo', 'count', 'frequency'), ('b', 2, 2./3), ('a', 1, 1./3))
    ieq(expect, actual)
    ieq(expect, actual)


def test_valuecounts_shortrows():

    table = (('foo', 'bar'),
             ('a', True),
             ('x', True),
             ('b',),
             ('b', True),
             ('c', False),
             ('z', False))
    actual = valuecounts(table, 'bar')
    expect = (('bar', 'count', 'frequency'),
              (True, 3, 3./6),
              (False, 2, 2./6),
              (None, 1, 1./6))
    ieq(expect, actual)
    ieq(expect, actual)


def test_valuecounts_multifields():

    table = (('foo', 'bar', 'baz'),
             ('a', True, .12),
             ('a', True, .17),
             ('b', False, .34),
             ('b', False, .44),
             ('b',),
             ('b', False, .56))
    actual = valuecounts(table, 'foo', 'bar')
    expect = (('foo', 'bar', 'count', 'frequency'),
              ('b', False, 3, 3./6),
              ('a', True, 2, 2./6),
              ('b', None, 1, 1./6))
    ieq(expect, actual)
    ieq(expect, actual)


def test_valuecounts_field_index():

    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('b', 2))
    expect = (('foo', 'count', 'frequency'), ('b', 2, 2./3), ('a', 1, 1./3))
    ieq(expect, valuecounts(table, 0))
    ieq(expect, valuecounts(table, -2))
    expect = (('foo', 'bar', 'count', 'frequency'),
              ('b', 2, 2, 2./3),
              ('a', 1, 1, 1./3))
    ieq(expect, valuecounts(table, 'foo', 1))
    ieq(expect, valuecounts(table, [0, 1]))
    ieq(expect, valuecounts(iter(table), 0, 1))


def test_rowlengths():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', 'xyz', 9.0),
             ('E', None),
             ('F', 9))
    actual = rowlengths(table)
    expect = (('length', 'count'), (3, 3), (2, 2), (4, 1))
    ieq(expect, actual)


def test_typecounts():

    table = (('foo', 'bar', 'baz'),
             (b'A', 1, 2.),
             (b'B', '2', 3.4),
             ('B', '3', 7.8, True),
             (b'D', 'xyz', 9.0),
             (b'E', 42))

    actual = typecounts(table, 'foo')
    expect = (('type', 'count', 'frequency'),
              ('bytes', 4, 4./5),
              ('str', 1, 1./5))
    ieq(expect, actual)

    actual = typecounts(table, 'bar')
    expect = (('type', 'count', 'frequency'),
              ('str', 3, 3./5),
              ('int', 2, 2./5))
    ieq(expect, actual)

    actual = typecounts(table, 'baz')
    expect = (('type', 'count', 'frequency'),
              ('float', 4, 4./5),
              ('NoneType', 1, 1./5))
    ieq(expect, actual)


def test_parsecounts():

    table = (('foo', 'bar', 'baz'),
             ('A', 'aaa', 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', '3.7', 9.0),
             ('E', 42))

    actual = parsecounts(table, 'bar')
    expect = (('type', 'count', 'errors'), ('float', 3, 1), ('int', 2, 2))
    ieq(expect, actual)


def test_stringpatterns():

    table = (('foo', 'bar'),
             ('Mr. Foo', '123-1254'),
             ('Mrs. Bar', '234-1123'),
             ('Mr. Spo', '123-1254'),
             ('Mr. Baz', '321 1434'),
             ('Mrs. Baz', '321 1434'),
             ('Mr. Quux', '123-1254-XX'))

    actual = stringpatterns(table, 'foo')
    expect = (('pattern', 'count', 'frequency'),
              ('Aa. Aaa', 3, 3./6),
              ('Aaa. Aaa', 2, 2./6),
              ('Aa. Aaaa', 1, 1./6))
    ieq(expect, actual)

    actual = stringpatterns(table, 'bar')
    expect = (('pattern', 'count', 'frequency'),
              ('999-9999', 3, 3./6),
              ('999 9999', 2, 2./6),
              ('999-9999-AA', 1, 1./6))
    ieq(expect, actual)


@pytest.mark.parametrize('profile, args, header, before, after', [
    (rowlengths, (), ('length', 'count'), (1, 1), (1, 2)),
    (stringpatterns, ('code',), ('pattern', 'count', 'frequency'),
     ('A9', 1, 1.0), ('A9', 2, 1.0)),
])
def test_profile_reflects_source_changes(profile, args, header, before, after):
    source = [('code',)]
    view = profile(source, *args)
    ieq([header], view)
    source.append(('A1',))
    ieq([header, before], view)
    source.append(('B2',))
    ieq([header, after], view)


@pytest.mark.parametrize('profile, args, expected', [
    (rowlengths, (), [('length', 'count'), (2, 1)]),
    (stringpatterns, ('code',), [('pattern', 'count', 'frequency'), ('A9', 1, 1.)]),
])
@pytest.mark.parametrize('one_shot', [False, True])
def test_profile_pickle_contains_only_aggregate_rows(profile, args, expected, one_shot):
    records = [{'code': 'A1', 'unused': 'unprofiled-source-value'}]
    rows = (r for r in records) if one_shot else records
    source = fromdicts(rows, header=['code', 'unused'])
    encoded = pickle.dumps(profile(source, *args))
    assert b'unprofiled-source-value' not in encoded
    restored = pickle.loads(encoded)
    ieq(expected, restored)
    ieq(expected, restored)


@pytest.mark.parametrize('error_type', [KeyboardInterrupt, SystemExit, GeneratorExit])
@pytest.mark.parametrize('as_table', [False, True])
def test_parser_process_control_exceptions(error_type, as_table):
    observed = []
    error = error_type('stop profiling')

    def parser(value):
        observed.append(value)
        if value == 'stop':
            raise error
        return int(value)

    table = [['amount'], ['1'], ['stop'], ['3']]
    with pytest.raises(error_type) as caught:
        if as_table:
            list(parsecounts(table, 'amount', parsers={'custom': parser}))
        else:
            parsecounter(table, 'amount', parsers={'custom': parser})
    assert caught.value is error
    eq_(['1', 'stop'], observed)


def test_parser_ordinary_exceptions_are_counted():
    class ParseError(Exception):
        pass

    def parser(value):
        if value == 'invalid':
            raise ParseError('invalid amount')
        return int(value)

    table = [['amount'], ['1'], ['invalid'], ['3'], [4]]
    counter, errors = parsecounter(table, 'amount', parsers={'custom': parser})
    eq_({'custom': 2}, counter)
    eq_({'custom': 1}, errors)


@pytest.mark.parametrize(
    ('field', 'value'),
    [('foo', 'x'), (0, 'x'), (('foo', 'bar'), ('x', 1))],
)
def test_valuecount_without_data_rows(field, value):
    table = [('foo', 'bar')]
    assert valuecount(table, field, value) == (0, 0.0)


def test_valuecount_empty_data_validates_field():
    with pytest.raises(FieldSelectionError):
        valuecount([('foo',)], 'missing', 'x')

import operator
from collections import OrderedDict

import pytest

from petl.errors import FieldSelectionError
from petl.test.helpers import eq_, ieq
from petl.transform.reductions import (
    Conflict,
    aggregate,
    fold,
    groupcountdistinctvalues,
    groupselectmax,
    groupselectmin,
    merge,
    mergeduplicates,
    rowreduce,
)
from petl.util import header, strjoin


def test_rowreduce():
    
    table1 = (('foo', 'bar'),
              ('a', 3),
              ('a', 7),
              ('b', 2),
              ('b', 1),
              ('b', 9),
              ('c', 4))
    
    def sumbar(key, rows):
        return [key, sum(row[1] for row in rows)]
        
    table2 = rowreduce(table1, key='foo', reducer=sumbar, 
                       header=['foo', 'barsum'])
    expect2 = (('foo', 'barsum'),
               ('a', 10),
               ('b', 12),
               ('c', 4))
    ieq(expect2, table2)
    

def test_rowreduce_fieldnameaccess():
    
    table1 = (('foo', 'bar'),
              ('a', 3),
              ('a', 7),
              ('b', 2),
              ('b', 1),
              ('b', 9),
              ('c', 4))
    
    def sumbar(key, records):
        return [key, sum([rec['bar'] for rec in records])]
        
    table2 = rowreduce(table1, key='foo', reducer=sumbar, 
                       header=['foo', 'barsum'])
    expect2 = (('foo', 'barsum'),
               ('a', 10),
               ('b', 12),
               ('c', 4))
    ieq(expect2, table2)
    

def test_rowreduce_more():
    
    table1 = (('foo', 'bar'),
              ('aa', 3),
              ('aa', 7),
              ('bb', 2),
              ('bb', 1),
              ('bb', 9),
              ('cc', 4))
    
    def sumbar(key, records):
        return [key, sum(rec['bar'] for rec in records)]
        
    table2 = rowreduce(table1, key='foo', reducer=sumbar, 
                       header=['foo', 'barsum'])
    expect2 = (('foo', 'barsum'),
               ('aa', 10),
               ('bb', 12),
               ('cc', 4))
    ieq(expect2, table2)
    

def test_rowreduce_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    reducer = lambda key, rows: (key, [r[0] for r in rows])
    actual = rowreduce(table, key='foo', reducer=reducer, 
                       header=('foo', 'bar'))
    ieq(expect, actual)


def test_aggregate_simple():
    
    table1 = (('foo', 'bar', 'baz'),
              ('a', 3, True),
              ('a', 7, False),
              ('b', 2, True),
              ('b', 2, False),
              ('b', 9, False),
              ('c', 4, True))

    # simplest signature - aggregate whole rows
    table2 = aggregate(table1, 'foo', len)
    expect2 = (('foo', 'value'),
               ('a', 2),
               ('b', 3),
               ('c', 1))
    ieq(expect2, table2)
    ieq(expect2, table2)

    # next simplest signature - aggregate single field
    table3 = aggregate(table1, 'foo', sum, 'bar')
    expect3 = (('foo', 'value'),
               ('a', 10),
               ('b', 13),
               ('c', 4))
    ieq(expect3, table3)
    ieq(expect3, table3)
    
    # alternative signature for simple aggregation
    table4 = aggregate(table1, key=('foo', 'bar'), aggregation=list, 
                       value=('bar', 'baz'))
    expect4 = (('foo', 'bar', 'value'),
               ('a', 3, [(3, True)]),
               ('a', 7, [(7, False)]),
               ('b', 2, [(2, True), (2, False)]),
               ('b', 9, [(9, False)]),
               ('c', 4, [(4, True)]))
    ieq(expect4, table4)
    ieq(expect4, table4)
    
    table5 = aggregate(table1, 'foo', len, field='nrows')
    expect5 = (('foo', 'nrows'),
               ('a', 2),
               ('b', 3),
               ('c', 1))
    ieq(expect5, table5)
    ieq(expect5, table5)


def test_aggregate_simple_key_is_None():

    table1 = (('foo', 'bar', 'baz'),
              ('a', 3, True),
              ('a', 7, False),
              ('b', 2, True),
              ('b', 2, False),
              ('b', 9, False),
              ('c', 4, True))

    # simplest signature - aggregate whole rows
    table2 = aggregate(table1, None, len)
    expect2 = (('value',), (6,))
    ieq(expect2, table2)
    ieq(expect2, table2)

    # next simplest signature - aggregate single field
    table3 = aggregate(table1, None, sum, 'bar')
    expect3 = (('value',), (27,))
    ieq(expect3, table3)
    ieq(expect3, table3)

    # alternative signature for simple aggregation
    table4 = aggregate(table1, key=None, aggregation=list,
                       value=('bar', 'baz'))
    expect4 = (('value',),
               ( [(3, True), (7, False),
                 (2, True), (2, False), (9, False),
                 (4, True)],),)

    ieq(expect4, table4)
    ieq(expect4, table4)

    table5 = aggregate(table1, None, len, field='nrows')
    expect5 = (('nrows',), (6,))
    ieq(expect5, table5)
    ieq(expect5, table5)

def test_aggregate_simple_whole_records():
    table = (('foo', 'bar'), ('a', 3), ('b', 7))

    def aggregation(rows):
        return sum(row['bar'] for row in rows)

    actual = aggregate(table, None, aggregation)
    expect = (('value',), (10,))
    ieq(expect, actual)


def test_aggregate_simple_whole_records_single_pass():
    table = iter((('foo', 'bar'), ('a', 3), ('b', 7)))
    actual = aggregate(table, None, list)
    expect = (('value',), ([('a', 3), ('b', 7)],))
    ieq(expect, actual)


def test_aggregate_multifield():
    
    table1 = (('foo', 'bar'),
              ('a', 3),
              ('a', 7),
              ('b', 2),
              ('b', 1),
              ('b', 9),
              ('c', 4))
    
    # dict arg
    
    aggregators = OrderedDict()
    aggregators['count'] = len
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum
    aggregators['listbar'] = 'bar', list
    aggregators['bars'] = 'bar', strjoin(', ')

    table2 = aggregate(table1, 'foo', aggregators)
    expect2 = (('foo', 'count', 'minbar', 'maxbar', 'sumbar', 'listbar', 
                'bars'),
               ('a', 2, 3, 7, 10, [3, 7], '3, 7'),
               ('b', 3, 1, 9, 12, [2, 1, 9], '2, 1, 9'),
               ('c', 1, 4, 4, 4, [4], '4'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check can iterate twice
    
    # use suffix notation
    
    table3 = aggregate(table1, 'foo')
    table3['count'] = len
    table3['minbar'] = 'bar', min
    table3['maxbar'] = 'bar', max
    table3['sumbar'] = 'bar', sum
    table3['listbar'] = 'bar'  # default aggregation is list
    table3['bars'] = 'bar', strjoin(', ')
    ieq(expect2, table3)
    
    # list arg

    aggregators = [('count', len),
                   ('minbar', 'bar', min),
                   ('maxbar', 'bar', max),
                   ('sumbar', 'bar', sum),
                   ('listbar', 'bar', list),
                   ('bars', 'bar', strjoin(', '))]

    table4 = aggregate(table1, 'foo', aggregators)
    ieq(expect2, table4)
    ieq(expect2, table4)  # check can iterate twice

def _aggregate_multifield(table, key, form, presorted):
    if form == 'dict':
        aggregation = OrderedDict([('total', ('bar', sum)), ('count', len)])
    elif form == 'list':
        aggregation = [('total', 'bar', sum), ('count', len)]
    else:
        aggregation = None
    result = aggregate(table, key, aggregation, presorted=presorted)
    if form == 'suffix':
        result['total'] = 'bar', sum
        result['count'] = len
    return result


@pytest.mark.parametrize('key_type', [list, tuple])
@pytest.mark.parametrize('key_values', [
    ('alpha', 'beta'),
    (1, 2),
    (None, 1),
    ('', 'a'),
    ((1, 2), (3, 4)),
    (False, True),
])
@pytest.mark.parametrize('form', ['dict', 'list', 'suffix'])
@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_multifield_singleton_key(key_type, key_values, form,
                                          presorted):
    first, second = key_values
    rows = [(first, 3), (first, 7), (second, 5)]
    if not presorted:
        rows.reverse()
    table = [('foo', 'bar')] + rows
    original = list(table)
    key = key_type(['foo'])
    result = _aggregate_multifield(table, key, form, presorted)
    expected = [('foo', 'total', 'count'), (first, 10, 2), (second, 5, 1)]

    assert list(result) == expected
    assert list(result) == expected
    assert key == key_type(['foo'])
    assert table == original


@pytest.mark.parametrize('key_type', [list, tuple])
@pytest.mark.parametrize('form', ['dict', 'list', 'suffix'])
@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_multifield_singleton_key_empty(key_type, form, presorted):
    result = _aggregate_multifield([('foo', 'bar')], key_type(['foo']),
                                  form, presorted)
    expected = [('foo', 'total', 'count')]
    assert list(result) == expected
    assert list(result) == expected


@pytest.mark.parametrize('presorted', [False, True])
@pytest.mark.parametrize('key, expected', [
    ('foo', [('foo', 'total', 'count'), ('alpha', 10, 2), ('beta', 5, 1)]),
    (('foo', 'baz'), [('foo', 'baz', 'total', 'count'),
                      ('alpha', 1, 10, 2), ('beta', 2, 5, 1)]),
    (operator.itemgetter(0, 2), [('key', 'total', 'count'),
                               (('alpha', 1), 10, 2), (('beta', 2), 5, 1)]),
    (None, [('total', 'count'), (15, 3)]),
])
def test_aggregate_multifield_key_shapes(key, expected, presorted):
    rows = [('alpha', 3, 1), ('alpha', 7, 1), ('beta', 5, 2)]
    if not presorted:
        rows.reverse()
    result = _aggregate_multifield([('foo', 'bar', 'baz')] + rows, key,
                                  'dict', presorted)
    assert list(result) == expected
    assert list(result) == expected


def test_aggregate_callable_key():
    table = [("name", "value"), ("B", 2), ("a", 3), ("b", 5)]
    result = aggregate(table, lambda row: row.name.lower(), sum, "value", buffersize=1)
    assert list(result) == [("key", "value"), ("a", 3), ("b", 7)]


@pytest.mark.parametrize("buffersize", [1, 10])
@pytest.mark.parametrize(
    "first, second",
    [(["a"], ("a",)), ({"a": 1}, {"a": 2})],
)
def test_callable_group_keys_with_tied_sort_values(first, second, buffersize):
    table = [("k", "n"), (first, 1), (second, 2), (first, 3)]

    def key(row):
        return row.k

    expected = [("key", "value"), (first, 4), (second, 2)]
    result = aggregate(table, key, sum, "n", buffersize=buffersize)
    assert list(result) == expected
    assert list(fold(table, key, operator.add, "n", buffersize=buffersize)) == expected


def test_callable_group_keys_ignore_dict_insertion_order():
    first = {"a": [1], "b": 0}
    second = {"a": [2], "b": 0}
    table = [("k", "n"), (first, 1), (second, 2), ({"b": 0, "a": [1]}, 3)]

    def key(row):
        return row.k

    def total(k, rows):
        return k, sum(row.n for row in rows)

    expected = [("key", "total"), (first, 4), (second, 2)]
    assert list(aggregate(table, key, {"total": ("n", sum)})) == expected
    assert list(rowreduce(table, key, total, header=expected[0])) == expected


@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_field_index(presorted):
    table = [['foo', 'bar', 'baz'],
             ['a', 3, True],
             ['a', 7, False],
             ['b', 2, True]]
    for key in 0, -3, [0], ('foo',):
        expect = [('foo', 'value'), ('a', 2), ('b', 1)]
        ieq(expect, aggregate(table, key, len, presorted=presorted))
        expect = [('foo', 'value'), ('a', 10), ('b', 2)]
        ieq(expect, aggregate(table, key, sum, 'bar', presorted=presorted))
        expect = [('foo', 'sumbar'), ('a', 10), ('b', 2)]
        ieq(expect, aggregate(table, key, {'sumbar': ('bar', sum)},
                              presorted=presorted))

    for key in (0, 1), ['foo', 1], (-3, 'bar'):
        expect = [('foo', 'bar', 'value'), ('a', 3, 1), ('a', 7, 1),
                  ('b', 2, 1)]
        ieq(expect, aggregate(table, key, len, presorted=presorted))
        expect = [('foo', 'bar', 'count'), ('a', 3, 1), ('a', 7, 1),
                  ('b', 2, 1)]
        ieq(expect, aggregate(table, key, {'count': len},
                              presorted=presorted))


@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_field_index_out_of_range(presorted):
    table = [['foo', 'bar'],
             ['a', 1]]
    for key in 2, -3, [0, 2]:
        with pytest.raises(FieldSelectionError):
            aggregate(table, key, len, presorted=presorted).nrows()
        with pytest.raises(FieldSelectionError):
            aggregate(table, key, {'count': len},
                      presorted=presorted).nrows()


def test_aggregate_field_index_empty_table_presorted():
    # without a header there is nothing to name the key after, so the key
    # is kept as given, as it was before indexes were resolved
    for key, expect in (('foo', ('foo', 'value')), (0, (0, 'value')),
                        (('foo', 'bar'), ('foo', 'bar', 'value'))):
        eq_(expect, header(aggregate([], key, len, presorted=True)))


@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_source_field_index(presorted):
    table = [['foo', 'bar', 'baz'],
             ['a', 3, True],
             ['a', 7, False],
             ['b', 2, True]]
    for srcfld in 1, -2, 'bar':
        aggregators = OrderedDict()
        aggregators['sumbar'] = srcfld, sum
        aggregators['listbar'] = srcfld
        aggregators['bars'] = (srcfld,)
        expect = [('foo', 'sumbar', 'listbar', 'bars'),
                  ('a', 10, [3, 7], [3, 7]),
                  ('b', 2, [2], [2])]
        ieq(expect, aggregate(table, 'foo', aggregators,
                              presorted=presorted))
        expect = [('sumbar', 'listbar', 'bars'),
                  (12, [3, 7, 2], [3, 7, 2])]
        ieq(expect, aggregate(table, None, aggregators))
        expect = [('foo', 'sumbar'), ('a', 10), ('b', 2)]
        ieq(expect, aggregate(table, 'foo', [('sumbar', srcfld, sum)],
                              presorted=presorted))

    for srcflds in (1, 2), ('bar', 2), (-2, 'baz'):
        expect = [('foo', 'barbaz'),
                  ('a', [(3, True), (7, False)]),
                  ('b', [(2, True)])]
        ieq(expect, aggregate(table, 'foo', {'barbaz': (srcflds, list)},
                              presorted=presorted))


def test_aggregate_repeated_source_names():
    table = [("site", "temp", "temp"), ("a", 1, 7), ("a", 2, 8)]
    fields = ("temp", "temp")
    aggregators = {"pairs": (fields, list), "first": ("temp", sum)}
    expected = [("site", "pairs", "first"), ("a", [(1, 7), (2, 8)], 3)]
    ieq(expected, aggregate(table, "site", aggregators))


def test_aggregate_reuse_single_source_column():
    table = [("site", "temp"), ("a", 1)]
    pairs = {"pairs": (("temp", "temp"), list)}
    ieq([("site", "pairs"), ("a", [(1, 1)])], aggregate(table, "site", pairs))


def test_aggregate_repeated_names_and_explicit_indexes():
    table = [("site", "temp", "temp"), ("a", 1, 7)]
    fields = (2, "temp", 2, "temp", "temp")
    result = aggregate(table, "site", {"readings": (fields, list)})
    ieq([("site", "readings"), ("a", [(7, 1, 7, 1, 1)])], result)


def test_aggregate_repeated_source_names_fall_back_independently():
    table = [("site", "x", "y", "x", "y"), ("a", 1, 2, 3, 4)]
    fields = ["x", "y", -1, "x", 2, "y", "x", -1]
    result = aggregate(table, "site", {"readings": (fields, list)})
    ieq([("site", "readings"), ("a", [(1, 2, 4, 1, 2, 4, 1, 4)])], result)


@pytest.mark.parametrize('presorted', [False, True])
def test_aggregate_source_field_index_out_of_range(presorted):
    table = [['foo', 'bar'],
             ['a', 1]]
    for srcfld in 2, -3, (0, 2):
        with pytest.raises(FieldSelectionError):
            aggregate(table, 'foo', {'value': (srcfld, list)},
                      presorted=presorted).nrows()


def test_aggregate_source_field_index_empty_table():
    aggregators = {'sumbar': (1, sum)}
    table = [['foo', 'bar']]
    ieq([('foo', 'sumbar')], aggregate(table, 'foo', aggregators))
    ieq([('sumbar',)], aggregate(table, None, aggregators))
    # without a header the key is kept as given
    eq_(('foo', 'sumbar'),
        header(aggregate([], 'foo', aggregators, presorted=True)))
    ieq([('sumbar',)], aggregate([], None, aggregators))


def test_aggregate_multifield_key_is_None():

    table1 = (('foo', 'bar'),
              ('a', 3),
              ('a', 7),
              ('b', 2),
              ('b', 1),
              ('b', 9),
              ('c', 4))

    # dict arg
    aggregators = OrderedDict()
    aggregators['count'] = len
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum
    aggregators['listbar'] = 'bar', list
    aggregators['bars'] = 'bar', strjoin(', ')

    table2 = aggregate(table1, None, aggregators)
    expect2 = (('count', 'minbar', 'maxbar', 'sumbar', 'listbar',
                'bars'),
               (6, 1, 9, 26, [3, 7, 2, 1, 9, 4], '3, 7, 2, 1, 9, 4'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check can iterate twice

    # use suffix notation
    table3 = aggregate(table1, None)
    table3['count'] = len
    table3['minbar'] = 'bar', min
    table3['maxbar'] = 'bar', max
    table3['sumbar'] = 'bar', sum
    table3['listbar'] = 'bar'  # default aggregation is list
    table3['bars'] = 'bar', strjoin(', ')
    ieq(expect2, table3)

    # list arg
    aggregators = [('count', len),
                   ('minbar', 'bar', min),
                   ('maxbar', 'bar', max),
                   ('sumbar', 'bar', sum),
                   ('listbar', 'bar', list),
                   ('bars', 'bar', strjoin(', '))]

    table4 = aggregate(table1, None, aggregators)
    ieq(expect2, table4)
    ieq(expect2, table4)  # check can iterate twice

def test_aggregate_more():

    table1 = (('foo', 'bar'),
              ('aa', 3),
              ('aa', 7),
              ('bb', 2),
              ('bb', 1),
              ('bb', 9),
              ('cc', 4),
              ('dd', 3))

    aggregators = OrderedDict()
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum
    aggregators['listbar'] = 'bar'  # default aggregation is list
    aggregators['bars'] = 'bar', strjoin(', ')

    table2 = aggregate(table1, 'foo', aggregators)
    expect2 = (('foo', 'minbar', 'maxbar', 'sumbar', 'listbar', 'bars'),
               ('aa', 3, 7, 10, [3, 7], '3, 7'),
               ('bb', 1, 9, 12, [2, 1, 9], '2, 1, 9'),
               ('cc', 4, 4, 4, [4], '4'),
               ('dd', 3, 3, 3, [3], '3'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check can iterate twice

    table3 = aggregate(table1, 'foo')
    table3['minbar'] = 'bar', min
    table3['maxbar'] = 'bar', max
    table3['sumbar'] = 'bar', sum
    table3['listbar'] = 'bar'  # default aggregation is list
    table3['bars'] = 'bar', strjoin(', ')
    ieq(expect2, table3)

def test_aggregate_more_key_is_None():

    table1 = (('foo', 'bar'),
              ('aa', 3),
              ('aa', 7),
              ('bb', 2),
              ('bb', 1),
              ('bb', 9),
              ('cc', 4),
              ('dd', 3))

    aggregators = OrderedDict()
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum
    aggregators['listbar'] = 'bar'  # default aggregation is list
    aggregators['bars'] = 'bar', strjoin(', ')

    table2 = aggregate(table1, None, aggregators)
    expect2 = (('minbar', 'maxbar', 'sumbar', 'listbar', 'bars'),
               (1, 9, 29,
                   [3, 7, 2, 1, 9, 4, 3],
                   '3, 7, 2, 1, 9, 4, 3'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check can iterate twice

    table3 = aggregate(table1, None)
    table3['minbar'] = 'bar', min
    table3['maxbar'] = 'bar', max
    table3['sumbar'] = 'bar', sum
    table3['listbar'] = 'bar'  # default aggregation is list
    table3['bars'] = 'bar', strjoin(', ')
    ieq(expect2, table3)

def test_aggregate_multiple_source_fields():

    table = (('foo', 'bar', 'baz'),
             ('a', 3, True),
             ('a', 7, False),
             ('b', 2, True),
             ('b', 2, False),
             ('b', 9, False),
             ('c', 4, True))

    expect = (('foo', 'bar', 'value'),
              ('a', 3, [(3, True)]),
              ('a', 7, [(7, False)]),
              ('b', 2, [(2, True), (2, False)]),
              ('b', 9, [(9, False)]),
              ('c', 4, [(4, True)]))

    actual = aggregate(table, ('foo', 'bar'), list, ('bar', 'baz'))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = aggregate(table, key=('foo', 'bar'), aggregation=list, 
                       value=('bar', 'baz'))
    ieq(expect, actual)
    ieq(expect, actual)
    
    actual = aggregate(table, key=('foo', 'bar'))
    actual['value'] = ('bar', 'baz'), list
    ieq(expect, actual)
    ieq(expect, actual)    

def test_aggregate_multiple_source_fields_key_is_None():

    table = (('foo', 'bar', 'baz'),
             ('a', 3, True),
             ('a', 7, False),
             ('b', 2, True),
             ('b', 2, False),
             ('b', 9, False),
             ('c', 4, True))

    expect  = (('value',),
               ( [(3, True), (7, False),
                 (2, True), (2, False), (9, False),
                 (4, True)],),)

    actual = aggregate(table, None, list, ('bar', 'baz'))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = aggregate(table, key=None, aggregation=list,
                       value=('bar', 'baz'))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = aggregate(table, key=None)
    actual['value'] = ('bar', 'baz'), list
    ieq(expect, actual)
    ieq(expect, actual)


def test_aggregate_empty():

    table = (('foo', 'bar'),)

    aggregators = OrderedDict()
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum

    actual = aggregate(table, 'foo', aggregators)
    expect = (('foo', 'minbar', 'maxbar', 'sumbar'),)
    ieq(expect, actual)

def test_aggregate_empty_key_is_None():

    table = (('foo', 'bar'),)

    aggregators = OrderedDict()
    aggregators['minbar'] = 'bar', min
    aggregators['maxbar'] = 'bar', max
    aggregators['sumbar'] = 'bar', sum

    actual = aggregate(table, None, aggregators)
    expect = (('minbar', 'maxbar', 'sumbar'),)
    ieq(expect, actual)


@pytest.mark.parametrize('key, value, expected', [
    ('foo', 'baz', [('foo', 'value'), ('a', 2), ('b', 1)]),
    (['foo'], 'baz', [('foo', 'value'), ('a', 2), ('b', 1)]),
    (0, 2, [('foo', 'value'), ('a', 2), ('b', 1)]),
    # an index refers to the source table, wherever the field is
    (1, 2, [('bar', 'value'), ('x', 2), ('y', 1)]),
    (1, 0, [('bar', 'value'), ('x', 2), ('y', 1)]),
    (-1, 'bar', [('baz', 'value'), (1, 2), (2, 1)]),
    (('foo', 'bar'), 'baz',
     [('foo', 'bar', 'value'), ('a', 'x', 2), ('a', 'y', 1), ('b', 'x', 1)]),
    ((1, 'foo'), 2,
     [('bar', 'foo', 'value'), ('x', 'a', 2), ('x', 'b', 1), ('y', 'a', 1)]),
])
def test_groupcountdistinctvalues(key, value, expected):
    table = (('foo', 'bar', 'baz'),
             ('a', 'x', 1),
             ('b', 'x', 1),
             ('a', 'x', 2),
             ('a', 'y', 1),
             ('a', 'x', 1))
    actual = groupcountdistinctvalues(table, key, value)
    ieq(expected, actual)
    ieq(expected, actual)


def test_mergeduplicates():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', None),
             ('D', 'xyz', 9.4),
             ('B', None, '7.8', True),
             ('E', None, 42.),
             ('D', 'xyz', 12.3),
             ('A', 2, None))

    # value overrides missing
    result = mergeduplicates(table, 'foo', missing=None)
    expectation = (('foo', 'bar', 'baz'),
                   ('A', Conflict([1, 2]), 2),
                   ('B', '2', '7.8'),
                   ('D', 'xyz', Conflict([9.4, 12.3])),
                   ('E', None, 42.))
    ieq(expectation, result)
    
    
def test_mergeduplicates_presorted_repeated_values():
    def rows():
        yield ("site", "reading", "unit", "sensor")
        for _ in range(1000):
            yield ("a", 10, "?", 1)
            yield ("a", "?", "V", 1)
        yield ("a", 11, "V", 1)
        yield ("a", 11, "?", 2)

    result = mergeduplicates(rows(), ("site", "sensor"), presorted=True, missing="?")
    assert list(iter(result)) == [
        ("site", "sensor", "reading", "unit"),
        ("a", 1, Conflict([10, 11]), "V"),
        ("a", 2, 11, "?"),
    ]


def test_mergeduplicates_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'bar'),)
    actual = mergeduplicates(table, key='foo')
    ieq(expect, actual)


def test_mergeduplicates_shortrows():
    table = [['foo', 'bar', 'baz'], 
             ['a', 1, True], 
             ['b', 2, True], 
             ['b', 3]]
    actual = mergeduplicates(table, 'foo')
    expect = [('foo', 'bar', 'baz'), 
              ('a', 1, True), 
              ('b', Conflict([2, 3]), True)]
    ieq(expect, actual)
        
    
def test_mergeduplicates_compoundkey():
    table = [['foo', 'bar', 'baz'], 
             ['a', 1, True], 
             ['a', 1, True], 
             ['a', 2, False],
             ['a', 2, None],
             ['c', 3, True],
             ['c', 3, False],
             ]
    actual = mergeduplicates(table, key=('foo', 'bar'))
    expect = [('foo', 'bar', 'baz'), 
              ('a', 1, True), 
              ('a', 2, False), 
              ('c', 3, Conflict([True, False]))]
    ieq(expect, actual)
        

def test_mergeduplicates_field_index():
    table = [['foo', 'bar', 'baz'],
             ['aa', 1, True],
             ['aa', None, False],
             ['bb', 2, True]]
    expect = [('foo', 'bar', 'baz'),
              ('aa', 1, Conflict([True, False])),
              ('bb', 2, True)]
    for key in 0, -3, [0], ['foo'], (-3,):
        ieq(expect, mergeduplicates(table, key))
        ieq(expect, mergeduplicates(table, key, presorted=True))
        ieq(expect, merge(table[:2], table[:1] + table[2:], key=key))

    # key fields come first in the output, as with field names
    expect = [('baz', 'foo', 'bar'),
              (False, 'aa', None),
              (True, Conflict(['aa', 'bb']), Conflict([1, 2]))]
    ieq(expect, mergeduplicates(table, -1))
    ieq(expect, mergeduplicates(table, 'baz'))


def test_mergeduplicates_compoundkey_field_index():
    table = [['foo', 'bar', 'baz'],
             ['a', 1, True],
             ['a', 1, None],
             ['a', 2, False],
             ['c', 3, True],
             ['c', 3, False]]
    expect = [('foo', 'bar', 'baz'),
              ('a', 1, True),
              ('a', 2, False),
              ('c', 3, Conflict([True, False]))]
    for key in (0, 1), [-3, -2], ('foo', 1):
        ieq(expect, mergeduplicates(table, key))
        ieq(expect, mergeduplicates(table, key, presorted=True))


def test_mergeduplicates_field_index_out_of_range():
    table = [['foo', 'bar'],
             ['a', 1]]
    for key in 2, -3, [0, 2]:
        with pytest.raises(FieldSelectionError):
            mergeduplicates(table, key).nrows()
        with pytest.raises(FieldSelectionError):
            mergeduplicates(table, key, presorted=True).nrows()


def test_mergeduplicates_field_index_ragged_rows():
    # a negative index counts from the end of the header, not of the row
    table = [['foo', 'bar', 'baz'],
             ['s1', 'a'],
             ['f', 0, 'x'],
             ['s2', 'z']]
    expect = [('baz', 'foo', 'bar'),
              (None, Conflict(['s1', 's2']), Conflict(['a', 'z'])),
              ('x', 'f', 0)]
    for key in 'baz', 2, -1:
        ieq(expect, mergeduplicates(table, key))

    table = [['foo', 'bar'],
             ['a', 1, 'zz'],
             ['b', 2, 'mm'],
             ['c', 1, 'aa']]
    expect = [('bar', 'foo'),
              (1, Conflict(['a', 'c'])),
              (2, 'b')]
    for key in 'bar', 1, -1:
        ieq(expect, mergeduplicates(table, key))


def test_mergeduplicates_header_change_between_iterations():
    # the key is resolved against the header of each iteration, so a reused
    # view still groups equal keys after its source changes the header
    table = [['id', 'value'],
             ['a', 1],
             ['b', 2],
             ['a', 3]]
    views = [mergeduplicates(table, key, cache=False) for key in ('id', -2)]
    for view in views:
        ieq([('id', 'value'), ('a', Conflict([1, 3])), ('b', 2)], view)

    table[:] = [['x', 'id', 'value'],
                [1, 'a', 1],
                [2, 'b', 2],
                [3, 'a', 3]]
    expect = [('id', 'x', 'value'),
              ('a', Conflict([1, 3]), Conflict([1, 3])),
              ('b', 2, 2)]
    for view in views:
        ieq(expect, view)


@pytest.mark.parametrize('kwargs', [
    {}, {'missing': 0}, {'missing': 'NA'}
])
def test_merge_missing_fields(kwargs):
    table1 = [('id', 'a'), (1, 10)]
    table2 = [('id', 'b'), (1, 20)]
    expect = [('id', 'a', 'b'), (1, 10, 20)]
    ieq(expect, merge(table1, table2, key='id', **kwargs))


def test_merge_missing_conflicts():
    table1 = [('id', 'a'), (1, 10), (2, 20)]
    table2 = [('id', 'a'), (1, 11), (2, 'NA')]
    table3 = [('id', 'b'), (1, 40)]
    expect = [('id', 'a', 'b'),
              (1, Conflict([10, 11]), 40),
              (2, 20, 'NA')]
    ieq(expect, merge(table1, table2, table3, key='id', missing='NA'))


def test_merge_field_index_reordered_fields():
    # an index refers to the combined header, whatever the order of the
    # fields in each table
    table1 = [['id', 'value'],
              [1, 'z'],
              [3, 'c']]
    table2 = [['value', 'id'],
              ['a', 2],
              ['b', 1]]
    expect = [('id', 'value'),
              (1, Conflict(['z', 'b'])),
              (2, 'a'),
              (3, 'c')]
    for key in 'id', 0, -2, [0]:
        ieq(expect, merge(table1, table2, key=key))
        ieq(expect[:1] + expect[:0:-1],
            merge(table1, table2, key=key, reverse=True))
    for key in 2, -3:
        with pytest.raises(FieldSelectionError):
            merge(table1, table2, key=key).nrows()


def test_merge_field_index_header_change_between_iterations():
    # an index key is looked up by name in each table, so a table that
    # changes the order of its fields is still sorted by the same field
    table1 = [['id', 'value'],
              [1, 'z'],
              [3, 'c']]
    table2 = [['id', 'value'],
              [2, 'a'],
              [1, 'b']]
    expect = [('id', 'value'),
              (1, Conflict(['z', 'b'])),
              (2, 'a'),
              (3, 'c')]
    view = merge(table1, table2, key=0, cache=False)
    ieq(expect, view)
    table2[:] = [['value', 'id'],
                 ['a', 2],
                 ['b', 1]]
    ieq(expect, view)


def test_fold():

    t1 = (('id', 'count'), (1, 3), (1, 5), (2, 4), (2, 8))
    t2 = fold(t1, 'id', operator.add, 'count', presorted=True)
    expect = (('key', 'value'), (1, 8), (2, 12))
    ieq(expect, t2)
    ieq(expect, t2)


@pytest.mark.parametrize('select, expected_rows', [
    (groupselectmin, [('a', 1, 'first'), ('b', 2, 'first')]),
    (groupselectmax, [('a', 4, 'last'), ('b', 3, 'last')]),
])
@pytest.mark.parametrize('key', ['group', 0, ['group'], ('group',),
                               operator.itemgetter('group'),
                               lambda row: {'group': row['group']}])
def test_groupselectextreme_presorted(select, expected_rows, key):
    table = [('group', 'value', 'label'),
             ('a', 1, 'first'), ('a', 4, 'last'),
             ('b', 2, 'first'), ('b', 3, 'last')]
    expected = [table[0]] + expected_rows
    result = select(table, key, 'value', presorted=True, buffersize=2)
    ieq(expected, result)
    ieq(expected, result)
    if not callable(key):
        ieq(expected, select(table, key, 'value', buffersize=2))


@pytest.mark.parametrize('select, value', [(groupselectmin, 1),
                                           (groupselectmax, 4)])
def test_groupselectextreme_sort_options(select, value, tmpdir):
    table = [('group', 'value'), ('a', 2), ('a', 4), ('a', 1)]
    result = select(table, 'group', 'value', buffersize=1, tempdir=str(tmpdir))
    ieq([table[0], ('a', value)], result)
    # one chunk for each row, sorting by value and then by group
    assert len(tmpdir.listdir()) == 6


@pytest.mark.parametrize('select, value', [(groupselectmin, 1),
                                           (groupselectmax, 4)])
def test_groupselectextreme_without_cache(select, value):
    table = [('group', 'value'), ('a', 2)]
    result = select(table, 'group', 'value', cache=False)
    ieq([table[0], ('a', 2)], result)
    table.append(('a', value))
    ieq([table[0], ('a', value)], result)


@pytest.mark.parametrize('select, expected_rows', [
    (groupselectmin, [('r', 'a', 1, 2, 'first'),
                      ('r', 'b', 2, 0, 'first')]),
    (groupselectmax, [('r', 'a', 4, 0, 'last'),
                      ('r', 'b', 3, 0, 'last')]),
])
def test_groupselectextreme_presorted_compound(select, expected_rows):
    table = [('region', 'group', 'v1', 'v2', 'label'),
             ('r', 'a', 1, 2, 'first'), ('r', 'a', 4, 0, 'last'),
             ('r', 'b', 2, 0, 'first'), ('r', 'b', 3, 0, 'last')]
    ieq([table[0]] + expected_rows,
        select(table, ['region', 'group'], ['v1', 'v2'],
               presorted=True))


@pytest.mark.parametrize('select, expected_rows', [
    (groupselectmin, [('a', None, 'missing'), ('b', 2, 'first')]),
    (groupselectmax, [('a', 'z', 'text'), ('b', 3, 'last')]),
])
def test_groupselectextreme_presorted_mixed_values(select, expected_rows):
    table = [('group', 'value', 'label'),
             ('a', None, 'missing'), ('a', 1, 'number'), ('a', 'z', 'text'),
             ('b', 2, 'first'), ('b', 3, 'last')]
    ieq([table[0]] + expected_rows,
        select(table, 'group', 'value', presorted=True))


@pytest.mark.parametrize('select', [groupselectmin, groupselectmax])
@pytest.mark.parametrize('rows', [[], [('a', 1, 'only')],
                                  [('a', 1, 'first'), ('a', 1, 'second')]])
def test_groupselectextreme_presorted_boundaries(select, rows):
    header = ('group', 'value', 'label')
    expected = [header] + rows[:1]
    ieq(expected, select([header] + rows, 'group', 'value', presorted=True))


@pytest.mark.parametrize(
    "select, expected", [(groupselectmin, 2), (groupselectmax, -4)]
)
@pytest.mark.parametrize("presorted", [False, True])
def test_groupselectextreme_callable_value(select, expected, presorted):
    table = [("group", "n"), ("a", -4), ("a", 2)]
    result = select(table, "group", lambda row: abs(row.n), presorted=presorted)
    assert list(result) == [table[0], ("a", expected)]


class _OrderingTie:

    def __lt__(self, other):
        raise TypeError('ordering is not defined')


@pytest.mark.parametrize('select', [groupselectmin, groupselectmax])
def test_groupselectextreme_presorted_ordering_ties(select):
    # These unequal values have the same PETL fallback ordering on Python 2/3.
    table = [('group', 'value', 'label'),
             ('a', _OrderingTie(), 'first'), ('a', _OrderingTie(), 'second')]
    assert list(select(table, 'group', 'value', presorted=True)) == table[:2]


@pytest.mark.parametrize('select', [groupselectmin, groupselectmax])
def test_groupselectextreme_presorted_all_fields(select):
    # value=None compares header-covered cells, not extra trailing cells.
    table = [('group', 'value'), ('a', 1, 'z'), ('a', 1, 'a')]
    assert list(select(table, 'group', None, presorted=True)) == table[:2]


@pytest.mark.parametrize('select, expected', [
    (groupselectmin, ('a', 5, 1)), (groupselectmax, ('a', 4)),
])
def test_groupselectextreme_presorted_negative_value(select, expected):
    table = [('group', 'value'), ('a', 5, 1), ('a', 4)]
    assert list(select(table, 'group', -1, presorted=True)) == [table[0], expected]


@pytest.mark.parametrize('select, expected', [
    (groupselectmin, ('a',)), (groupselectmax, ('a', 2)),
])
def test_groupselectextreme_presorted_short_rows(select, expected):
    table = [('group', 'value'), ('a',), ('a', 2)]
    assert list(select(table, 'group', 'value', presorted=True)) == [table[0], expected]


@pytest.mark.parametrize('select, expected', [
    (groupselectmin, ('a', 1, 2)), (groupselectmax, ('a', 1, 4)),
])
def test_groupselectextreme_presorted_duplicate_fields(select, expected):
    table = [('group', 'value', 'value'), ('a', 1, 2), ('a', 1, 4)]
    result = select(table, 'group', ['value', 'value'], presorted=True)
    assert list(result) == [table[0], expected]


@pytest.mark.parametrize('select', [groupselectmin, groupselectmax])
@pytest.mark.parametrize('value, error', [('missing', FieldSelectionError),
                                        ([], TypeError)])
def test_groupselectextreme_presorted_empty_invalid_value(select, value, error):
    with pytest.raises(error):
        list(select([('group', 'value')], 'group', value, presorted=True))


@pytest.mark.parametrize('select', [groupselectmin, groupselectmax])
@pytest.mark.parametrize('cache', [False, True])
def test_groupselectextreme_presorted_spill_and_iterators(select, cache, tmpdir):
    import gc
    table = [('group', 'value')]
    table += [(group, value) for group in ['a', 'b']
              for value in [2, 4, 1, 5, 3]]
    value = 1 if select is groupselectmin else 5
    expected = [table[0], ('a', value), ('b', value)]
    result = select(table, lambda row: row['group'], 'value',
                    presorted=True, buffersize=2, tempdir=str(tmpdir),
                    cache=cache)
    first = iter(result)
    assert next(first) == table[0]
    assert list(result) == expected
    assert list(first) == expected[1:]
    assert list(result) == expected
    assert list(result.cache()) == expected
    gc.collect()
    assert not tmpdir.listdir()


def test_aggregate_multi_len_of_value_field():
    # an aggregation function that needs a sized sequence, applied to a
    # value field, must receive the values of that field as a sequence
    table = (('foo', 'bar'), (1, 2), (1, 3), (2, 4))
    aggregation = OrderedDict([('count', ('bar', len))])
    expect = (('foo', 'count'), (1, 2), (2, 1))
    ieq(expect, aggregate(table, 'foo', aggregation))
    ieq(expect, aggregate(table, 'foo', aggregation).cache())


def test_aggregate_multi_len_of_compound_value_field():
    table = (('foo', 'bar', 'baz'), (1, 2, True), (1, 3, False), (2, 4, True))
    aggregation = OrderedDict([('count', (('bar', 'baz'), len))])
    expect = (('foo', 'count'), (1, 2), (2, 1))
    ieq(expect, aggregate(table, 'foo', aggregation))

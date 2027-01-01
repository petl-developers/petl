from collections import Counter, defaultdict

import pytest

from petl.errors import ArgumentError
from petl.test.helpers import ieq
from petl.transform.unpacks import unpack, unpackdict


def test_unpack():

    table1 = (('foo', 'bar'),
              (1, ['a', 'b']),
              (2, ['c', 'd']),
              (3, ['e', 'f']))
    table2 = unpack(table1, 'bar', ['baz', 'quux'])
    expect2 = (('foo', 'baz', 'quux'),
               (1, 'a', 'b'),
               (2, 'c', 'd'),
               (3, 'e', 'f'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice

    # check no new fields
    table3 = unpack(table1, 'bar')
    expect3 = (('foo',),
               (1,),
               (2,),
               (3,))
    ieq(expect3, table3)

    # check more values than new fields
    table4 = unpack(table1, 'bar', ['baz'])
    expect4 = (('foo', 'baz'),
               (1, 'a'),
               (2, 'c'),
               (3, 'e'))
    ieq(expect4, table4)

    # check include original
    table5 = unpack(table1, 'bar', ['baz'], include_original=True)
    expect5 = (('foo', 'bar', 'baz'),
               (1, ['a', 'b'], 'a'),
               (2, ['c', 'd'], 'c'),
               (3, ['e', 'f'], 'e'))
    ieq(expect5, table5)

    # check specify number to unpack
    table6 = unpack(table1, 'bar', 3)
    expect6 = (('foo', 'bar1', 'bar2', 'bar3'),
               (1, 'a', 'b', None),
               (2, 'c', 'd', None),
               (3, 'e', 'f', None))
    ieq(expect6, table6)

    # check specify number to unpack, non-default missing value
    table7 = unpack(table1, 'bar', 3, missing='NA')
    expect7 = (('foo', 'bar1', 'bar2', 'bar3'),
               (1, 'a', 'b', 'NA'),
               (2, 'c', 'd', 'NA'),
               (3, 'e', 'f', 'NA'))
    ieq(expect7, table7)

    # check can use field index
    table8 = unpack(table1, 1, 3)
    expect8 = (('foo', 'bar1', 'bar2', 'bar3'),
               (1, 'a', 'b', None),
               (2, 'c', 'd', None),
               (3, 'e', 'f', None))
    ieq(expect8, table8)


@pytest.mark.parametrize('table, field, expected', [
    ([['id', 'parts'], [1, ['a', 'b']]], -1,
     [('id', 'a', 'b'), (1, 'a', 'b')]),
    ([['parts', 'id'], [['a', 'b'], 1]], -2,
     [('id', 'a', 'b'), (1, 'a', 'b')]),
])
def test_unpack_negative_index(table, field, expected):
    ieq(expected, unpack(table, field, ['a', 'b']))


@pytest.mark.parametrize('field', [2, -1])
def test_unpack_duplicate_field_names(field):
    table = [['item', 'keep', 'item'], ['left', 'middle', ['a', 'b']]]
    expected = [('item', 'keep', 'x', 'y'), ('left', 'middle', 'a', 'b')]
    ieq(expected, unpack(table, field, ['x', 'y']))


@pytest.mark.parametrize('field', [-3, 2])
def test_unpack_invalid_index(field):
    with pytest.raises(ArgumentError):
        list(unpack([['id', 'parts'], [1, ['a']]], field, ['a']))


def test_unpack_empty():

    table1 = (('foo', 'bar'),)
    table2 = unpack(table1, 'bar', ['baz', 'quux'])
    expect2 = (('foo', 'baz', 'quux'),)
    ieq(expect2, table2)


def test_unpack_headerless():
    table = []
    with pytest.raises(ArgumentError):
        for i in unpack(table, 'bar', ['baz', 'quux']):
            pass


def test_unpackdict():

    table1 = (('foo', 'bar'),
              (1, {'baz': 'a', 'quux': 'b'}),
              (2, {'baz': 'c', 'quux': 'd'}),
              (3, {'baz': 'e', 'quux': 'f'}))
    table2 = unpackdict(table1, 'bar')
    expect2 = (('foo', 'baz', 'quux'),
               (1, 'a', 'b'),
               (2, 'c', 'd'),
               (3, 'e', 'f'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice

    # test include original
    table1 = (('foo', 'bar'),
              (1, {'baz': 'a', 'quux': 'b'}),
              (2, {'baz': 'c', 'quux': 'd'}),
              (3, {'baz': 'e', 'quux': 'f'}))
    table2 = unpackdict(table1, 'bar', includeoriginal=True)
    expect2 = (('foo', 'bar', 'baz', 'quux'),
               (1, {'baz': 'a', 'quux': 'b'}, 'a', 'b'),
               (2, {'baz': 'c', 'quux': 'd'}, 'c', 'd'),
               (3, {'baz': 'e', 'quux': 'f'}, 'e', 'f'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice

    # test specify keys
    table1 = (('foo', 'bar'),
              (1, {'baz': 'a', 'quux': 'b'}),
              (2, {'baz': 'c', 'quux': 'd'}),
              (3, {'baz': 'e', 'quux': 'f'}))
    table2 = unpackdict(table1, 'bar', keys=['quux'])
    expect2 = (('foo', 'quux'),
               (1, 'b'),
               (2, 'd'),
               (3, 'f'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice

    # test dodgy data
    table1 = (('foo', 'bar'),
              (1, {'baz': 'a', 'quux': 'b'}),
              (2, 'foobar'),
              (3, {'baz': 'e', 'quux': 'f'}))
    table2 = unpackdict(table1, 'bar')
    expect2 = (('foo', 'baz', 'quux'),
               (1, 'a', 'b'),
               (2, None, None),
               (3, 'e', 'f'))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice


def test_unpackdict_mixed_key_types():
    table = [('id', 'estimates'),
             ('A', {2024: 42, 'forecast': 43}),
             ('B', {2024: 51})]
    result = unpackdict(table, 'estimates')
    expected = [('id', 2024, 'forecast'), ('A', 42, 43), ('B', 51, None)]
    ieq(expected, result)
    ieq(expected, result)

    explicit = unpackdict(table, 'estimates', keys=['forecast', 2024])
    ieq([('id', 'forecast', 2024), ('A', 43, 42), ('B', None, 51)],
        explicit)


def test_unpackdict_keys_iterator():
    table = [['id', 'details'],
             [1, {'a': 2, 'b': 3}]]
    result = unpackdict(table, 'details', keys=iter(['a', 'b']))
    expected = [('id', 'a', 'b'),
                (1, 2, 3)]
    assert list(result) == expected
    assert list(result) == expected


@pytest.mark.parametrize('keys', [None, ['a']])
def test_unpackdict_short_rows(keys):
    # a row too short to hold the field counts as a missing value
    table = [['foo', 'bar'],
             [1, {'a': 'x'}],
             [2]]
    expect = [('foo', 'a'),
              (1, 'x'),
              (2, None)]
    ieq(expect, unpackdict(table, 'bar', keys=keys))
    ieq(expect, unpackdict(table, 'bar', keys=keys))  # check twice


def test_unpackdict_short_rows_keep_columns_aligned():
    table = [['foo', 'bar', 'baz'],
             [1, 2, {'a': 'x'}],
             [1]]
    expect = [('foo', 'bar', 'a'),
              (1, 2, 'x'),
              (1, None, None)]
    ieq(expect, unpackdict(table, 'baz', keys=['a']))
    ieq(expect, unpackdict(table, 'baz', keys=['a']))  # check twice


@pytest.mark.parametrize('field', [1, -1])
@pytest.mark.parametrize('keys, expected', [
    (None, [('id', 'a', 'b'), (1, 2, 3), (2, 4, '?')]),
    (['b', 'a'], [('id', 'b', 'a'), (1, 3, 2), (2, '?', 4)]),
])
def test_unpackdict_field_index(field, keys, expected):
    table = [['id', 'details'],
             [1, {'a': 2, 'b': 3}],
             [2, {'a': 4}]]
    result = unpackdict(table, field, keys=keys, missing='?')
    ieq(expected, result)
    ieq(expected, result)


@pytest.mark.parametrize('field', [0, -2])
def test_unpackdict_first_field_index(field):
    table = [['details', 'id'], [{'a': 2}, 1]]
    ieq([('id', 'a'), (1, 2)], unpackdict(table, field))


@pytest.mark.parametrize('field', [2, -1])
@pytest.mark.parametrize('includeoriginal', [False, True])
def test_unpackdict_index_with_duplicate_field_names(field, includeoriginal):
    table = [['details', 'id', 'details'], ['keep', 1, {'a': 2}]]
    if includeoriginal:
        expected = [('details', 'id', 'details', 'a'),
                    ('keep', 1, {'a': 2}, 2)]
    else:
        expected = [('details', 'id', 'a'), ('keep', 1, 2)]
    ieq(expected, unpackdict(table, field, includeoriginal=includeoriginal))


@pytest.mark.parametrize('field', [2, -3])
def test_unpackdict_invalid_index(field):
    with pytest.raises(ArgumentError):
        list(unpackdict([['id', 'details'], [1, {'a': 2}]], field))


@pytest.mark.parametrize('field', [0, -1])
def test_unpackdict_index_without_header(field):
    with pytest.raises(ArgumentError):
        list(unpackdict([], field))


def test_unpack_missing_values():
    # None is missing data; new fields receive missing instead of a TypeError
    table1 = (('foo', 'bar'),
              (1, ('a', 'b')),
              (2, None))
    table2 = unpack(table1, 'bar', ['baz', 'quux'])
    expect2 = (('foo', 'baz', 'quux'),
               (1, 'a', 'b'),
               (2, None, None))
    ieq(expect2, table2)
    ieq(expect2, table2)  # check twice

    # custom missing marker
    table3 = unpack(table1, 'bar', ['baz', 'quux'], missing='?')
    expect3 = (('foo', 'baz', 'quux'),
               (1, 'a', 'b'),
               (2, '?', '?'))
    ieq(expect3, table3)

    # include_original keeps the original column
    table4 = unpack(table1, 'bar', ['baz'], include_original=True)
    expect4 = (('foo', 'bar', 'baz'),
               (1, ('a', 'b'), 'a'),
               (2, None, None))
    ieq(expect4, table4)


@pytest.mark.parametrize('include_original', [False, True])
@pytest.mark.parametrize('missing', [None, 'missing'])
def test_unpack_short_rows(include_original, missing):
    source = [('id', 'other', 'parts'), (1,), (2, 'present'), (3, 'present', ['a'])]
    result = unpack(source, 'parts', ['first', 'second'],
                    include_original=include_original, missing=missing)
    if include_original:
        expected = [('id', 'other', 'parts', 'first', 'second'),
                    (1, missing, missing, missing, missing),
                    (2, 'present', missing, missing, missing),
                    (3, 'present', ['a'], 'a', missing)]
    else:
        expected = [('id', 'other', 'first', 'second'),
                    (1, missing, missing, missing),
                    (2, 'present', missing, missing),
                    (3, 'present', 'a', missing)]
    assert list(result) == expected
    assert list(result) == expected


@pytest.mark.parametrize("include_original", [False, True])
def test_unpack_long_rows(include_original):
    source = [("id", "parts", "other"), (1, ["a"], "kept", "extra", "more")]
    result = unpack(source, "parts", ["first", "second"], include_original, missing="?")
    if include_original:
        expected = [
            ("id", "parts", "other", "first", "second"),
            (1, ["a"], "kept", "a", "?"),
        ]
    else:
        expected = [("id", "other", "first", "second"), (1, "kept", "a", "?")]
    assert list(result) == expected
    assert list(result) == expected


@pytest.mark.parametrize("includeoriginal", [False, True])
@pytest.mark.parametrize("keys", [None, ["city"]])
def test_unpackdict_long_rows(includeoriginal, keys):
    details = {"city": "Chicago"}
    source = [("id", "details"), (1, details, "extra")]
    result = unpackdict(source, -1, keys=keys, includeoriginal=includeoriginal)
    if includeoriginal:
        expected = [("id", "details", "city"), (1, details, "Chicago")]
    else:
        expected = [("id", "city"), (1, "Chicago")]
    assert list(result) == expected
    assert list(result) == expected


def test_unpack_without_new_fields_keeps_extra_cells():
    source = [("id", "parts"), (1, [], "extra")]
    assert list(unpack(source, "parts")) == [("id",), (1, "extra")]
    source = [("id", "details"), (1, {}, "extra")]
    assert list(unpackdict(source, "details")) == [("id",), (1, "extra")]


@pytest.mark.parametrize("keys", [None, ["a", "b"]])
def test_unpackdict_missing_keys_do_not_invoke_defaults(keys):
    payload = defaultdict(int, a=None)
    table = [("data",), (payload,), (Counter(b=0),)]
    result = unpackdict(table, "data", keys=keys, missing="NA")
    expected = [("a", "b"), (None, "NA"), ("NA", 0)]
    for _ in range(2):
        rows = list(result)
        assert dict(payload) == {"a": None}
        assert rows == expected


def test_unpackdict_sequence_with_integer_keys():
    table = [("data",), (["a"],)]
    assert list(unpackdict(table, "data", keys=[0, 1])) == [(0, 1), ("a", None)]

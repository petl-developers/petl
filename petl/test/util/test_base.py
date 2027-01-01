import builtins
import pickle
import shelve
import sys
from contextlib import closing
from types import FunctionType, ModuleType

import pytest

import petl as etl
import petl.util.base as base
from petl.errors import FieldSelectionError
from petl.test.helpers import eq_, ieq
from petl.util.base import (
    PetlAstEval,
    data,
    dicts,
    expr,
    fieldnames,
    header,
    itervalues,
    namedtuples,
    records,
    rowgroupby,
    values,
)
from petl.util.lookups import recordlookup


def test_tabulate():
    starts = []

    @etl.tabulate
    def numbers(stop, *, start):
        starts.append(start)
        yield ('number',)
        for n in range(start, stop):
            yield (n,)

    table = numbers(4, start=2)
    assert starts == []
    first = iter(table)
    assert next(first) == ('number',)
    assert next(first) == (2,)
    assert table.values('number').list() == [2, 3]
    assert list(first) == [(3,)]
    assert starts == [2, 2]


@etl.tabulate
def _number_rows(stop, *, start):
    yield ('number',)
    for n in range(start, stop):
        yield (n,)


def test_tabulate_pickle():
    table = _number_rows(4, start=2)
    restored = pickle.loads(pickle.dumps(table))
    expected = [('number',), (2,), (3,)]
    assert list(restored) == expected
    assert list(restored) == expected


def test_header():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = header(table)
    expect = ('foo', 'bar')
    eq_(expect, actual)
    table = (['foo', 'bar'], ['a', 1], ['b', 2])
    actual = header(table)
    eq_(expect, actual)


def test_fieldnames():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = fieldnames(table)
    expect = ('foo', 'bar')
    eq_(expect, actual)

    class CustomField:

        def __init__(self, key, description):
            self.key = key
            self.description = description

        def __str__(self):
            return self.key

        def __repr__(self):
            return 'CustomField(%r, %r)' % (self.key, self.description)

    table = ((CustomField('foo', 'Get some foo.'),
              CustomField('bar', 'A lot of bar.')),
             ('a', 1),
             ('b', 2))
    actual = fieldnames(table)
    expect = ('foo', 'bar')
    eq_(expect, actual)


def test_data():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = data(table)
    expect = (('a', 1), ('b', 2))
    ieq(expect, actual)


def test_data_headerless():
    table = []
    actual = data(table)
    expect = []
    ieq(expect, actual)


def test_dicts():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = dicts(table)
    expect = ({'foo': 'a', 'bar': 1}, {'foo': 'b', 'bar': 2})
    ieq(expect, actual)


def test_dicts_headerless():
    table = []
    actual = dicts(table)
    expect = []
    ieq(expect, actual)


def test_dicts_shortrows():
    table = (('foo', 'bar'), ('a', 1), ('b',))
    actual = dicts(table)
    expect = ({'foo': 'a', 'bar': 1}, {'foo': 'b', 'bar': None})
    ieq(expect, actual)


@pytest.mark.parametrize("row_type", [tuple, list])
def test_dicts_plain_header_rows_preserve_existing_semantics(row_type):
    table = (
        ('foo', 'bar', 'foo'),
        row_type((1, 2, 3)),
        row_type((4, 5, 6, 7)),
        row_type((8,)),
        row_type(()),
    )
    assert dicts(table, missing='MISSING').list() == [
        {'foo': 3, 'bar': 2},
        {'foo': 6, 'bar': 5},
        {'foo': 'MISSING', 'bar': 'MISSING'},
        {'foo': 'MISSING', 'bar': 'MISSING'},
    ]
    assert dicts(table, 1, 2).list() == [{'foo': 6, 'bar': 5}]
    assert dicts(((), row_type((1, 2)))).list() == [{}]


def test_dicts_short_rows_preserve_none_and_missing_identity():
    missing = object()
    table = (("a", "b", "c"), [None], (1, None))
    assert dicts(table, missing=missing).list() == [
        {"a": None, "b": missing, "c": missing},
        {"a": 1, "b": None, "c": missing},
    ]


def test_dicts_preserves_custom_row_indexing():
    class Row(tuple):
        def __getitem__(self, index):
            return super().__getitem__(index) * 10

    assert dicts((('a', 'b'), Row((1, 2)))).list() == [{'a': 10, 'b': 20}]


def test_dicts_preserves_mutable_and_non_string_headers():
    fields = ['a', 'b']

    def rows():
        yield fields
        yield (1, 2)
        fields[0] = 3
        yield (4, 5)

    assert dicts(rows()).list() == [{'a': 1, 'b': 2}, {'3': 4, 'b': 5}]

    class Field:
        name = 'before'

        def __str__(self):
            return self.name

    field = Field()

    def named_rows():
        yield (field,)
        yield (1,)
        field.name = 'after'
        yield (2,)

    assert dicts(named_rows()).list() == [{'before': 1}, {'after': 2}]


def test_records():
    table = (('foo', 'bar'), ('a', 1), ('b', 2), ('c', 3))
    actual = records(table)
    # access items
    it = iter(actual)
    o = next(it)
    eq_('a', o['foo'])
    eq_(1, o['bar'])
    o = next(it)
    eq_('b', o['foo'])
    eq_(2, o['bar'])
    # access attributes
    it = iter(actual)
    o = next(it)
    eq_('a', o.foo)
    eq_(1, o.bar)
    o = next(it)
    eq_('b', o.foo)
    eq_(2, o.bar)
    # access with get() method
    it = iter(actual)
    o = next(it)
    eq_('a', o.get('foo'))
    eq_(1, o.get('bar'))
    eq_(None, o.get('baz'))
    eq_('qux', o.get('baz', default='qux'))


@pytest.mark.parametrize('protocol', range(pickle.HIGHEST_PROTOCOL + 1))
@pytest.mark.parametrize('row', [('a',), ('a', 1), ('a', 1, True)])
def test_records_pickle(protocol, row):
    original = next(iter(records([['foo', 'bar'], row], missing='missing')))
    original.extra = {'nested': [1, 2]}
    restored = pickle.loads(pickle.dumps(original, protocol=protocol))
    eq_(type(original), type(restored))
    eq_(tuple(original), tuple(restored))
    eq_(original.flds, restored.flds)
    eq_(original.missing, restored.missing)
    eq_(original.extra, restored.extra)
    eq_(original[0], restored[0])
    eq_(original['bar'], restored['bar'])
    eq_(original.bar, restored.bar)
    with pytest.raises(KeyError):
        restored['unknown']
    with pytest.raises(AttributeError):
        restored.unknown


def test_records_legacy_pickle():
    # Protocol 0 output produced before Record defined its own reducer.
    payload = (b'ccopy_reg\n_reconstructor\np0\n(cpetl.util.base\nRecord\np1\n'
               b'c__builtin__\ntuple\np2\n(Va\np3\ntp4\ntp5\nRp6\n(dp7\n'
               b'Vflds\np8\n(lp9\nVfoo\np10\naVbar\np11\nasVmissing\np12\ng12\nsb.')
    restored = pickle.loads(payload)
    eq_(('a',), tuple(restored))
    eq_('a', restored.foo)
    eq_('missing', restored.bar)


def test_recordlookup_shelve(tmpdir):
    filename = str(tmpdir.join('records'))
    table = [['foo', 'bar'], ['a', 1], ['a', 2]]
    with closing(shelve.open(filename)) as database:
        recordlookup(table, 'foo', dictionary=database)
    with closing(shelve.open(filename)) as database:
        eq_([1, 2], [record.bar for record in database['a']])
        eq_(['a', 'a'], [record['foo'] for record in database['a']])


def test_records_headerless():
    table = []
    actual = records(table)
    expect = []
    ieq(expect, actual)


def test_record_attribute_scans_fields_once():
    comparisons = []

    class Field(str):
        def __eq__(self, other):
            comparisons.append(self)
            return super().__eq__(other)

    fields = [Field('first'), Field('target'), Field('target')]
    record = base.Record((1, 2, 3), fields)
    assert record.target == 2
    assert len(comparisons) == 2


def test_record_attribute_respects_tuple_subclass():
    class ScaledTuple(tuple):
        __slots__ = ()

        def __getitem__(self, key):
            return super().__getitem__(key) * 2

    class ScaledRecord(base.Record, ScaledTuple):
        pass

    assert ScaledRecord((3,), ['value']).value == 6


def test_record_attribute_propagates_comparison_errors():
    class Field:
        def __eq__(self, other):
            raise ValueError('invalid field comparison')

    with pytest.raises(ValueError, match='invalid field comparison'):
        getattr(base.Record((1,), [Field()]), 'value')


def test_records_errors():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = records(table)
    # access items
    it = iter(actual)
    o = next(it)
    try:
        o['baz']
    except KeyError:
        pass
    else:
        raise Exception('expected exception not raised')
    try:
        o.baz
    except AttributeError:
        pass
    else:
        raise Exception('expected exception not raised')


def test_records_unevenrows():
    table = (('foo', 'bar'), ('a', 1, True), ('b',))
    actual = records(table)
    # access items
    it = iter(actual)
    o = next(it)
    eq_('a', o['foo'])
    eq_(1, o['bar'])
    o = next(it)
    eq_('b', o['foo'])
    eq_(None, o['bar'])
    # access attributes
    it = iter(actual)
    o = next(it)
    eq_('a', o.foo)
    eq_(1, o.bar)
    o = next(it)
    eq_('b', o.foo)
    eq_(None, o.bar)


def test_namedtuples():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = namedtuples(table)
    it = iter(actual)
    o = next(it)
    eq_('a', o.foo)
    eq_(1, o.bar)
    o = next(it)
    eq_('b', o.foo)
    eq_(2, o.bar)


def test_namedtuples_headerless():
    table = []
    actual = namedtuples(table)
    expect = []
    ieq(expect, actual)


def test_namedtuples_unevenrows():
    table = (('foo', 'bar'), ('a', 1, True), ('b',))
    actual = namedtuples(table)
    it = iter(actual)
    o = next(it)
    eq_('a', o.foo)
    eq_(1, o.bar)
    o = next(it)
    eq_('b', o.foo)
    eq_(None, o.bar)


def test_itervalues():

    table = (('foo', 'bar', 'baz'),
             ('a', 1, True),
             ('b', 2),
             ('b', 7, False))

    actual = itervalues(table, 'foo')
    expect = ('a', 'b', 'b')
    ieq(expect, actual)

    actual = itervalues(table, 'bar')
    expect = (1, 2, 7)
    ieq(expect, actual)

    actual = itervalues(table, ('foo', 'bar'))
    expect = (('a', 1), ('b', 2), ('b', 7))
    ieq(expect, actual)

    actual = itervalues(table, 'baz')
    expect = (True, None, False)
    ieq(expect, actual)

    actual = itervalues(table, ('foo', 'baz'))
    expect = (('a', True), ('b', None), ('b', False))
    ieq(expect, actual)


def test_values_missing_negative_index():
    table = (("name", "qty", "unit"), ("a", 1, "kg"), ("b",), (), ("c", 2))

    assert list(values(table, "name", -2, missing="?")) == [
        ("a", 1),
        ("b", "?"),
        ("?", "?"),
        ("c", "c"),
    ]


def test_itervalues_headerless():
    table = []
    actual = itervalues(table, 'foo')
    with pytest.raises(FieldSelectionError):
        for i in actual:
            pass


def test_values():

    table = (('foo', 'bar', 'baz'),
             ('a', 1, True),
             ('b', 2),
             ('b', 7, False))

    actual = values(table, 'foo')
    expect = ('a', 'b', 'b')
    ieq(expect, actual)
    ieq(expect, actual)

    actual = values(table, 'bar')
    expect = (1, 2, 7)
    ieq(expect, actual)
    ieq(expect, actual)

    # old style signature for multiple fields, still supported
    actual = values(table, ('foo', 'bar'))
    expect = (('a', 1), ('b', 2), ('b', 7))
    ieq(expect, actual)
    ieq(expect, actual)

    # as of 0.24 new style signature for multiple fields
    actual = values(table, 'foo', 'bar')
    expect = (('a', 1), ('b', 2), ('b', 7))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = values(table, 'baz')
    expect = (True, None, False)
    ieq(expect, actual)
    ieq(expect, actual)


def test_values_headerless():
    table = []
    actual = values(table, 'foo')
    with pytest.raises(FieldSelectionError):
        for i in actual:
            pass


def test_rowgroupby():

    table = (('foo', 'bar', 'baz'),
             ('a', 1, True),
             ('b', 2, True),
             ('b', 3))

    # simplest form

    g = rowgroupby(table, 'foo')

    key, vals = next(g)
    vals = list(vals)
    eq_('a', key)
    eq_(1, len(vals))
    eq_(('a', 1, True), vals[0])

    key, vals = next(g)
    vals = list(vals)
    eq_('b', key)
    eq_(2, len(vals))
    eq_(('b', 2, True), vals[0])
    eq_(('b', 3), vals[1])

    # specify value

    g = rowgroupby(table, 'foo', 'bar')

    key, vals = next(g)
    vals = list(vals)
    eq_('a', key)
    eq_(1, len(vals))
    eq_(1, vals[0])

    key, vals = next(g)
    vals = list(vals)
    eq_('b', key)
    eq_(2, len(vals))
    eq_(2, vals[0])
    eq_(3, vals[1])

    # callable key

    g = rowgroupby(table, lambda r: r['foo'], lambda r: r['baz'])

    key, vals = next(g)
    vals = list(vals)
    eq_('a', key)
    eq_(1, len(vals))
    eq_(True, vals[0])

    key, vals = next(g)
    vals = list(vals)
    eq_('b', key)
    eq_(2, len(vals))
    eq_(True, vals[0])
    eq_(None, vals[1])  # gets padded


def test_rowgroupby_headerless():
    table = []
    with pytest.raises(FieldSelectionError):
        rowgroupby(table, 'foo')


def test_expr_ok():
    fu = expr("{foo} * {bar}")
    res = fu({'foo': 3, 'bar': 2})
    eq_(6, res)


def test_expr_nok():
    fu = expr("{foo2} * {bar2}", trusted=True)
    with pytest.raises(KeyError) as exc_info:
        fu({'foo': 3, 'bar': 2})
        assert exc_info is not None


def test_expr_inject():
    with pytest.raises(Exception) as exc_info:
        # trick: using trusted=None will allow to skip using asteval
        fu = expr("__import__('os').system('ls')", trusted=None)
        fu({'foo': 3, 'bar': 2})
        assert exc_info is not None


def _has_asteval():
    try:
        import asteval
        return True
    except ImportError:
        return False


@pytest.mark.parametrize('trusted_values', [(True, False), (False, True, None)],
                         ids=['trusted-first', 'untrusted-first'])
def test_expr_selects_impl_per_call(monkeypatch, trusted_values):
    monkeypatch.setitem(sys.modules, 'asteval', ModuleType('asteval'))
    monkeypatch.setattr(base, '_safe_expr', lambda s: ('safe', s))
    monkeypatch.setattr(base, '_unsafe_expr', lambda s: ('unsafe', s))
    for trusted in trusted_values:
        expected = 'safe' if trusted is False else 'unsafe'
        eq_((expected, "rec['foo']+1"), expr('{foo}+1', trusted=trusted))


@pytest.mark.skipif(not _has_asteval(), reason='asteval is not installed')
@pytest.mark.parametrize('trusted', [True, None])
def test_expr_trusted_then_untrusted(trusted):
    trusted_expr = expr('{foo} + 1', trusted=trusted)
    assert isinstance(trusted_expr, FunctionType)
    untrusted_expr = expr('{foo} + 1', trusted=False)
    assert isinstance(untrusted_expr, PetlAstEval)
    eq_(4, untrusted_expr({'foo': 3}))


@pytest.mark.skipif(not _has_asteval(), reason='asteval is not installed')
@pytest.mark.parametrize('trusted', [True, None])
def test_expr_untrusted_then_trusted(trusted):
    untrusted_expr = expr('{foo} + 1', trusted=False)
    assert isinstance(untrusted_expr, PetlAstEval)
    trusted_expr = expr('{foo} + 1', trusted=trusted)
    assert isinstance(trusted_expr, FunctionType)
    eq_(4, trusted_expr({'foo': 3}))


@pytest.mark.skipif(not _has_asteval(), reason='asteval is not installed')
@pytest.mark.parametrize('text', ['{foo} > 1\nleaked = 42',
                                  '{foo} > 1; leaked = 42',
                                  '', '   ', '# a comment'])
def test_expr_untrusted_rejects_statements(text):
    with pytest.raises(SyntaxError, match='not a single expression'):
        expr(text, trusted=False)


@pytest.mark.skipif(not _has_asteval(), reason='asteval is not installed')
def test_expr_untrusted_invalid_on_header_only_table():
    with pytest.raises(SyntaxError):
        etl.select([['foo']], '{foo} >', trusted=False)


@pytest.mark.skipif(not _has_asteval(), reason='asteval is not installed')
def test_expr_untrusted_accepts_surrounding_whitespace():
    eq_(4, expr(' {foo} + 1 ', trusted=False)({'foo': 3}))


def test_expr_untrusted_without_asteval(monkeypatch):
    monkeypatch.setitem(sys.modules, 'asteval', None)
    with pytest.raises(ImportError, match="pip install asteval") as exc_info:
        expr('{foo} + 1', trusted=False)
    assert "trusted=True" not in str(exc_info.value)
    fu = expr('{foo} + 1', trusted=True)
    assert isinstance(fu, FunctionType)
    eq_(4, fu({'foo': 3}))


def test_expr_untrusted_asteval_dependency_error_propagates(monkeypatch):
    real_import = builtins.__import__
    original = ModuleNotFoundError(
        "No module named 'missing_dep'", name='missing_dep')

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == 'asteval':
            raise original
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.delitem(sys.modules, 'asteval', raising=False)
    monkeypatch.setattr(builtins, '__import__', fake_import)
    with pytest.raises(ModuleNotFoundError) as exc_info:
        expr('{foo} + 1', trusted=False)
    assert exc_info.value is original
    assert exc_info.value.name == 'missing_dep'
    assert exc_info.value.__cause__ is None
    assert not exc_info.value.__suppress_context__
    assert "pip install asteval" not in str(exc_info.value)


def test_expr_untrusted():
    if _has_asteval():
        with pytest.raises((ValueError, TypeError)) as exc_info:
            _fu = expr("__import__('os').system('ls')", trusted=False)
            if _fu is not None:
                _fu({'foo': 3, 'bar': 2})
            assert exc_info is not None


def test_expr_ok_untrusted():
    if _has_asteval():
        fu = expr("{foo} * {bar}")
        res = fu({'foo': 3, 'bar': 2})
        eq_(6, res)


def test_expr_nok_untrusted():
    if _has_asteval():
        fu = expr("{foo2} * {bar2}", trusted=True)
        with pytest.raises(KeyError) as exc_info:
            fu({'foo': 3, 'bar': 2})
            assert exc_info is not None


def test_distinctvalues():
    import petl as etl

    table = [('name', 'score'), ('b', 2), ('a', 1), ('b', 2), ('a', 3)]
    assert etl.distinctvalues(table, 'name') == ['b', 'a']
    assert etl.distinctvalues(table, 1) == [2, 1, 3]
    assert etl.distinctvalues(table, 'name', 'score') == [
        ('b', 2), ('a', 1), ('a', 3)]
    assert etl.wrap(table).distinctvalues('name') == ['b', 'a']
    assert etl.distinctvalues((row for row in table), 'name') == ['b', 'a']


def test_distinctvalues_empty():
    import petl as etl

    assert etl.distinctvalues([('name',)], 'name') == []


def test_distinctvalues_missing():
    import petl as etl

    table = [('name', 'score'), ('b',), ('a', 1), ('b',), ('c', None)]
    assert etl.distinctvalues(table, 'score') == [None, 1]
    assert etl.distinctvalues(table, 'score', missing='unknown') == [
        'unknown', 1, None]


def test_distinctvalues_unhashable():
    import petl as etl

    with pytest.raises(TypeError):
        etl.distinctvalues([['value'], [[1, 2]]], 'value')


def test_distinctvalues_invalid_field():
    import petl as etl

    with pytest.raises(FieldSelectionError):
        etl.distinctvalues([['value'], [1]], 'missing')


@pytest.mark.parametrize('method, args, expected', [
    ('imap', (lambda value: value * 2,), [2, 4, 6]),
    ('ifilter', (lambda value: value % 2,), [1, 3]),
    ('ifilterfalse', (lambda value: value % 2,), [2]),
    ('izip', ([4, 5],), [(1, 4), (2, 5)]),
    ('izip_longest', ([4, 5],), [(1, 4), (2, 5), (3, None)]),
])
def test_values_legacy_iterator_methods_are_lazy(method, args, expected):
    consumed = []

    def source():
        yield ('value',)
        for value in (1, 2, 3):
            consumed.append(value)
            yield (value,)

    result = getattr(values(source(), 'value'), method)(*args)
    assert consumed == []
    assert iter(result) is result
    assert list(result) == expected

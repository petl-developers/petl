import pytest

import petl as etl
from petl.io.numpy import fromarray, toarray, torecarray
from petl.test.helpers import assert_almost_equal, eq_, ieq

try:
    import numpy as np  # noqa: F401
except ImportError as e:
    pytest.skip('SKIP numpy tests: %s' % e, allow_module_level=True)
else:

    def test_toarray_nodtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t)
        assert isinstance(a, np.ndarray)
        assert isinstance(a['foo'], np.ndarray)
        assert isinstance(a['bar'], np.ndarray)
        assert isinstance(a['baz'], np.ndarray)
        eq_('apples', a['foo'][0])
        eq_('oranges', a['foo'][1])
        eq_('pears', a['foo'][2])
        eq_(1, a['bar'][0])
        eq_(3, a['bar'][1])
        eq_(7, a['bar'][2])
        assert_almost_equal(2.5, a['baz'][0])
        assert_almost_equal(4.4, a['baz'][1])
        assert_almost_equal(.1, a['baz'][2])

    @pytest.mark.parametrize('convert', [toarray, torecarray])
    def test_sample_one_data_row(convert):
        a = convert(iter([('id',), (42,), (43,)]), sample=1)
        eq_(('id',), a.dtype.names)
        eq_('i', a['id'].dtype.kind)
        eq_([42, 43], a['id'].tolist())

    def test_sample_excludes_header():
        a = toarray([('name',), ('a',), ('hello',)], sample=2)
        eq_(['a', 'hello'], a['name'].tolist())

    def test_zero_sample_partial_dtype():
        a = toarray([('id', 'label'), (42, 'hello')], dtype={'id': 'i4'}, sample=0)
        eq_(np.dtype('i4'), a['id'].dtype)
        eq_(np.dtype(object), a['label'].dtype)
        eq_(['hello'], a['label'].tolist())

    def test_zero_sample_respects_count():
        table = iter([('name',), ('Ada',), ('Grace',)])
        a = toarray(table, sample=0, count=1)
        eq_(['Ada'], a['name'].tolist())
        eq_(('Grace',), next(table))
        with pytest.raises(ValueError):
            toarray([('name',), ('Bob',)], sample=0, count=2)

    def test_object_fields_before_numpy_123(monkeypatch):
        # Exercise the compatibility path even on jobs with a recent NumPy.
        monkeypatch.setattr(np, '__version__', '1.22.4')
        rows = [('value',), ('abc',), (42,)]
        a = toarray(rows, sample=0)
        eq_(['abc', 42], a['value'].tolist())
        with pytest.raises(ValueError):
            toarray(rows, sample=0, count=3)

    def test_sample_header_only():
        a = toarray([('id',)], sample=1)
        eq_(('id',), a.dtype.names)
        eq_(0, len(a))

    def test_toarray_lists():
        t = [['foo', 'bar', 'baz'],
             ['apples', 1, 2.5],
             ['oranges', 3, 4.4],
             ['pears', 7, .1]]
        a = toarray(t)
        assert isinstance(a, np.ndarray)
        assert isinstance(a['foo'], np.ndarray)
        assert isinstance(a['bar'], np.ndarray)
        assert isinstance(a['baz'], np.ndarray)
        eq_('apples', a['foo'][0])
        eq_('oranges', a['foo'][1])
        eq_('pears', a['foo'][2])
        eq_(1, a['bar'][0])
        eq_(3, a['bar'][1])
        eq_(7, a['bar'][2])
        assert_almost_equal(2.5, a['baz'][0], places=6)
        assert_almost_equal(4.4, a['baz'][1], places=6)
        assert_almost_equal(.1, a['baz'][2], places=6)

    def test_torecarray():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = torecarray(t)
        assert isinstance(a, np.ndarray)
        assert isinstance(a.foo, np.ndarray)
        assert isinstance(a.bar, np.ndarray)
        assert isinstance(a.baz, np.ndarray)
        eq_('apples', a.foo[0])
        eq_('oranges', a.foo[1])
        eq_('pears', a.foo[2])
        eq_(1, a.bar[0])
        eq_(3, a.bar[1])
        eq_(7, a.bar[2])
        assert_almost_equal(2.5, a.baz[0], places=6)
        assert_almost_equal(4.4, a.baz[1], places=6)
        assert_almost_equal(.1, a.baz[2], places=6)

    def test_toarray_stringdtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t, dtype='U4, i2, f4')
        assert isinstance(a, np.ndarray)
        assert isinstance(a['foo'], np.ndarray)
        assert isinstance(a['bar'], np.ndarray)
        assert isinstance(a['baz'], np.ndarray)
        eq_('appl', a['foo'][0])
        eq_('oran', a['foo'][1])
        eq_('pear', a['foo'][2])
        eq_(1, a['bar'][0])
        eq_(3, a['bar'][1])
        eq_(7, a['bar'][2])
        assert_almost_equal(2.5, a['baz'][0], places=6)
        assert_almost_equal(4.4, a['baz'][1], places=6)
        assert_almost_equal(.1, a['baz'][2], places=6)

    def test_toarray_dictdtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t, dtype={'foo': 'U4'})  # specify partial dtype
        assert isinstance(a, np.ndarray)
        assert isinstance(a['foo'], np.ndarray)
        assert isinstance(a['bar'], np.ndarray)
        assert isinstance(a['baz'], np.ndarray)
        eq_('appl', a['foo'][0])
        eq_('oran', a['foo'][1])
        eq_('pear', a['foo'][2])
        eq_(1, a['bar'][0])
        eq_(3, a['bar'][1])
        eq_(7, a['bar'][2])
        assert_almost_equal(2.5, a['baz'][0])
        assert_almost_equal(4.4, a['baz'][1])
        assert_almost_equal(.1, a['baz'][2])

    def test_toarray_explicitdtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t, dtype=[('A', 'U4'), ('B', 'i2'), ('C', 'f4')])
        assert isinstance(a, np.ndarray)
        assert isinstance(a['A'], np.ndarray)
        assert isinstance(a['B'], np.ndarray)
        assert isinstance(a['C'], np.ndarray)
        eq_('appl', a['A'][0])
        eq_('oran', a['A'][1])
        eq_('pear', a['A'][2])
        eq_(1, a['B'][0])
        eq_(3, a['B'][1])
        eq_(7, a['B'][2])
        assert_almost_equal(2.5, a['C'][0], places=6)
        assert_almost_equal(4.4, a['C'][1], places=6)
        assert_almost_equal(.1, a['C'][2], places=6)

    def test_toarray_headeronly():
        t = [('foo', 'bar', 'baz')]
        a = toarray(t)
        assert isinstance(a, np.ndarray)
        eq_(0, len(a))
        eq_(('foo', 'bar', 'baz'), a.dtype.names)
        ieq(t, fromarray(a))

    def test_toarray_count():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t, dtype='U4, i2, f4', count=2)
        eq_(2, len(a))
        eq_('oran', a['foo'][1])
        a = toarray(t, dtype='U4, i2, f4', count=0)
        eq_(0, len(a))
        eq_(('foo', 'bar', 'baz'), a.dtype.names)
        with pytest.raises(ValueError):
            toarray(t, dtype='U4, i2, f4', count=4)

    def test_toarray_headeronly_count():
        t = [('foo', 'bar', 'baz')]
        a = toarray(t, count=0)
        eq_(0, len(a))
        eq_(('foo', 'bar', 'baz'), a.dtype.names)
        with pytest.raises(ValueError):
            toarray(t, dtype='U4, i2, f4', count=1)

    def test_fromarray():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        a = toarray(t)
        u = fromarray(a)
        ieq(t, u)

    def test_integration():
        t = etl.wrap([('foo', 'bar', 'baz'),
                      ('apples', 1, 2.5),
                      ('oranges', 3, 4.4),
                      ('pears', 7, .1)])
        a = t.toarray()
        u = etl.fromarray(a).convert('bar', int)
        ieq(t, u)

    def test_fromarray_compare_with_python_numbers():
        a = np.array([(3, 1.5), (7, 2.5), (12, 4.0)],
                     dtype=[('id', 'i8'), ('weight', 'f8')])
        t = etl.fromarray(a)
        names = [('id', 'name'), (7, 'seven'), (12, 'twelve')]
        ieq([('id', 'weight', 'name'), (7, 2.5, 'seven'), (12, 4.0, 'twelve')],
            t.join(names, key='id'))
        ieq([('id', 'weight'), (3, 1.5)], t.antijoin(names, key='id'))
        ieq([('id', 'weight'), (7, 2.5)], t.selectrangeopen('id', 5, 10))
        ieq([('id', 'weight'), (7, 2.5)], t.selectrangeclosed('id', 5, 10))

    def test_valuesarray_no_dtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]

        expect = np.array([1, 3, 7])
        actual = etl.wrap(t).values('bar').array()
        eq_(expect.dtype, actual.dtype)
        assert np.all(expect == actual)

    @pytest.mark.parametrize('count', [1, 2])
    def test_valuesarray_only_samples_values_within_count(count):
        records = [(11,), (13,), ('unselected',)]
        rows = iter([('score',)] + records)

        actual = etl.wrap(rows).values('score').array(count=count)

        expected = np.array([row[0] for row in records[:count]])
        eq_(expected.dtype, actual.dtype)
        np.testing.assert_array_equal(expected, actual)
        eq_(records[count], next(rows))

    def test_valuesarray_explicit_dtype():
        t = [('foo', 'bar', 'baz'),
             ('apples', 1, 2.5),
             ('oranges', 3, 4.4),
             ('pears', 7, .1)]
        expect = np.array([1, 3, 7], dtype='i2')
        actual = etl.wrap(t).values('bar').array(dtype='i2')
        eq_(expect.dtype, actual.dtype)
        assert np.all(expect == actual)

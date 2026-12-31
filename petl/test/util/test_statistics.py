from decimal import Decimal
from itertools import permutations
from math import isnan

from petl.test.helpers import eq_
from petl.util.statistics import limits, stats


def test_stats():

    table = (('foo', 'bar', 'baz'),
             ('A', 1, 2),
             ('B', '2', '3.4'),
             ('B', '3', '7.8', True),
             ('D', 'xyz', 9.0),
             ('E', None))

    result = stats(table, 'bar')
    eq_(1.0, result.min)
    eq_(3.0, result.max)
    eq_(6.0, result.sum)
    eq_(3, result.count)
    eq_(2, result.errors)
    eq_(2.0, result.mean)
    eq_(2/3, result.pvariance)
    eq_((2/3)**.5, result.pstdev)


def test_limits_missing_values():

    # None sorts before other values, as in sort(); a short row gives None
    table = (('foo', 'bar'),
             ('A', 2),
             ('B', None),
             ('C', 3),
             ('D',))

    eq_((None, 3), limits(table, 'bar'))


def test_limits_nan():

    # NaN is not ordered, so it does not replace a number
    table = (('foo',), (1,), (2,), (float('nan'),))

    eq_((1, 2), limits(table, 'foo'))


def test_limits_nan_position():

    # the result does not depend on where the NaN is
    for nan in (float('nan'), Decimal('NaN')):
        for vals in permutations((1, 2, nan)):
            eq_((1, 2), limits([('foo',)] + [(v,) for v in vals], 'foo'))
        for vals in permutations((None, 2, nan)):
            eq_((None, 2), limits([('foo',)] + [(v,) for v in vals], 'foo'))


def test_limits_only_nan():

    table = (('foo',), (float('nan'),), (float('nan'),))

    minv, maxv = limits(table, 'foo')
    assert isnan(minv)
    assert isnan(maxv)


def test_stats_nan_position():

    # text is parsed too, so a CSV file can contain NaN
    for nan in (float('nan'), 'NaN'):
        for vals in permutations((1, 2, nan)):
            result = stats([('foo',)] + [(v,) for v in vals], 'foo')
            eq_(1.0, result.min)
            eq_(2.0, result.max)
            eq_(3, result.count)
            assert isnan(result.mean)


def test_stats_only_nan():

    result = stats((('foo',), (float('nan'),)), 'foo')
    assert isnan(result.min)
    assert isnan(result.max)

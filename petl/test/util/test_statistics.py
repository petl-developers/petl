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

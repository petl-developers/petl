from collections import namedtuple
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from math import isfinite, isnan
from numbers import Rational, Real

from petl.comparison import Comparable
from petl.util.base import Table, values


def _is_nan(value):
    if isinstance(value, Decimal):
        return value.is_nan()
    return (
        isinstance(value, Real)
        and not isinstance(value, Rational)
        and isnan(value)
    )


def limits(table, field):
    """
    Find minimum and maximum values under the given field. E.g.::

        >>> import petl as etl
        >>> table = [['foo', 'bar'], ['a', 1], ['b', 2], ['b', 3]]
        >>> minv, maxv = etl.limits(table, 'bar')
        >>> minv
        1
        >>> maxv
        3

    The `field` argument can be a field name or index (starting from zero).

    Values are ordered as in :func:`petl.transform.sorts.sort`, so `None`
    is less than all other values. NaN has no order, so it is ignored unless
    the field has no other value.

    """

    vals = iter(values(table, field))
    minv = None
    for minv in vals:
        # a comparison with NaN is always false, so do not start from it
        if not _is_nan(minv):
            break
    maxv = minv
    for v in vals:
        try:
            lower, higher = v < minv, v > maxv
        except (InvalidOperation, TypeError):
            if _is_nan(v):
                continue
            cv = Comparable(v)
            lower, higher = cv < Comparable(minv), cv > Comparable(maxv)
        if lower:
            minv = v
        if higher:
            maxv = v
    return minv, maxv


Table.limits = limits


_stats = namedtuple('stats', ('count', 'errors', 'sum', 'min', 'max', 'mean',
                              'pvariance', 'pstdev'))


def stats(table, field):
    """
    Calculate basic descriptive statistics on a given field. E.g.::

        >>> import petl as etl
        >>> table = [['foo', 'bar', 'baz'],
        ...          ['A', 1, 2],
        ...          ['B', '2', '3.4'],
        ...          ['B', '3', '7.8', True],
        ...          ['D', 'xyz', 9.0],
        ...          ['E', None]]
        >>> etl.stats(table, 'bar')
        stats(count=3, errors=2, sum=6.0, min=1.0, max=3.0, mean=2.0, pvariance=0.6666666666666666, pstdev=0.816496580927726)

    The `field` argument can be a field name or index (starting from zero).

    NaN is ignored in `min` and `max` unless the field has no other number.
    The other results still include it.

    """

    _min = None
    _max = None
    _sum = 0
    _mean = 0
    _var = 0
    _count = 0
    _errors = 0
    for v in values(table, field):
        try:
            v = float(v)
        except (ValueError, TypeError):
            _errors += 1
        else:
            _count += 1
            if _min is None or isnan(_min) or v < _min:
                _min = v
            if _max is None or isnan(_max) or v > _max:
                _max = v
            _sum += v
            _mean, _var = onlinestats(v, _count, mean=_mean, variance=_var)
    _std = _var**.5
    return _stats(_count, _errors, _sum, _min, _max, _mean, _var, _std)


Table.stats = stats


def onlinestats(xi, n, mean=0, variance=0):
    """
    Update the running mean and variance with a new value, using Welford's
    online algorithm.

    `xi` is the new value and `n` is the count of values including `xi`.
    `mean` and `variance` are the running mean and variance of the previous
    `n - 1` values. Return the updated mean and variance as a pair, where
    the variance is the population variance (the mean squared deviation
    from the mean). The calculation keeps intermediate values finite when
    the running mean or variance would otherwise overflow. A constant
    sequence of finite floats retains zero variance.

    Used by :func:`petl.util.statistics.stats` and by the progress
    reporting in :mod:`petl.util.timing`.

    """
    # function to calculate online mean and variance
    meanprv = mean
    varianceprv = variance
    # Reweighting an unchanged mean can introduce a spurious deviation.
    if isinstance(xi, float) and isinstance(meanprv, float) and xi == meanprv:
        mean = meanprv
    else:
        mean = (((n - 1)*meanprv) + xi)/n
    if (not isfinite(mean) and isfinite(meanprv) and isfinite(xi)):
        if isinstance(meanprv, float) and isinstance(xi, float):
            # Keep cancellation exact on this exceptional binary-float path.
            mean = float(((n - 1) * Fraction.from_float(meanprv) +
                          Fraction.from_float(xi)) / n)
        else:
            delta = xi - meanprv
            if isfinite(delta):
                mean = meanprv + delta / n
            else:
                mean = (meanprv - meanprv / n) + xi / n
    variance = (((n - 1)*varianceprv) + ((xi - meanprv)*(xi - mean)))/n
    if (not isfinite(variance) and
            all(isfinite(v) for v in (xi, meanprv, mean, varianceprv))):
        # Divide before multiplying when finite state overflows internally.
        delta = xi - meanprv
        delta_new = xi - mean
        if isfinite(delta) and isfinite(delta_new):
            variance = (varianceprv - varianceprv / n) + (delta / n) * delta_new
    return mean, variance

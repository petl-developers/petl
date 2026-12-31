from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction

import pytest

from petl.comparison import Comparable
from petl.test.helpers import eq_, ieq


def test_comparable_fraction():
    value = Fraction(1, 2)
    assert Comparable(value) < Comparable(1)
    assert Comparable(0) < Comparable(value)
    values = ['text', Fraction(3, 2), Decimal('0.75'), None, value, 1]
    assert sorted(values, key=Comparable) == [
        None, value, Decimal('0.75'), 1, Fraction(3, 2), 'text']


def test_comparable_numpy_numbers():
    np = pytest.importorskip('numpy')
    d = ['a', 7, np.int64(3), None, np.float32(2.5), 5, np.int32(12), 4.5]
    a = sorted(d, key=Comparable)
    e = [None, np.float32(2.5), np.int64(3), 4.5, 5, 7, np.int32(12), 'a']
    eq_(e, a)


def test_comparable_numpy_durations():
    np = pytest.importorskip('numpy')
    d = [timedelta(days=2), np.timedelta64(3, 'D'), 9, np.timedelta64(1, 'D')]
    a = sorted(d, key=Comparable)
    eq_([9, np.timedelta64(1, 'D'), timedelta(days=2), np.timedelta64(3, 'D')], a)


def test_comparable():

    # bools
    d = [True, False]
    a = sorted(d, key=Comparable)
    e = [False, True]
    eq_(e, a)

    # ints
    d = [3, 1, 2]
    a = sorted(d, key=Comparable)
    e = [1, 2, 3]
    eq_(e, a)

    # floats
    d = [3., 1.2, 2.5]
    a = sorted(d, key=Comparable)
    e = [1.2, 2.5, 3.]
    eq_(e, a)

    # mixed numeric
    d = [3., 1, 2.5, Decimal('1.5')]
    a = sorted(d, key=Comparable)
    e = [1, Decimal('1.5'), 2.5, 3.]
    eq_(e, a)

    # mixed numeric and bool
    d = [True, False, -1.2, 2, .5]
    a = sorted(d, key=Comparable)
    e = [-1.2, False, .5, True, 2]
    eq_(e, a)

    # mixed numeric and None
    d = [3, None, 2.5]
    a = sorted(d, key=Comparable)
    e = [None, 2.5, 3.]
    eq_(e, a)

    # bytes
    d = [b'b', b'ccc', b'aa']
    a = sorted(d, key=Comparable)
    e = [b'aa', b'b', b'ccc']
    eq_(e, a)

    # text
    d = ['b', 'ccc', 'aa']
    a = sorted(d, key=Comparable)
    e = ['aa', 'b', 'ccc']
    eq_(e, a)

    # mixed bytes and text
    d = ['b', b'ccc', b'aa']
    a = sorted(d, key=Comparable)
    # N.B., expect always bytes < unicode
    e = [b'aa', b'ccc', 'b']
    eq_(e, a)

    # mixed bytes and None
    d = [b'b', b'ccc', None, b'aa']
    a = sorted(d, key=Comparable)
    e = [None, b'aa', b'b', b'ccc']
    eq_(e, a)

    # mixed text and None
    d = ['b', 'ccc', None, 'aa']
    a = sorted(d, key=Comparable)
    e = [None, 'aa', 'b', 'ccc']
    eq_(e, a)

    # mixed bytes, text and None
    d = ['b', b'ccc', None, b'aa']
    a = sorted(d, key=Comparable)
    # N.B., expect always bytes < unicode
    e = [None, b'aa', b'ccc', 'b']
    eq_(e, a)

    # mixed bytes, text, numbers and None
    d = ['b', True, b'ccc', False, None, b'aa', -1, 3.4]
    a = sorted(d, key=Comparable)
    e = [None, -1, False, True, 3.4, b'aa', b'ccc', 'b']
    eq_(e, a)


def test_comparable_datetime():

    dt = datetime.now().replace

    # datetimes
    d = [dt(hour=12), dt(hour=3), dt(hour=1)]
    a = sorted(d, key=Comparable)
    e = [dt(hour=1), dt(hour=3), dt(hour=12)]
    eq_(e, a)

    # mixed datetime and None
    d = [dt(hour=12), None, dt(hour=3), dt(hour=1)]
    a = sorted(d, key=Comparable)
    e = [None, dt(hour=1), dt(hour=3), dt(hour=12)]
    eq_(e, a)

    # mixed datetime, numbers, bytes, text and None
    d = [dt(hour=12), None, dt(hour=3), 'b', True, b'ccc', False, b'aa', -1,
         3.4]
    a = sorted(d, key=Comparable)
    # N.B., because bytes and unicode type names have changed in PY3,
    # petl uses PY2 type names to try and achieve consistent behaviour across
    # versions, i.e., 'datetime' < 'str' < 'unicode' rather than 'bytes' <
    # 'datetime' < 'str'
    e = [None, -1, False, True, 3.4, dt(hour=3), dt(hour=12), b'aa', b'ccc',
         'b']
    eq_(e, a)


def test_comparable_nested():

    # lists
    d = [[3], [1], [2]]
    a = sorted(d, key=Comparable)
    e = [[1], [2], [3]]
    eq_(e, a)

    # tuples
    d = [(3,), (1,), (2,)]
    a = sorted(d, key=Comparable)
    e = [(1,), (2,), (3,)]
    eq_(e, a)

    # mixed lists and numeric
    d = [3, 1, [2]]
    a = sorted(d, key=Comparable)
    e = [1, 3, [2]]
    eq_(e, a)

    # lists containing None
    d = [[3], [None], [2]]
    a = sorted(d, key=Comparable)
    e = [[None], [2], [3]]
    eq_(e, a)

    # mixed lists and tuples
    d = [[3], [1], (2,)]
    a = sorted(d, key=Comparable)
    e = [[1], (2,), [3]]
    eq_(e, a)

    # length 2 lists
    d = [[3, 2], [3, 1], [2]]
    a = sorted(d, key=Comparable)
    e = [[2], [3, 1], [3, 2]]
    eq_(e, a)

    dt = datetime.now().replace

    # mixed everything
    d = [dt(hour=12),
         None,
         (dt(hour=3), 'b'),
         True,
         [b'aa', False],
         (b'aa', -1),
         3.4]
    a = sorted(d, key=Comparable)
    e = [None,
         True,
         3.4,
         dt(hour=12),
         (dt(hour=3), 'b'),
         (b'aa', -1),
         [b'aa', False]]
    eq_(e, a)


def test_comparable_ieq_table():
    rows = [['Bob', 42, 33],
          ['Jim', 13, 69],
          ['Joe', 86, 17],
          ['Ted', 23, 51]]
    ieq(rows, rows)


def test_comparable_ieq_rows():
    rows = [['a', 'b', 'c'], [1, 2]]
    ieq(rows, rows)


def test_comparable_ieq_missing():
    x = ['a', 'b', 'c']
    y = ['a', 'b']
    with pytest.raises(AssertionError):
        ieq(x, y)
    with pytest.raises(AssertionError):
        ieq(y, x)


def test_enum_comparison_preserves_native_order_and_aliases():
    from enum import Enum, IntEnum

    class Region(Enum):
        SOUTH = 1
        NORTH = 2
        N = NORTH

    class Priority(IntEnum):
        LOW = 1
        HIGH = 2

    class Ordered(Enum):
        Z = 1
        A = 2

        def __lt__(self, other):
            return self.value < other.value

    class ReflectedOrder(Enum):
        Z = 1
        A = 2

        def __gt__(self, other):
            return self.value > other.value

    assert Comparable(Region.N) == Comparable(Region.NORTH)
    assert not Comparable(Region.N) < Comparable(Region.NORTH)
    assert Comparable(Region.NORTH) < Comparable(Region.SOUTH)
    assert Comparable(Priority.LOW) < Comparable(Priority.HIGH)
    assert Comparable(Ordered.Z) < Comparable(Ordered.A)
    assert Comparable(ReflectedOrder.Z) < Comparable(ReflectedOrder.A)

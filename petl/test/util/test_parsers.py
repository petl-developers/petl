import sys
from decimal import Decimal
from fractions import Fraction

from petl.test.helpers import eq_
from petl.util.parsers import boolparser, datetimeparser, numparser


def test_numparser():

    parsenumber = numparser()
    assert parsenumber('1') == 1
    assert parsenumber('1.0') == 1.0
    assert parsenumber(str(sys.maxsize + 1)) == sys.maxsize + 1
    assert parsenumber('3+4j') == 3 + 4j
    assert parsenumber('aaa') == 'aaa'
    assert parsenumber(None) is None


def test_numparser_strict():

    parsenumber = numparser(strict=True)
    assert parsenumber('1') == 1
    assert parsenumber('1.0') == 1.0
    assert parsenumber(str(sys.maxsize + 1)) == sys.maxsize + 1
    assert parsenumber('3+4j') == 3 + 4j
    try:
        parsenumber('aaa')
    except ValueError:
        pass  # expected
    else:
        assert False, 'expected exception'
    try:
        parsenumber(None)
    except TypeError:
        pass  # expected
    else:
        assert False, 'expected exception'


def test_laxparsers():

    p1 = datetimeparser('%Y-%m-%dT%H:%M:%S')
    try:
        p1('2002-12-25 00:00:00')
    except ValueError:
        pass
    else:
        assert False, 'expected exception'

    p2 = datetimeparser('%Y-%m-%dT%H:%M:%S', strict=False)
    try:
        v = p2('2002-12-25 00:00:00')
    except ValueError:
        assert False, 'did not expect exception'
    else:
        eq_('2002-12-25 00:00:00', v)


def test_boolparser_non_strict():

    parsebool = boolparser(strict=False)
    assert parsebool(' Yes ') is True
    assert parsebool('n') is False
    eq_(' Maybe ', parsebool(' Maybe '))
    assert parsebool(None) is None
    eq_(2, parsebool(2))


def test_numparser_attempts_integer_conversion_once():
    class FloatValue:
        def __init__(self):
            self.int_calls = 0

        def __int__(self):
            self.int_calls += 1
            raise ValueError('not an integer')

        def __float__(self):
            return 1.25

    value = FloatValue()
    assert numparser()(value) == 1.25
    assert value.int_calls == 1


def test_numparser_keeps_non_integral_numbers():
    for strict in (False, True):
        parsenumber = numparser(strict=strict)
        for v in (2.7, -0.5, float('inf'), Decimal('2.5'), Fraction(1, 3),
                  3 + 4j):
            assert parsenumber(v) == v
            assert type(parsenumber(v)) is type(v)
        assert parsenumber(True) == 1
        assert type(parsenumber(True)) is int

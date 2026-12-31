import logging
import subprocess
import sys

import pytest

import petl as etl
from petl.errors import FieldSelectionError
from petl.test.helpers import ieq
from petl.transform.validation import validate

logger = logging.getLogger(__name__)
debug = logger.debug


def test_constraints():

    constraints = [
        dict(name='C1', field='foo', test=int),
        dict(name='C2', field='bar', test=etl.dateparser('%Y-%m-%d')),
        dict(name='C3', field='baz', assertion=lambda v: v in ['Y', 'N']),
        dict(name='C4', assertion=lambda row: None not in row)
    ]

    table = (('foo', 'bar', 'baz'),
             (1, '2000-01-01', 'Y'),
             ('x', '2010-10-10', 'N'),
             (2, '2000/01/01', 'Y'),
             (3, '2015-12-12', 'x'),
             (4, None, 'N'),
             ('y', '1999-99-99', 'z'))

    expect = (('name', 'row', 'field', 'value', 'error'),
              ('C1', 2, 'foo', 'x', 'ValueError'),
              ('C2', 3, 'bar', '2000/01/01', 'ValueError'),
              ('C3', 4, 'baz', 'x', 'AssertionError'),
              ('C2', 5, 'bar', None, 'AttributeError'),
              ('C4', 5, None, None, 'AssertionError'),
              ('C1', 6, 'foo', 'y', 'ValueError'),
              ('C2', 6, 'bar', '1999-99-99', 'ValueError'),
              ('C3', 6, 'baz', 'z', 'AssertionError'))

    actual = validate(table, constraints)
    debug(actual)

    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('field, expected', [(0, 'bad-left'), ('', 'bad-right')])
def test_problem_value_for_falsy_field(field, expected):
    table = (('ordinary', ''), ('bad-left', 'bad-right'))
    constraints = [dict(name='integer', field=field, test=int)]

    ieq((('name', 'row', 'field', 'value', 'error'),
         ('integer', 1, field, expected, 'ValueError')),
        validate(table, constraints))


def test_non_optional_constraint_with_missing_field():
    constraints = [
        dict(name='C1', field='foo', test=int),
    ]

    table = (('bar', 'baz'),
             ('1999-99-99', 'z'))

    actual = validate(table, constraints)
    with pytest.raises(FieldSelectionError):
        debug(actual)


def test_optional_constraint_with_missing_field():
    constraints = [
        dict(name='C1', field='foo', test=int, optional=True),
    ]

    table = (('bar', 'baz'),
             ('1999-99-99', 'z'))

    expect = (('name', 'row', 'field', 'value', 'error'),)

    actual = validate(table, constraints)
    debug(actual)

    ieq(expect, actual)


def test_row_length():

    table = (('foo', 'bar', 'baz'),
             (1, '2000-01-01', 'Y'),
             ('x', '2010-10-10'),
             (2, '2000/01/01', 'Y', True))

    expect = (('name', 'row', 'field', 'value', 'error'),
              ('__len__', 2, None, 2, 'AssertionError'),
              ('__len__', 3, None, 4, 'AssertionError'))

    actual = validate(table)
    debug(actual)

    ieq(expect, actual)
    ieq(expect, actual)


def test_header():

    header = ('foo', 'bar', 'baz')

    table = (('foo', 'bar', 'bazzz'),
             (1, '2000-01-01', 'Y'),
             ('x', '2010-10-10', 'N'))

    expect = (('name', 'row', 'field', 'value', 'error'),
              ('__header__', 0, None, None, 'AssertionError'))

    actual = validate(table, header=header)
    debug(actual)

    ieq(expect, actual)
    ieq(expect, actual)

    header = ('foo', 'bar', 'baz', 'quux')

    table = (('foo', 'bar', 'baz'),
             (1, '2000-01-01', 'Y'),
             ('x', '2010-10-10', 'N'))

    expect = (('name', 'row', 'field', 'value', 'error'),
              ('__header__', 0, None, None, 'AssertionError'),
              ('__len__', 1, None, 3, 'AssertionError'),
              ('__len__', 2, None, 3, 'AssertionError'))

    actual = validate(table, header=header)
    debug(actual)

    ieq(expect, actual)
    ieq(expect, actual)


def test_validation_headerless():
    header = ('foo', 'bar', 'baz')
    table = []
    # Expect only a missing header - no exceptions please
    expect = (('name', 'row', 'field', 'value', 'error'),
              ('__header__', 0, None, None, 'AssertionError'))
    actual = validate(table, header=header)
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('optimization', ['-O', '-OO'])
def test_validation_with_optimization(optimization):
    code = """
from unittest import TestCase
from petl import validate

check = TestCase().assertEqual
header = ('name', 'row', 'field', 'value', 'error')

check(list(validate([('actual',), (1,)], header=('expected',))),
      [header, ('__header__', 0, None, None, 'AssertionError')])
check(list(validate([('value',), (), (1, 2)])),
      [header, ('__len__', 1, None, 0, 'AssertionError'),
       ('__len__', 2, None, 2, 'AssertionError')])

def positive(value):
    return value > 0

constraints = [dict(name='positive', field='value', assertion=positive)]
check(list(validate([('value',), (1,), (-1,), (2,)], constraints)),
      [header, ('positive', 2, 'value', -1, 'AssertionError')])
constraints = [dict(name='not_none', assertion=lambda row: None not in row)]
check(list(validate([('value',), (1,), (None,)], constraints)),
      [header, ('not_none', 2, None, None, 'AssertionError')])

def invalid(value):
    raise ValueError('invalid value')

constraints = [dict(name='invalid', field='value', assertion=invalid)]
check(list(validate([('value',), (1,)], constraints)),
      [header, ('invalid', 1, 'value', 1, 'ValueError')])

constraints = [dict(name='positive', field='value', assertion=positive)]
check(list(validate([('value',), (1,)], constraints, header=('value',))),
      [header])
"""
    subprocess.check_call([sys.executable, optimization, '-c', code])


def test_optional_constraint_with_index_and_compound_fields():
    table = (
        ('foo', 'bar'),
        ('bad', 1),
        (5, 1),
        (1, 'nope'),
    )
    constraints = [
        {'name': 'first_int', 'field': 0, 'test': int, 'optional': True},
        {'name': 'last_int', 'field': -1, 'test': int, 'optional': True},
        {
            'name': 'ordered',
            'field': ('foo', 'bar'),
            'assertion': lambda pair: pair[0] < pair[1],
            'optional': True,
        },
        {
            'name': 'ordered_idx',
            'field': [0, -1],
            'assertion': lambda pair: pair[0] < pair[1],
            'optional': True,
        },
        {'name': 'oob_pos', 'field': 5, 'test': int, 'optional': True},
        {'name': 'oob_neg', 'field': -5, 'test': int, 'optional': True},
        {
            'name': 'missing_compound',
            'field': ('foo', 'missing'),
            'assertion': lambda pair: True,
            'optional': True,
        },
        {'name': 'empty_spec', 'field': (), 'test': int, 'optional': True},
    ]

    expect = (
        ('name', 'row', 'field', 'value', 'error'),
        ('first_int', 1, 0, 'bad', 'ValueError'),
        ('ordered', 1, ('foo', 'bar'), ('bad', 1), 'TypeError'),
        ('ordered_idx', 1, [0, -1], ('bad', 1), 'TypeError'),
        ('ordered', 2, ('foo', 'bar'), (5, 1), 'AssertionError'),
        ('ordered_idx', 2, [0, -1], (5, 1), 'AssertionError'),
        ('last_int', 3, -1, 'nope', 'ValueError'),
        ('ordered', 3, ('foo', 'bar'), (1, 'nope'), 'TypeError'),
        ('ordered_idx', 3, [0, -1], (1, 'nope'), 'TypeError'),
    )

    actual = validate(table, constraints)
    ieq(expect, actual)
    ieq(expect, actual)


def test_optional_constraint_with_index_on_empty_table():
    constraints = [
        {'name': 'first', 'field': 0, 'test': int, 'optional': True},
        {'name': 'last', 'field': -1, 'test': int, 'optional': True},
    ]
    expect = (('name', 'row', 'field', 'value', 'error'),)

    actual = validate([], constraints)
    ieq(expect, actual)
    ieq(expect, actual)


def test_negative_field_index_on_ragged_rows():
    table = (
        ('foo', 'bar', 'baz'),
        (1, 2),
        (1, 2, 3, 'extra'),
        (1, 2, 'bad', 4),
    )
    constraints = [
        {'name': 'last_int', 'field': -1, 'test': int},
        {
            'name': 'pair_no_none',
            'field': ('foo', -1),
            'assertion': lambda pair: None not in pair and pair[1] != 'extra',
        },
    ]

    expect = (
        ('name', 'row', 'field', 'value', 'error'),
        ('__len__', 1, None, 2, 'AssertionError'),
        ('last_int', 1, -1, None, 'TypeError'),
        ('pair_no_none', 1, ('foo', -1), (1, None), 'AssertionError'),
        ('__len__', 2, None, 4, 'AssertionError'),
        ('__len__', 3, None, 4, 'AssertionError'),
        ('last_int', 3, -1, 'bad', 'ValueError'),
    )

    actual = validate(table, constraints)
    ieq(expect, actual)
    ieq(expect, actual)


def test_negative_field_index_with_expected_header():
    table = (('foo', 'bar'), (1, 'ok'))
    constraints = [
        {'name': 'last_ok', 'field': -1, 'assertion': lambda v: v == 'ok'},
    ]

    expect = (
        ('name', 'row', 'field', 'value', 'error'),
        ('__header__', 0, None, None, 'AssertionError'),
        ('__len__', 1, None, 2, 'AssertionError'),
        ('last_ok', 1, -1, None, 'AssertionError'),
    )

    actual = validate(table, constraints, header=('foo', 'bar', 'baz'))
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize(
    'table, field',
    [
        ((('foo', 'bar'), (1, 2)), -3),
        ((('foo', 'bar'), (1, 2)), 2),
        ((('foo', 'bar'), (1, 2)), ('foo', 'missing')),
        ((('foo', 'bar'), (1, 2)), ()),
        ((('foo', 'bar'), (1, 2)), []),
        ([], -1),
    ],
)
def test_invalid_field_selection_raises(table, field):
    constraints = [{'name': 'C1', 'field': field, 'test': int}]
    with pytest.raises(FieldSelectionError):
        list(validate(table, constraints))

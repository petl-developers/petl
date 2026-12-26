import math

import pytest

from petl.test.helpers import ieq
from petl.transform.fills import filldown, fillleft, fillright


def test_filldown():

    table = (('foo', 'bar', 'baz'),
             (1, 'a', None),
             (1, None, .23),
             (1, 'b', None),
             (2, None, None),
             (2, None, .56),
             (2, 'c', None),
             (None, 'c', .72))

    actual = filldown(table)
    expect = (('foo', 'bar', 'baz'),
              (1, 'a', None),
              (1, 'a', .23),
              (1, 'b', .23),
              (2, 'b', .23),
              (2, 'b', .56),
              (2, 'c', .56),
              (2, 'c', .72))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = filldown(table, 'bar')
    expect = (('foo', 'bar', 'baz'),
              (1, 'a', None),
              (1, 'a', .23),
              (1, 'b', None),
              (2, 'b', None),
              (2, 'b', .56),
              (2, 'c', None),
              (None, 'c', .72))
    ieq(expect, actual)
    ieq(expect, actual)

    actual = filldown(table, 'foo', 'bar')
    expect = (('foo', 'bar', 'baz'),
              (1, 'a', None),
              (1, 'a', .23),
              (1, 'b', None),
              (2, 'b', None),
              (2, 'b', .56),
              (2, 'c', None),
              (2, 'c', .72))
    ieq(expect, actual)
    ieq(expect, actual)


def test_filldown_headerless():
    table = []
    actual = filldown(table, 'foo')
    expect = []
    ieq(expect, actual)


def test_filldown_header_only():
    table = (('foo', 'bar', 'baz'),)
    expect = (('foo', 'bar', 'baz'),)

    actual = filldown(table)
    ieq(expect, actual)
    ieq(expect, actual)

    actual = filldown(table, 'bar')
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('header', [
    (2024, 2025),
    (0, 0),
    ('value', 0),
    ('value', 'value'),
])
@pytest.mark.parametrize('missing', [None, ''])
def test_filldown_all_columns_by_position(header, missing):
    table = (header,
             (missing, missing),
             (1, 10),
             (missing, missing),
             (2, missing),
             (missing, 20))
    expect = (header,
              (missing, missing),
              (1, 10),
              (1, 10),
              (2, 10),
              (2, 20))
    actual = filldown(table, missing=missing)
    ieq(expect, actual)
    ieq(expect, actual)


def test_filldown_numeric_header_only():
    table = ((2024, 2025),)
    actual = filldown(table)
    ieq(table, actual)
    ieq(table, actual)


@pytest.mark.parametrize('field', [1, '2025'])
def test_filldown_explicit_field_with_numeric_header(field):
    table = ((2024, 2025),
             (1, 10),
             (None, None))
    expect = ((2024, 2025),
              (1, 10),
              (None, 10))
    actual = filldown(table, field)
    ieq(expect, actual)
    ieq(expect, actual)


def test_fillright():

    table = (('foo', 'bar', 'baz'),
             (1, 'a', None),
             (1, None, .23),
             (1, 'b', None),
             (2, None, None),
             (2, None, .56),
             (2, 'c', None),
             (None, 'c', .72))

    actual = fillright(table)
    expect = (('foo', 'bar', 'baz'),
              (1, 'a', 'a'),
              (1, 1, .23),
              (1, 'b', 'b'),
              (2, 2, 2),
              (2, 2, .56),
              (2, 'c', 'c'),
              (None, 'c', .72))
    ieq(expect, actual)
    ieq(expect, actual)


def test_fillright_headerless():
    table = []
    actual = fillright(table, 'foo')
    expect = []
    ieq(expect, actual)


def test_fillleft():

    table = (('foo', 'bar', 'baz'),
             (1, 'a', None),
             (1, None, .23),
             (1, 'b', None),
             (2, None, None),
             (None, None, .56),
             (2, 'c', None),
             (None, 'c', .72))

    actual = fillleft(table)
    expect = (('foo', 'bar', 'baz'),
              (1, 'a', None),
              (1, .23, .23),
              (1, 'b', None),
              (2, None, None),
              (.56, .56, .56),
              (2, 'c', None),
              ('c', 'c', .72))
    ieq(expect, actual)
    ieq(expect, actual)


def test_fillleft_headerless():
    table = []
    actual = fillleft(table, 'foo')
    expect = []
    ieq(expect, actual)


@pytest.mark.parametrize('fields', [(), ('bar',), (1,), (-1,)])
@pytest.mark.parametrize('missing', [None, ''])
def test_filldown_short_rows(fields, missing):
    table = [('foo', 'bar'), (1,), (2, 10), (3,), (4, missing)]
    expect = [('foo', 'bar'), (1, missing), (2, 10), (3, 10), (4, 10)]
    actual = filldown(table, *fields, missing=missing)
    ieq(expect, actual)
    ieq(expect, actual)
    assert table == [('foo', 'bar'), (1,), (2, 10), (3,), (4, missing)]


def test_filldown_short_csv_rows(tmp_path):
    import petl as etl

    path = tmp_path / 'ragged.csv'
    path.write_text('foo,bar\n1,value\n2\n3,\n')
    source = etl.fromcsv(str(path))
    actual = etl.filldown(source, 'bar', missing='')
    expect = [('foo', 'bar'), ('1', 'value'), ('2', 'value'),
              ('3', 'value')]
    ieq(expect, actual)
    ieq(expect, actual)


def test_filldown_preserves_extra_cells():
    table = [('foo', 'bar'), (1, 10, 'extra'), (2, None, 'other')]
    expect = [('foo', 'bar'), (1, 10, 'extra'), (2, 10, 'other')]
    ieq(expect, filldown(table))


def test_fillright_short_rows():
    table = [['foo', 'bar', 'baz'], [1], [2, None]]
    actual = fillright(table)
    expect = (('foo', 'bar', 'baz'), (1, 1, 1), (2, 2, 2))
    assert tuple(actual) == expect


def test_fillleft_short_rows():
    table = [['foo', 'bar', 'baz'], [1], [None, 2]]
    actual = fillleft(table)
    expect = (('foo', 'bar', 'baz'), (1, None, None), (2, 2, None))
    assert tuple(actual) == expect


@pytest.fixture(params=["float", "float32"])
def nan_marker(request):
    if request.param == "float32":
        return pytest.importorskip("numpy").float32("nan")
    return float("nan")


@pytest.mark.parametrize(
    "fill, expected", [(filldown, 2), (fillright, 0), (fillleft, 4)]
)
def test_fill_float32_nan_fromarray(fill, expected, nan_marker):
    import petl as etl

    np = pytest.importorskip("numpy")
    dtype = [("a", "i4"), ("b", "f4"), ("c", "i4")]
    table = etl.fromarray(np.array([(1, 2, 3), (0, np.nan, 4)], dtype=dtype))
    assert list(fill(table, missing=nan_marker))[-1] == (0, expected, 4)


def test_fill_nan_preserves_other_numbers():
    from decimal import Decimal
    from fractions import Fraction

    for value in (10**400, Fraction(10**400, 3), Decimal("NaN"), complex("nan")):
        _, row = fillright([("a", "b"), (1, value)], missing=float("nan"))
        assert row[1] is value


def test_filldown_nan_marker(nan_marker):
    table = [("a", "b"), (1, 0), (float("nan"), float("nan")), (3,)]
    actual = filldown(table, "b", missing=nan_marker)
    for _ in range(2):
        _, _, explicit, padded = actual
        assert math.isnan(explicit[0])
        assert explicit[1] == 0
        assert padded == (3, 0)


def test_fillright_nan_marker(nan_marker):
    table = [("a", "b", "c"), ("", float("nan")), (None,)]
    actual = fillright(table, missing=nan_marker)
    assert list(actual) == [table[0], ("", "", ""), (None, None, None)]


def test_fillleft_nan_marker(nan_marker):
    table = [("a", "b", "c"), (float("nan"), False)]
    _, row = fillleft(table, missing=nan_marker)
    assert row[0] is row[1] is False
    assert math.isnan(row[2])


@pytest.mark.parametrize("missing, cell", [(None, None), (["NA"], ["NA"])])
def test_fillright_nan_is_data_with_other_markers(missing, cell):
    table = [("a", "b", "c"), (1, float("nan"), cell)]
    _, row = fillright(table, missing=missing)
    assert math.isnan(row[1])
    assert math.isnan(row[2])

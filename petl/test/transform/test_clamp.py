from decimal import Decimal, InvalidOperation, localcontext

import pytest

import petl as etl
from petl.errors import FieldSelectionError

# ---------------------------------------------------------------------------
# Basic behaviour
# ---------------------------------------------------------------------------

def test_clampvalues_clamps_below_low():
    """Values below the lower bound should be raised to low."""
    table = [['id', 'score'], [1, -10], [2, 50]]
    result = list(etl.clampvalues(table, 'score', 0, 100))
    assert result[1][1] == 0    # -10 clamped to 0
    assert result[2][1] == 50   # 50 unchanged


def test_clampvalues_clamps_above_high():
    """Values above the upper bound should be lowered to high."""
    table = [['id', 'score'], [1, 150], [2, 50]]
    result = list(etl.clampvalues(table, 'score', 0, 100))
    assert result[1][1] == 100  # 150 clamped to 100
    assert result[2][1] == 50   # 50 unchanged


def test_clampvalues_within_range_unchanged():
    """Values already within [low, high] must not be modified."""
    table = [['x'], [0], [50], [100]]
    result = list(etl.clampvalues(table, 'x', 0, 100))
    assert result[1][0] == 0
    assert result[2][0] == 50
    assert result[3][0] == 100


def test_clampvalues_none_passthrough():
    """None values should pass through without error."""
    table = [['val'], [None], [5]]
    result = list(etl.clampvalues(table, 'val', 0, 10))
    assert result[1][0] is None
    assert result[2][0] == 5


def test_clampvalues_header_preserved():
    """The header row must be returned unchanged."""
    table = [['id', 'score'], [1, 50]]
    result = list(etl.clampvalues(table, 'score', 0, 100))
    assert list(result[0]) == ['id', 'score']


# ---------------------------------------------------------------------------
# Boundary / edge cases
# ---------------------------------------------------------------------------

def test_clampvalues_float_values():
    """Should work correctly with floating-point numbers."""
    table = [['v'], [-0.5], [0.5], [1.5]]
    result = list(etl.clampvalues(table, 'v', 0.0, 1.0))
    assert result[1][0] == 0.0
    assert result[2][0] == 0.5
    assert result[3][0] == 1.0


@pytest.mark.parametrize("missing", [Decimal("NaN"), Decimal("sNaN"), float("nan")])
def test_clampvalues_nan_with_decimal_bounds(missing):
    """Missing amounts should not interrupt clamping or signal invalid operations."""
    table = [["amount"], [Decimal(-1)], [missing], [Decimal(12)]]
    with localcontext() as ctx:
        ctx.clear_flags()
        ctx.traps[InvalidOperation] = True
        result = list(etl.clampvalues(table, "amount", Decimal(0), Decimal(10)))
        assert not ctx.flags[InvalidOperation]
    assert result[1][0] == Decimal(0)
    assert result[2][0] is missing
    assert result[3][0] == Decimal(10)


@pytest.mark.parametrize("dtype", ["f2", "f4"])
def test_clampvalues_fromarray_nan_with_decimal_bounds(dtype):
    """A missing NumPy value must not prevent clamping the rows around it."""
    np = pytest.importorskip("numpy")
    data = np.array([(-1,), (np.nan,), (12,)], dtype=[("amount", dtype)])
    with localcontext() as ctx:
        ctx.clear_flags()
        ctx.traps[InvalidOperation] = True
        rows = list(etl.fromarray(data).clampvalues("amount", Decimal(0), Decimal(10)))
        assert not ctx.flags[InvalidOperation]
    assert rows[1][0] == Decimal(0)
    assert isinstance(rows[2][0], np.dtype(dtype).type)
    assert np.isnan(rows[2][0])
    assert rows[3][0] == Decimal(10)


def test_clampvalues_low_equals_high():
    """When low == high every value should be clamped to that single value."""
    table = [['v'], [0], [5], [10]]
    result = list(etl.clampvalues(table, 'v', 5, 5))
    assert result[1][0] == 5
    assert result[2][0] == 5
    assert result[3][0] == 5


def test_clampvalues_negative_range():
    """Should work correctly with a fully negative range."""
    table = [['v'], [-100], [-50], [-1]]
    result = list(etl.clampvalues(table, 'v', -75, -25))
    assert result[1][0] == -75   # -100 clamped to -75
    assert result[2][0] == -50   # -50 unchanged
    assert result[3][0] == -25   # -1 clamped to -25


# ---------------------------------------------------------------------------
# Error handling
# ---------------------------------------------------------------------------

def test_clampvalues_invalid_range_raises():
    """low > high should raise ValueError immediately."""
    table = [['v'], [1]]
    with pytest.raises(ValueError):
        etl.clampvalues(table, 'v', 10, 0)


def test_clampvalues_missing_field_raises():
    """Referencing a field not in the header should raise FieldSelectionError."""
    table = [['v'], [1]]
    with pytest.raises(FieldSelectionError):
        list(etl.clampvalues(table, 'nonexistent', 0, 10))


def test_clampvalues_field_by_index():
    """The field may be given as a column position instead of a name."""
    table = [['id', 'score'], [1, -5], [2, 50]]
    result = list(etl.clampvalues(table, 1, 0, 10))
    assert result[1] == (1, 0)    # -5 clamped to 0; id column untouched
    assert result[2] == (2, 10)   # 50 clamped to 10


def test_clampvalues_empty_table():
    """An empty table (no header) should yield nothing, not raise."""
    assert list(etl.clampvalues([], 'v', 0, 10)) == []


def test_clampvalues_table_method():
    """clampvalues should be available as a method on Table objects."""
    table = etl.wrap([['v'], [-1], [5], [99]])
    result = list(table.clampvalues('v', 0, 10))
    assert result == [['v'], (0,), (5,), (10,)]


def test_clampvalues_non_comparable_passthrough():
    """Values that can't be ordered (e.g. complex numbers) are left unchanged."""
    table = [['v'], [1j], [5]]
    result = list(etl.clampvalues(table, 'v', 0, 10))
    assert result[1][0] == 1j
    assert result[2][0] == 5


def test_clampvalues_ragged_rows():
    """Short (ragged) rows missing the target column should pass through without IndexError."""
    table = [['id', 'score'], [1, -5], [2], [3, 150]]
    result = list(etl.clampvalues(table, 'score', 0, 100))
    assert result == [['id', 'score'], (1, 0), (2,), (3, 100)]


def test_clampvalues_boolean_passthrough():
    """Boolean values must not be clamped even though bool subclasses int."""
    table = [['id', 'score'], [1, False], [2, True], [3, -5], [4, 200]]
    result = list(etl.clampvalues(table, 'score', 10, 100))
    assert result[1][1] is False
    assert result[2][1] is True
    assert result[3][1] == 10
    assert result[4][1] == 100


def test_clampvalues_invalid_field_header_raises():
    """Invalid field names should raise FieldSelectionError before yielding the header."""
    table = [['id', 'score'], [1, -5]]
    with pytest.raises(FieldSelectionError):
        etl.clampvalues(table, 'nonexistent', 0, 100).header()


def test_clampvalues_negative_index_valid():
    """Valid negative column indices should resolve from the end of the header."""
    table = [['id', 'score'], [1, -5], [2, 50], [3, 150]]
    result = list(etl.clampvalues(table, -1, 0, 100))
    assert result == [['id', 'score'], (1, 0), (2, 50), (3, 100)]


def test_clampvalues_negative_index_out_of_bounds_raises():
    """Out-of-bounds negative indices should raise FieldSelectionError, not IndexError."""
    table = [['id', 'score'], [1, -5]]
    with pytest.raises(FieldSelectionError):
        list(etl.clampvalues(table, -3, 0, 100))

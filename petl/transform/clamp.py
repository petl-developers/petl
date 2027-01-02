from decimal import Decimal

from petl.errors import FieldSelectionError
from petl.transform.fills import _is_float_nan
from petl.util.base import Table, asindices


def clampvalues(table, field, low, high):
    """Clamp numeric values in a field so they never fall below `low` or
    exceed `high`. Values already within the range are left unchanged.
    Non-numeric values (e.g. ``None``, ``bool``) and floating-point or decimal
    NaNs are passed through as-is.

    For example::

        >>> import petl as etl
        >>> table1 = [['id', 'score'],
        ...           [1, -5],
        ...           [2, 42],
        ...           [3, 105],
        ...           [4, None]]
        >>> table2 = etl.clampvalues(table1, 'score', 0, 100)
        >>> table2
        +----+-------+
        | id | score |
        +====+=======+
        |  1 |     0 |
        +----+-------+
        |  2 |    42 |
        +----+-------+
        |  3 |   100 |
        +----+-------+
        |  4 |  None |
        +----+-------+

    The `field` may be given as a field name or a column index. The `low`
    and `high` parameters are both inclusive bounds. Raises ``ValueError``
    if ``low > high`` and ``FieldSelectionError`` if `field` is not in the
    table header.

    .. versionadded:: 1.7.33

    """
    return ClampValuesView(table, field, low, high)


Table.clampvalues = clampvalues


class ClampValuesView(Table):
    """View returned by :func:`clampvalues`."""

    def __init__(self, table, field, low, high):
        if low > high:
            raise ValueError(
                'low (%r) must not be greater than high (%r)' % (low, high)
            )
        self.table = table
        self.field = field
        self.low = low
        self.high = high

    def __iter__(self):
        it = iter(self.table)
        try:
            header = next(it)
        except StopIteration:
            return
        # find and validate the index of the target field before yielding header
        idx = asindices(header, self.field)[0]
        if idx < -len(header):
            raise FieldSelectionError(self.field)
        if idx < 0:
            idx += len(header)

        yield header  # pass header row through unchanged

        low, high = self.low, self.high
        for row in it:
            row = list(row)
            if idx < len(row):
                val = row[idx]
                if not (
                    val is None
                    or isinstance(val, bool)
                    or (isinstance(val, Decimal) and val.is_nan())
                    or _is_float_nan(val)
                ):
                    try:
                        if val < low:
                            row[idx] = low
                        elif val > high:
                            row[idx] = high
                    except TypeError:
                        pass  # non-comparable type: leave value unchanged
            yield tuple(row)

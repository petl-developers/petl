import math
import numbers

from petl.errors import FieldSelectionError
from petl.util.base import Table, asindices


def _is_float_nan(value):
    # Integers and fractions cannot be NaN and may overflow on conversion to float.
    return (
        isinstance(value, numbers.Real)
        and not isinstance(value, numbers.Rational)
        and math.isnan(value)
    )


def _missing_checks(missing):
    if _is_float_nan(missing):
        return _is_float_nan, lambda value: not _is_float_nan(value)
    return lambda value: value == missing, lambda value: value != missing


def filldown(table, *fields, **kwargs):
    """
    Replace missing values with non-missing values from the row above. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           [1, 'a', None],
        ...           [1, None, .23],
        ...           [1, 'b', None],
        ...           [2, None, None],
        ...           [2, None, .56],
        ...           [2, 'c', None],
        ...           [None, 'c', .72]]
        >>> table2 = etl.filldown(table1)
        >>> table2.lookall()
        +-----+-----+------+
        | foo | bar | baz  |
        +=====+=====+======+
        |   1 | 'a' | None |
        +-----+-----+------+
        |   1 | 'a' | 0.23 |
        +-----+-----+------+
        |   1 | 'b' | 0.23 |
        +-----+-----+------+
        |   2 | 'b' | 0.23 |
        +-----+-----+------+
        |   2 | 'b' | 0.56 |
        +-----+-----+------+
        |   2 | 'c' | 0.56 |
        +-----+-----+------+
        |   2 | 'c' | 0.72 |
        +-----+-----+------+

        >>> table3 = etl.filldown(table1, 'bar')
        >>> table3.lookall()
        +------+-----+------+
        | foo  | bar | baz  |
        +======+=====+======+
        |    1 | 'a' | None |
        +------+-----+------+
        |    1 | 'a' | 0.23 |
        +------+-----+------+
        |    1 | 'b' | None |
        +------+-----+------+
        |    2 | 'b' | None |
        +------+-----+------+
        |    2 | 'b' | 0.56 |
        +------+-----+------+
        |    2 | 'c' | None |
        +------+-----+------+
        | None | 'c' | 0.72 |
        +------+-----+------+

        >>> table4 = etl.filldown(table1, 'bar', 'baz')
        >>> table4.lookall()
        +------+-----+------+
        | foo  | bar | baz  |
        +======+=====+======+
        |    1 | 'a' | None |
        +------+-----+------+
        |    1 | 'a' | 0.23 |
        +------+-----+------+
        |    1 | 'b' | 0.23 |
        +------+-----+------+
        |    2 | 'b' | 0.23 |
        +------+-----+------+
        |    2 | 'b' | 0.56 |
        +------+-----+------+
        |    2 | 'c' | 0.56 |
        +------+-----+------+
        | None | 'c' | 0.72 |
        +------+-----+------+

    Use the `missing` keyword argument to control which value is treated as
    missing (`None` by default). If no fields are specified, all columns are
    filled by position, including columns with non-string header values.
    Short rows are padded with the missing value before filling.
    A real floating-point NaN marker matches any real floating-point NaN scalar.

    """

    return FillDownView(table, fields, **kwargs)


Table.filldown = filldown


class FillDownView(Table):

    def __init__(self, table, fields, missing=None):
        self.table = table
        self.fields = fields
        self.missing = missing

    def __iter__(self):
        return iterfilldown(self.table, self.fields, self.missing)


def iterfilldown(table, fillfields, missing):
    """Yield the header, then rows with missing values filled from above.

    `fillfields` names or indexes the fields to fill (negative indexes
    count from the end of the header); when it is empty, every field
    is filled by position, and fields not selected keep their missing
    values. `missing` is the value treated as missing. The first data
    row is yielded as it stands, so a missing value there stays
    missing until a later row supplies a value for that field, which
    then fills the rows below it. Short rows are padded with
    `missing` to the header width before filling, values beyond the
    header width are passed through untouched, and an empty source
    yields nothing. A selection that is not a field or a valid index,
    including a repeated field, raises `FieldSelectionError` after
    the header has been yielded. A real floating-point NaN `missing`
    marker matches any real floating-point NaN scalar.

    """
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        return
    yield tuple(hdr)
    if not fillfields:  # fill down all fields by position
        fillindices = range(len(hdr))
    else:
        fillindices = []
        for i in asindices(hdr, fillfields):
            if i < -len(hdr):
                raise FieldSelectionError(i)
            fillindices.append(i + len(hdr) if i < 0 else i)
    try:
        fill = list(next(it))  # fill values
    except StopIteration:
        return
    fill.extend([missing] * max(0, len(hdr) - len(fill)))
    yield tuple(fill)
    is_missing, _ = _missing_checks(missing)
    for row in it:
        outrow = list(row)
        outrow.extend([missing] * max(0, len(hdr) - len(outrow)))
        for idx in fillindices:
            if is_missing(outrow[idx]):
                outrow[idx] = fill[idx]  # fill down
            else:
                fill[idx] = outrow[idx]  # new fill value
        yield tuple(outrow)


def fillright(table, missing=None):
    """
    Replace missing values with preceding non-missing values. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           [1, 'a', None],
        ...           [1, None, .23],
        ...           [1, 'b', None],
        ...           [2, None, None],
        ...           [2, None, .56],
        ...           [2, 'c', None],
        ...           [None, 'c', .72]]
        >>> table2 = etl.fillright(table1)
        >>> table2.lookall()
        +------+-----+------+
        | foo  | bar | baz  |
        +======+=====+======+
        |    1 | 'a' | 'a'  |
        +------+-----+------+
        |    1 |   1 | 0.23 |
        +------+-----+------+
        |    1 | 'b' | 'b'  |
        +------+-----+------+
        |    2 |   2 |    2 |
        +------+-----+------+
        |    2 |   2 | 0.56 |
        +------+-----+------+
        |    2 | 'c' | 'c'  |
        +------+-----+------+
        | None | 'c' | 0.72 |
        +------+-----+------+

    Use the `missing` keyword argument to control which value is treated as
    missing (`None` by default). Short rows are padded with the missing
    value before filling.
    A real floating-point NaN marker matches any real floating-point NaN scalar.

    """

    return FillRightView(table, missing=missing)


Table.fillright = fillright


class FillRightView(Table):

    def __init__(self, table, missing=None):
        self.table = table
        self.missing = missing

    def __iter__(self):
        return iterfillright(self.table, self.missing)


def iterfillright(table, missing):
    """Yield the header, then rows with missing values filled from the left.

    Within each row, a missing value takes the nearest preceding
    non-missing value in that same row, so a run of missing values
    after a present value all take that value, while missing values
    before the first present value, including in the first field,
    stay missing. Filling never carries across rows. `missing` is the
    value treated as missing. Short rows are padded with `missing`
    to the header width before filling, so the padding itself is
    filled from the left, and values beyond the header width are
    filled as well. An empty source yields nothing and a source with
    only a header yields just the header. A real floating-point NaN
    `missing` marker matches any real floating-point NaN scalar.

    """
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        return
    yield tuple(hdr)
    is_missing, is_present = _missing_checks(missing)
    for row in it:
        outrow = list(row)
        outrow.extend([missing] * max(0, len(hdr) - len(outrow)))
        for i, _ in enumerate(outrow):
            if i > 0 and is_missing(outrow[i]) and is_present(outrow[i - 1]):
                outrow[i] = outrow[i-1]
        yield tuple(outrow)


def fillleft(table, missing=None):
    """
    Replace missing values with following non-missing values. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           [1, 'a', None],
        ...           [1, None, .23],
        ...           [1, 'b', None],
        ...           [2, None, None],
        ...           [2, None, .56],
        ...           [2, 'c', None],
        ...           [None, 'c', .72]]
        >>> table2 = etl.fillleft(table1)
        >>> table2.lookall()
        +-----+------+------+
        | foo | bar  | baz  |
        +=====+======+======+
        |   1 | 'a'  | None |
        +-----+------+------+
        |   1 | 0.23 | 0.23 |
        +-----+------+------+
        |   1 | 'b'  | None |
        +-----+------+------+
        |   2 | None | None |
        +-----+------+------+
        |   2 | 0.56 | 0.56 |
        +-----+------+------+
        |   2 | 'c'  | None |
        +-----+------+------+
        | 'c' | 'c'  | 0.72 |
        +-----+------+------+

    Use the `missing` keyword argument to control which value is treated as
    missing (`None` by default). Short rows are padded with the missing
    value before filling.
    A real floating-point NaN marker matches any real floating-point NaN scalar.

    """

    return FillLeftView(table, missing=missing)


Table.fillleft = fillleft


class FillLeftView(Table):

    def __init__(self, table, missing=None):
        self.table = table
        self.missing = missing

    def __iter__(self):
        return iterfillleft(self.table, self.missing)


def iterfillleft(table, missing):
    """Yield the header, then rows with missing values filled from the right.

    Within each row, a missing value takes the nearest following
    non-missing value in that same row, so a run of missing values
    before a present value all take that value, while missing values
    after the last present value, including in the last field, stay
    missing. Filling never carries across rows. `missing` is the
    value treated as missing. Short rows are padded with `missing`
    to the header width before filling, and that trailing padding
    stays missing because no value follows it; values beyond the
    header width are filled as well. An empty source yields nothing
    and a source with only a header yields just the header. A real
    floating-point NaN `missing` marker matches any real
    floating-point NaN scalar.

    """
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        return
    yield tuple(hdr)
    is_missing, is_present = _missing_checks(missing)
    for row in it:
        padded = list(row)
        padded.extend([missing] * max(0, len(hdr) - len(padded)))
        outrow = list(reversed(padded))
        for i, _ in enumerate(outrow):
            if i > 0 and is_missing(outrow[i]) and is_present(outrow[i - 1]):
                outrow[i] = outrow[i-1]
        yield tuple(reversed(outrow))

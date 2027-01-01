import itertools

from petl.comparison import Comparable
from petl.compat import text_type
from petl.errors import ArgumentError
from petl.util.base import Table


def unpack(table, field, newfields=None, include_original=False, missing=None):
    """
    Unpack data values that are lists or tuples. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           [1, ['a', 'b']],
        ...           [2, ['c', 'd']],
        ...           [3, ['e', 'f']]]
        >>> table2 = etl.unpack(table1, 'bar', ['baz', 'quux'])
        >>> table2
        +-----+-----+------+
        | foo | baz | quux |
        +=====+=====+======+
        |   1 | 'a' | 'b'  |
        +-----+-----+------+
        |   2 | 'c' | 'd'  |
        +-----+-----+------+
        |   3 | 'e' | 'f'  |
        +-----+-----+------+

    This function will attempt to unpack exactly the number of values as
    given by the number of new fields specified. If there are more values
    than new fields, remaining values will not be unpacked. If there are less
    values than new fields, `missing` values will be added.

    A missing (``None``) value is treated as an empty sequence: all new
    fields receive `missing` rather than raising a ``TypeError``.

    Short rows are padded with `missing`; an absent sequence is treated
    as an empty sequence. When adding new fields, values beyond the
    input header are ignored so the unpacked values align with their fields.

    Negative field indices count from the end of the header.
    When field names repeat, an index selects that position rather than the
    first occurrence of the name.

    See also :func:`petl.transform.unpacks.unpackdict`.

    """

    return UnpackView(table, field, newfields=newfields,
                      include_original=include_original, missing=missing)


Table.unpack = unpack


class UnpackView(Table):

    def __init__(self, source, field, newfields=None, include_original=False,
                 missing=None):
        self.source = source
        self.field = field
        self.newfields = newfields
        self.include_original = include_original
        self.missing = missing

    def __iter__(self):
        return iterunpack(self.source, self.field, self.newfields,
                          self.include_original, self.missing)


def _unpack_row(row, width, missing, truncate):
    """Copy the source cells before appending any unpacked fields."""
    if isinstance(row, (list, tuple)) and len(row) == width:
        return list(row)
    cells = list(itertools.islice(row, width if truncate else None))
    cells.extend([missing] * (width - len(cells)))
    return cells


def iterunpack(source, field, newfields, include_original, missing):
    it = iter(source)

    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    flds = list(map(text_type, hdr))
    if field in flds:
        field_index = flds.index(field)
    elif isinstance(field, int) and -len(flds) <= field < len(flds):
        field_index = field + len(flds) if field < 0 else field
        field = flds[field_index]
    else:
        raise ArgumentError('field invalid: must be either field name or index')

    # determine output fields
    outhdr = list(flds)
    if not include_original:
        del outhdr[field_index]
    if isinstance(newfields, (list, tuple)):
        outhdr.extend(newfields)
        nunpack = len(newfields)
    elif isinstance(newfields, int):
        nunpack = newfields
        newfields = [text_type(field) + text_type(i+1) for i in range(newfields)]
        outhdr.extend(newfields)
    elif newfields is None:
        nunpack = 0
    else:
        raise ArgumentError('newfields argument must be list or tuple of field '
                            'names, or int (number of values to unpack)')
    yield tuple(outhdr)

    # construct the output data
    width = len(flds)
    truncate = nunpack > 0
    for row in it:
        value = row[field_index] if field_index < len(row) else None
        out_row = _unpack_row(row, width, missing, truncate)
        if not include_original:
            del out_row[field_index]
        if value is None:
            # None is a missing cell; treat as an empty sequence
            nvals = 0
        else:
            nvals = len(value)
        if nunpack > 0:
            if value is None:
                newvals = [missing] * nunpack
            elif nvals >= nunpack:
                newvals = value[:nunpack]
            else:
                newvals = list(value) + ([missing] * (nunpack - nvals))
            out_row.extend(newvals)
        yield tuple(out_row)


def unpackdict(table, field, keys=None, includeoriginal=False,
               samplesize=1000, missing=None):
    """
    Unpack dictionary values into separate fields. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           [1, {'baz': 'a', 'quux': 'b'}],
        ...           [2, {'baz': 'c', 'quux': 'd'}],
        ...           [3, {'baz': 'e', 'quux': 'f'}]]
        >>> table2 = etl.unpackdict(table1, 'bar')
        >>> table2
        +-----+-----+------+
        | foo | baz | quux |
        +=====+=====+======+
        |   1 | 'a' | 'b'  |
        +-----+-----+------+
        |   2 | 'c' | 'd'  |
        +-----+-----+------+
        |   3 | 'e' | 'f'  |
        +-----+-----+------+

    The `field` can be a field name or an index. Negative indices count
    from the end of the header. An index selects that position even when
    field names repeat.

    When adding new fields, values beyond the input header are ignored
    so the unpacked values align with their fields.

    Discovered keys are sorted using PETL's mixed-type ordering; explicitly
    supplied keys retain their order. Absent dictionary keys use `missing`
    without calling a default factory or inserting keys into the input.

    See also :func:`petl.transform.unpacks.unpack`.

    """

    return UnpackDictView(table, field, keys=keys,
                          includeoriginal=includeoriginal,
                          samplesize=samplesize, missing=missing)


Table.unpackdict = unpackdict


class UnpackDictView(Table):

    def __init__(self, table, field, keys=None, includeoriginal=False,
                 samplesize=1000, missing=None):
        self.table = table
        self.field = field
        self.keys = None if keys is None else tuple(keys)
        self.includeoriginal = includeoriginal
        self.samplesize = samplesize
        self.missing = missing

    def __iter__(self):
        return iterunpackdict(self.table, self.field, self.keys,
                              self.includeoriginal, self.samplesize,
                              self.missing)


def iterunpackdict(table, field, keys, includeoriginal, samplesize, missing):

    # set up
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    flds = list(map(text_type, hdr))
    if isinstance(field, int):
        if not -len(flds) <= field < len(flds):
            raise ArgumentError('field index out of range')
        fidx = field + len(flds) if field < 0 else field
    else:
        fidx = flds.index(field)
    outhdr = list(flds)
    if not includeoriginal:
        del outhdr[fidx]

    # are keys specified?
    if not keys:
        # need to sample to find keys
        sample = list(itertools.islice(it, samplesize))
        keys = set()
        for row in sample:
            try:
                keys |= set(row[fidx].keys())
            except (AttributeError, IndexError):
                pass
        it = itertools.chain(sample, it)
        keys = sorted(keys, key=Comparable)
    outhdr.extend(keys)
    yield tuple(outhdr)

    # generate the data rows
    width = len(flds)
    truncate = bool(keys)
    for row in it:
        outrow = _unpack_row(row, width, missing, truncate)
        if not includeoriginal:
            del outrow[fidx]
        for key in keys:
            try:
                value = row[fidx]
                if isinstance(value, dict):
                    outrow.append(value.get(key, missing))
                else:
                    outrow.append(value[key])
            except (IndexError, KeyError, TypeError):
                outrow.append(missing)
        yield tuple(outrow)

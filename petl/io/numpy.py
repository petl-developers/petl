from itertools import chain, islice

from petl.compat import string_types
from petl.util.base import Table, ValuesView, iterpeek
from petl.util.materialise import columns


def infer_dtype(table):
    """
    Infer a NumPy structured dtype from a table's header and rows.

    The header row supplies the field names (converted to strings) and
    NumPy infers each field's type from the data rows. The whole table
    is consumed, so pass a re-iterable table or a sample (as `toarray`
    does) rather than a one-shot iterator that is still needed. If
    there are no data rows there is nothing to infer from, so every
    field falls back to `object` dtype.

    """
    import numpy as np
    # get numpy to infer dtype
    it = iter(table)
    hdr = next(it)
    flds = list(map(str, hdr))
    rows = tuple(it)
    if not rows:
        # nothing to infer types from
        return np.dtype([(f, object) for f in flds])
    dtype = np.rec.array(rows).dtype
    dtype.names = flds
    return dtype


def construct_dtype(flds, peek, dtype):
    """
    Resolve the `dtype` argument accepted by `toarray`.

    `None` infers the dtype from `peek` (a sample of the table,
    including its header). A comma-separated string of type strings
    is paired with `flds` in order via `zip`, so a shorter list
    silently drops the trailing fields. A dict without both `names`
    and `formats` is treated as a partial specification: fields it
    omits are inferred from `peek`, a tuple value is assumed fully
    specified and only its first item (the format) is kept, and any
    other value is used as the format directly. Anything else (e.g.
    a complete NumPy dtype) is returned unchanged.

    """
    import numpy as np

    if dtype is None:
        dtype = infer_dtype(peek)

    elif isinstance(dtype, string_types):
        # insert field names from source table
        typestrings = [s.strip() for s in dtype.split(',')]
        dtype = [(f, t) for f, t in zip(flds, typestrings)]

    elif (isinstance(dtype, dict) and
          ('names' not in dtype or 'formats' not in dtype)):
        # allow for partial specification of dtype
        cols = columns(peek)
        newdtype = {'names': [], 'formats': []}
        for f in flds:
            newdtype['names'].append(f)
            if f in dtype and isinstance(dtype[f], tuple):
                # assume fully specified
                newdtype['formats'].append(dtype[f][0])
            elif f not in dtype:
                # not specified at all
                values = cols[f]
                inferred = np.array(values).dtype if len(values) else np.dtype(object)
                newdtype['formats'].append(inferred)
            else:
                # assume directly specified, just need to add offset
                newdtype['formats'].append(dtype[f])
        dtype = newdtype

    return dtype


def toarray(table, dtype=None, count=-1, sample=1000):
    """
    Load data from the given `table` into a
    `numpy <http://www.numpy.org/>`_ structured array. E.g.::

        >>> import petl as etl
        >>> table = [('foo', 'bar', 'baz'),
        ...          ('apples', 1, 2.5),
        ...          ('oranges', 3, 4.4),
        ...          ('pears', 7, .1)]
        >>> a = etl.toarray(table)
        >>> a
        array([('apples', 1, 2.5), ('oranges', 3, 4.4), ('pears', 7, 0.1)],
              dtype=(numpy.record, [('foo', '<U7'), ('bar', '<i8'), ('baz', '<f8')]))
        >>> # the dtype can be specified as a string
        ... a = etl.toarray(table, dtype='S4, i2, f4')
        >>> a
        array([(b'appl', 1, 2.5), (b'oran', 3, 4.4), (b'pear', 7, 0.1)],
              dtype=[('foo', 'S4'), ('bar', '<i2'), ('baz', '<f4')])
        >>> # the dtype can also be partially specified
        ... a = etl.toarray(table, dtype={'foo': 'S4'})
        >>> a
        array([(b'appl', 1, 2.5), (b'oran', 3, 4.4), (b'pear', 7, 0.1)],
              dtype=[('foo', 'S4'), ('bar', '<i8'), ('baz', '<f8')])

    If the dtype is not completely specified, up to `sample` data rows
    (excluding the header) will be examined to infer an appropriate dtype.

    """

    import numpy as np
    it = iter(table)
    hdr = next(it)
    peek = [hdr]
    peek.extend(islice(it, sample))
    it = chain(islice(peek, 1, None), it)
    flds = list(map(str, hdr))
    dtype = construct_dtype(flds, peek, dtype)

    # numpy is fussy about having tuples, need to make sure
    it = (tuple(row) for row in it)
    # np.fromiter() can't create object fields before numpy 1.23, so don't
    # call it when no rows will be read
    if count == 0:
        return np.empty(0, dtype=dtype)
    if count == -1:
        try:
            first = next(it)
        except StopIteration:
            return np.empty(0, dtype=dtype)
        it = chain([first], it)
    if np.dtype(dtype).hasobject and np.lib.NumpyVersion(np.__version__) < '1.23.0':
        # Older fromiter cannot populate object fields, even with rows available.
        rows = list(it if count == -1 else islice(it, count))
        if len(rows) < count:
            raise ValueError('iterator too short: expected %d items' % count)
        return np.array(rows, dtype=dtype)
    sa = np.fromiter(it, dtype=dtype, count=count)

    return sa


Table.toarray = toarray


def torecarray(*args, **kwargs):
    """
    Convenient shorthand for ``toarray(*args, **kwargs).view(np.recarray)``.

    """

    import numpy as np
    return toarray(*args, **kwargs).view(np.recarray)


Table.torecarray = torecarray


def fromarray(a):
    """
    Extract a table from a `numpy <http://www.numpy.org/>`_ structured array,
    e.g.::

        >>> import petl as etl
        >>> import numpy as np
        >>> a = np.array([('apples', 1, 2.5),
        ...               ('oranges', 3, 4.4),
        ...               ('pears', 7, 0.1)],
        ...              dtype='S8, i4, f4')
        >>> table = etl.fromarray(a)
        >>> table # doctest: +SKIP
        +-----------+----+-----+
        | f0        | f1 | f2  |
        +===========+====+=====+
        | 'apples'  | 1  | 2.5 |
        +-----------+----+-----+
        | 'oranges' | 3  | 4.4 |
        +-----------+----+-----+
        | 'pears'   | 7  | 0.1 |
        +-----------+----+-----+

    """

    return ArrayView(a)


class ArrayView(Table):

    def __init__(self, a):
        self.a = a

    def __iter__(self):
        yield tuple(self.a.dtype.names)
        for row in self.a:
            yield tuple(row)


def valuestoarray(vals, dtype=None, count=-1, sample=1000):
    """
    Load values from a table column into a `numpy <http://www.numpy.org/>`_
    array, e.g.::

        >>> import petl as etl
        >>> table = [('foo', 'bar', 'baz'),
        ...          ('apples', 1, 2.5),
        ...          ('oranges', 3, 4.4),
        ...          ('pears', 7, .1)]
        >>> table = etl.wrap(table)
        >>> table.values('bar').array()
        array([1, 3, 7])
        >>> # specify dtype
        ... table.values('bar').array(dtype='i4')
        array([1, 3, 7], dtype=int32)

    When `dtype` is omitted, up to `sample` values are used to infer it.
    A positive `count` also limits the sample, leaving later values unread.

    """

    import numpy as np
    it = iter(vals)
    if dtype is None:
        if count > 0:
            peek = list(islice(it, min(sample, count)))
            it = chain(peek, it)
        else:
            peek, it = iterpeek(it, sample)
        dtype = np.array(peek).dtype
    a = np.fromiter(it, dtype=dtype, count=count)
    return a


ValuesView.toarray = valuestoarray
ValuesView.array = valuestoarray

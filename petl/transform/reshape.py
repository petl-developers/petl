import collections
import itertools
import operator

from petl.comparison import Comparable, comparable_itemgetter
from petl.compat import text_type
from petl.errors import ArgumentError, FieldSelectionError
from petl.transform.sorts import sort
from petl.util.base import Table, asindices, data, rowgetter, values


def melt(table, key=None, variables=None, variablefield='variable',
         valuefield='value'):
    """
    Reshape a table, melting fields into data. E.g.::

        >>> import petl as etl
        >>> table1 = [['id', 'gender', 'age'],
        ...           [1, 'F', 12],
        ...           [2, 'M', 17],
        ...           [3, 'M', 16]]
        >>> table2 = etl.melt(table1, 'id')
        >>> table2.lookall()
        +----+----------+-------+
        | id | variable | value |
        +====+==========+=======+
        |  1 | 'gender' | 'F'   |
        +----+----------+-------+
        |  1 | 'age'    |    12 |
        +----+----------+-------+
        |  2 | 'gender' | 'M'   |
        +----+----------+-------+
        |  2 | 'age'    |    17 |
        +----+----------+-------+
        |  3 | 'gender' | 'M'   |
        +----+----------+-------+
        |  3 | 'age'    |    16 |
        +----+----------+-------+

        >>> # compound keys are supported
        ... table3 = [['id', 'time', 'height', 'weight'],
        ...           [1, 11, 66.4, 12.2],
        ...           [2, 16, 53.2, 17.3],
        ...           [3, 12, 34.5, 9.4]]
        >>> table4 = etl.melt(table3, key=['id', 'time'])
        >>> table4.lookall()
        +----+------+----------+-------+
        | id | time | variable | value |
        +====+======+==========+=======+
        |  1 |   11 | 'height' |  66.4 |
        +----+------+----------+-------+
        |  1 |   11 | 'weight' |  12.2 |
        +----+------+----------+-------+
        |  2 |   16 | 'height' |  53.2 |
        +----+------+----------+-------+
        |  2 |   16 | 'weight' |  17.3 |
        +----+------+----------+-------+
        |  3 |   12 | 'height' |  34.5 |
        +----+------+----------+-------+
        |  3 |   12 | 'weight' |   9.4 |
        +----+------+----------+-------+

        >>> # a subset of variable fields can be selected
        ... table5 = etl.melt(table3, key=['id', 'time'],
        ...                   variables=['height'])
        >>> table5.lookall()
        +----+------+----------+-------+
        | id | time | variable | value |
        +====+======+==========+=======+
        |  1 |   11 | 'height' |  66.4 |
        +----+------+----------+-------+
        |  2 |   16 | 'height' |  53.2 |
        +----+------+----------+-------+
        |  3 |   12 | 'height' |  34.5 |
        +----+------+----------+-------+

    Negative field indices are relative to the header. Short rows use
    ``None`` for missing key fields and omit missing variables.

    See also :func:`petl.transform.reshape.recast`.

    """

    return MeltView(table, key=key, variables=variables,
                    variablefield=variablefield,
                    valuefield=valuefield)


Table.melt = melt


class MeltView(Table):

    def __init__(self, source, key=None, variables=None,
                 variablefield='variable', valuefield='value'):
        self.source = source
        self.key = key
        self.variables = variables
        self.variablefield = variablefield
        self.valuefield = valuefield

    def __iter__(self):
        return itermelt(self.source, self.key, self.variables,
                        self.variablefield, self.valuefield)


def itermelt(source, key, variables, variablefield, valuefield):
    if key is None and variables is None:
        raise ValueError('either key or variables must be specified')

    it = iter(source)
    try:
        hdr = next(it)
    except StopIteration:
        return

    # determine key and variable field indices
    positions = range(len(hdr))
    key_indices = variables_indices = None
    if key is not None:
        key_indices = [positions[i] for i in asindices(hdr, key)]
    if variables is not None:
        if not isinstance(variables, (list, tuple)):
            variables = (variables,)
        # Resolve against the header once, even if individual rows are longer
        # or shorter. A variable outside the header has no value to emit.
        variables_indices = [i + len(hdr) if i < 0 else i
                             for i in asindices(hdr, variables)]

    if key is None:
        # assume key is fields not in variables
        selected = set(variables_indices)
        key_indices = [i for i in positions if i not in selected]
    if variables is None:
        # assume variables are fields not in key
        selected = set(key_indices)
        variables_indices = [i for i in positions if i not in selected]
        variables = [hdr[i] for i in variables_indices]

    getkey = rowgetter(*key_indices)
    columns = [(v, i) for v, i in zip(variables, variables_indices) if i >= 0]

    # determine the output fields
    outhdr = [hdr[i] for i in key_indices]
    outhdr.append(variablefield)
    outhdr.append(valuefield)
    yield tuple(outhdr)

    # construct the output data
    for row in it:
        try:
            k = getkey(row)
        except IndexError:
            # Keep available measurements even when a trailing key is absent.
            k = tuple(row[i] if i < len(row) else None for i in key_indices)
        for v, i in columns:
            try:
                o = list(k)  # populate with key values initially
                o.append(v)  # add variable
                o.append(row[i])  # add value
                yield tuple(o)
            except IndexError:
                # row is missing this value, and melt() should yield no row
                pass


def recast(table, key=None, variablefield='variable', valuefield='value',
           samplesize=1000, reducers=None, missing=None):
    """
    Recast molten data. E.g.::

        >>> import petl as etl
        >>> table1 = [['id', 'variable', 'value'],
        ...           [3, 'age', 16],
        ...           [1, 'gender', 'F'],
        ...           [2, 'gender', 'M'],
        ...           [2, 'age', 17],
        ...           [1, 'age', 12],
        ...           [3, 'gender', 'M']]
        >>> table2 = etl.recast(table1)
        >>> table2
        +----+-----+--------+
        | id | age | gender |
        +====+=====+========+
        |  1 |  12 | 'F'    |
        +----+-----+--------+
        |  2 |  17 | 'M'    |
        +----+-----+--------+
        |  3 |  16 | 'M'    |
        +----+-----+--------+

        >>> # specifying variable and value fields
        ... table3 = [['id', 'vars', 'vals'],
        ...           [3, 'age', 16],
        ...           [1, 'gender', 'F'],
        ...           [2, 'gender', 'M'],
        ...           [2, 'age', 17],
        ...           [1, 'age', 12],
        ...           [3, 'gender', 'M']]
        >>> table4 = etl.recast(table3, variablefield='vars', valuefield='vals')
        >>> table4
        +----+-----+--------+
        | id | age | gender |
        +====+=====+========+
        |  1 |  12 | 'F'    |
        +----+-----+--------+
        |  2 |  17 | 'M'    |
        +----+-----+--------+
        |  3 |  16 | 'M'    |
        +----+-----+--------+

        >>> # if there are multiple values for each key/variable pair, and no
        ... # reducers function is provided, then all values will be listed
        ... table6 = [['id', 'time', 'variable', 'value'],
        ...           [1, 11, 'weight', 66.4],
        ...           [1, 14, 'weight', 55.2],
        ...           [2, 12, 'weight', 53.2],
        ...           [2, 16, 'weight', 43.3],
        ...           [3, 12, 'weight', 34.5],
        ...           [3, 17, 'weight', 49.4]]
        >>> table7 = etl.recast(table6, key='id')
        >>> table7
        +----+--------------+
        | id | weight       |
        +====+==============+
        |  1 | [66.4, 55.2] |
        +----+--------------+
        |  2 | [53.2, 43.3] |
        +----+--------------+
        |  3 | [34.5, 49.4] |
        +----+--------------+

        >>> # multiple values can be reduced via an aggregation function
        ... def mean(values):
        ...     return float(sum(values)) / len(values)
        ...
        >>> table8 = etl.recast(table6, key='id', reducers={'weight': mean})
        >>> table8
        +----+--------------------+
        | id | weight             |
        +====+====================+
        |  1 | 60.800000000000004 |
        +----+--------------------+
        |  2 |              48.25 |
        +----+--------------------+
        |  3 |              41.95 |
        +----+--------------------+

        >>> # missing values are padded with whatever is provided via the
        ... # missing keyword argument (None by default)
        ... table9 = [['id', 'variable', 'value'],
        ...           [1, 'gender', 'F'],
        ...           [2, 'age', 17],
        ...           [1, 'age', 12],
        ...           [3, 'gender', 'M']]
        >>> table10 = etl.recast(table9, key='id')
        >>> table10
        +----+------+--------+
        | id | age  | gender |
        +====+======+========+
        |  1 |   12 | 'F'    |
        +----+------+--------+
        |  2 |   17 | None   |
        +----+------+--------+
        |  3 | None | 'M'    |
        +----+------+--------+

    Note that the table is scanned once to discover variables, then a second
    time to reshape the data and recast variables as fields. How many rows are
    scanned in the first pass is determined by the `samplesize` argument.
    Discovered variable names are sorted using PETL's mixed-type ordering,
    so names such as integers and strings can be recast together. Names
    explicitly supplied in a `variablefield` dictionary retain their order.

    When the result is iterated, invalid key, variable or value field names
    raise :class:`petl.errors.ArgumentError`. The value field must exist in the
    input header and must not also be selected as a key or variable field.
    This also applies to an empty table with no fields; define the expected
    header before recasting it.

    Cells missing from a short row are read as ``None``, as in :func:`pivot`:
    a missing variable cell maps to a ``None`` output field, and a missing
    value cell is passed as ``None`` to any matching function in `reducers`.

    The sorted rows and discovered fields are cached after the first data
    read. Later iterations use this cache, as with :func:`sort`. Create a new
    recast view to read the source again. Cached rows are shallow tuple
    copies, so changing fields in a source row does not change the cache.
    Mutable objects stored in cells are not copied by this step. Do not
    change these objects while using the view. Do not change source fields
    while iterators are active.

    See also :func:`petl.transform.reshape.melt`.

    """

    return RecastView(table, key=key, variablefield=variablefield,
                      valuefield=valuefield, samplesize=samplesize,
                      reducers=reducers, missing=missing)


Table.recast = recast


class RecastView(Table):

    def __init__(self, source, key=None, variablefield='variable',
                 valuefield='value', samplesize=1000, reducers=None,
                 missing=None):
        self.source = source
        self.key = key
        self.variablefield = variablefield
        self.valuefield = valuefield
        self.samplesize = samplesize
        if reducers is None:
            self.reducers = {}
        else:
            self.reducers = reducers
        self.missing = missing
        self._cache = []

    def __iter__(self):
        return iterrecast(self.source, self.key, self.variablefield,
                          self.valuefield, self.samplesize, self.reducers,
                          self.missing, self._cache)


class _RecastSource:

    def __init__(self, source):
        self.source = source

    def __iter__(self):
        width = None
        for row in self.source:
            row = tuple(row)
            if width is None:
                width = len(row)  # the header
            # a short row lacks its trailing cells; read them as None
            yield row + (None,) * (width - len(row))


class _CachedRecastSource(_RecastSource):
    """Read the source once and replay those rows, as a keyed sort does."""

    def __init__(self, source):
        _RecastSource.__init__(self, source)
        self._rows = None

    def __iter__(self):
        if self._rows is None:
            self._rows = list(_RecastSource.__iter__(self))
        return iter(self._rows)


def _prepare_recast(source, key, variablefield, valuefield, samplesize):
    """Find the output fields and prepare a lazy sort."""

    it = iter(_RecastSource(source))
    try:
        hdr = next(it)
    except StopIteration:
        return
    flds = list(map(text_type, hdr))

    # normalise some stuff
    keyfields = key
    variablefields = variablefield  # N.B., could be more than one

    # normalise key fields
    if keyfields and not isinstance(keyfields, (list, tuple)):
        keyfields = (keyfields,)

    # normalise variable fields
    if variablefields:
        if isinstance(variablefields, dict):
            pass  # handle this later
        elif not isinstance(variablefields, (list, tuple)):
            variablefields = (variablefields,)

    # infer key fields
    if not keyfields:
        # assume keyfields is fields not in variables
        keyfields = [f for f in flds
                     if f not in variablefields and f != valuefield]

    # infer key fields
    if not variablefields:
        # assume variables are fields not in keyfields
        variablefields = [f for f in flds
                          if f not in keyfields and f != valuefield]

    # Validate user-supplied fields even when assertions are disabled.
    if valuefield not in flds:
        raise ArgumentError('invalid value field: %s' % valuefield)
    if valuefield in keyfields:
        raise ArgumentError('value field cannot be a key field')
    if valuefield in variablefields:
        raise ArgumentError('value field cannot be a variable field')
    for f in keyfields:
        if f not in flds:
            raise ArgumentError('invalid key field: %s' % f)
    for f in variablefields:
        if f not in flds:
            raise ArgumentError('invalid variable field: %s' % f)

    # we'll need these later
    valueindex = flds.index(valuefield)
    keyindices = [flds.index(f) for f in keyfields]
    variableindices = [flds.index(f) for f in variablefields]

    # determine the actual variable names to be cast as fields
    if isinstance(variablefields, dict):
        # user supplied dictionary
        variables = variablefields
    else:
        variables = collections.defaultdict(set)
        # sample the data to discover variables to be cast as fields
        for row in itertools.islice(it, 0, samplesize):
            for i, f in zip(variableindices, variablefields):
                variables[f].add(row[i])
        for f in variables:
            # turn from sets to sorted lists
            variables[f] = sorted(variables[f], key=Comparable)

    # Keep the sample order when the sorted rows are read again.
    variables = [tuple(variables[f]) for f in variablefields]
    outhdr = tuple(keyfields) + tuple(itertools.chain.from_iterable(variables))
    if keyfields:
        sorted_source = sort(_RecastSource(source), key=keyfields)
    else:
        # no key fields: a single output record, nothing to sort by, but keep
        # the rows cached like the sorted case
        sorted_source = _CachedRecastSource(source)
    return (sorted_source, outhdr, keyindices, variableindices, variables,
            valueindex)


def iterrecast(source, key, variablefield, valuefield,
               samplesize, reducers, missing, cache=None):
    if cache:
        prepared = cache[0]
    else:
        prepared = _prepare_recast(source, key, variablefield, valuefield,
                                  samplesize)
        if prepared is None:
            return
    yield prepared[1]

    # Another iterator can fill the cache after this header is read.
    if cache:
        if prepared[1:] != cache[0][1:]:
            raise ArgumentError('recast fields changed during iteration')
        prepared = cache[0]
    source, outhdr, keyindices, variableindices, variables, valueindex = prepared
    it = itertools.islice(source, 1, None)
    # A data read completes the sort. Do not retain a failed or unread sort.
    first = list(itertools.islice(it, 1))
    if cache is not None and not cache:
        cache.append(prepared)
    it = itertools.chain(first, it)
    if keyindices:
        getsortablekey = comparable_itemgetter(*keyindices)
        getactualkey = operator.itemgetter(*keyindices)
    else:
        # no key fields: group all rows into a single output record
        getsortablekey = lambda row: None
        getactualkey = None

    # process sorted data in newfields
    groups = itertools.groupby(it, key=getsortablekey)
    for _, group in groups:
        # may need to iterate over the group more than once
        group = list(group)
        # N.B., key returned by groupby may be wrapped as SortableItem, we want
        # to output the actual key value, get it from the first row in the group
        if len(keyindices) > 1:
            out_row = list(getactualkey(group[0]))
        elif len(keyindices) == 1:
            out_row = [getactualkey(group[0])]
        else:
            out_row = []
        for i, field_variables in zip(variableindices, variables):
            for variable in field_variables:
                # collect all values for the current variable
                vals = [r[valueindex] for r in group if r[i] == variable]
                if len(vals) == 0:
                    val = missing
                elif len(vals) == 1:
                    val = vals[0]
                else:
                    if variable in reducers:
                        redu = reducers[variable]
                    else:
                        redu = list  # list all values
                    val = redu(vals)
                out_row.append(val)
        yield tuple(out_row)


def transpose(table):
    """
    Transpose rows into columns. E.g.::

        >>> import petl as etl
        >>> table1 = [['id', 'colour'],
        ...           [1, 'blue'],
        ...           [2, 'red'],
        ...           [3, 'purple'],
        ...           [5, 'yellow'],
        ...           [7, 'orange']]
        >>> table2 = etl.transpose(table1)
        >>> table2
        +----------+--------+-------+----------+----------+----------+
        | id       | 1      | 2     | 3        | 5        | 7        |
        +==========+========+=======+==========+==========+==========+
        | 'colour' | 'blue' | 'red' | 'purple' | 'yellow' | 'orange' |
        +----------+--------+-------+----------+----------+----------+

    When the input is an iterator, its rows are retained in memory on first
    traversal so that subsequent columns and traversals can reuse them.

    See also :func:`petl.transform.reshape.recast`.

    """

    return TransposeView(table)


Table.transpose = transpose


class TransposeView(Table):

    def __init__(self, source):
        self.source = source

    def __iter__(self):
        rows = iter(self.source)
        hdr = tuple(next(rows, ()))
        if rows is self.source:
            snapshot = [hdr]
            if hdr:
                while True:
                    try:
                        row = next(rows)
                    except StopIteration:
                        break
                    snapshot.append(tuple(row))
            self.source = snapshot
        # Release the header reader before opening a reader for each column.
        del rows
        yield from _transpose_columns(self.source, hdr)


def itertranspose(source):
    return iter(TransposeView(source))


def _transpose_columns(source, hdr):
    its = [iter(source) for _ in hdr]
    for i in range(len(hdr)):
        # a short row lacks its trailing cells; read them as None
        yield tuple(row[i] if i < len(row) else None for row in its[i])


def pivot(table, f1, f2, f3, aggfun, missing=None,
          presorted=False, buffersize=None, tempdir=None, cache=True):
    """
    Construct a pivot table. E.g.::

        >>> import petl as etl
        >>> table1 = [['region', 'gender', 'style', 'units'],
        ...           ['east', 'boy', 'tee', 12],
        ...           ['east', 'boy', 'golf', 14],
        ...           ['east', 'boy', 'fancy', 7],
        ...           ['east', 'girl', 'tee', 3],
        ...           ['east', 'girl', 'golf', 8],
        ...           ['east', 'girl', 'fancy', 18],
        ...           ['west', 'boy', 'tee', 12],
        ...           ['west', 'boy', 'golf', 15],
        ...           ['west', 'boy', 'fancy', 8],
        ...           ['west', 'girl', 'tee', 6],
        ...           ['west', 'girl', 'golf', 16],
        ...           ['west', 'girl', 'fancy', 1]]
        >>> table2 = etl.pivot(table1, 'region', 'gender', 'units', sum)
        >>> table2
        +--------+-----+------+
        | region | boy | girl |
        +========+=====+======+
        | 'east' |  33 |   29 |
        +--------+-----+------+
        | 'west' |  35 |   23 |
        +--------+-----+------+

        >>> table3 = etl.pivot(table1, 'region', 'style', 'units', sum)
        >>> table3
        +--------+-------+------+-----+
        | region | fancy | golf | tee |
        +========+=======+======+=====+
        | 'east' |    25 |   22 |  15 |
        +--------+-------+------+-----+
        | 'west' |     9 |   31 |  18 |
        +--------+-------+------+-----+

        >>> table4 = etl.pivot(table1, 'gender', 'style', 'units', sum)
        >>> table4
        +--------+-------+------+-----+
        | gender | fancy | golf | tee |
        +========+=======+======+=====+
        | 'boy'  |    15 |   29 |  24 |
        +--------+-------+------+-----+
        | 'girl' |    19 |   24 |   9 |
        +--------+-------+------+-----+

    Fields may be selected by name or by index. Negative indexes count from
    the end of the header. The output row-key field retains its header name.

    Category values are ordered using PETL's mixed-type comparison, as in
    :func:`petl.transform.sorts.sort`, so missing values and differently typed
    categories can be used together.

    See also :func:`petl.transform.reshape.recast`.

    """

    return PivotView(table, f1, f2, f3, aggfun, missing=missing,
                     presorted=presorted, buffersize=buffersize,
                     tempdir=tempdir, cache=cache)


Table.pivot = pivot


class PivotView(Table):

    def __init__(self, source, f1, f2, f3, aggfun, missing=None,
                 presorted=False, buffersize=None, tempdir=None, cache=True):
        self.source = source
        self.presorted = presorted
        self._sort_options = {"buffersize": buffersize, "tempdir": tempdir, "cache": cache}
        self._sorted = None
        self._sortkey = None
        self.f1, self.f2, self.f3 = f1, f2, f3
        self.aggfun = aggfun
        self.missing = missing

    def __iter__(self):
        source = self.source
        if not self.presorted:
            key = (self.f1, self.f2)
            if any(isinstance(f, int) and f < 0 for f in key):
                # Resolve relative to the header rather than each ragged row.
                table = source if self._sorted is None else self._sorted
                hdr = next(iter(table), ())
                key = tuple(_pivot_field_index(hdr, f) for f in key)
            if self._sorted is None or key != self._sortkey:
                self._sorted = sort(source, key=key, **self._sort_options)
                self._sortkey = key
            source = self._sorted
        return iterpivot(source, self.f1, self.f2, self.f3, self.aggfun,
                         self.missing)


def _pivot_field_index(hdr, field):
    indices = asindices(hdr, field)
    if len(indices) != 1 or indices[0] < -len(hdr):
        raise FieldSelectionError(field)
    return indices[0] % len(hdr)


def iterpivot(source, f1, f2, f3, aggfun, missing):

    # first pass - collect fields
    it = iter(source)
    hdr = next(it, ())
    f1i, f2i, f3i = (_pivot_field_index(hdr, f) for f in (f1, f2, f3))
    f2vals = {row[f2i] if f2i < len(row) else None for row in it}
    f2vals = list(f2vals)
    f2vals.sort(key=Comparable)
    yield (hdr[f1i] if isinstance(f1, int) else f1, *f2vals)

    # Index the sorted header once instead of scanning it for each populated cell.
    columns = {category: i for i, category in enumerate(f2vals, 1)}
    del f2vals

    # second pass - generate output
    it = iter(source)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    # a short row lacks its trailing cells; read them as None, as the first
    # pass and the sort do
    it = (tuple(row) + (None,) * (len(hdr) - len(row)) for row in it)
    for v1, v1rows in itertools.groupby(it, key=operator.itemgetter(f1i)):
        outrow = [v1] + [missing] * len(columns)
        # Comparable can order distinct categories as ties (e.g., Enum
        # members). Collect by equality rather than assuming equal categories
        # are consecutive, otherwise a later group overwrites the aggregate.
        category_values = collections.defaultdict(list)
        for row in v1rows:
            category_values[row[f2i]].append(row[f3i])
        for category, vals in category_values.items():
            outrow[columns[category]] = aggfun(vals)
        yield tuple(outrow)


def flatten(table):
    """
    Convert a table to a sequence of values in row-major order. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           ['A', 1, True],
        ...           ['C', 7, False],
        ...           ['B', 2, False],
        ...           ['C', 9, True]]
        >>> list(etl.flatten(table1))
        ['A', 1, True, 'C', 7, False, 'B', 2, False, 'C', 9, True]

    See also :func:`petl.transform.reshape.unflatten`.

    """

    return FlattenView(table)


Table.flatten = flatten


class FlattenView(Table):

    def __init__(self, table):
        self.table = table

    def __iter__(self):
        for row in data(self.table):
            for value in row:
                yield value


def unflatten(*args, **kwargs):
    """
    Convert a sequence of values in row-major order into a table. E.g.::

        >>> import petl as etl
        >>> a = ['A', 1, True, 'C', 7, False, 'B', 2, False, 'C', 9]
        >>> table1 = etl.unflatten(a, 3)
        >>> table1
        +-----+----+-------+
        | f0  | f1 | f2    |
        +=====+====+=======+
        | 'A' |  1 | True  |
        +-----+----+-------+
        | 'C' |  7 | False |
        +-----+----+-------+
        | 'B' |  2 | False |
        +-----+----+-------+
        | 'C' |  9 | None  |
        +-----+----+-------+

        >>> # a table and field name can also be provided as arguments
        ... table2 = [['lines'],
        ...           ['A'],
        ...           [1],
        ...           [True],
        ...           ['C'],
        ...           [7],
        ...           [False],
        ...           ['B'],
        ...           [2],
        ...           [False],
        ...           ['C'],
        ...           [9]]
        >>> table3 = etl.unflatten(table2, 'lines', 3)
        >>> table3
        +-----+----+-------+
        | f0  | f1 | f2    |
        +=====+====+=======+
        | 'A' |  1 | True  |
        +-----+----+-------+
        | 'C' |  7 | False |
        +-----+----+-------+
        | 'B' |  2 | False |
        +-----+----+-------+
        | 'C' |  9 | None  |
        +-----+----+-------+

    The period must be positive. Each complete row is yielded as soon as its
    last value is available.

    See also :func:`petl.transform.reshape.flatten`.

    """

    return UnflattenView(*args, **kwargs)


Table.unflatten = unflatten


class UnflattenView(Table):

    def __init__(self, *args, **kwargs):
        if len(args) == 2:
            self.input = args[0]
            self.period = args[1]
        elif len(args) == 3:
            self.input = values(args[0], args[1])
            self.period = args[2]
        else:
            assert False, 'invalid arguments'
        self.missing = kwargs.get('missing', None)

    def __iter__(self):
        inpt = self.input
        period = self.period
        missing = self.missing

        # generate header row
        outhdr = tuple('f%s' % i for i in range(period))
        if not outhdr:
            raise ValueError('period must be positive')
        yield outhdr

        # generate data rows
        row = []
        for v in inpt:
            row.append(v)
            if len(row) == len(outhdr):
                yield tuple(row)
                row = []

        # deal with last row
        if row:
            row.extend([missing] * (len(outhdr) - len(row)))
            yield tuple(row)

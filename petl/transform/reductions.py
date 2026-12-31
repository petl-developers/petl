import itertools
import operator
from collections import OrderedDict
from functools import reduce

from petl.comparison import Comparable
from petl.compat import string_types, text_type
from petl.errors import ArgumentError, FieldSelectionError
from petl.transform.basics import cut
from petl.transform.dedup import distinct
from petl.transform.sorts import _sort_key, mergesort, sort
from petl.util.base import (
    Table,
    _reusable_header,
    asindices,
    iterpeek,
    records,
    rowgroupby,
    values,
)
from petl.util.counting import nrows


def _group_order(value):
    """Keep distinct container keys apart when petl's ordering ties them."""
    if isinstance(value, dict):
        items = ((_group_order(k), _group_order(v)) for k, v in value.items())
        return tuple(sorted(items, key=Comparable)), "dict"
    if isinstance(value, (list, tuple)):
        kind = "list" if isinstance(value, list) else "tuple"
        return tuple(map(_group_order, value)), kind
    return value


def _group_sort_key(key):
    # rowgroupby compares the original keys for equality. Only the sorting
    # step needs to distinguish e.g. [1] from (1,).
    if callable(key):
        return lambda row: _group_order(key(row))
    return key


def rowreduce(table, key, reducer, header=None, presorted=False,
              buffersize=None, tempdir=None, cache=True):
    """
    Group rows under the given key then apply `reducer` to produce a single
    output row for each input group of rows. E.g.::
    
        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 3],
        ...           ['a', 7],
        ...           ['b', 2],
        ...           ['b', 1],
        ...           ['b', 9],
        ...           ['c', 4]]
        >>> def sumbar(key, rows):
        ...     return [key, sum(row[1] for row in rows)]
        ...
        >>> table2 = etl.rowreduce(table1, key='foo', reducer=sumbar,
        ...                        header=['foo', 'barsum'])
        >>> table2
        +-----+--------+
        | foo | barsum |
        +=====+========+
        | 'a' |     10 |
        +-----+--------+
        | 'b' |     12 |
        +-----+--------+
        | 'c' |      4 |
        +-----+--------+
    
    A header iterator is read on first use and reused on subsequent passes.

    N.B., this is not strictly a "reduce" in the sense of the standard Python
    :func:`reduce` function, i.e., the `reducer` function is *not* applied 
    recursively to values within a group, rather it is applied once to each row 
    group as a whole.
    
    See also :func:`petl.transform.reductions.aggregate` and
    :func:`petl.transform.reductions.fold`.
    
    """

    return RowReduceView(table, key, reducer, header=header,
                         presorted=presorted, 
                         buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.rowreduce = rowreduce


class RowReduceView(Table):
    
    def __init__(self, source, key, reducer, header=None,
                 presorted=False, buffersize=None, tempdir=None, cache=True):
        if presorted:
            self.source = source
        else:
            self.source = sort(source, _group_sort_key(key), buffersize=buffersize,
                               tempdir=tempdir, cache=cache)
        self.key = key
        self._header = _reusable_header(header)
        self.reducer = reducer

    def __iter__(self):
        return iterrowreduce(self.source, self.key, self.reducer, self._header)

    
def iterrowreduce(source, key, reducer, header):
    if header is None:
        # output header from source
        header, source = iterpeek(source)
    yield tuple(header)
    for key, rows in rowgroupby(source, key):
        yield tuple(reducer(key, rows))
        

def aggregate(table, key, aggregation=None, value=None, presorted=False,
              buffersize=None, tempdir=None, cache=True, field='value'):
    """Apply aggregation functions.
    E.g.::

        >>> import petl as etl
        >>>
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           ['a', 3, True],
        ...           ['a', 7, False],
        ...           ['b', 2, True],
        ...           ['b', 2, False],
        ...           ['b', 9, False],
        ...           ['c', 4, True]]
        >>> # aggregate whole rows
        ... table2 = etl.aggregate(table1, 'foo', len)
        >>> table2
        +-----+-------+
        | foo | value |
        +=====+=======+
        | 'a' |     2 |
        +-----+-------+
        | 'b' |     3 |
        +-----+-------+
        | 'c' |     1 |
        +-----+-------+

        >>> # aggregate whole rows without a key
        >>> etl.aggregate(table1, None, len)
        +-------+
        | value |
        +=======+
        |     6 |
        +-------+

        >>> # aggregate single field
        ... table3 = etl.aggregate(table1, 'foo', sum, 'bar')
        >>> table3
        +-----+-------+
        | foo | value |
        +=====+=======+
        | 'a' |    10 |
        +-----+-------+
        | 'b' |    13 |
        +-----+-------+
        | 'c' |     4 |
        +-----+-------+

        >>> # aggregate single field without a key
        >>> etl.aggregate(table1, None, sum, 'bar')
        +-------+
        | value |
        +=======+
        |    27 |
        +-------+

        >>> # alternative signature using keyword args
        ... table4 = etl.aggregate(table1, key=('foo', 'bar'),
        ...                        aggregation=list, value=('bar', 'baz'))
        >>> table4
        +-----+-----+-------------------------+
        | foo | bar | value                   |
        +=====+=====+=========================+
        | 'a' |   3 | [(3, True)]             |
        +-----+-----+-------------------------+
        | 'a' |   7 | [(7, False)]            |
        +-----+-----+-------------------------+
        | 'b' |   2 | [(2, True), (2, False)] |
        +-----+-----+-------------------------+
        | 'b' |   9 | [(9, False)]            |
        +-----+-----+-------------------------+
        | 'c' |   4 | [(4, True)]             |
        +-----+-----+-------------------------+

        >>> # alternative signature using keyword args without a key
        >>> etl.aggregate(table1, key=None,
        ...                 aggregation=list, value=('bar', 'baz'))
        +-----------------------------------------------------------------------+
        | value                                                                 |
        +=======================================================================+
        | [(3, True), (7, False), (2, True), (2, False), (9, False), (4, True)] |
        +-----------------------------------------------------------------------+

        >>> # aggregate multiple fields
        ... from collections import OrderedDict
        >>> import petl as etl
        >>>
        >>> aggregation = OrderedDict()
        >>> aggregation['count'] = len
        >>> aggregation['minbar'] = 'bar', min
        >>> aggregation['maxbar'] = 'bar', max
        >>> aggregation['sumbar'] = 'bar', sum
        >>> # default aggregation function is list
        ... aggregation['listbar'] = 'bar'
        >>> aggregation['listbarbaz'] = ('bar', 'baz'), list
        >>> aggregation['bars'] = 'bar', etl.strjoin(', ')
        >>> table5 = etl.aggregate(table1, 'foo', aggregation)
        >>> table5
        +-----+-------+--------+--------+--------+-----------+-------------------------------------+-----------+
        | foo | count | minbar | maxbar | sumbar | listbar   | listbarbaz                          | bars      |
        +=====+=======+========+========+========+===========+=====================================+===========+
        | 'a' |     2 |      3 |      7 |     10 | [3, 7]    | [(3, True), (7, False)]             | '3, 7'    |
        +-----+-------+--------+--------+--------+-----------+-------------------------------------+-----------+
        | 'b' |     3 |      2 |      9 |     13 | [2, 2, 9] | [(2, True), (2, False), (9, False)] | '2, 2, 9' |
        +-----+-------+--------+--------+--------+-----------+-------------------------------------+-----------+
        | 'c' |     1 |      4 |      4 |      4 | [4]       | [(4, True)]                         | '4'       |
        +-----+-------+--------+--------+--------+-----------+-------------------------------------+-----------+

        >>> # aggregate multiple fields without a key
        >>> etl.aggregate(table1, None, aggregation)
        +-------+--------+--------+--------+--------------------+-----------------------------------------------------------------------+--------------------+
        | count | minbar | maxbar | sumbar | listbar            | listbarbaz                                                            | bars               |
        +=======+========+========+========+====================+=======================================================================+====================+
        |     6 |      2 |      9 |     27 | [3, 7, 2, 2, 9, 4] | [(3, True), (7, False), (2, True), (2, False), (9, False), (4, True)] | '3, 7, 2, 2, 9, 4' |
        +-------+--------+--------+--------+--------------------+-----------------------------------------------------------------------+--------------------+

    If `presorted` is True, it is assumed that the data are already sorted by
    the given key, and the `buffersize`, `tempdir` and `cache` arguments are 
    ignored. Otherwise, the data are sorted, see also the discussion of the 
    `buffersize`, `tempdir` and `cache` arguments under the
    :func:`petl.transform.sorts.sort` function.

    A callable `key` receives a record and returns its group key. Both
    sorting and grouping use this callable, so it should give consistent
    results for the same row. Use keys whose ordering agrees with equality.
    For grouping, list and tuple keys remain distinct and dictionary keys
    are ordered by their items. If `key` is None, sorting is not necessary.

    If both `key` and `value` are None, a callable `aggregation` receives an
    iterator of whole records, with values accessible by field name or index.

    A single-field key may also be specified as a one-item list or tuple,
    for both simple and multiple aggregations.

    The source fields of multiple aggregations may also be given by field
    index. Within a compound source selector, repeated names select
    successive matching columns. If a name occurs more often in the selector
    than in the header, all uses of that name select its first column.
    Other names are matched independently. Explicit indexes do not count
    as name selections.

    In a multiple aggregation, a function applied to a value field receives
    that field's values as a list, as it does in the single aggregation form,
    so a function such as `len` works. The rows have already been grouped, so
    this does not change how much of the table is held in memory.

    """

    if callable(aggregation):
        return SimpleAggregateView(table, key, aggregation=aggregation, 
                                   value=value, presorted=presorted, 
                                   buffersize=buffersize, tempdir=tempdir, 
                                   cache=cache, field=field)
    elif aggregation is None or isinstance(aggregation, (list, tuple, dict)):
        # ignore value arg
        return MultiAggregateView(table, key, aggregation=aggregation,  
                                  presorted=presorted, buffersize=buffersize, 
                                  tempdir=tempdir, cache=cache)
    else:
        raise ArgumentError('expected aggregation is callable, list, tuple, dict '
                        'or None')


Table.aggregate = aggregate


class SimpleAggregateView(Table):
    
    def __init__(self, table, key, aggregation=list, value=None, 
                 presorted=False, buffersize=None, tempdir=None,
                 cache=True, field='value'):
        if presorted or key is None:
            self.table = table
        else:
            self.table = sort(table, _group_sort_key(key), buffersize=buffersize,
                              tempdir=tempdir, cache=cache)    
        self.key = key
        self.aggregation = aggregation
        self.value = value
        self.field = field
        
    def __iter__(self):
        return itersimpleaggregate(self.table, self.key, self.aggregation, 
                                   self.value, self.field)


def itersimpleaggregate(table, key, aggregation, value, field):

    # special case counting
    if aggregation == len and key is not None:
        aggregation = lambda g: sum(1 for _ in g)  # count length of iterable

    # special case where length of key is 1
    if isinstance(key, (list, tuple)) and len(key) == 1:
        key = key[0]

    if key is not None and not callable(key):
        it = iter(table)
        hdr = next(it, ())
        table = itertools.chain([hdr], it)
        keyflds = _aggregatekeyfields(hdr, key)

    # determine output header
    if isinstance(key, (list, tuple)):
        outhdr = tuple(keyflds) + (field,)
    elif callable(key):
        outhdr = ('key', field)
    elif key is None:
        outhdr = field,
    else:
        outhdr = (keyflds[0], field)
    yield outhdr

    # generate data
    if isinstance(key, (list, tuple)):
        for k, grp in rowgroupby(table, key, value):
            yield tuple(k) + (aggregation(grp),)
    elif key is None:
        # special case counting
        if aggregation == len:
            yield nrows(table),
        elif value is None:
            yield aggregation(iter(records(table))),
        else:
            yield aggregation(values(table, value)),
    else:
        for k, grp in rowgroupby(table, key, value):
            yield k, aggregation(grp)


def _aggregatekeyfields(hdr, key):
    # name the output key fields, using the header field name for any part
    # of the key given by field index
    keyspec = _keyspec(key)
    if not hdr:
        # a table without a header has nothing to resolve the key against,
        # so keep the key as given and let the empty table pass through
        return list(keyspec)
    keyidxs = _mergekeyindices(hdr, keyspec)
    return [hdr[i] if isinstance(k, int) else k
            for k, i in zip(keyspec, keyidxs)]


def _aggregatesrcindex(hdr, fld):
    # a source field may also be given by field index
    if isinstance(fld, int):
        return _mergekeyindices(hdr, fld)[0]
    return hdr.index(fld)


def _aggregatesrcindices(hdr, fields):
    """Use successive columns only when every request for a name can match."""
    indices = []
    requests = {}
    for i, field in enumerate(fields):
        indices.append(_aggregatesrcindex(hdr, field))
        if isinstance(field, string_types):
            requests.setdefault(field, []).append(i)

    for name, positions in requests.items():
        if len(positions) == 1:
            continue
        matches = [i for i, column in enumerate(hdr) if column == name]
        if len(matches) >= len(positions):
            for position, index in zip(positions, matches):
                indices[position] = index
    return indices


class MultiAggregateView(Table):
    
    def __init__(self, source, key, aggregation=None, presorted=False, 
                 buffersize=None, tempdir=None, cache=True):
        if presorted or key is None:
            self.source = source
        else:
            self.source = sort(source, _group_sort_key(key), buffersize=buffersize,
                               tempdir=tempdir, cache=cache)
        self.key = key
        if aggregation is None:
            self.aggregation = OrderedDict()
        elif isinstance(aggregation, (list, tuple)):
            self.aggregation = OrderedDict()
            for t in aggregation:
                self.aggregation[t[0]] = t[1:]
        elif isinstance(aggregation, dict):
            self.aggregation = aggregation
        else:
            raise ArgumentError(
                'expected aggregation is None, list, tuple or dict, found %r'
                % aggregation
            )

    def __iter__(self):
        return itermultiaggregate(self.source, self.key, self.aggregation)
    
    def __setitem__(self, key, value):
        self.aggregation[key] = value

    
def itermultiaggregate(source, key, aggregation):
    # normalise singleton selectors as in itersimpleaggregate
    if isinstance(key, (list, tuple)) and len(key) == 1:
        key = key[0]

    aggregation = OrderedDict(aggregation.items())  # take a copy
    it = iter(source)
    hdr = next(it, ())
    # push back header to ensure we iterate only once
    it = itertools.chain([hdr], it)

    # normalise aggregators
    for outfld in aggregation:
        agg = aggregation[outfld]
        if callable(agg):
            aggregation[outfld] = None, agg
        elif isinstance(agg, string_types + (int,)):
            aggregation[outfld] = agg, list  # list is default
        elif len(agg) == 1 and isinstance(agg[0], string_types + (int,)):
            aggregation[outfld] = agg[0], list  # list is default
        elif len(agg) == 1 and callable(agg[0]):
            aggregation[outfld] = None, agg[0]  # aggregate whole rows
        elif len(agg) == 2:
            pass  # no need to normalise
        else:
            raise ArgumentError('invalid aggregation: %r, %r' % (outfld, agg))

    # determine output header
    if callable(key):
        outhdr = ['key']
    elif key is None:
        outhdr = []
    else:
        outhdr = _aggregatekeyfields(hdr, key)
    for outfld in aggregation:
        outhdr.append(outfld)
    yield tuple(outhdr)

    if key is None:
        grouped = rowgroupby(it, lambda x: None)
    else:
        grouped = rowgroupby(it, key)

    # generate data
    for k, rows in grouped:
        rows = list(rows)  # may need to iterate over these more than once
        # handle compound key
        if isinstance(key, (list, tuple)):
            outrow = list(k)
        elif key is None:
            outrow = []
        else:
            outrow = [k]
        for outfld in aggregation:
            srcfld, aggfun = aggregation[outfld]
            if srcfld is None:
                aggval = aggfun(rows)
                outrow.append(aggval)
            elif isinstance(srcfld, (list, tuple)):
                idxs = _aggregatesrcindices(hdr, srcfld)
                valgetter = operator.itemgetter(*idxs)
                # rows are already materialised, so build the values as a list:
                # an aggregation function such as len needs a sized sequence,
                # as it gets from the single-field path below
                vals = [valgetter(row) for row in rows]
                aggval = aggfun(vals)
                outrow.append(aggval)
            else:
                idx = _aggregatesrcindex(hdr, srcfld)
                # rows are already materialised, so build the values as a list:
                # an aggregation function such as len needs a sized sequence
                vals = [row[idx] for row in rows]
                aggval = aggfun(vals)
                outrow.append(aggval)
        yield tuple(outrow)


def groupcountdistinctvalues(table, key, value):
    """Group by the `key` field then count the number of distinct values in the
    `value` field.

    The `key` can also be a field index, or a list or tuple of fields, as in
    :func:`petl.transform.reductions.aggregate`.

    """

    keys = _keyspec(key)
    s1 = cut(table, *keys, value)
    s2 = distinct(s1)
    # cut() moved the key fields to the front, so group by their new positions
    s3 = aggregate(s2, list(range(len(keys))), len)
    return s3


Table.groupcountdistinctvalues = groupcountdistinctvalues


def groupselectfirst(table, key, presorted=False, buffersize=None,
                     tempdir=None, cache=True):
    """Group by the `key` field then return the first row within each group.
    E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           ['A', 1, True],
        ...           ['C', 7, False],
        ...           ['B', 2, False],
        ...           ['C', 9, True]]
        >>> table2 = etl.groupselectfirst(table1, key='foo')
        >>> table2
        +-----+-----+-------+
        | foo | bar | baz   |
        +=====+=====+=======+
        | 'A' |   1 | True  |
        +-----+-----+-------+
        | 'B' |   2 | False |
        +-----+-----+-------+
        | 'C' |   7 | False |
        +-----+-----+-------+

    See also :func:`petl.transform.reductions.groupselectlast`,
    :func:`petl.transform.dedup.distinct`.

    """

    def _reducer(k, rows):
        return next(rows)

    return rowreduce(table, key, reducer=_reducer, presorted=presorted,
                     buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.groupselectfirst = groupselectfirst


def groupselectlast(table, key, presorted=False, buffersize=None,
                    tempdir=None, cache=True):
    """Group by the `key` field then return the last row within each group.
    E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           ['A', 1, True],
        ...           ['C', 7, False],
        ...           ['B', 2, False],
        ...           ['C', 9, True]]
        >>> table2 = etl.groupselectlast(table1, key='foo')
        >>> table2
        +-----+-----+-------+
        | foo | bar | baz   |
        +=====+=====+=======+
        | 'A' |   1 | True  |
        +-----+-----+-------+
        | 'B' |   2 | False |
        +-----+-----+-------+
        | 'C' |   9 | True  |
        +-----+-----+-------+

    See also :func:`petl.transform.reductions.groupselectfirst`,
    :func:`petl.transform.dedup.distinct`.

    .. versionadded:: 1.1.0

    """

    def _reducer(k, rows):
        row = None
        for row in rows:
            pass
        return row

    return rowreduce(table, key, reducer=_reducer, presorted=presorted,
                     buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.groupselectlast = groupselectlast


def groupselectmin(table, key, value, presorted=False, buffersize=None,
                   tempdir=None, cache=True):
    """Group by the `key` field then return the row with the minimum of the
    `value` field within each group. N.B., will only return one row for each
    group, even if multiple rows have the same (minimum) value.

    A callable `value` receives a record and returns the value to minimize.
    With `presorted=True`, input rows must already be grouped by `key`.
    Values are sorted within each group, without sorting the keys. This
    also supports callable keys. A repeatable input table is required;
    group sorts are not retained between passes.

    """

    if presorted:
        return _PresortedGroupSelectExtremeView(table, key, value, False,
                                               buffersize, tempdir, cache)

    ordered = sort(table, value, reverse=False, buffersize=buffersize,
                   tempdir=tempdir, cache=cache)
    return groupselectfirst(ordered, key, presorted=False,
                            buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.groupselectmin = groupselectmin

    
def groupselectmax(table, key, value, presorted=False, buffersize=None,
                   tempdir=None, cache=True):
    """Group by the `key` field then return the row with the maximum of the
    `value` field within each group. N.B., will only return one row for each
    group, even if multiple rows have the same (maximum) value.

    A callable `value` receives a record and returns the value to maximize.
    With `presorted=True`, input rows must already be grouped by `key`.
    Values are sorted within each group, without sorting the keys. This
    also supports callable keys. A repeatable input table is required;
    group sorts are not retained between passes.

    """

    if presorted:
        return _PresortedGroupSelectExtremeView(table, key, value, True,
                                               buffersize, tempdir, cache)

    ordered = sort(table, value, reverse=True, buffersize=buffersize,
                   tempdir=tempdir, cache=cache)
    return groupselectfirst(ordered, key, presorted=False,
                            buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.groupselectmax = groupselectmax


class _PresortedGroupSelectExtremeView(Table):

    def __init__(self, source, key, value, reverse, buffersize, tempdir, cache):
        self.source = source
        self.key = key
        self.value = value
        self.reverse = reverse
        self.buffersize = buffersize
        self.tempdir = tempdir
        self._cache = cache

    def __iter__(self):
        it = iter(self.source)
        try:
            hdr = next(it)
        except StopIteration:
            hdr = []
        yield tuple(hdr)

        # Preserve sort's selector validation even on header-only input.
        _sort_key(hdr, self.value)

        source = itertools.chain([hdr], it)
        for _, rows in rowgroupby(source, self.key):
            group = itertools.chain([hdr], rows)
            ordered = iter(sort(group, self.value, reverse=self.reverse,
                                buffersize=self.buffersize,
                                tempdir=self.tempdir, cache=self._cache))
            try:
                next(ordered)  # header
                winner = next(ordered)
                # Finish the merge so spill readers close before their
                # temporary files are released, including on Windows.
                for _ in ordered:
                    pass
            finally:
                ordered.close()
            yield winner


def mergeduplicates(table, key, missing=None, presorted=False, buffersize=None,
                    tempdir=None, cache=True):
    """
    Merge duplicate rows under the given key. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           ['A', 1, 2.7],
        ...           ['B', 2, None],
        ...           ['D', 3, 9.4],
        ...           ['B', None, 7.8],
        ...           ['E', None, 42.],
        ...           ['D', 3, 12.3],
        ...           ['A', 2, None]]
        >>> table2 = etl.mergeduplicates(table1, 'foo')
        >>> table2
        +-----+------------------+-----------------------+
        | foo | bar              | baz                   |
        +=====+==================+=======================+
        | 'A' | Conflict({1, 2}) |                   2.7 |
        +-----+------------------+-----------------------+
        | 'B' |                2 |                   7.8 |
        +-----+------------------+-----------------------+
        | 'D' |                3 | Conflict({9.4, 12.3}) |
        +-----+------------------+-----------------------+
        | 'E' | None             |                  42.0 |
        +-----+------------------+-----------------------+

    Missing values are overridden by non-missing values. Conflicting values are
    reported as an instance of the Conflict class (sub-class of frozenset).

    If `presorted` is True, it is assumed that the data are already sorted by
    the given key, and the `buffersize`, `tempdir` and `cache` arguments are
    ignored. Otherwise, the data are sorted, see also the discussion of the
    `buffersize`, `tempdir` and `cache` arguments under the
    :func:`petl.transform.sorts.sort` function.

    See also :func:`petl.transform.dedup.conflicts`.

    """

    return MergeDuplicatesView(table, key, missing=missing, presorted=presorted,
                               buffersize=buffersize, tempdir=tempdir,
                               cache=cache)


Table.mergeduplicates = mergeduplicates


class MergeDuplicatesView(Table):

    def __init__(self, table, key, missing=None, presorted=False,
                 buffersize=None, tempdir=None, cache=True):
        self.table = table
        self.key = key
        self.missing = missing
        self.presorted = presorted
        self.buffersize = buffersize
        self.tempdir = tempdir
        self._cache = cache
        self._sorted = None
        self._sortkey = None

    def __iter__(self):
        table = self.table
        if not self.presorted:
            key = self.key
            if any(isinstance(k, int) and k < 0 for k in _keyspec(key)):
                # sort by the same field indices that rows are grouped by, so
                # a negative index selects the same field in rows shorter or
                # longer than the header; the header can change between
                # uncached iterations, so resolve the index every time
                # against the header of the sorted table (the cached one,
                # if the sort is cached)
                sortedtable = table if self._sorted is None else self._sorted
                key = _mergekeyindices(next(iter(sortedtable), ()), key)
            if self._sorted is None or key != self._sortkey:
                self._sorted = sort(table, key, buffersize=self.buffersize,
                                    tempdir=self.tempdir, cache=self._cache)
                self._sortkey = key
            table = self._sorted
        return itermergeduplicates(table, self.key, self.missing)


def _keyspec(key):
    return key if isinstance(key, (list, tuple)) else (key,)


def _mergekeyindices(hdr, key):
    # resolve the key to non-negative field indices, so the key can also be
    # given by field index or as a list with a single field
    keyidxs = []
    for i in asindices(hdr, key):
        if i < -len(hdr):
            raise FieldSelectionError(i)
        keyidxs.append(i % len(hdr))
    return keyidxs


def itermergeduplicates(table, key, missing):
    it = iter(table)
    hdr, it = iterpeek(it)
    flds = list(map(text_type, hdr))
    keyidxs = _mergekeyindices(hdr, key)

    # determine output fields
    outhdr = [flds[i] for i in keyidxs]
    valfldidxs = [i for i in range(len(flds)) if i not in keyidxs]
    outhdr.extend(flds[i] for i in valfldidxs)
    yield tuple(outhdr)

    # do the work
    for k, grp in rowgroupby(it, keyidxs):
        grp = list(grp)
        if len(keyidxs) == 1:
            outrow = [k]
        else:
            outrow = list(k)
        mergedvals = [set(row[i] for row in grp
                          if len(row) > i and row[i] != missing)
                      for i in valfldidxs]
        normedvals = [vals.pop() if len(vals) == 1
                      else missing if len(vals) == 0
                      else Conflict(vals)
                      for vals in mergedvals]
        outrow.extend(normedvals)
        yield tuple(outrow)


def merge(*tables, **kwargs):
    """
    Convenience function to combine multiple tables (via
    :func:`petl.transform.sorts.mergesort`) then combine duplicate rows by
    merging under the given key (via
    :func:`petl.transform.reductions.mergeduplicates`). E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar', 'baz'],
        ...           [1, 'A', True],
        ...           [2, 'B', None],
        ...           [4, 'C', True]]
        >>> table2 = [['bar', 'baz', 'quux'],
        ...           ['A', True, 42.0],
        ...           ['B', False, 79.3],
        ...           ['C', False, 12.4]]
        >>> table3 = etl.merge(table1, table2, key='bar')
        >>> table3
        +-----+-----+-------------------------+------+
        | bar | foo | baz                     | quux |
        +=====+=====+=========================+======+
        | 'A' |   1 | True                    | 42.0 |
        +-----+-----+-------------------------+------+
        | 'B' |   2 | False                   | 79.3 |
        +-----+-----+-------------------------+------+
        | 'C' |   4 | Conflict({False, True}) | 12.4 |
        +-----+-----+-------------------------+------+

    Keyword arguments are the same as for
    :func:`petl.transform.sorts.mergesort`, except `key` is required.

    """

    assert 'key' in kwargs, 'keyword argument "key" is required'
    key = kwargs['key']
    if any(isinstance(k, int) for k in _keyspec(key)):
        # mergesort() would sort each table by the index in its own header,
        # so select the key fields by name from the combined header instead
        hdr = next(iter(mergesort(*tables, presorted=True,
                                  header=kwargs.get('header'))))
        key = kwargs['key'] = [hdr[i] for i in _mergekeyindices(hdr, key)]
    t1 = mergesort(*tables, **kwargs)
    t2 = mergeduplicates(t1, key=key, presorted=True, missing=kwargs.get('missing'))
    return t2


Table.merge = merge


class Conflict(frozenset):

    def __new__(cls, items):
        s = super(Conflict, cls).__new__(cls, items)
        return s


def fold(table, key, f, value=None, presorted=False, buffersize=None,
         tempdir=None, cache=True):
    """
    Reduce rows recursively via the Python standard :func:`reduce` function.
    E.g.::

        >>> import petl as etl
        >>> table1 = [['id', 'count'],
        ...           [1, 3],
        ...           [1, 5],
        ...           [2, 4],
        ...           [2, 8]]
        >>> import operator
        >>> table2 = etl.fold(table1, 'id', operator.add, 'count',
        ...                   presorted=True)
        >>> table2
        +-----+-------+
        | key | value |
        +=====+=======+
        |   1 |     8 |
        +-----+-------+
        |   2 |    12 |
        +-----+-------+

    See also :func:`petl.transform.reductions.aggregate`,
    :func:`petl.transform.reductions.rowreduce`.

    """

    return FoldView(table, key, f, value=value, presorted=presorted,
                    buffersize=buffersize, tempdir=tempdir, cache=cache)


Table.fold = fold


class FoldView(Table):

    def __init__(self, table, key, f, value=None, presorted=False,
                 buffersize=None, tempdir=None, cache=True):
        if presorted:
            self.table = table
        else:
            self.table = sort(table, _group_sort_key(key), buffersize=buffersize,
                              tempdir=tempdir, cache=cache)
        self.key = key
        self.f = f
        self.value = value

    def __iter__(self):
        return iterfold(self.table, self.key, self.f, self.value)


def iterfold(table, key, f, value):
    yield ('key', 'value')
    for k, grp in rowgroupby(table, key, value):
        yield k, reduce(f, grp)

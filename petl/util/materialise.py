import operator
from collections import OrderedDict
from itertools import chain, islice, repeat

from petl.compat import text_type
from petl.util.base import Table, TableWrapper, asindices


def listoflists(tbl):
    """
    Materialise the table as a list of lists.

    The header row is included as the first list, and each data row is
    converted to a list. The whole table is held in memory, so this is
    useful when a concrete copy of a table is needed, e.g., before passing
    it to code that expects a list, or before iterating over a table
    more than once.

    See also :func:`petl.util.materialise.listoftuples`,
    :func:`petl.util.materialise.tupleoflists` and
    :func:`petl.util.materialise.tupleoftuples`.

    """
    return [list(row) for row in tbl]


Table.listoflists = listoflists
Table.lol = listoflists


def tupleoftuples(tbl):
    """
    Materialise the table as a tuple of tuples.

    The header row is included as the first tuple, and each data row is
    converted to a tuple. The whole table is held in memory, so this is
    useful when an immutable, concrete copy of a table is needed, e.g.,
    before using a table as a dictionary key or passing it to code that
    expects a tuple.

    See also :func:`petl.util.materialise.listoflists`,
    :func:`petl.util.materialise.listoftuples` and
    :func:`petl.util.materialise.tupleoflists`.

    """
    return tuple(tuple(row) for row in tbl)


Table.tupleoftuples = tupleoftuples
Table.tot = tupleoftuples


def listoftuples(tbl):
    """
    Materialise the table as a list of tuples.

    The header row is included as the first tuple, and each data row is
    converted to a tuple. The whole table is held in memory, so this is
    useful when a concrete copy of a table is needed with immutable rows,
    e.g., before passing it to code that expects a list of tuples.

    See also :func:`petl.util.materialise.listoflists`,
    :func:`petl.util.materialise.tupleoflists` and
    :func:`petl.util.materialise.tupleoftuples`.

    """
    return [tuple(row) for row in tbl]


Table.listoftuples = listoftuples
Table.lot = listoftuples


def tupleoflists(tbl):
    """
    Materialise the table as a tuple of lists.

    The header row is included as the first list, and each data row is
    converted to a list. The whole table is held in memory, so this is
    useful when a concrete copy of a table is needed with an immutable
    outer container but mutable rows.

    See also :func:`petl.util.materialise.listoflists`,
    :func:`petl.util.materialise.listoftuples` and
    :func:`petl.util.materialise.tupleoftuples`.

    """
    return tuple(list(row) for row in tbl)


Table.tupleoflists = tupleoflists
Table.tol = tupleoflists


def columns(table, missing=None):
    """
    Construct a :class:`dict` mapping field names to lists of values. E.g.::

        >>> import petl as etl
        >>> table = [['foo', 'bar'], ['a', 1], ['b', 2], ['b', 3]]
        >>> cols = etl.columns(table)
        >>> cols['foo']
        ['a', 'b', 'b']
        >>> cols['bar']
        [1, 2, 3]

    Short rows are padded with `missing`; values beyond the header are ignored.

    See also :func:`petl.util.materialise.facetcolumns`.

    """

    cols = OrderedDict()
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    flds = list(map(text_type, hdr))
    for f in flds:
        cols[f] = []
    for row in it:
        for f, v in zip(flds, chain(row, repeat(missing))):
            cols[f].append(v)
    return cols


Table.columns = columns


def facetcolumns(table, key, missing=None):
    """
    Like :func:`petl.util.materialise.columns` but stratified by values of the
    given key field. E.g.::

        >>> import petl as etl
        >>> table = [['foo', 'bar', 'baz'],
        ...          ['a', 1, True],
        ...          ['b', 2, True],
        ...          ['b', 3]]
        >>> fc = etl.facetcolumns(table, 'foo')
        >>> fc['a']
        {'foo': ['a'], 'bar': [1], 'baz': [True]}
        >>> fc['b']
        {'foo': ['b', 'b'], 'bar': [2, 3], 'baz': [True, None]}

    Short rows are padded with `missing`; values beyond the header are ignored.
    This applies to the key fields as well as the output columns.

    """

    fct = {}
    it = iter(table)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    flds = list(map(text_type, hdr))
    indices = asindices(hdr, key)
    assert len(indices) > 0, 'no key field selected'
    getkey = operator.itemgetter(*indices)
    width = len(flds)

    for row in it:
        if len(row) != width:
            row = tuple(islice(chain(row, repeat(missing)), width))
        kv = getkey(row)
        if kv not in fct:
            cols = {}
            for f in flds:
                cols[f] = []
            fct[kv] = cols
        else:
            cols = fct[kv]
        for f, v in zip(flds, row):
            cols[f].append(v)

    return fct


Table.facetcolumns = facetcolumns


def cache(table, n=None):
    """
    Cache up to `n` rows as they are requested (all rows by default).

    Multiple iterators can be advanced in an interleaved order without
    duplicating rows in the cache. With the default unlimited cache, a
    one-shot iterator can be read in several passes, even after a partial
    read. A limited cache requires a repeatable source to replay uncached rows.

    """

    return CacheView(table, n=n)


Table.cache = cache


class CacheView(Table):

    def __init__(self, inner, n=None):
        self.inner = inner
        self.n = n
        self._cache = []
        self.cachecomplete = False

    def clearcache(self):
        self._cache = []
        self.cachecomplete = False

    def __iter__(self):

        # serve whatever is in the cache first
        for row in self._cache:
            yield row

        if not self.cachecomplete:

            it = iter(self.inner)
            source = self.inner
            while isinstance(source, TableWrapper):
                source = source.inner
            if not self.n and it is source:
                yield from self._resume_iterator(it)
                return

            # A fresh iterator starts at the beginning of the table.
            offset = len(self._cache)
            for index, row in enumerate(islice(it, offset, None), offset):
                # Another iterator may already have cached this row.
                if index == len(self._cache) and (not self.n or len(self._cache) < self.n):
                    self._cache.append(row)
                yield row

            # does the cache contain a complete copy of the inner table?
            if not self.n or len(self._cache) < self.n:
                self.cachecomplete = True

    def _resume_iterator(self, it):
        # A one-shot source is already past the cached rows. Only the
        # reader at the end of the shared cache should advance it.
        rows = self._cache
        index = len(rows)
        while rows is self._cache:
            if index == len(rows):
                if self.cachecomplete:
                    return
                try:
                    rows.append(next(it))
                except StopIteration:
                    self.cachecomplete = True
                    return
            yield rows[index]
            index += 1

import codecs
import locale
from itertools import zip_longest

from petl.util.base import Table, _reusable_header


def getcodec(encoding):
    """Look up the codec for `encoding`.

    If `encoding` is None, the locale's preferred encoding is used.
    Returns the :class:`codecs.CodecInfo` for the encoding, raising
    :exc:`LookupError` for an unknown encoding name.
    """

    if encoding is None:
        encoding = locale.getpreferredencoding()
    codec = codecs.lookup(encoding)
    return codec


def fromcolumns(cols, header=None, missing=None):
    """View a sequence of columns as a table, e.g.::

        >>> import petl as etl
        >>> cols = [[0, 1, 2], ['a', 'b', 'c']]
        >>> tbl = etl.fromcolumns(cols)
        >>> tbl
        +----+-----+
        | f0 | f1  |
        +====+=====+
        |  0 | 'a' |
        +----+-----+
        |  1 | 'b' |
        +----+-----+
        |  2 | 'c' |
        +----+-----+

    If columns are not the same length, values will be padded to the length
    of the longest column with `missing`, which is None by default, e.g.::

        >>> cols = [[0, 1, 2], ['a', 'b']]
        >>> tbl = etl.fromcolumns(cols, missing='NA')
        >>> tbl
        +----+------+
        | f0 | f1   |
        +====+======+
        |  0 | 'a'  |
        +----+------+
        |  1 | 'b'  |
        +----+------+
        |  2 | 'NA' |
        +----+------+

    A header iterator is read on first use and reused on subsequent passes.

    See also :func:`petl.io.json.fromdicts`.

    .. versionadded:: 1.1.0

    """

    return ColumnsView(cols, header=header, missing=missing)


class ColumnsView(Table):
    """Table view over a sequence of columns.

    Backs :func:`fromcolumns`: iterating yields the header row followed
    by one row per position across the columns, padding shorter columns
    with `missing`. If `header` is None, field names ``f0``, ``f1``, ...
    are generated from the number of columns.
    """

    def __init__(self, cols, header=None, missing=None):
        self.cols = cols
        self._header = _reusable_header(header)
        self.missing = missing

    def __iter__(self):
        return itercolumns(self.cols, self._header, self.missing)


def itercolumns(cols, header, missing):
    """Yield the rows of a column-oriented table.

    The first row yielded is `header`, or generated field names
    (``f0``, ``f1``, ...) when `header` is None. Subsequent rows zip the
    columns together, padding columns shorter than the longest with
    `missing`.
    """

    if header is None:
        header = ['f%s' % i for i in range(len(cols))]
    yield tuple(header)
    for row in zip_longest(*cols, **dict(fillvalue=missing)):
        yield row

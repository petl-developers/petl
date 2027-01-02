import itertools
import operator
from collections import deque
from collections.abc import Iterator

from petl.compat import text_type
from petl.errors import FieldSelectionError
from petl.transform.basics import _validate_row_count
from petl.util.base import Table, rowgetter


def rename(table, *args, **kwargs):
    """
    Replace one or more values in the table's header row. E.g.::

        >>> import petl as etl
        >>> table1 = [['sex', 'age'],
        ...           ['m', 12],
        ...           ['f', 34],
        ...           ['-', 56]]
        >>> # rename a single field
        ... table2 = etl.rename(table1, 'sex', 'gender')
        >>> table2
        +--------+-----+
        | gender | age |
        +========+=====+
        | 'm'    |  12 |
        +--------+-----+
        | 'f'    |  34 |
        +--------+-----+
        | '-'    |  56 |
        +--------+-----+

        >>> # rename multiple fields by passing dictionary as second argument
        ... table3 = etl.rename(table1, {'sex': 'gender', 'age': 'age_years'})
        >>> table3
        +--------+-----------+
        | gender | age_years |
        +========+===========+
        | 'm'    |        12 |
        +--------+-----------+
        | 'f'    |        34 |
        +--------+-----------+
        | '-'    |        56 |
        +--------+-----------+

    The field to rename can be specified as an index (i.e., integer representing
    field position).

    If any nonexistent fields are specified, the default behaviour is to raise
    a `FieldSelectionError`. However, if `strict` keyword argument is `False`, any
    nonexistent fields specified will be silently ignored.
    """

    return RenameView(table, *args, **kwargs)


Table.rename = rename


class RenameView(Table):

    def __init__(self, table, *args, **kwargs):
        self.source = table
        if len(args) == 0:
            self.spec = {}
        elif len(args) == 1:
            self.spec = args[0]
        elif len(args) == 2:
            self.spec = {args[0]: args[1]}
        self.strict = kwargs.get('strict', True)

    def __iter__(self):
        return iterrename(self.source, self.spec, self.strict)

    def __setitem__(self, key, value):
        self.spec[key] = value


def iterrename(source, spec, strict):
    """Yield rows with the header fields renamed according to ``spec``.

    ``spec`` maps a field name or a zero-based field index to its new
    name; when both an index and a name entry match a column, the
    index entry wins, and a name entry renames every column with that
    name. Header values are converted to text before matching, so a
    non-text header value is matched (and yielded) as its text form.
    With ``strict`` true, a name not in the header, or an index
    outside the header (including a negative index), raises
    ``FieldSelectionError`` before anything is yielded; with
    ``strict`` false, such entries are ignored. The renamed header is
    yielded as a tuple, followed by the data rows as tuples with
    their values unchanged. An empty source yields a single empty
    tuple, unless ``strict`` validation of a non-empty ``spec``
    raises first.
    """
    it = iter(source)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    flds = list(map(text_type, hdr))
    if strict:
        for x in spec:
            if isinstance(x, int):
                if x < 0 or x >= len(hdr):
                    raise FieldSelectionError(x)
            elif x not in flds:
                raise FieldSelectionError(x)
    outhdr = [spec[i] if i in spec
              else spec[f] if f in spec
              else f
              for i, f in enumerate(flds)]
    yield tuple(outhdr)
    for row in it:
        yield tuple(row)


def setheader(table, header):
    """
    Replace header row in the given table. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2]]
        >>> table2 = etl.setheader(table1, ['foofoo', 'barbar'])
        >>> table2
        +--------+--------+
        | foofoo | barbar |
        +========+========+
        | 'a'    |      1 |
        +--------+--------+
        | 'b'    |      2 |
        +--------+--------+

    A function can also be provided to transform each field in the existing
    header. E.g.::

        >>> table3 = etl.setheader(table1, str.upper)
        >>> table3
        +-----+-----+
        | FOO | BAR |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+

    An iterator supplied as the header is read once on first iteration and
    reused on subsequent passes. Callable transformations still run each time.

    See also :func:`petl.transform.headers.extendheader`,
    :func:`petl.transform.headers.pushheader`.

    """

    return SetHeaderView(table, header)


Table.setheader = setheader


class SetHeaderView(Table):

    def __init__(self, source, header):
        self.source = source
        self._header = header

    def __iter__(self):
        try:
            header = iter(self._header)
        except TypeError:
            pass  # callable header transformation
        else:
            if header is self._header:
                self._header = tuple(header)
        for row in itersetheader(self.source, self._header):
            yield row


def itersetheader(source, header):
    """Yield rows with the source header replaced by ``header``.

    The source's first row is discarded. A callable ``header`` is
    called with each source field name to build the new header; any
    other ``header`` is used as the sequence of new field names (so
    a string header yields one field per character), and a header
    that is neither callable nor iterable raises ``TypeError``. The
    new header is yielded as a tuple even when the source is empty
    (a callable then produces an empty header), and its length need
    not match the data rows, which are yielded as tuples with their
    values unchanged.
    """
    it = iter(source)
    try:
        source_header = next(it)
    except StopIteration:
        source_header = ()
    try:
        iter(header)
    except TypeError:
        if callable(header):
            header = [header(field) for field in source_header]
    yield tuple(header)
    for row in it:
        yield tuple(row)


def extendheader(table, fields):
    """
    Extend header row in the given table. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo'],
        ...           ['a', 1, True],
        ...           ['b', 2, False]]
        >>> table2 = etl.extendheader(table1, ['bar', 'baz'])
        >>> table2
        +-----+-----+-------+
        | foo | bar | baz   |
        +=====+=====+=======+
        | 'a' |   1 | True  |
        +-----+-----+-------+
        | 'b' |   2 | False |
        +-----+-----+-------+

    See also :func:`petl.transform.headers.setheader`,
    :func:`petl.transform.headers.pushheader`.

    An iterator of fields is read once on first iteration and reused
    for subsequent passes. Repeatable field sequences remain live.

    """

    return ExtendHeaderView(table, fields)


Table.extendheader = extendheader


class ExtendHeaderView(Table):

    def __init__(self, source, fields):
        self.source = source
        self.fields = fields

    def __iter__(self):
        if isinstance(self.fields, Iterator):
            self.fields = tuple(self.fields)
        yield from iterextendheader(self.source, self.fields)


def iterextendheader(source, fields):
    """Yield rows with ``fields`` appended to the source header.

    The extended header is yielded as a tuple, followed by the data
    rows as tuples with their values unchanged, so data rows may be
    shorter than the header. Field names are appended as given,
    without conversion, and may duplicate existing names. An empty
    source yields a single header row made only of ``fields``.
    """
    it = iter(source)
    try:
        hdr = next(it)
    except StopIteration:
        hdr = []
    outhdr = list(hdr)
    outhdr.extend(fields)
    yield tuple(outhdr)
    for row in it:
        yield tuple(row)


def pushheader(table, header, *args):
    """
    Push rows down and prepend a header row. E.g.::

        >>> import petl as etl
        >>> table1 = [['a', 1],
        ...           ['b', 2]]
        >>> table2 = etl.pushheader(table1, ['foo', 'bar'])
        >>> table2
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+

    The header row can either be a list or one or more positional arguments.

    """

    return PushHeaderView(table, header, *args)


Table.pushheader = pushheader


class PushHeaderView(Table):

    def __init__(self, source, header, *args):
        self.source = source
        self.args = args
        # if user passes header as a list, just use this and ignore args
        if isinstance(header, (list, tuple)):
            self._header = header
        # otherwise,
        else:
            self._header = []
            self._header.append(header)  # first argument is named header
            self._header.extend(args)  # add the other positional arguments

    def __iter__(self):
        return iterpushheader(self.source, self._header)


def iterpushheader(source, header):
    """Yield ``header`` as a new first row, then all source rows.

    Unlike :func:`petl.transform.headers.itersetheader`, no source
    row is discarded: the source's own header becomes the first data
    row. The header and every source row are yielded as tuples. An
    empty source yields just the header row.
    """
    it = iter(source)
    yield tuple(header)
    for row in it:
        yield tuple(row)


def skip(table, n):
    """
    Skip `n` rows, including the header row. E.g.::

        >>> import petl as etl
        >>> table1 = [['#aaa', 'bbb', 'ccc'],
        ...           ['#mmm'],
        ...           ['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2]]
        >>> table2 = etl.skip(table1, 2)
        >>> table2
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+

    See also :func:`petl.transform.basics.skipcomments`.

    """

    return SkipView(table, n)


Table.skip = skip


class SkipView(Table):

    def __init__(self, source, n):
        self.source = source
        self.n = _validate_row_count(n)

    def __iter__(self):
        return iterskip(self.source, self.n)


def iterskip(source, n):
    """Yield the source rows after the first ``n`` rows.

    ``n`` counts every row, including the header, so skipping 1
    drops the header. Rows are yielded as they are, without
    conversion to tuples. Skipping at least as many rows as the
    source holds yields nothing, and a negative ``n`` raises
    ``ValueError``.
    """
    return itertools.islice(source, n, None)


def skiplast(table, n):
    """
    Skip the last `n` rows of a table. E.g.::

        >>> import petl as etl
        >>> table = [('name', 'value'), ('a', 1), ('b', 2), ('Total', 3)]
        >>> list(etl.skiplast(table, 1))
        [('name', 'value'), ('a', 1), ('b', 2)]

    Like :func:`skip`, this operates on all rows, including the header.
    If `n` is at least the number of rows, the result is empty. A zero
    count leaves the table unchanged; negative counts are invalid.

    The source is read once, buffering at most `n` pending rows, so it
    need not fit in memory. The returned view can be iterated again if
    the source can be iterated again.

    """

    return SkipLastView(table, n)


Table.skiplast = skiplast


class SkipLastView(Table):

    def __init__(self, source, n):
        self.source = source
        self.n = operator.index(n)
        if self.n < 0:
            raise ValueError('number of rows to skip must be non-negative')

    def __iter__(self):
        return iterskiplast(self.source, self.n)


def iterskiplast(source, n):
    """Yield the source rows except for the last ``n`` rows.

    ``n`` counts every row, including the header. Rows are yielded
    as they are, without conversion to tuples, buffering at most
    ``n`` pending rows, so the source is read once and need not fit
    in memory. A zero ``n`` yields every row; an ``n`` at least the
    number of rows yields nothing. A negative ``n`` raises
    ``ValueError``.
    """
    it = iter(source)
    pending = deque(itertools.islice(it, n))
    for row in it:
        pending.append(row)
        yield pending.popleft()


def prefixheader(table, prefix):
    """Prefix all fields in the table header."""

    return PrefixHeaderView(table, prefix)


Table.prefixheader = prefixheader


class PrefixHeaderView(Table):

    def __init__(self, table, prefix):
        self.table = table
        self.prefix = prefix

    def __iter__(self):
        it = iter(self.table)
        try:
            hdr = next(it)
        except StopIteration:
            return
        outhdr = tuple((text_type(self.prefix) + text_type(f)) for f in hdr)
        yield outhdr
        for row in it:
            yield row


def suffixheader(table, suffix):
    """Suffix all fields in the table header."""

    return SuffixHeaderView(table, suffix)


Table.suffixheader = suffixheader


class SuffixHeaderView(Table):

    def __init__(self, table, suffix):
        self.table = table
        self.suffix = suffix

    def __iter__(self):
        it = iter(self.table)
        try:
            hdr = next(it)
        except StopIteration:
            return
        outhdr = tuple((text_type(f) + text_type(self.suffix)) for f in hdr)
        yield outhdr
        for row in it:
            yield row


def sortheader(table, reverse=False, missing=None):
    """Re-order columns so the header is sorted.

    Header values, including numeric labels, remain paired with their columns.

    .. versionadded:: 1.1.0

    """

    return SortHeaderView(table, reverse, missing)


Table.sortheader = sortheader


class SortHeaderView(Table):

    def __init__(self, table, reverse, missing):
        self.table = table
        self.reverse = reverse
        self.missing = missing

    def __iter__(self):
        it = iter(self.table)
        try:
            hdr = next(it)
        except StopIteration:
            return
        indices = sorted(range(len(hdr)), key=hdr.__getitem__,
                         reverse=self.reverse)
        shdr = [hdr[i] for i in indices]
        transform = rowgetter(*indices)

        # yield the transformed header
        yield tuple(shdr)

        # construct the transformed data
        missing = self.missing
        for row in it:
            try:
                yield transform(row)
            except IndexError:
                # row is short, let's be kind and fill in any missing fields
                yield tuple(row[i] if i < len(row) else missing
                            for i in indices)

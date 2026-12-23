# standard library dependencies
import io
import json
import pickle
from collections.abc import Iterator
from itertools import chain, islice
from json.encoder import JSONEncoder
from os import unlink
from tempfile import NamedTemporaryFile

from petl import config
from petl.io.sources import read_source_from_arg, write_source_from_arg

# internal dependencies
from petl.util.base import Table, data
from petl.util.base import dicts as _dicts


def fromjson(source, *args, **kwargs):
    """
    Extract data from a JSON file. The file must contain a JSON array as
    the top level object, and each member of the array will be treated as a
    row of data. E.g.::

        >>> import petl as etl
        >>> data = '''
        ... [{"foo": "a", "bar": 1},
        ... {"foo": "b", "bar": 2},
        ... {"foo": "c", "bar": 2}]
        ... '''
        >>> with open('example.file1.json', 'w') as f:
        ...     f.write(data)
        ...
        74
        >>> table1 = etl.fromjson('example.file1.json', header=['foo', 'bar'])
        >>> table1
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+
        | 'c' |   2 |
        +-----+-----+

    Setting argument `lines` to `True` will enable to
    infer the document as a JSON lines document. For more details about JSON lines
    please visit https://jsonlines.org/.

    An empty JSON lines file produces a table with no data rows. If no
    `header` is supplied, the table has an empty header tuple.

    An explicit `header` iterable is read once on first iteration and reused
    for every row and subsequent pass over the table.

    Additional arguments are passed to :func:`json.load`, or to
    :func:`json.loads` for each JSON line. For example, ``parse_float=Decimal``
    preserves decimal precision in both formats. Decoder options also apply
    when discovering the header from the first JSON line. The decoded first
    record is reused as the first data row. Set `sample` to discover fields
    from more lines, as fields missing from the header are left out.

        >>> import petl as etl
        >>> data_with_jlines = '''{"name": "Gilbert", "wins": [["straight", "7S"], ["one pair", "10H"]]}
        ... {"name": "Alexa", "wins": [["two pair", "4S"], ["two pair", "9S"]]}
        ... {"name": "May", "wins": []}
        ... {"name": "Deloise", "wins": [["three of a kind", "5S"]]}'''
        ...
        >>> with open('example.file2.json', 'w') as f:
        ...     f.write(data_with_jlines)
        ...
        223
        >>> table2 = etl.fromjson('example.file2.json', lines=True)
        >>> table2
        +-----------+-------------------------------------------+
        | name      | wins                                      |
        +===========+===========================================+
        | 'Gilbert' | [['straight', '7S'], ['one pair', '10H']] |
        +-----------+-------------------------------------------+
        | 'Alexa'   | [['two pair', '4S'], ['two pair', '9S']]  |
        +-----------+-------------------------------------------+
        | 'May'     | []                                        |
        +-----------+-------------------------------------------+
        | 'Deloise' | [['three of a kind', '5S']]               |
        +-----------+-------------------------------------------+

    If your JSON file does not fit this structure, you will need to parse it
    via :func:`json.load` and select the array to treat as the data, see also
    :func:`petl.io.json.fromdicts`.

    .. versionchanged:: 1.1.0

    If no `header` is specified, fields will be discovered by sampling keys
    from the first `sample` objects in `source` (1000 by default, or 1 when
    `lines` is `True`). The header will be
    constructed from keys in the order discovered. Note that this
    ordering may not be stable, and therefore it may be advisable to specify
    an explicit `header` or to use another function like
    :func:`petl.transform.headers.sortheader` on the resulting table to
    guarantee stability.

    With `sample=1`, only the first object's keys are used. An empty input
    array produces an empty header and no data rows.

    """

    source = read_source_from_arg(source)
    return JsonView(source, *args, **kwargs)


class JsonView(Table):
    def __init__(self, source, *args, **kwargs):
        self.source = source
        self.missing = kwargs.pop('missing', None)
        self._header = kwargs.pop('header', None)
        self.lines = kwargs.pop('lines', False)
        self.sample = kwargs.pop('sample', 1 if self.lines else 1000)
        self.args = args
        self.kwargs = kwargs

    def __iter__(self):
        if self._header is not None:
            self._header = tuple(self._header)
        with self.source.open('rb') as f:
            # wrap buffer for text IO
            f = io.TextIOWrapper(f, encoding='utf-8', newline='',
                                 write_through=True)
            try:
                if self.lines:
                    for row in iterjlines(f, self._header, self.missing,
                                         self.args, self.kwargs,
                                         self.sample):
                        yield row
                else:
                    dicts = json.load(f, *self.args, **self.kwargs)
                    for row in iterdicts(dicts, self._header, self.sample,
                                         self.missing):
                        yield row
            finally:
                f.detach()


def fromdicts(dicts, header=None, sample=1000, missing=None):
    """
    View a sequence of Python :class:`dict` as a table. E.g.::

        >>> import petl as etl
        >>> dicts = [{"foo": "a", "bar": 1},
        ...          {"foo": "b", "bar": 2},
        ...          {"foo": "c", "bar": 2}]
        >>> table1 = etl.fromdicts(dicts, header=['foo', 'bar'])
        >>> table1
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+
        | 'c' |   2 |
        +-----+-----+

    An explicit `header` iterable is read once on first iteration and reused
    for every row and subsequent pass over the table.

    Argument `dicts` can also be a one-shot iterator, including a generator.
    Its output is iterated and cached using a temporary file to support further
    transforms and multiple passes of the table. Set `petl.config.temp_dir`
    before creating the table to choose the directory for this file.
    Rows containing values that cannot be pickled, such as local functions or
    open files, are retained in memory instead.

        >>> import petl as etl
        >>> dicts = ({"foo": chr(ord("a")+i), "bar":i+1} for i in range(3))
        >>> table1 = etl.fromdicts(dicts, header=['foo', 'bar'])
        >>> table1
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' |   1 |
        +-----+-----+
        | 'b' |   2 |
        +-----+-----+
        | 'c' |   3 |
        +-----+-----+

    If `header` is not specified, `sample` items from `dicts` will be
    inspected to discovery dictionary keys. Note that the order in which
    dictionary keys are discovered may not be stable,

    A sample size of one discovers the first dictionary's keys. Empty
    inputs produce an empty header and no data rows, including with
    `sample=1`.

    See also :func:`petl.io.json.fromjson`.

    .. versionchanged:: 1.1.0

    If no `header` is specified, fields will be discovered by sampling keys
    from the first `sample` dictionaries in `dicts`. The header will be
    constructed from keys in the order discovered. Note that this
    ordering may not be stable, and therefore it may be advisable to specify
    an explicit `header` or to use another function like
    :func:`petl.transform.headers.sortheader` on the resulting table to
    guarantee stability.

    .. versionchanged:: 1.7.5

    Full support of generators passed as `dicts` has been added, leveraging
    `itertools.tee`.

    .. versionchanged:: 1.7.11

    Generator support has been modified to use temporary file cache
    instead of `itertools.tee` due to high memory usage.

    """
    view = DictsGeneratorView if isinstance(dicts, Iterator) else DictsView
    return view(dicts, header=header, sample=sample, missing=missing)


class _DictsAttr:
    """Reads as the input data, calls as the inherited Table.dicts() method.

    Only exists to keep `.dicts` working both ways in the v1.x series; v2 can
    drop it along with the property below.
    """

    def __init__(self, view):
        self._view = view

    def __call__(self, *sliceargs, **kwargs):
        return _dicts(self._view, *sliceargs, **kwargs)

    def __iter__(self):
        return iter(self._view._dicts)

    def __next__(self):
        return next(self._view._dicts)

    next = __next__

    def __len__(self):
        return len(self._view._dicts)

    def __getitem__(self, item):
        return self._view._dicts[item]

    def __eq__(self, other):
        return self._view._dicts == other

    def __ne__(self, other):
        return not self.__eq__(other)

    def __hash__(self):
        return hash(self._view._dicts)

    def __repr__(self):
        return repr(self._view._dicts)

    def __getattr__(self, name):
        if name.startswith('_'):
            raise AttributeError(name)
        return getattr(self._view._dicts, name)


class DictsView(Table):

    def __init__(self, dicts, header=None, sample=1000, missing=None):
        self._dicts = dicts
        self._header = header
        self.sample = sample
        self.missing = missing

    def __iter__(self):
        if self._header is not None:
            self._header = tuple(self._header)
        for row in iterdicts(self._dicts, self._header, self.sample, self.missing):
            yield row

    @property
    def dicts(self):
        # `.dicts` was the raw input data, which shadowed Table.dicts() (#643).
        # A property on the subclass wins over the inherited method, so both
        # uses keep working until v2.
        return _DictsAttr(self)

    @dicts.setter
    def dicts(self, value):
        self._dicts = value


class DictsGeneratorView(DictsView):

    def __init__(self, dicts, header=None, sample=1000, missing=None):
        super(DictsGeneratorView, self).__init__(dicts, header, sample, missing)
        self._tempdir = config.temp_dir
        self._filecache = None
        self._cached = 0
        self._memorycache = {}

    def __iter__(self):
        if self._header is None:
            self._determine_header()
        else:
            self._header = tuple(self._header)
        yield self._header

        if not self._filecache:
            self._filecache = NamedTemporaryFile(
                dir=self._tempdir, delete=False, mode='wb+', buffering=0)

        position = 0
        it = iter(self._dicts)
        while True:
            if position < self._cached:
                self._filecache.seek(position)
                row = pickle.load(self._filecache)
                if position in self._memorycache:
                    row = self._memorycache[position]
                position = self._filecache.tell()
                yield row
                continue
            try:
                o = next(it)
            except StopIteration:
                break
            row = tuple(o.get(f, self.missing) for f in self._header)
            self._filecache.seek(self._cached)
            try:
                pickle.dump(row, self._filecache, protocol=-1)
            except (pickle.PicklingError, TypeError, AttributeError):
                # A failed dump may already have written part of this row.
                self._filecache.seek(self._cached)
                self._filecache.truncate()
                pickle.dump(None, self._filecache, protocol=-1)
                self._memorycache[self._cached] = row
            self._cached = position = self._filecache.tell()
            yield row

    def _determine_header(self):
        it = iter(self._dicts)
        header = []
        peek = list(islice(it, self.sample))
        it = chain(peek, it)
        self._dicts = it
        for o in peek:
            if hasattr(o, 'keys'):
                header += [k for k in o.keys() if k not in header]
        self._header = tuple(header)
        return it

    def __del__(self):
        if self._filecache:
            self._filecache.close()
            unlink(self._filecache.name)


def iterjlines(f, header, missing, args=(), kwargs=None, sample=1):
    """Yield header and rows from an iterable of JSON lines.

    If `header` is None, fields are discovered from the keys of the
    first `sample` JSON objects (1 by default), in the order first seen;
    the sampled objects are chained back in, so no line is consumed
    twice. An empty input yields only an empty header tuple. Fields
    absent from a row are filled with `missing`. `args` and `kwargs` are
    passed to :func:`json.loads` for each line.
    """
    if kwargs is None:
        kwargs = {}
    it = (json.loads(o, *args, **kwargs) for o in f)

    if header is None:
        header = []
        peek = list(islice(it, sample))
        it = chain(peek, it)
        for json_obj in peek:
            if hasattr(json_obj, 'keys'):
                header += [k for k in json_obj.keys() if k not in header]
    yield tuple(header)

    for json_obj in it:
        yield tuple(json_obj[f] if f in json_obj else missing for f in header)


def iterdicts(dicts, header, sample, missing):
    """Yield header and rows from an iterable of dicts.

    If `header` is None, fields are discovered from the keys of the
    first `sample` dicts, in the order first seen; the sampled dicts
    are chained back in, so they still appear as data rows. Fields
    absent from a dict are filled with `missing`.
    """
    it = iter(dicts)

    # determine header row
    if header is None:
        # discover fields
        header = []
        peek = list(islice(it, sample))
        it = chain(peek, it)
        for o in peek:
            if hasattr(o, 'keys'):
                header += [k for k in o.keys() if k not in header]
    yield tuple(header)

    # generate data rows
    for o in it:
        yield tuple(o.get(f, missing) for f in header)


def tojson(table, source=None, prefix=None, suffix=None, *args, **kwargs):
    """
    Write a table in JSON format, with rows output as JSON objects. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2],
        ...           ['c', 2]]
        >>> etl.tojson(table1, 'example.file3.json', sort_keys=True)
        >>> # check what it did
        ... print(open('example.file3.json').read())
        [{"bar": 1, "foo": "a"}, {"bar": 2, "foo": "b"}, {"bar": 2, "foo": "c"}]



    Set `lines=True` to write one JSON object per line (https://jsonlines.org/).
    This requires `indent=None` (the default) and separators without line
    breaks. Indentation (including zero) or a carriage return or newline
    in either separator raises :class:`ValueError` before opening the file.

        >>> import petl as etl
        >>> table1 = [['name', 'wins'],
        ...           ['Gilbert', [['straight', '7S'], ['one pair', '10H']]],
        ...           ['Alexa', [['two pair', '4S'], ['two pair', '9S']]],
        ...           ['May', []],
        ...           ['Deloise',[['three of a kind', '5S']]]]
        >>> etl.tojson(table1, 'example.file3.jsonl', lines = True, sort_keys=True)
        >>> # check what it did
        ... print(open('example.file3.jsonl').read())
        {"name": "Gilbert", "wins": [["straight", "7S"], ["one pair", "10H"]]}
        {"name": "Alexa", "wins": [["two pair", "4S"], ["two pair", "9S"]]}
        {"name": "May", "wins": []}
        {"name": "Deloise", "wins": [["three of a kind", "5S"]]}

    Note that this is currently not streaming, all data is loaded into memory
    before being written to the file.

    """

    obj = [row for row in _dicts(table)]
    _writejson(source, obj, prefix, suffix, *args, **kwargs)


Table.tojson = tojson


def tojsonarrays(table, source=None, prefix=None, suffix=None,
                 output_header=False, *args, **kwargs):
    """
    Write a table in JSON format, with rows output as JSON arrays. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2],
        ...           ['c', 2]]
        >>> etl.tojsonarrays(table1, 'example.file4.json')
        >>> # check what it did
        ... print(open('example.file4.json').read())
        [["a", 1], ["b", 2], ["c", 2]]

    As with :func:`tojson`, `lines=True` requires `indent=None` and
    separators without line breaks so each array fits on a single line.

    Note that this is currently not streaming, all data is loaded into memory
    before being written to the file.

    """

    if output_header:
        obj = [row for row in table]
    else:
        obj = [row for row in data(table)]
    _writejson(source, obj, prefix, suffix, *args, **kwargs)


Table.tojsonarrays = tojsonarrays


def _writejson(source, obj, prefix, suffix, *args, **kwargs):
    lines = kwargs.pop('lines', False)
    encoder = JSONEncoder(*args, **kwargs)
    if lines:
        if encoder.indent is not None:
            raise ValueError('indent must be None when lines=True')
        for separator in (encoder.item_separator, encoder.key_separator):
            if '\n' in separator or '\r' in separator:
                raise ValueError('separators cannot contain line breaks when lines=True')
    source = write_source_from_arg(source)
    with source.open('wb') as f:
        # wrap buffer for text IO
        f = io.TextIOWrapper(f, encoding='utf-8', newline='',
                             write_through=True)
        try:
            _writeobj(encoder, obj, f, prefix, suffix, lines=lines)
        finally:
            f.detach()


def _writeobj(encoder, obj, f, prefix, suffix, lines=False):
    if prefix is not None:
        f.write(prefix)
    # encode() one record at a time: it uses the C encoder when available,
    # iterencode() never does, and the output is not built in memory as a whole
    if lines:
        for rec in obj:
            f.write(encoder.encode(rec))
            f.write('\n')
    elif encoder.indent is None:
        f.write('[')
        for i, rec in enumerate(obj):
            if i:
                f.write(encoder.item_separator)
            f.write(encoder.encode(rec))
        f.write(']')
    else:
        for chunk in encoder.iterencode(obj):
            f.write(chunk)
    if suffix is not None:
        f.write(suffix)

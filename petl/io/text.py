# standard library dependencies
import io
import re

from petl.compat import text_type
from petl.io.sources import read_source_from_arg, write_source_from_arg

# internal dependencies
from petl.transform.basics import _validate_row_count
from petl.util.base import Table, asdict


def fromtext(source=None, encoding=None, errors='strict', strip=None,
             header=('lines',)):
    """
    Extract a table from lines in the given text file. E.g.::

        >>> import petl as etl
        >>> # setup example file
        ... text = 'a,1\\nb,2\\nc,2\\n'
        >>> with open('example.txt', 'w') as f:
        ...     f.write(text)
        ...
        12
        >>> table1 = etl.fromtext('example.txt')
        >>> table1
        +-------+
        | lines |
        +=======+
        | 'a,1' |
        +-------+
        | 'b,2' |
        +-------+
        | 'c,2' |
        +-------+

        >>> # post-process, e.g., with capture()
        ... table2 = table1.capture('lines', '(.*),(.*)$', ['foo', 'bar'])
        >>> table2
        +-----+-----+
        | foo | bar |
        +=====+=====+
        | 'a' | '1' |
        +-----+-----+
        | 'b' | '2' |
        +-----+-----+
        | 'c' | '2' |
        +-----+-----+

    Note that the strip() function is called on each line, which by default
    will remove leading and trailing whitespace, including the end-of-line
    character - use the `strip` keyword argument to specify alternative
    characters to strip. Set the `strip` argument to `False` to disable this
    behaviour and leave line endings in place.

    To extract columns with a regular expression, see :func:`fromregex`.

    An explicit `header` iterable is read once on first iteration and reused
    on subsequent passes over the table.

    """

    source = read_source_from_arg(source)
    return TextView(source, header=header, encoding=encoding,
                    errors=errors, strip=strip)


class TextView(Table):

    def __init__(self, source, header=('lines',), encoding=None,
                 errors='strict', strip=None):
        self.source = source
        self._header = header
        self.encoding = encoding
        self.errors = errors
        self.strip = strip

    def __iter__(self):
        if self._header is not None:
            self._header = tuple(self._header)
        with self.source.open('rb') as buf:

            # deal with text encoding
            f = io.TextIOWrapper(buf,
                                 encoding=self.encoding,
                                 errors=self.errors,
                                 newline='')

            # generate the table
            try:
                if self._header is not None:
                    yield self._header
                if self.strip is False:
                    for line in f:
                        yield (line,)
                else:
                    for line in f:
                        yield (line.strip(self.strip),)
            finally:
                f.detach()


def fromregex(source, pattern, fields=None, skip_first=0, encoding=None,
              errors='strict', strip=None):
    r"""
    Read a text file as a table with one column per capturing group in
    ``pattern``. By default the first line supplies the field names.

        >>> import petl as etl
        >>> source = etl.MemorySource(b'name = score\nAlice = 4\nBob = 6\n')
        >>> list(etl.fromregex(source, r'(\w+)\s*=\s*(\w+)'))
        [('name', 'score'), ('Alice', '4'), ('Bob', '6')]

    Supply ``fields`` to treat every line as data. To replace an existing
    header, set ``skip_first`` to the number of lines to skip before applying
    the pattern. This must be a non-negative integer.

        >>> list(etl.fromregex(source, r'(\w+)\s*=\s*(\d+)',
        ...                    fields=['player', 'points'], skip_first=1))
        [('player', 'points'), ('Alice', '4'), ('Bob', '6')]

    The ``source``, ``encoding``, ``errors`` and ``strip`` arguments work as in
    :func:`fromtext`. After skipping ``skip_first`` lines, each remaining line
    is searched as in :func:`petl.transform.regex.capture`. A non-matching
    line raises ``TransformError`` when read.

    When supplied, ``fields`` is read once when the view is created.
    A ``ValueError`` is raised if there is not exactly one field name per
    capturing group.
    """
    skip_first = _validate_row_count(skip_first)
    if fields is not None:
        pattern = re.compile(pattern)
        fields = tuple(fields)
        if len(fields) != pattern.groups:
            raise ValueError('fields must contain one name per capturing group')
    lines = fromtext(source, encoding=encoding, errors=errors, strip=strip)
    if skip_first:
        lines = lines.rowslice(skip_first, None)
    table = lines.capture(0, pattern, newfields=fields)
    return table.skip(1) if fields is None else table


def totext(table, source=None, encoding=None, errors='strict', template=None,
           prologue=None, epilogue=None):
    """
    Write the table to a text file. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2],
        ...           ['c', 2]]
        >>> prologue = '''{| class="wikitable"
        ... |-
        ... ! foo
        ... ! bar
        ... '''
        >>> template = '''|-
        ... | {foo}
        ... | {bar}
        ... '''
        >>> epilogue = '|}'
        >>> etl.totext(table1, 'example.txt', template=template,
        ... prologue=prologue, epilogue=epilogue)
        >>> # see what we did
        ... print(open('example.txt').read())
        {| class="wikitable"
        |-
        ! foo
        ! bar
        |-
        | a
        | 1
        |-
        | b
        | 2
        |-
        | c
        | 2
        |}

    The `template` will be used to format each row via
    `str.format <http://docs.python.org/library/stdtypes.html#str.format>`_.

    """

    _writetext(table, source=source, mode='wb', encoding=encoding,
               errors=errors, template=template, prologue=prologue,
               epilogue=epilogue)


Table.totext = totext


def appendtext(table, source=None, encoding=None, errors='strict', template=None,
               prologue=None, epilogue=None):
    """
    Append the table to a text file.

    """

    _writetext(table, source=source, mode='ab', encoding=encoding,
               errors=errors, template=template, prologue=prologue,
               epilogue=epilogue)


Table.appendtext = appendtext


def _writetext(table, source, mode, encoding, errors, template, prologue,
               epilogue):

    # guard conditions
    assert template is not None, 'template is required'

    # prepare source
    source = write_source_from_arg(source, mode)

    with source.open(mode) as buf:

        # deal with text encoding
        f = io.TextIOWrapper(buf,
                             encoding=encoding,
                             errors=errors,
                             newline='')

        # write the table
        try:
            if prologue is not None:
                f.write(prologue)
            it = iter(table)
            try:
                hdr = next(it)
            except StopIteration:
                hdr = []
            flds = list(map(text_type, hdr))
            for row in it:
                rec = asdict(flds, row)
                s = template.format(**rec)
                f.write(s)
            if epilogue is not None:
                f.write(epilogue)
            f.flush()

        finally:
            f.detach()


def teetext(table, source=None, encoding=None, errors='strict', template=None,
            prologue=None, epilogue=None):
    """
    Return a table that writes rows to a text file as they are iterated over.

    """

    assert template is not None, 'template is required'
    return TeeTextView(table, source=source, encoding=encoding, errors=errors,
                       template=template, prologue=prologue, epilogue=epilogue)


Table.teetext = teetext


class TeeTextView(Table):

    def __init__(self, table, source=None, encoding=None, errors='strict',
                 template=None, prologue=None, epilogue=None):
        self.table = table
        self.source = source
        self.encoding = encoding
        self.errors = errors
        self.template = template
        self.prologue = prologue
        self.epilogue = epilogue

    def __iter__(self):
        return _iterteetext(self.table, self.source, self.encoding,
                            self.errors, self.template, self.prologue,
                            self.epilogue)


def _iterteetext(table, source, encoding, errors, template, prologue, epilogue):

    # guard conditions
    assert template is not None, 'template is required'

    # prepare source
    source = write_source_from_arg(source)

    with source.open('wb') as buf:

        # deal with text encoding
        f = io.TextIOWrapper(buf,
                             encoding=encoding,
                             errors=errors)

        # write the data
        try:
            if prologue is not None:
                f.write(prologue)
            it = iter(table)
            try:
                hdr = next(it)
            except StopIteration:
                pass
            else:
                yield tuple(hdr)
                flds = list(map(text_type, hdr))
                for row in it:
                    rec = asdict(flds, row)
                    s = template.format(**rec)
                    f.write(s)
                    yield row
            if epilogue is not None:
                f.write(epilogue)
            f.flush()

        finally:
            f.detach()

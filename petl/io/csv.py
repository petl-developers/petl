# internal dependencies
from petl import config
from petl.io.csv_py3 import appendcsv_impl, fromcsv_impl, teecsv_impl, tocsv_impl
from petl.io.sources import read_source_from_arg, write_source_from_arg
from petl.util.base import Table


def fromcsv(source=None, encoding=None, errors=None, header=None,
            strip_nulls=False, **csvargs):
    """
    Extract a table from a delimited file. E.g.::

        >>> import petl as etl
        >>> import csv
        >>> # set up a CSV file to demonstrate with
        ... table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2],
        ...           ['c', 2]]
        >>> with open('example.csv', 'w', newline='') as f:
        ...     writer = csv.writer(f)
        ...     writer.writerows(table1)
        ...
        >>> # now demonstrate the use of fromcsv()
        ... table2 = etl.fromcsv('example.csv')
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

    The `source` argument is the path of the delimited file. Set
    ``strip_nulls=True`` to remove NUL characters from the decoded input
    before CSV parsing. By default the input is passed through unchanged.

    If ``encoding`` or ``errors`` is omitted or ``None``, use
    ``petl.config.csv_encoding`` or ``petl.config.csv_encoding_errors``.
    These defaults are captured when the view is created. Initially they
    are ``None`` (Python's default encoding) and ``'strict'``.

    For files without a header row, supply the field names as ``header``.
    A header iterator is read on first use and reused on subsequent passes.

    CSV format arguments are passed to :func:`csv.reader`. For example, to
    override the delimiter from the default dialect, use the `delimiter`
    keyword argument.

    Note that all data values are strings, and any intended numeric values will
    need to be converted, see also :func:`petl.transform.conversions.convert`.

    """

    encoding = config.csv_encoding if encoding is None else encoding
    errors = config.csv_encoding_errors if errors is None else errors
    source = read_source_from_arg(source)
    csvargs.setdefault('dialect', 'excel')
    return fromcsv_impl(source=source, encoding=encoding, errors=errors,
                        header=header, strip_nulls=strip_nulls, **csvargs)


def fromtsv(source=None, encoding=None, errors=None, header=None,
            strip_nulls=False, **csvargs):
    """
    Convenience function, as :func:`petl.io.csv.fromcsv` but with different
    default dialect (tab delimited).

    """

    csvargs.setdefault('dialect', 'excel-tab')
    return fromcsv(source, encoding=encoding, errors=errors, header=header,
                   strip_nulls=strip_nulls, **csvargs)


def tocsv(table, source=None, encoding=None, errors=None, write_header=True,
          **csvargs):
    """
    Write the table to a CSV file. E.g.::

        >>> import petl as etl
        >>> table1 = [['foo', 'bar'],
        ...           ['a', 1],
        ...           ['b', 2],
        ...           ['c', 2]]
        >>> etl.tocsv(table1, 'example.csv')
        >>> # look what it did
        ... print(open('example.csv').read())
        foo,bar
        a,1
        b,2
        c,2

    The `source` argument is the path of the delimited file, and the optional
    `write_header` argument specifies whether to include the field names in the
    delimited file.  All other keyword arguments are passed to
    :func:`csv.writer`. So, e.g., to override the delimiter from the default
    CSV dialect, provide the `delimiter` keyword argument.

    If ``encoding`` or ``errors`` is omitted or ``None``, use
    ``petl.config.csv_encoding`` or ``petl.config.csv_encoding_errors``.
    The initial defaults preserve Python's encoding and strict error handling.

    Note that if a file already exists at the given location, it will be
    overwritten.

    """

    encoding = config.csv_encoding if encoding is None else encoding
    errors = config.csv_encoding_errors if errors is None else errors
    source = write_source_from_arg(source)
    csvargs.setdefault('dialect', 'excel')
    tocsv_impl(table, source=source, encoding=encoding, errors=errors,
               write_header=write_header, **csvargs)


Table.tocsv = tocsv


def appendcsv(table, source=None, encoding=None, errors=None,
              write_header=False, **csvargs):
    """
    Append data rows to an existing CSV file. As :func:`petl.io.csv.tocsv`
    but the file is opened in append mode and the table header is not written by
    default.

    Note that no attempt is made to check that the fields or row lengths are
    consistent with the existing data, the data rows from the table are simply
    appended to the file.

    """

    encoding = config.csv_encoding if encoding is None else encoding
    errors = config.csv_encoding_errors if errors is None else errors
    source = write_source_from_arg(source, mode='ab')
    csvargs.setdefault('dialect', 'excel')
    appendcsv_impl(table, source=source, encoding=encoding, errors=errors,
                   write_header=write_header, **csvargs)


Table.appendcsv = appendcsv


def totsv(table, source=None, encoding=None, errors=None,
          write_header=True, **csvargs):
    """
    Convenience function, as :func:`petl.io.csv.tocsv` but with different
    default dialect (tab delimited).

    """

    csvargs.setdefault('dialect', 'excel-tab')
    return tocsv(table, source=source, encoding=encoding, errors=errors,
                 write_header=write_header, **csvargs)


Table.totsv = totsv


def appendtsv(table, source=None, encoding=None, errors=None,
              write_header=False, **csvargs):
    """
    Convenience function, as :func:`petl.io.csv.appendcsv` but with different
    default dialect (tab delimited).

    """

    csvargs.setdefault('dialect', 'excel-tab')
    return appendcsv(table, source=source, encoding=encoding, errors=errors,
                     write_header=write_header, **csvargs)


Table.appendtsv = appendtsv


def teecsv(table, source=None, encoding=None, errors=None, write_header=True,
           **csvargs):
    """
    Returns a table that writes rows to a CSV file as they are iterated over.
    Headers and rows supplied as iterators are preserved in the returned table.
    Encoding and error defaults are taken from :mod:`petl.config` when the
    view is created, as for :func:`petl.io.csv.fromcsv`.

    """

    encoding = config.csv_encoding if encoding is None else encoding
    errors = config.csv_encoding_errors if errors is None else errors
    source = write_source_from_arg(source)
    csvargs.setdefault('dialect', 'excel')
    return teecsv_impl(table, source=source, encoding=encoding,
                       errors=errors, write_header=write_header,
                       **csvargs)


Table.teecsv = teecsv


def teetsv(table, source=None, encoding=None, errors=None, write_header=True,
           **csvargs):
    """
    Convenience function, as :func:`petl.io.csv.teecsv` but with different
    default dialect (tab delimited).

    """

    csvargs.setdefault('dialect', 'excel-tab')
    return teecsv(table, source=source, encoding=encoding, errors=errors,
                  write_header=write_header, **csvargs)


Table.teetsv = teetsv

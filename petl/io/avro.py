import sys
from collections import OrderedDict
from datetime import date, datetime, time
from decimal import Decimal
from itertools import zip_longest

from petl.compat import string_types
from petl.io.sources import read_source_from_arg, write_source_from_arg
from petl.transform.headers import setheader, skip
from petl.util.base import Table, dicts, fieldnames, iterpeek, wrap

# region API


def fromavro(source, limit=None, skips=0, **avro_args):
    """Extract a table from the records of a avro file.

    The `source` argument (string or file-like or fastavro.reader) can either
    be  the path of the file, a file-like input stream or a instance from
    fastavro.reader.

    The `limit` and `skip` arguments can be used to limit the range of rows 
    to extract.

    The `sample` argument (int, optional) defines how many rows are inspected
    for discovering the field types and building a schema for the avro file 
    when the `schema` argument is not passed.

    The rows fields read from file can have scalar values like int, string,
    float, datetime, date and decimal but can also have compound types like 
    enum, :ref:`array <array_schema>`, map, union and record. 
    The fields types can also have recursive structures defined 
    in :ref:`complex schemas <complex_schema>`.

    Also types with :ref:`logical types <logical_schema>` types are read and 
    translated to coresponding python types: long timestamp-millis and 
    long timestamp-micros: datetime.datetime, int date: datetime.date, 
    bytes decimal and fixed decimal: Decimal, int time-millis and 
    long time-micros: datetime.time.

    Temporal precision is determined by the file's stored writer schema.
    Both millisecond and microsecond files can be read without specifying a
    reader schema.

    Example usage for reading files::

        >>> # set up a Avro file to demonstrate with
        ...
        >>> schema1 = {
        ...     'doc': 'Some people records.',
        ...     'name': 'People',
        ...     'namespace': 'test',
        ...     'type': 'record',
        ...     'fields': [
        ...         {'name': 'name', 'type': 'string'},
        ...         {'name': 'friends', 'type': 'int'},
        ...         {'name': 'age', 'type': 'int'},
        ...     ]
        ... }
        ...
        >>> records1 = [
        ...     {'name': 'Bob', 'friends': 42, 'age': 33},
        ...     {'name': 'Jim', 'friends': 13, 'age': 69},
        ...     {'name': 'Joe', 'friends': 86, 'age': 17},
        ...     {'name': 'Ted', 'friends': 23, 'age': 51}
        ... ]
        ...
        >>> import fastavro
        >>> parsed_schema1 = fastavro.parse_schema(schema1)
        >>> with open('example.file1.avro', 'wb') as f1:
        ...     fastavro.writer(f1, parsed_schema1, records1)
        ...
        >>> # now demonstrate the use of fromavro()
        >>> import petl as etl
        >>> tbl1 = etl.fromavro('example.file1.avro')
        >>> tbl1
        +-------+---------+-----+
        | name  | friends | age |
        +=======+=========+=====+
        | 'Bob' |      42 |  33 |
        +-------+---------+-----+
        | 'Jim' |      13 |  69 |
        +-------+---------+-----+
        | 'Joe' |      86 |  17 |
        +-------+---------+-----+
        | 'Ted' |      23 |  51 |
        +-------+---------+-----+

    .. versionadded:: 1.4.0

    """

    source2 = read_source_from_arg(source)
    return AvroView(source=source2,
                    limit=limit,
                    skips=skips,
                    **avro_args)


def toavro(table, target, schema=None, sample=9,
           codec='deflate', compression_level=None, **avro_args):
    """
    Write the table into a new avro file according to schema passed.

    This method assume that each column has values with the same type 
    for all rows of the source `table`.

    `Apache Avro`_ is a data
    serialization framework. It is used in data serialization (especially in
    Hadoop ecosystem), for dataexchange for databases (Redshift) and RPC 
    protocols (like in Kafka). It has libraries to support many languages and
    generally is faster and safer than text formats like Json, XML or CSV.

    The `target` argument is the file path for creating the avro file.
    Note that if a file already exists at the given location, it will be
    overwritten.

    The `schema` argument (dict) defines the rows field structure of the file.
    Check fastavro `documentation`_ and Avro schema `reference`_ for details.
    When the table header has fewer fields than the schema, values are written
    to the schema fields of the same name if the header names are unique and
    all appear in the schema. Otherwise they are written by position.

    The `sample` argument (int, optional) defines how many rows are inspected
    for discovering the field types and building a schema for the avro file 
    when the `schema` argument is not passed.

    The `codec` argument (string, optional) sets the compression codec used to
    shrink data in the file. It can be 'null', 'deflate' (default), 'bzip2' or
    'snappy', 'zstandard', 'lz4', 'xz' (if installed)

    The `compression_level` argument (int, optional) sets the level of 
    compression to use with the specified codec (if the codec supports it)

    Additionally there are support for passing extra options in the 
    argument `**avro_args` that are fowarded directly to fastavro. Check the
    fastavro `documentation`_ for reference.

    The avro file format preserves type information, i.e., reading and writing
    is round-trippable for tables with non-string data values. However the
    conversion from Python value types to avro fields is not perfect. Use the
    `schema` argument to define proper type to the conversion.

    The following avro types are supported by the schema: null, boolean, 
    string, int, long, float, double, bytes, fixed, enum, 
    :ref:`array <array_schema>`, map, union, record, and recursive types 
    defined in :ref:`complex schemas <complex_schema>`.

    Also :ref:`logical types <logical_schema>` are supported and translated to 
    coresponding python types: long timestamp-millis, long timestamp-micros, int date, 
    bytes decimal, fixed decimal, string uuid, int time-millis, long time-micros.

    When inferring a schema, Python time and datetime values use the Avro
    long types time-micros and timestamp-micros. This preserves microseconds,
    including values encountered after the sample. To retain millisecond
    writer schemas, pass an explicit int time-millis or long timestamp-millis
    field type. See :ref:`io_avro` for a compatibility example.

    Example usage for writing files::

        >>> # set up a Avro file to demonstrate with
        >>> table2 = [['name', 'friends', 'age'],
        ...           ['Bob', 42, 33],
        ...           ['Jim', 13, 69],
        ...           ['Joe', 86, 17],
        ...           ['Ted', 23, 51]]
        ...
        >>> schema2 = {
        ...     'doc': 'Some people records.',
        ...     'name': 'People',
        ...     'namespace': 'test',
        ...     'type': 'record',
        ...     'fields': [
        ...         {'name': 'name', 'type': 'string'},
        ...         {'name': 'friends', 'type': 'int'},
        ...         {'name': 'age', 'type': 'int'},
        ...     ]
        ... }
        ...
        >>> # now demonstrate what writing with toavro()
        >>> import petl as etl
        >>> etl.toavro(table2, 'example.file2.avro', schema=schema2)
        ...
        >>> # this was what was saved above
        >>> tbl2 = etl.fromavro('example.file2.avro')
        >>> tbl2
        +-------+---------+-----+
        | name  | friends | age |
        +=======+=========+=====+
        | 'Bob' |      42 |  33 |
        +-------+---------+-----+
        | 'Jim' |      13 |  69 |
        +-------+---------+-----+
        | 'Joe' |      86 |  17 |
        +-------+---------+-----+
        | 'Ted' |      23 |  51 |
        +-------+---------+-----+

    .. versionadded:: 1.4.0

    .. _Apache Avro: https://avro.apache.org/docs/current/spec.html
    .. _reference: https://avro.apache.org/docs/current/spec.html#schemas
    .. _documentation : https://fastavro.readthedocs.io/en/latest/writer.html

    """
    _write_toavro(table,
                  target=target,
                  mode='wb',
                  schema=schema,
                  sample=sample,
                  codec=codec,
                  compression_level=compression_level,
                  **avro_args)


def appendavro(table, target, schema=None, sample=9, **avro_args):
    """
    Append rows into a avro existing avro file or create a new one.

    The `target` argument can be either an existing avro file or the file 
    path for creating new one.

    The `schema` argument is checked against the schema of the existing file.
    So it must be the same schema as used by `toavro()` or the schema of the
    existing file.

    Appending to an existing file retains its stored writer schema and
    temporal precision. A millisecond file therefore continues truncating
    sub-millisecond values; appending does not upgrade its schema.

    The `sample` argument (int, optional) defines how many rows are inspected
    for discovering the field types and building a schema for the avro file 
    when the `schema` argument is not passed.

    Additionally there are support for passing extra options in the 
    argument `**avro_args` that are fowarded directly to fastavro. Check the
    fastavro documentation for reference.

    See :meth:`petl.io.avro.toavro` method for more information and examples.

    .. versionadded:: 1.4.0

    """
    _write_toavro(table,
                  target=target,
                  mode='a+b',
                  schema=schema,
                  sample=sample,
                  **avro_args)

# endregion API

# region Implementation


class AvroView(Table):
    '''Read rows from avro file with their types and logical types'''

    def __init__(self, source, limit, skips, **avro_args):
        self.source = source
        self.limit = limit
        self._skip = skips
        self.avro_args = avro_args
        self.avro_schema = None

    def get_avro_schema(self):
        '''gets the schema stored in avro file header'''
        return self.avro_schema

    def __iter__(self):
        with self.source.open('rb') as source_file:
            avro_reader = self._open_reader(source_file)
            header = self._decode_schema(avro_reader)
            yield header
            for row in self._read_rows_from(avro_reader, header):
                yield row

    def _open_reader(self, source_file):
        '''This could raise a error when the file is corrupt or is not avro'''
        # delay the import of fastavro for not breaking when unused
        import fastavro
        avro_reader = fastavro.reader(source_file, **self.avro_args)
        return avro_reader

    def _decode_schema(self, avro_reader):
        '''extract the header from schema stored in avro file header'''
        self.avro_schema = avro_reader.writer_schema
        if self.avro_schema is None:
            return None, None
        schema = self.avro_args.get('reader_schema')
        if not isinstance(schema, dict) or schema.get('type') != 'record':
            schema = self.avro_schema
        schema_fields = schema['fields']
        header = tuple(col['name'] for col in schema_fields)
        return header

    def _read_rows_from(self, avro_reader, header):
        count = 0
        maximum = self.limit if self.limit is not None else sys.maxsize
        for i, record in enumerate(avro_reader):
            if i < self._skip:
                continue
            if count >= maximum:
                break
            count += 1
            row = self._map_row_from(header, record)
            yield row

    def _map_row_from(self, header, record):
        '''
        fastavro auto converts logical types defined in avro schema to 
        correspoding python types. E.g: 
        - avro type: long logicalType: timestamp-millis -> python datetime
        - avro type: int logicalType: date              -> python date
        - avro type: bytes logicalType: decimal         -> python Decimal
        '''
        schema = self.avro_args.get('reader_schema')
        if isinstance(schema, dict) and schema.get('type') == 'record':
            return tuple(record[name] for name in header)
        return tuple(record.values())


def _write_toavro(table, target, mode, schema, sample,
                  codec='deflate', compression_level=None, **avro_args):
    if table is None:
        return
    # build a schema when not defined by user
    inferred_schema = not schema
    if inferred_schema:
        schema, table2 = _build_schema_from_values(table, sample)
    else:
        table2 = _fix_missing_headers(table, schema)
    # fastavro expects a iterator of dicts
    rows = dicts(table2)

    target2 = write_source_from_arg(target, mode=mode)
    with target2.open(mode) as target_file:
        # delay the import of fastavro for not breaking when unused
        from fastavro import parse_schema, reader
        from fastavro.write import Writer

        # Older fastavro versions compare append schemas instead of ignoring
        # the supplied schema. Inferred appends must use the stored precision.
        if inferred_schema and mode == 'a+b' and target_file.tell():
            target_file.seek(0)
            schema = reader(target_file).writer_schema
            target_file.seek(0, 2)

        parsed_schema = parse_schema(schema)
        writer = Writer(fo=target_file,
                        schema=parsed_schema,
                        codec=codec,
                        compression_level=compression_level,
                        **avro_args)
        num = 1
        for record in rows:
            try:
                writer.write(record)
                num = num + 1
            except ValueError as verr:
                vmsg = _get_error_details(target, num, verr, record, schema)
                _raise_error(ValueError, vmsg)
            except TypeError as terr:
                tmsg = _get_error_details(target, num, terr, record, schema)
                _raise_error(TypeError, tmsg)
        # finish writing
        writer.flush()

# endregion Implementation

# region Helpers


def _build_schema_from_values(table, sample):
    # table2: try not advance iterators
    samples, table2 = iterpeek(table, sample + 1)
    props = fieldnames(samples)
    peek = skip(samples, 1)
    schema_fields = _build_schema_fields_from_values(peek, props)
    schema_source = _build_schema_with(schema_fields)
    return schema_source, table2


def _build_schema_with(schema_fields):
    schema = {
        'type': 'record',
        'name': 'output',
        'namespace': 'avro',
        'doc': 'generated by petl',
        'fields': schema_fields,
    }
    return schema


def _build_schema_fields_from_values(peek, props):
    # store the previous for calculate max precision and max scale
    previous = OrderedDict()
    # set a default when value is None in the first row  but allow override after
    fill_missing = True
    fields = OrderedDict()
    # iterate on sample rows for dealing with columns with None values
    for row in peek:
        _update_field_defs_from(props, row, fields, previous, fill_missing)
        fill_missing = False
    if fill_missing:
        # no data rows to sample, keep the header with the default type
        _update_field_defs_from(props, (), fields, previous, fill_missing)

    schema_fields = [item for item in fields.values()]
    return schema_fields


def _update_field_defs_from(props, row, fields, previous, fill_missing):
    for prop, val in zip_longest(props, row):
        if prop is None:
            break
        dprev = previous.get(prop + '_prec')
        fprev = previous.get(prop + '_prop')
        fcurr = None
        if isinstance(val, dict):
            # get the fields from a recursive definition of record inside this field
            tdef, dcurr, fcurr = _get_definition_from_record(prop, val, fprev, dprev, fill_missing)
        else:
            # get the field definition for building the schema
            known = fields[prop]['type'][1] if prop in fields else None
            tdef, dcurr = _get_definition_from_type_of(prop, val, dprev, known)

        if tdef is not None:
            fields[prop] = {'name': prop, 'type': ['null', tdef]}
        elif fill_missing:
            fields[prop] = {'name': prop, 'type': ['null', 'string']}
        if dcurr is not None:
            previous[prop + '_prec'] = dcurr
        if fcurr is not None:
            previous[prop + '_prop'] = fcurr


def _get_definition_from_type_of(prop, val, prev, known=None):
    # TODO: get type for enum, map and other python types
    tdef = None
    curr = None
    if isinstance(val, datetime):
        tdef = {'type': 'long', 'logicalType': 'timestamp-micros'}
    elif isinstance(val, time):
        tdef = {'type': 'long', 'logicalType': 'time-micros'}
    elif isinstance(val, date):
        tdef = {'type': 'int', 'logicalType': 'date'}
    elif isinstance(val, Decimal):
        curr, precision, scale = _get_precision_from_decimal(curr, val, prev)
        tdef = {'type': 'bytes', 'logicalType': 'decimal',
                'precision': precision, 'scale': scale, }
    elif isinstance(val, bytes):
        tdef = 'bytes'
    elif isinstance(val, list):
        tdef, curr = _get_definition_from_array(prop, val, prev, known)
    elif isinstance(val, bool):
        tdef = 'boolean'
    elif isinstance(val, float):
        tdef = 'double'
    elif isinstance(val, int):
        tdef = 'long'
    elif val is not None:
        tdef = 'string'
    else:
        return None, None
    return tdef, curr


def _get_definition_from_array(prop, val, prev, known):
    # an array that is empty or holds only None doesn't tell the type of its
    # items, so start from the type already found for them in the sample
    has_items = isinstance(known, dict) and 'items' in known
    afield = known['items'][1] if has_items else None
    for item in iter(val):
        if item is None:
            continue
        field2, curr2 = _get_definition_from_type_of(prop, item, prev, afield)
        if field2 is not None:
            afield = field2
        if curr2 is not None:
            prev = curr2

    bfield = 'string' if afield is None else afield
    tdef = {'type': 'array', 'items': ['null', bfield]}
    return tdef, prev


def _get_definition_from_record(prop, val, fprev, dprev, fill_missing):
    if fprev is None:
        fprev = OrderedDict()
    if dprev is None:
        dprev = OrderedDict()
    props = list(val.keys())
    row = list(val.values())

    _update_field_defs_from(props, row, fprev, dprev, fill_missing)

    schema_fields = [item for item in fprev.values()]
    tdef = {
        'type': 'record',
        'name': prop + '_record',
        'namespace': 'avro',
        'fields': schema_fields,
    }
    return tdef, dprev, fprev


def _get_precision_from_decimal(curr, val, prev):
    if val is None:
        prec = scale = 0
    else:
        prec, scale, _, _ = precision_and_scale(val)
    if prev is not None:
        # the schema has to hold the greatest integer part and the greatest
        # scale of the sample, so combine those before adding them back up:
        # a value is rescaled to the scale of the schema when written, which
        # widens its unscaled integer by the difference between both scales
        prec0, scale0 = prev.get('precision'), prev.get('scale')
        int_digits = max(prec - scale, prec0 - scale0)
        scale = max(scale, scale0)
        prec = int_digits + scale
    curr = {'precision': prec, 'scale': scale, }
    # leave some room for the values coming after the sample, but keep the
    # running estimate free of it so that it does not accumulate
    return curr, max(prec, 8), scale


def precision_and_scale(numeric_value):
    '''get the avro decimal logicalType properties of a Decimal value

    The avro spec defines a decimal as `unscaled * 10**-scale`, so the scale
    is the number of fractional digits and the precision is the number of
    digits of the unscaled integer. The spec also requires the scale to be
    "zero or a positive integer less than or equal to the precision".
    '''
    if not numeric_value.is_finite():
        raise ValueError(
            'cannot build an avro decimal schema for %s: not a finite number'
            % numeric_value)
    sign, digits, exp = numeric_value.as_tuple()
    # a positive exponent means trailing zeros, not fractional digits
    scale = -exp if exp < 0 else 0
    # the unscaled integer spans the integer part plus the fractional digits
    int_digits = len(digits) + exp
    prec = max(int_digits + scale, scale, 1)

    inumber = 0
    for digit in digits:
        inumber = (inumber * 10) + digit
    if exp > 0:
        # scale is 0 here, so the trailing zeros belong in the unscaled int
        inumber *= 10 ** exp
    bytes_req = (inumber.bit_length() + 8) // 8
    if sign:
        inumber = - inumber
    return prec, scale, bytes_req, inumber


def _fix_missing_headers(table, schema):
    '''add missing columns headers from schema'''
    if schema is None or 'fields' not in schema:
        return table
    # table2: try not advance iterators
    sample, table2 = iterpeek(table, 2)
    cols = fieldnames(sample)
    headers = _get_schema_header_names(schema)
    if len(cols) >= len(headers):
        return table2
    present = set(cols)
    if len(present) == len(cols) and present.issubset(headers):
        # Name the remaining fields in schema order for values in wider rows.
        headers = list(cols) + [name for name in headers if name not in present]
    return setheader(table2, headers)


def _get_error_details(target, num, err, record, schema):
    '''show last row when failed writing for throubleshooting'''
    headers = _get_schema_header_names(schema)
    if isinstance(record, dict):
        headers = headers + [name for name in record if name not in headers]
        table = [headers, [record.get(name) for name in headers]]
    else:
        table = [headers, record]
    example = wrap(table).look()
    dest = " output: %s" % target if isinstance(target, string_types) else ''
    printed = "failed writing on row #%d: %s\n%s\n schema: %s\n%s"
    details = printed % (num, err, dest, schema, example)
    return details


def _get_schema_header_names(schema):
    fields = schema.get('fields')
    if fields is None:
        return []
    header = [field.get('name') for field in fields]
    return header


def _raise_error(ErrorType, new_message):
    """Works like raise Exception(msg) from prev_exp."""
    exinf = sys.exc_info()
    tracebk = exinf[2]
    try:
        raise ErrorType(new_message).with_traceback(tracebk)
    finally:
        exinf = None
        tracebk = None


Table.toavro = toavro
Table.appendavro = appendavro

# endregion

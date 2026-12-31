# standard library dependencies
import logging
import sys
from itertools import islice

from petl.compat import string_types, text_type

# internal dependencies
from petl.errors import ArgumentError
from petl.io.db_create import create_table, drop_table
from petl.io.db_utils import (
    _execute_sqlalchemy,
    _is_clikchouse_dbapi_connection,
    _is_dbapi_connection,
    _is_dbapi_cursor,
    _is_sqlalchemy_connection,
    _is_sqlalchemy_engine,
    _is_sqlalchemy_session,
    _placeholders,
    _quote,
    _sqlalchemy_transaction,
)
from petl.util.base import Table

logger = logging.getLogger(__name__)
debug = logger.debug
warning = logger.warning


def fromdb(dbo, query, *args, **kwargs):
    """Provides access to data from any DB-API 2.0 connection via a given query.
    E.g., using :mod:`sqlite3`::

        >>> import petl as etl
        >>> import sqlite3
        >>> connection = sqlite3.connect('example.db')
        >>> table = etl.fromdb(connection, 'SELECT * FROM example', ownsdb=True)

    E.g., using :mod:`psycopg2` (assuming you've installed it first)::

        >>> import petl as etl
        >>> import psycopg2
        >>> connection = psycopg2.connect('dbname=example user=postgres')
        >>> table = etl.fromdb(connection, 'SELECT * FROM example')

    E.g., using :mod:`pymysql` (assuming you've installed it first)::

        >>> import petl as etl
        >>> import pymysql
        >>> connection = pymysql.connect(password='moonpie', database='thangs')
        >>> table = etl.fromdb(connection, 'SELECT * FROM example')

    The `dbo` argument may also be a function that creates a cursor. N.B., each
    call to the function should return a new cursor. E.g.::

        >>> import petl as etl
        >>> import psycopg2
        >>> connection = psycopg2.connect('dbname=example user=postgres')
        >>> mkcursor = lambda: connection.cursor(cursor_factory=psycopg2.extras.DictCursor)
        >>> table = etl.fromdb(mkcursor, 'SELECT * FROM example')

    The parameter `dbo` may also be an SQLAlchemy engine, session or
    connection object.

    The parameter `dbo` may also be a string, in which case it is interpreted as
    the name of a file containing an :mod:`sqlite3` database.

    When parameter `ownsdb` is True, the database connection will be closed when the
    cursor is out of scope and is being garbage collected.

    Note that the default behaviour of most database servers and clients is for
    the entire result set for each query to be sent from the server to the
    client. If your query returns a large result set this can result in
    significant memory usage at the client. Some databases support server-side
    cursors which provide a means for client libraries to fetch result sets
    incrementally, reducing memory usage at the client.

    To use a server-side cursor with a PostgreSQL database, e.g.::

        >>> import petl as etl
        >>> import psycopg2
        >>> connection = psycopg2.connect('dbname=example user=postgres')
        >>> table = etl.fromdb(lambda: connection.cursor(name='arbitrary'),
        ...                    'SELECT * FROM example')

    For more information on server-side cursors see the following links:

        * http://initd.org/psycopg/docs/usage.html#server-side-cursors
        * http://mysql-python.sourceforge.net/MySQLdb.html#using-and-extending

    """

    ownsdb = kwargs.pop('ownsdb', False)
    # convenience for working with sqlite3
    if isinstance(dbo, string_types):
        import sqlite3
        dbo = sqlite3.connect(dbo)
        ownsdb = True

    return DbView(dbo, query, *args, ownsdb=ownsdb, **kwargs)


class DbView(Table):

    def __init__(self, dbo, query, *args, **kwargs):
        self.dbo = dbo
        self.query = query
        self.args = args
        self.kwargs = kwargs
        self.ownsdb = kwargs.pop('ownsdb', False)

    def __del__(self):
        if self.ownsdb:
            try:
                self.dbo.close()
                self.dbo = None
            except Exception:
                pass

    def __iter__(self):

        # does it quack like a standard DB-API 2.0 connection?
        if _is_dbapi_connection(self.dbo):
            debug('assuming %r is standard DB-API 2.0 connection', self.dbo)
            _iter = _iter_dbapi_connection

        # does it quack like a standard DB-API 2.0 cursor?
        elif _is_dbapi_cursor(self.dbo):
            debug('assuming %r is standard DB-API 2.0 cursor')
            warning('using a DB-API cursor with fromdb() is not recommended '
                    'and may lead to unexpected results, a DB-API connection '
                    'is better')
            _iter = _iter_dbapi_cursor

        # does it quack like an SQLAlchemy engine?
        elif _is_sqlalchemy_engine(self.dbo):
            debug('assuming %r instance of sqlalchemy.engine.base.Engine',
                  self.dbo)
            _iter = _iter_sqlalchemy_engine

        # does it quack like an SQLAlchemy session?
        elif _is_sqlalchemy_session(self.dbo):
            debug('assuming %r instance of sqlalchemy.orm.session.Session',
                  self.dbo)
            _iter = _iter_sqlalchemy_session

        # does it quack like an SQLAlchemy connection?
        elif _is_sqlalchemy_connection(self.dbo):
            debug('assuming %r instance of sqlalchemy.engine.base.Connection',
                  self.dbo)
            _iter = _iter_sqlalchemy_connection

        elif callable(self.dbo):
            debug('assuming %r is a function returning a cursor', self.dbo)
            _iter = _iter_dbapi_mkcurs

        # some other sort of duck...
        else:
            raise ArgumentError('unsupported database object type: %r' % self.dbo)

        rows = _iter(self.dbo, self.query, *self.args, **self.kwargs)
        return _iter_with_view(self, rows)


def _iter_with_view(view, rows):
    # Holding a reference to the view stops DbView.__del__ from closing a
    # connection the view owns while its rows are still being read, e.g. when
    # iterating fromdb(...) directly without keeping the view in a variable.
    try:
        yield from rows
    finally:
        # drop the reference once the rows are done, so a traceback retained
        # after a failed query does not keep the view and its connection alive
        del view


def _iter_dbapi_mkcurs(mkcurs, query, *args, **kwargs):
    cursor = mkcurs()
    try:
        for row in _iter_dbapi_cursor(cursor, query, *args, **kwargs):
            yield row
    finally:
        cursor.close()


def _iter_dbapi_connection(connection, query, *args, **kwargs):
    cursor = connection.cursor()
    try:
        for row in _iter_dbapi_cursor(cursor, query, *args, **kwargs):
            yield row
    finally:
        cursor.close()


def _iter_dbapi_cursor(cursor, query, *args, **kwargs):
    cursor.execute(query, *args, **kwargs)
    # fetch one row before iterating, to force population of cursor.description
    # which may be postponed if using server-side cursors
    # not all database drivers populate cursor after execute so we call fetchall
    try:
        it = iter(cursor)
    except TypeError:
        it = iter(cursor.fetchall())
    try:
        first_row = next(it)
    except StopIteration:
        first_row = None
    # fields should be available now
    hdr = [d[0] for d in cursor.description]
    yield tuple(hdr)
    if first_row is None:
        return
    yield first_row
    for row in it:
        yield row  # don't wrap, return whatever the database engine returns


def _iter_sqlalchemy_engine(engine, query, *args, **kwargs):
    with engine.connect() as connection:
        iterator = _iter_sqlalchemy_connection(connection, query, *args, **kwargs)
        try:
            for row in iterator:
                yield row
        finally:
            iterator.close()


def _iter_sqlalchemy_connection(connection, query, *args, **kwargs):
    debug('connection: %r', connection)
    results = _execute_sqlalchemy(connection, query, *args, **kwargs)
    try:
        yield tuple(results.keys())
        for row in results:
            yield row
    finally:
        results.close()


def _iter_sqlalchemy_session(session, query, *args, **kwargs):
    if isinstance(query, string_types):
        from sqlalchemy import text
        query = text(query)
    results = session.execute(query, *args, **kwargs)
    try:
        yield tuple(results.keys())
        for row in results:
            yield row
    finally:
        results.close()


def todb(table, dbo, tablename, schema=None, commit=True,
         create=False, drop=False, constraints=True, metadata=None,
         dialect=None, sample=1000, truncate=True, batchsize=None):
    """
    Load data into an existing database table via a DB-API 2.0
    connection or cursor. By default the database table will be truncated,
    i.e., all existing rows will be deleted prior to inserting the new data.
    Pass ``truncate=False`` to keep the existing rows and append instead, as
    :func:`petl.io.db.appenddb` does. E.g.::

        >>> import petl as etl
        >>> table = [['foo', 'bar'],
        ...          ['a', 1],
        ...          ['b', 2],
        ...          ['c', 2]]
        >>> # using sqlite3
        ... import sqlite3
        >>> connection = sqlite3.connect('example.db')
        >>> # assuming table "foobar" already exists in the database
        ... etl.todb(table, connection, 'foobar')
        >>> # using psycopg2
        >>> import psycopg2
        >>> connection = psycopg2.connect('dbname=example user=postgres')
        >>> # assuming table "foobar" already exists in the database
        ... etl.todb(table, connection, 'foobar')
        >>> # using pymysql
        >>> import pymysql
        >>> connection = pymysql.connect(password='moonpie', database='thangs')
        >>> # tell MySQL to use standard quote character
        ... connection.cursor().execute('SET SQL_MODE=ANSI_QUOTES')
        >>> # load data, assuming table "foobar" already exists in the database
        ... etl.todb(table, connection, 'foobar')

    N.B., for MySQL the statement ``SET SQL_MODE=ANSI_QUOTES`` is required to
    ensure MySQL uses SQL-92 standard quote characters.

    A cursor can also be provided instead of a connection, e.g.::

        >>> import psycopg2
        >>> connection = psycopg2.connect('dbname=example user=postgres')
        >>> cursor = connection.cursor()
        >>> etl.todb(table, cursor, 'foobar')

    The parameter `dbo` may also be an SQLAlchemy engine, session or
    connection object.

    Cursors created to truncate or insert rows are closed on success or failure.
    A cursor supplied directly by the caller is left open.

    The parameter `dbo` may also be a string, in which case it is interpreted
    as the name of a file containing an :mod:`sqlite3` database.

    If ``create=True`` this function will attempt to automatically create a
    database table before loading the data. This functionality requires
    `SQLAlchemy <http://www.sqlalchemy.org/>`_ to be installed.

    **Keyword arguments:**

    table : table container
        Table data to load
    dbo : database object
        DB-API 2.0 connection, callable returning a DB-API 2.0 cursor, or
        SQLAlchemy connection, engine or session
    tablename : string
        Name of the table in the database
    schema : string
        Name of the database schema to find the table in
    commit : bool
        If True commit the changes
    create : bool
        If True attempt to create the table before loading, inferring types
        from a sample of the data (requires SQLAlchemy)
    drop : bool or 'if_exists'
        If True attempt to drop the table before recreating (only relevant if
        create=True). If 'if_exists', do not raise an error if the table does
        not exist.
    constraints : bool
        If True use length and nullable constraints (only relevant if
        create=True)
    metadata : sqlalchemy.MetaData
        Custom table metadata (only relevant if create=True)
    dialect : string
        One of {'access', 'sybase', 'sqlite', 'informix', 'firebird', 'mysql',
        'oracle', 'maxdb', 'postgresql', 'mssql'} (only relevant if
        create=True)
    sample : int
        Number of rows to sample when inferring types etc. Set to 0 to use the
        whole table (only relevant if create=True)
    truncate : bool
        If True (the default) truncate the table before loading, deleting any
        existing rows. Set to False to keep existing rows and append the new
        data instead.
    batchsize : int, optional
        Send up to this many rows at a time. By default DB-API drivers
        receive an iterator and SQLAlchemy executes one insert per row.
        With a positive batch size, petl passes lists of rows to
        ``executemany()`` or lists of parameter sets to SQLAlchemy. For
        psycopg2 cursors (2.7 and later), petl uses ``execute_batch()``
        to send multiple INSERT statements in one round trip. The
        ``commit`` setting applies to the load as a whole.

    For drivers that require lists, such as cx_Oracle, a batch size bounds
    the number of rows held in memory. For example::

        >>> etl.todb(table, connection, 'foobar', batchsize=1000)

    """

    if batchsize is not None and (
        isinstance(batchsize, bool)
        or not isinstance(batchsize, int)
        or not 0 < batchsize <= sys.maxsize
    ):
        raise ArgumentError("batchsize must be a positive integer")

    needs_closing = False

    # convenience for working with sqlite3
    if isinstance(dbo, string_types):
        import sqlite3
        dbo = sqlite3.connect(dbo)
        needs_closing = True

    try:
        if create:
            if drop:
                if_exists = drop == 'if_exists'
                drop_table(dbo, tablename, schema=schema, commit=commit,
                           if_exists=if_exists)
            create_table(table, dbo, tablename, schema=schema, commit=commit,
                         constraints=constraints, metadata=metadata,
                         dialect=dialect, sample=sample)
        _todb(table, dbo, tablename, schema=schema, commit=commit,
              truncate=truncate, batchsize=batchsize)

    finally:
        if needs_closing:
            dbo.close()


Table.todb = todb


def _todb(table, dbo, tablename, schema=None, commit=True, truncate=False,
          batchsize=None):

    # need to deal with polymorphic dbo argument
    # what sort of duck is it?

    if _is_clikchouse_dbapi_connection(dbo):
        debug('assuming %r is clickhosue DB-API 2.0 connection', dbo)
        _todb_clikchouse_dbapi_connection(table, dbo, tablename, schema=schema,
                                          commit=commit, truncate=truncate,
                                          batchsize=batchsize)

    # does it quack like a standard DB-API 2.0 connection?
    elif _is_dbapi_connection(dbo):
        debug('assuming %r is standard DB-API 2.0 connection', dbo)
        _todb_dbapi_connection(table, dbo, tablename, schema=schema,
                               commit=commit, truncate=truncate, batchsize=batchsize)

    # does it quack like a standard DB-API 2.0 cursor?
    elif _is_dbapi_cursor(dbo):
        debug('assuming %r is standard DB-API 2.0 cursor')
        _todb_dbapi_cursor(table, dbo, tablename, schema=schema, commit=commit,
                           truncate=truncate, batchsize=batchsize)

    # does it quack like an SQLAlchemy engine?
    elif _is_sqlalchemy_engine(dbo):
        debug('assuming %r instance of sqlalchemy.engine.base.Engine', dbo)
        _todb_sqlalchemy_engine(table, dbo, tablename, schema=schema,
                                commit=commit, truncate=truncate, batchsize=batchsize)

    # does it quack like an SQLAlchemy session?
    elif _is_sqlalchemy_session(dbo):
        debug('assuming %r instance of sqlalchemy.orm.session.Session', dbo)
        _todb_sqlalchemy_session(table, dbo, tablename, schema=schema,
                                 commit=commit, truncate=truncate, batchsize=batchsize)

    # does it quack like an SQLAlchemy connection?
    elif _is_sqlalchemy_connection(dbo):
        debug('assuming %r instance of sqlalchemy.engine.base.Connection', dbo)
        _todb_sqlalchemy_connection(table, dbo, tablename, schema=schema,
                                    commit=commit, truncate=truncate,
                                    batchsize=batchsize)

    elif callable(dbo):
        debug('assuming %r is a function returning standard DB-API 2.0 cursor '
              'objects', dbo)
        _todb_dbapi_mkcurs(table, dbo, tablename, schema=schema, commit=commit,
                           truncate=truncate, batchsize=batchsize)

    # some other sort of duck...
    else:
        raise ArgumentError('unsupported database object type: %r' % dbo)


SQL_TRUNCATE_QUERY = 'DELETE FROM %s'
SQL_INSERT_QUERY = 'INSERT INTO %s (%s) VALUES (%s)'


def _batches(rows, batchsize):
    return iter(lambda: list(islice(rows, batchsize)), [])


def _executemany(cursor, query, rows, batchsize):
    if batchsize is None:
        return cursor.executemany(query, rows)

    # Snapshot each row before advancing a source that reuses its row buffer.
    rows = map(tuple, rows)

    # Check the actual cursor type without importing a driver for other databases.
    extensions = sys.modules.get("psycopg2.extensions")
    psycopg2_cursor = getattr(extensions, "cursor", None)
    if psycopg2_cursor is not None and isinstance(cursor, psycopg2_cursor):
        # psycopg2's executemany() still makes a round trip per row.
        from psycopg2 import extras

        if hasattr(extras, "execute_batch"):  # psycopg2 >= 2.7
            return extras.execute_batch(cursor, query, rows, page_size=batchsize)

    for batch in _batches(rows, batchsize):
        cursor.executemany(query, batch)


def _close_load_cursor(cursor, load_failed):
    try:
        cursor.close()
    except Exception:
        if not load_failed:
            raise
        debug('could not close cursor after failed load', exc_info=True)


def _todb_dbapi_connection(table, connection, tablename, schema=None,
                           commit=True, truncate=False, batchsize=None):

    # sanitise table name
    tablename = _quote(tablename)
    if schema is not None:
        tablename = _quote(schema) + '.' + tablename
    debug('tablename: %r', tablename)

    # sanitise field names
    it = iter(table)
    hdr = next(it)
    flds = list(map(text_type, hdr))
    colnames = [_quote(n) for n in flds]
    debug('column names: %r', colnames)

    # determine paramstyle and build placeholders string
    placeholders = _placeholders(connection, colnames)
    debug('placeholders: %r', placeholders)

    # get a cursor
    cursor = connection.cursor()

    load_failed = True
    try:
        if truncate:
            # TRUNCATE is not supported in some databases and causing locks with
            # MySQL used via SQLAlchemy, fall back to DELETE FROM for now
            truncatequery = SQL_TRUNCATE_QUERY % tablename
            debug('truncate the table via query %r', truncatequery)
            cursor.execute(truncatequery)
            # just in case, close and resurrect cursor
            closing_cursor, cursor = cursor, None
            closing_cursor.close()
            cursor = connection.cursor()

        insertcolnames = ', '.join(colnames)
        insertquery = SQL_INSERT_QUERY % (tablename, insertcolnames, placeholders)
        debug('insert data via query %r' % insertquery)
        _executemany(cursor, insertquery, it, batchsize)
        load_failed = False
    finally:
        if cursor is not None:
            debug('close the cursor')
            _close_load_cursor(cursor, load_failed)

    if commit:
        debug('commit transaction')
        connection.commit()


def _todb_clikchouse_dbapi_connection(table, connection, tablename, schema=None,
                           commit=True, truncate=False, batchsize=None):

    # sanitise table name
    tablename = _quote(tablename)
    if schema is not None:
        tablename = _quote(schema) + '.' + tablename
    debug('tablename: %r', tablename)

    # sanitise field names
    it = iter(table)
    hdr = next(it)
    flds = list(map(text_type, hdr))
    colnames = [_quote(n) for n in flds]
    debug('column names: %r', colnames)

    # determine paramstyle and build placeholders string
    placeholders = _placeholders(connection, colnames)
    debug('placeholders: %r', placeholders)

    # get a cursor
    cursor = connection.cursor()

    load_failed = True
    try:
        if truncate:
            # TRUNCATE is not supported in some databases and causing locks with
            # MySQL used via SQLAlchemy, fall back to DELETE FROM for now
            truncatequery = 'TRUNCATE TABLE IF EXISTS %s' % tablename
            debug('truncate the table via query %r', truncatequery)
            cursor.execute(truncatequery)
            # just in case, close and resurrect cursor
            closing_cursor, cursor = cursor, None
            closing_cursor.close()
            cursor = connection.cursor()

        insertcolnames = ', '.join(colnames)
        insertquery = 'INSERT INTO %s (%s) VALUES' % (tablename, insertcolnames)
        debug('insert data via query %r' % insertquery)
        _executemany(cursor, insertquery, it, batchsize)
        load_failed = False
    finally:
        if cursor is not None:
            debug('close the cursor')
            _close_load_cursor(cursor, load_failed)

    if commit:
        debug('commit transaction')
        connection.commit()


def _todb_dbapi_mkcurs(table, mkcurs, tablename, schema=None, commit=True,
                       truncate=False, batchsize=None):

    # sanitise table name
    tablename = _quote(tablename)
    if schema is not None:
        tablename = _quote(schema) + '.' + tablename
    debug('tablename: %r', tablename)

    # sanitise field names
    it = iter(table)
    hdr = next(it)
    flds = list(map(text_type, hdr))
    colnames = [_quote(n) for n in flds]
    debug('column names: %r', colnames)

    debug('obtain cursor and connection')
    cursor = mkcurs()

    load_failed = True
    try:
        # N.B., we depend on this optional DB-API 2.0 attribute being implemented
        assert hasattr(cursor, 'connection'), \
            'could not obtain connection via cursor'
        connection = cursor.connection

        # determine paramstyle and build placeholders string
        placeholders = _placeholders(connection, colnames)
        debug('placeholders: %r', placeholders)

        if truncate:
            # TRUNCATE is not supported in some databases and causing locks with
            # MySQL used via SQLAlchemy, fall back to DELETE FROM for now
            truncatequery = SQL_TRUNCATE_QUERY % tablename
            debug('truncate the table via query %r', truncatequery)
            cursor.execute(truncatequery)
            # N.B., may be server-side cursor, need to resurrect
            closing_cursor, cursor = cursor, None
            closing_cursor.close()
            cursor = mkcurs()

        insertcolnames = ', '.join(colnames)
        insertquery = SQL_INSERT_QUERY % (tablename, insertcolnames, placeholders)
        debug('insert data via query %r' % insertquery)
        _executemany(cursor, insertquery, it, batchsize)
        load_failed = False
    finally:
        if cursor is not None:
            _close_load_cursor(cursor, load_failed)

    if commit:
        debug('commit transaction')
        connection.commit()


def _todb_dbapi_cursor(table, cursor, tablename, schema=None, commit=True,
                       truncate=False, batchsize=None):

    # sanitise table name
    tablename = _quote(tablename)
    if schema is not None:
        tablename = _quote(schema) + '.' + tablename
    debug('tablename: %r', tablename)

    # sanitise field names
    it = iter(table)
    hdr = next(it)
    flds = list(map(text_type, hdr))
    colnames = [_quote(n) for n in flds]
    debug('column names: %r', colnames)

    debug('obtain connection via cursor')
    # N.B., we depend on this optional DB-API 2.0 attribute being implemented
    assert hasattr(cursor, 'connection'), \
        'could not obtain connection via cursor'
    connection = cursor.connection

    # determine paramstyle and build placeholders string
    placeholders = _placeholders(connection, colnames)
    debug('placeholders: %r', placeholders)

    if truncate:
        # TRUNCATE is not supported in some databases and causing locks with
        # MySQL used via SQLAlchemy, fall back to DELETE FROM for now
        truncatequery = SQL_TRUNCATE_QUERY % tablename
        debug('truncate the table via query %r', truncatequery)
        cursor.execute(truncatequery)

    insertcolnames = ', '.join(colnames)
    insertquery = SQL_INSERT_QUERY % (tablename, insertcolnames, placeholders)
    debug('insert data via query %r' % insertquery)
    _executemany(cursor, insertquery, it, batchsize)

    # N.B., don't close the cursor, leave that to the application

    if commit:
        debug('commit transaction')
        connection.commit()


def _todb_sqlalchemy_engine(table, engine, tablename, schema=None, commit=True,
                            truncate=False, batchsize=None):

    with engine.connect() as connection:
        _todb_sqlalchemy_connection(table, connection, tablename,
                                    schema=schema, commit=commit, truncate=truncate,
                                    batchsize=batchsize)


def _todb_sqlalchemy_connection(table, connection, tablename, schema=None,
                                commit=True, truncate=False, batchsize=None):

    debug('connection: %r', connection)

    # sanitise table name
    tablename = _quote(tablename)
    if schema is not None:
        tablename = _quote(schema) + '.' + tablename
    debug('tablename: %r', tablename)

    # sanitise field names
    it = iter(table)
    hdr = next(it)
    flds = list(map(text_type, hdr))
    colnames = [_quote(n) for n in flds]
    debug('column names: %r', colnames)

    # N.B., we need to obtain a reference to the underlying DB-API connection so
    # we can import the module and determine the paramstyle
    proxied_raw_connection = connection.connection
    if hasattr(proxied_raw_connection, 'driver_connection'):
        actual_raw_connection = proxied_raw_connection.driver_connection
    else:
        actual_raw_connection = proxied_raw_connection.connection

    # determine paramstyle and build placeholders string
    placeholders = _placeholders(actual_raw_connection, colnames)
    debug('placeholders: %r', placeholders)

    with _sqlalchemy_transaction(connection, commit):
        if truncate:
            # TRUNCATE is not supported in some databases and causes locks.
            truncatequery = SQL_TRUNCATE_QUERY % tablename
            debug('truncate the table via query %r', truncatequery)
            _execute_sqlalchemy(connection, truncatequery).close()

        insertcolnames = ', '.join(colnames)
        insertquery = SQL_INSERT_QUERY % (tablename, insertcolnames, placeholders)
        debug('insert data via query %r' % insertquery)
        rows = map(tuple, it)
        parameters = rows if batchsize is None else _batches(rows, batchsize)
        for params in parameters:
            _execute_sqlalchemy(connection, insertquery, params).close()

    # N.B., don't close connection, leave that to the application


def _todb_sqlalchemy_session(table, session, tablename, schema=None,
                             commit=True, truncate=False, batchsize=None):

    with _sqlalchemy_transaction(session, commit):
        _todb_sqlalchemy_connection(table, session.connection(), tablename,
                                    schema=schema, commit=False,
                                    truncate=truncate, batchsize=batchsize)


def appenddb(table, dbo, tablename, schema=None, commit=True, batchsize=None):
    """
    Load data into an existing database table via a DB-API 2.0
    connection or cursor. As :func:`petl.io.db.todb` except that the database
    table will be appended, i.e., the new data will be inserted into the
    table, and any existing rows will remain. Pass ``batchsize`` to send
    rows in batches with the same transaction settings as a single load.

    """

    todb(table, dbo, tablename, schema=schema, commit=commit,
         truncate=False, batchsize=batchsize)


Table.appenddb = appenddb

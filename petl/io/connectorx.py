from itertools import repeat

from petl.util.base import tabulate


@tabulate
def fromconnectorx(
    conn, query, *, partition_on=None, partition_num=None, batch_size=10000
):
    """
    Read a SQL query from a ConnectorX connection URL. Each iteration starts
    a new query and returns the column names followed by rows of Python values.

    >>> import petl as etl
    >>> table = etl.fromconnectorx(
    ...     "sqlite://cities.db", "SELECT city FROM cities ORDER BY id"
    ... )
    >>> isinstance(table, etl.Table)
    True

    For parallel reads, set ``partition_on`` to a non-null integer column and
    ``partition_num`` to the number of partitions. ConnectorX can omit rows
    with null partition keys and return partitions out of order. For ordered
    results, omit both options and use an SQL ``ORDER BY``.

    ``batch_size`` is the requested maximum number of rows per Arrow batch.
    ConnectorX may buffer multiple batches. Close the iterator if you stop
    reading early.
    """
    if not isinstance(conn, str) or not isinstance(query, str):
        raise TypeError("expected a connection URL and a SQL query string")
    # ConnectorX 0.4.6 can panic on an empty SQLite statement.
    if not conn.strip() or not query.replace(";", "").strip():
        raise ValueError("connection URL and SQL query must not be blank")
    if (partition_on is not None or partition_num is not None) and (
        not isinstance(partition_on, str)
        or not partition_on.strip()
        or not isinstance(partition_num, int)
        or isinstance(partition_num, bool)
        or partition_num < 1
    ):
        raise ValueError("specify partition_on and a positive partition_num")
    if (
        not isinstance(batch_size, int)
        or isinstance(batch_size, bool)
        or batch_size < 1
    ):
        raise ValueError("batch_size must be a positive integer")

    import connectorx
    import pyarrow  # noqa: F401 - check the dependency before starting the query

    with connectorx.read_sql(
        conn,
        query,
        return_type="arrow_stream",
        partition_on=partition_on,
        partition_num=partition_num,
        batch_size=batch_size,
    ) as reader:
        yield tuple(reader.schema.names)
        for batch in reader:
            # Keep columns positional so duplicate names do not overwrite values.
            columns = batch.columns
            if columns:
                yield from zip(*(column.to_pylist() for column in columns))
            else:
                yield from repeat((), batch.num_rows)

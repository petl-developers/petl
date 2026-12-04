import petl as etl
from petl.test.helpers import ieq


def test_base_is_io_base():
    # petl.io and petl.util both have a `base` submodule, so the order of the
    # wildcard imports in petl/__init__.py decides which one is petl.base.
    assert etl.base is etl.io.base
    ieq(
        (('foo', 'bar'), ('a', 1), ('b', 2)),
        etl.base.fromcolumns([['a', 'b'], [1, 2]], header=['foo', 'bar']),
    )

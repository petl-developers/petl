"""Regression tests for the root petl package public API surface."""

import builtins

import petl
import petl.io
from petl.test.helpers import ieq


def test_petl_base_is_io_base():
    # Alias in petl/__init__.py pins petl.base to petl.io.base even though
    # both io and util expose a ``base`` submodule via wildcard imports.
    assert petl.base is petl.io.base
    assert hasattr(petl.base, "fromcolumns")


def test_base_fromcolumns_exports():
    # fromcolumns must remain reachable via io.base, io, root, and petl.base.
    header1 = ["foo", "bar"]
    rows1 = [["a", "b"], [1, 2]]
    expected1 = (("foo", "bar"), ("a", 1), ("b", 2))

    result1 = petl.io.base.fromcolumns(rows1, header=header1)
    ieq(expected1, result1)

    result2 = petl.io.fromcolumns(rows1, header=header1)
    ieq(expected1, result2)

    result3 = petl.fromcolumns(rows1, header=header1)
    ieq(expected1, result3)

    result4 = petl.base.fromcolumns(rows1, header=header1)
    ieq(expected1, result4)


def test_compat_names_imported_by_frictionless():
    # frictionless 4.x and 5.x import these at module level, so removing
    # them breaks ``import frictionless.steps``.
    from petl.compat import next, text_type

    assert next is builtins.next
    assert text_type is str

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from petl.errors import ArgumentError, FieldSelectionError
from petl.test.helpers import eq_, ieq
from petl.transform.basics import TransformError
from petl.transform.regex import capture, search, searchcomplement, split, splitdown
from petl.util.base import header, values


def test_capture():

    table = (('id', 'variable', 'value'),
             ('1', 'A1', '12'),
             ('2', 'A2', '15'),
             ('3', 'B1', '18'),
             ('4', 'C12', '19'))

    expectation = (('id', 'value', 'treat', 'time'),
                   ('1', '12', 'A', '1'),
                   ('2', '15', 'A', '2'),
                   ('3', '18', 'B', '1'),
                   ('4', '19', 'C', '12'))

    result = capture(table, 'variable', '(\\w)(\\d+)', ('treat', 'time'))
    ieq(expectation, result)
    result = capture(table, 'variable', '(\\w)(\\d+)', ('treat', 'time'),
                     include_original=False)
    ieq(expectation, result)

    # integer field reference
    result = capture(table, 1, '(\\w)(\\d+)', ('treat', 'time'))
    ieq(expectation, result)

    # what about including the original field?
    expectation = (('id', 'variable', 'value', 'treat', 'time'),
                   ('1', 'A1', '12', 'A', '1'),
                   ('2', 'A2', '15', 'A', '2'),
                   ('3', 'B1', '18', 'B', '1'),
                   ('4', 'C12', '19', 'C', '12'))
    result = capture(table, 'variable', '(\\w)(\\d+)', ('treat', 'time'),
                     include_original=True)
    ieq(expectation, result)

    # what about if number of captured groups is different from new fields?
    expectation = (('id', 'value'),
                   ('1', '12', 'A', '1'),
                   ('2', '15', 'A', '2'),
                   ('3', '18', 'B', '1'),
                   ('4', '19', 'C', '12'))
    result = capture(table, 'variable', '(\\w)(\\d+)')
    ieq(expectation, result)
    result = capture(table, 'variable', '(\\w)(\\d+)', newfields=False)
    assert result.header() == expectation[0]


def test_capture_iterator_newfields():
    table = [('id', 'code'), (7, 'A12'), (8, 'B34')]
    names = iter(['letter', 'number'])
    result = capture(table, 'code', r'([A-Z])(\d+)', names)
    expected = [('id', 'letter', 'number'), (7, 'A', '12'), (8, 'B', '34')]
    assert list(names) == []
    assert result.header() == expected[0]
    assert list(result) == expected


def test_capture_rereads_repeatable_newfields():
    fields = ['before']
    view = capture([('code',), ('A',)], 'code', '(.)', fields)
    assert view.header() == ('before',)
    fields[:] = ['after']
    assert view.header() == ('after',)


def test_capture_does_not_read_newfields_view_on_creation():
    reads = []

    class Names:
        def __iter__(self):
            reads.append(None)
            return iter([('name',), ('letter',), ('number',)])

    view = capture([('code',), ('A1',)], 'code', '(.)(.)', values(Names(), 'name'))
    assert reads == []
    assert view.header() == ('letter', 'number')


def test_capture_concurrent_headers():
    barrier = None

    def name(value):
        if barrier is not None:
            barrier.wait(timeout=10)
        return value

    expected = ('letter', 'number')
    view = capture([('code',), ('A1',)], 'code', '(.)(.)', map(name, expected))
    # The names are already read, so the readers below never reach the
    # barrier. If the names were read while traversing, each reader would
    # take one name and wait for the other, splitting the header.
    barrier = Barrier(2)
    with ThreadPoolExecutor(max_workers=2) as pool:
        readers = [pool.submit(view.header) for _ in range(2)]
        assert [reader.result() for reader in readers] == [expected, expected]
    assert view.header() == expected


def test_capture_negative_index():

    table = (('id', 'value', 'variable'),
             ('1', '12', 'A1'),
             ('2', '15', 'B12'))

    expectation = (('id', 'value', 'treat', 'time'),
                   ('1', '12', 'A', '1'),
                   ('2', '15', 'B', '12'))
    result = capture(table, -1, '(\\w)(\\d+)', ('treat', 'time'))
    ieq(expectation, result)

    with pytest.raises(ArgumentError):
        capture(table, -4, '(\\w)(\\d+)', ('treat', 'time')).nrows()


def test_capture_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'baz', 'qux'),)
    actual = capture(table, 'bar', r'(\w)(\d)', ('baz', 'qux'))
    ieq(expect, actual)


def test_capture_headerless():
    table = []
    with pytest.raises(ArgumentError):
        for i in capture(table, 'bar', r'(\w)(\d)', ('baz', 'qux')):
            pass


def test_capture_nonmatching():

    table = (('id', 'variable', 'value'),
             ('1', 'A1', '12'),
             ('2', 'A2', '15'),
             ('3', 'B1', '18'),
             ('4', 'C12', '19'))

    expectation = (('id', 'value', 'treat', 'time'),
                   ('1', '12', 'A', '1'),
                   ('2', '15', 'A', '2'),
                   ('3', '18', 'B', '1'))

    # default behaviour, raise exception
    result = capture(table, 'variable', r'([A-B])(\d+)', ('treat', 'time'))
    it = iter(result)
    eq_(expectation[0], next(it))  # header
    eq_(expectation[1], next(it))
    eq_(expectation[2], next(it))
    eq_(expectation[3], next(it))
    try:
        next(it)  # doesn't match
    except TransformError:
        pass  # expected
    else:
        assert False, 'expected exception'

    # explicit fill
    result = capture(table, 'variable', r'([A-B])(\d+)',
                     newfields=('treat', 'time'), fill=['', 0])
    it = iter(result)
    eq_(expectation[0], next(it))  # header
    eq_(expectation[1], next(it))
    eq_(expectation[2], next(it))
    eq_(expectation[3], next(it))
    eq_(('4', '19', '', 0), next(it))


def test_split():

    table = (('id', 'variable', 'value'),
             ('1', 'parad1', '12'),
             ('2', 'parad2', '15'),
             ('3', 'tempd1', '18'),
             ('4', 'tempd2', '19'))

    expectation = (('id', 'value', 'variable', 'day'),
                   ('1', '12', 'para', '1'),
                   ('2', '15', 'para', '2'),
                   ('3', '18', 'temp', '1'),
                   ('4', '19', 'temp', '2'))

    result = split(table, 'variable', 'd', ('variable', 'day'))
    ieq(expectation, result)
    ieq(expectation, result)

    # proper regex
    result = split(table, 'variable', '[Dd]', ('variable', 'day'))
    ieq(expectation, result)

    # integer field reference
    result = split(table, 1, 'd', ('variable', 'day'))
    ieq(expectation, result)

    expectation = (('id', 'variable', 'value', 'variable', 'day'),
                   ('1', 'parad1', '12', 'para', '1'),
                   ('2', 'parad2', '15', 'para', '2'),
                   ('3', 'tempd1', '18', 'temp', '1'),
                   ('4', 'tempd2', '19', 'temp', '2'))

    result = split(table, 'variable', 'd', ('variable', 'day'),
                   include_original=True)
    ieq(expectation, result)

    # what about if no new fields?
    expectation = (('id', 'value'),
                   ('1', '12', 'para', '1'),
                   ('2', '15', 'para', '2'),
                   ('3', '18', 'temp', '1'),
                   ('4', '19', 'temp', '2'))
    result = split(table, 'variable', 'd')
    ieq(expectation, result)


def test_split_empty():
    table = (('foo', 'bar'),)
    expect = (('foo', 'baz', 'qux'),)
    actual = split(table, 'bar', 'd', ('baz', 'qux'))
    ieq(expect, actual)


def test_split_headerless():
    table = []
    with pytest.raises(ArgumentError):
        for i in split(table, 'bar', 'd', ('baz', 'qux')):
            pass


def test_search():

    table1 = (('foo', 'bar', 'baz'),
              ('orange', 12, 'oranges are nice fruit'),
              ('mango', 42, 'I like them'),
              ('banana', 74, 'lovely too'),
              ('cucumber', 41, 'better than mango'))

    # search any field
    table2 = search(table1, '.g.')
    expect2 = (('foo', 'bar', 'baz'),
               ('orange', 12, 'oranges are nice fruit'),
               ('mango', 42, 'I like them'),
               ('cucumber', 41, 'better than mango'))
    ieq(expect2, table2)
    ieq(expect2, table2)

    # search a specific field
    table3 = search(table1, 'foo', '.g.')
    expect3 = (('foo', 'bar', 'baz'),
               ('orange', 12, 'oranges are nice fruit'),
               ('mango', 42, 'I like them'))
    ieq(expect3, table3)
    ieq(expect3, table3)


def test_search_2():

    # test ported from selectre
    table = (('foo', 'bar', 'baz'),
             ('aa', 4, 9.3),
             ('aaa', 2, 88.2),
             ('b', 1, 23.3),
             ('ccc', 8, 42.0),
             ('bb', 7, 100.9),
             ('c', 2))
    actual = search(table, 'foo', '[ab]{2}')
    expect = (('foo', 'bar', 'baz'),
              ('aa', 4, 9.3),
              ('aaa', 2, 88.2),
              ('bb', 7, 100.9))
    ieq(expect, actual)
    ieq(expect, actual)


def test_search_headerless():
    table = []
    actual = search(table, 'foo', '[ab]{2}')
    expect = []
    ieq(expect, actual)
    ieq(expect, actual)


def test_search_none():
    # None has no text to match, as for a cell missing from a short row
    table = (('id', 'answer'),
             (1, 'No'),
             (2, None),
             (3, 'Yes'))
    short = table[:2] + ((2,),) + table[3:]
    for args in ('No',), ('answer', 'No'), (('id', 'answer'), 'No'):
        ieq((table[0], table[1]), search(table, *args))
        ieq((table[0], table[2], table[3]), searchcomplement(table, *args))
        ieq((short[0], short[1]), search(short, *args))
        ieq((short[0], short[2], short[3]), searchcomplement(short, *args))
    ieq((table[0], table[1], table[3]), search(table, 'answer', '.*'))


def test_searchcomplement():

    table1 = (('foo', 'bar', 'baz'),
              ('orange', 12, 'oranges are nice fruit'),
              ('mango', 42, 'I like them'),
              ('banana', 74, 'lovely too'),
              ('cucumber', 41, 'better than mango'))

    # search any field
    table2 = searchcomplement(table1, '.g.')
    expect2 = (('foo', 'bar', 'baz'),
               ('banana', 74, 'lovely too'))
    ieq(expect2, table2)
    ieq(expect2, table2)

    # search a specific field
    table3 = searchcomplement(table1, 'foo', '.g.')
    expect3 = (('foo', 'bar', 'baz'),
               ('banana', 74, 'lovely too'),
               ('cucumber', 41, 'better than mango'))
    ieq(expect3, table3)
    ieq(expect3, table3)

    # search any field, using complement
    table2 = search(table1, '.g.', complement=True)
    expect2 = (('foo', 'bar', 'baz'),
               ('banana', 74, 'lovely too'))
    ieq(expect2, table2)
    ieq(expect2, table2)

    # search a specific field, using complement
    table3 = search(table1, 'foo', '.g.', complement=True)
    expect3 = (('foo', 'bar', 'baz'),
               ('banana', 74, 'lovely too'),
               ('cucumber', 41, 'better than mango'))
    ieq(expect3, table3)
    ieq(expect3, table3)


def test_search_unicode():
    tbl = (('name', 'id'),
           ('Արամ Խաչատրյան', 1),
           ('Johann Strauß', 2),
           ('Вагиф Сәмәдоғлу', 3),
           ('章子怡', 4))
    actual = search(tbl, '.Խա.')
    expect = (('name', 'id'),
              ('Արամ Խաչատրյան', 1))
    ieq(expect, actual)
    ieq(expect, actual)


@pytest.mark.parametrize('operation', [search, searchcomplement])
@pytest.mark.parametrize('field', [-3, ('name', -3)])
def test_search_rejects_negative_field_outside_header(operation, field):
    table = [('name', 'city'), ('Ada', 'London')]
    with pytest.raises(FieldSelectionError):
        list(operation(table, field, 'London'))


@pytest.mark.parametrize('operation', [search, searchcomplement])
def test_search_rejects_field_before_yielding_header(operation):
    table = [('name', 'city'), ('Ada', 'London')]
    with pytest.raises(FieldSelectionError):
        header(operation(table, -3, 'London'))


@pytest.mark.parametrize('operation', [search, searchcomplement])
def test_search_one_shot_header(operation):
    table = [iter(['name', 'city']), ('Ada', 'London'), ('Bob', 'Paris')]
    result = operation(table, 'city', 'London')
    expect = ([('name', 'city'), ('Bob', 'Paris')]
              if operation is searchcomplement
              else [('name', 'city'), ('Ada', 'London')])
    ieq(expect, result)


def test_search_short_rows():
    tbl = (('foo', 'bar', 'baz'),
           ('a', 'Nx', 'xy'),
           ('b', 'yy'),
           ('c',))
    expect = (('foo', 'bar', 'baz'),
              ('a', 'Nx', 'xy'))
    ieq(expect, search(tbl, 'baz', 'N|x'))
    ieq(expect, search(tbl, ('bar', 'baz'), 'N|x'))
    ieq(search(tbl, 'N|x'), search(tbl, ('foo', 'bar', 'baz'), 'N|x'))
    # negative indices name header columns, not the end of a short row
    ieq(search(tbl, 'baz', 'y'), search(tbl, -1, 'y'))
    ieq(search(tbl, 'bar', 'N'), search(tbl, -2, 'N'))
    expect = (('foo', 'bar', 'baz'),
              ('b', 'yy'),
              ('c',))
    ieq(expect, searchcomplement(tbl, 'baz', 'N|x'))
    ieq(expect, searchcomplement(tbl, ('bar', 'baz'), 'N|x'))


def test_splitdown():

    tbl = (('name', 'roles'),
           ('Jane Doe', 'president,engineer,tailor,lawyer'),
           ('John Doe', 'rocket scientist,optometrist,chef,knight,sailor'))

    actual = splitdown(tbl, 'roles', ',')
    expect = (('name', 'roles'),
              ('Jane Doe', 'president'),
              ('Jane Doe', 'engineer'),
              ('Jane Doe', 'tailor'),
              ('Jane Doe', 'lawyer'),
              ('John Doe', 'rocket scientist'),
              ('John Doe', 'optometrist'),
              ('John Doe', 'chef'),
              ('John Doe', 'knight'),
              ('John Doe', 'sailor'))

    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)
    ieq(expect, actual)


# TODO test sub()



def test_capture_none_value():
    table = (('id', 'variable'),
             ('1', None),
             ('2', 'A1'))
    result = capture(table, 'variable', r'(\w)(\d+)', ('treat', 'time'),
                     fill=['', ''])
    expect = (('id', 'treat', 'time'),
              ('1', '', ''),
              ('2', 'A', '1'))
    ieq(expect, result)


def test_split_negative_index():
    table = [('id', 'tags'), (1, 'red,blue')]
    ieq([('id', 'first', 'second'), (1, 'red', 'blue')],
        split(table, -1, ',', newfields=['first', 'second']))


def test_splitdown_negative_index():
    table = [('id', 'tags'), (1, 'red,blue')]
    ieq([('id', 'tags'), (1, 'red'), (1, 'blue')],
        splitdown(table, -1, ','))


@pytest.mark.parametrize('transform', [split, splitdown])
@pytest.mark.parametrize('field', [-3, 2])
def test_split_invalid_index(transform, field):
    with pytest.raises(ArgumentError):
        list(transform([('id', 'tags'), (1, 'red,blue')], field, ','))


def test_split_duplicate_field_names_by_index():
    table = [('tag', 'id', 'tag'), ('left', 1, 'red,blue')]
    expectation = [('tag', 'id', 'first', 'second'),
                   ('left', 1, 'red', 'blue')]
    ieq(expectation, split(table, 2, ',', newfields=['first', 'second']))


def test_split_missing_values():
    # None is missing data; new fields receive None instead of a TypeError
    table = (('id', 'variable'),
             (1, 'parad1'),
             (2, None))
    expectation = (('id', 'variable', 'day'),
                   (1, 'para', '1'),
                   (2, None, None))
    result = split(table, 'variable', 'd', ('variable', 'day'))
    ieq(expectation, result)
    ieq(expectation, result)  # check twice

    # missing value with include_original keeps the original column
    result = split(table, 'variable', 'd', ('variable', 'day'),
                   include_original=True)
    expectation = (('id', 'variable', 'variable', 'day'),
                   (1, 'parad1', 'para', '1'),
                   (2, None, None, None))
    ieq(expectation, result)


def test_split_iterable_newfields_missing_values():
    # regression test for review finding: newfields given as a non-sequence
    # iterable must not fail on missing (None) values
    table = (('id', 'variable'),
             (1, 'parad1'),
             (2, None))
    expectation = (('id', 'variable', 'day'),
                   (1, 'para', '1'),
                   (2, None, None))
    result = split(table, 'variable', 'd', iter(['variable', 'day']))
    ieq(expectation, result)
    ieq(expectation, result)  # check twice


def test_short_rows():
    # cells a short row lacks are missing values, and the other cells keep
    # their columns
    table = (('id', 'variable', 'note'),
             (1, 'A_1', 'x'),
             (2, 'B_2'),
             (3,))
    ieq((('id', 'note', 'treat', 'time'),
         (1, 'x', 'A', '1'),
         (2, None, 'B', '2'),
         (3, None, '', '')),
        capture(table, 'variable', r'(\w)_(\d)', ('treat', 'time'),
                fill=('', '')))
    ieq((('id', 'note', 'treat', 'time'),
         (1, 'x', 'A', '1'),
         (2, None, 'B', '2'),
         (3, None, None, None)),
        split(table, 'variable', '_', ('treat', 'time')))
    ieq((('id', 'variable', 'note', 'first'),
         (1, 'A_1', 'x', 'x'),
         (2, 'B_2', None, None),
         (3, None, None, None)),
        split(table, 'note', ',', ('first',), include_original=True))
    ieq((('id', 'variable', 'note'),
         (1, 'A', 'x'),
         (1, '1', 'x'),
         (2, 'B', None),
         (2, '2', None),
         (3, None, None)),
        splitdown(table, 'variable', '_'))


def test_rows_without_slicing():
    # e.g. rows of a database driver
    class Row(object):
        def __init__(self, *cells):
            self.cells = cells

        def __len__(self):
            return len(self.cells)

        def __getitem__(self, index):
            if isinstance(index, slice):
                raise TypeError('slices are not supported')
            return self.cells[index]

    table = (('id', 'variable'), Row(1, 'A_1'))
    expect = (('id', 'treat', 'time'), (1, 'A', '1'))
    ieq(expect, capture(table, 'variable', r'(\w)_(\d)', ('treat', 'time')))
    ieq(expect, split(table, 'variable', '_', ('treat', 'time')))
    ieq((('id', 'variable'), (1, 'A'), (1, '1')),
        splitdown(table, 'variable', '_'))


def test_wide_rows():
    # cells beyond the header belong to no field, so they are dropped and the
    # new values stay under their own fields
    table = (('id', 'variable'),
             (1, 'A_1', 'surplus'),
             [2, 'B_2', 'surplus', None],
             (3, 'C_3'))
    expect = (('id', 'treat', 'time'),
              (1, 'A', '1'),
              (2, 'B', '2'),
              (3, 'C', '3'))
    ieq(expect, capture(table, 'variable', r'(\w)_(\d)', ('treat', 'time')))
    ieq(expect, split(table, 'variable', '_', ('treat', 'time')))
    expect = (('id', 'variable', 'treat', 'time'),
              (1, 'A_1', 'A', '1'),
              (2, 'B_2', 'B', '2'),
              (3, 'C_3', 'C', '3'))
    ieq(expect, capture(table, 'variable', r'(\w)_(\d)', ('treat', 'time'),
                        include_original=True))
    ieq(expect, split(table, 'variable', '_', ('treat', 'time'),
                      include_original=True))
    ieq((('id', 'variable'),
         (1, 'A'), (1, '1'),
         (2, 'B'), (2, '2'),
         (3, 'C'), (3, '3')),
        splitdown(table, 'variable', '_'))

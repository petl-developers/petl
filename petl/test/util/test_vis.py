import logging
from fractions import Fraction

import pytest

import petl as etl
from petl.test.helpers import eq_
from petl.util.vis import look, lookstr, see

logger = logging.getLogger(__name__)
debug = logger.debug


@pytest.mark.parametrize('style, expected', [
    ('grid', '|   1/2 |'),
    ('simple', '  1/2'),
    ('minimal', '  1/2'),
])
def test_look_fraction(style, expected):
    table = [('value',), (Fraction(1, 2),), (True,)]
    output = repr(look(table, style=style, vrepr=str))
    assert expected in output.splitlines()
    boolean = '| True  |' if style == 'grid' else 'True '
    assert boolean in output.splitlines()


def test_look():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(look(table))
    expect = """+-----+-----+
| foo | bar |
+=====+=====+
| 'a' |   1 |
+-----+-----+
| 'b' |   2 |
+-----+-----+
"""
    eq_(expect, actual)


def test_look_irregular_rows():

    table = (('foo', 'bar'), ('a',), ('b', 2, True))
    actual = repr(look(table))
    expect = """+-----+-----+------+
| foo | bar |      |
+=====+=====+======+
| 'a' |     |      |
+-----+-----+------+
| 'b' |   2 | True |
+-----+-----+------+
"""
    eq_(expect, actual)


def test_look_index_header():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(look(table, index_header=True))
    expect = """+-------+-------+
| 0|foo | 1|bar |
+=======+=======+
| 'a'   |     1 |
+-------+-------+
| 'b'   |     2 |
+-------+-------+
"""
    eq_(expect, actual)


def test_look_bool():

    table = (('foo', 'bar'), ('a', True), ('b', False))
    actual = repr(look(table))
    expect = """+-----+-------+
| foo | bar   |
+=====+=======+
| 'a' | True  |
+-----+-------+
| 'b' | False |
+-----+-------+
"""
    eq_(expect, actual)


def test_look_truncate():

    table = (('foo', 'bar'), ('abcd', 1234), ('bcde', 2345))

    actual = repr(look(table, truncate=3))
    expect = """+-----+-----+
| foo | bar |
+=====+=====+
| 'ab | 123 |
+-----+-----+
| 'bc | 234 |
+-----+-----+
"""
    eq_(expect, actual)

    actual = repr(look(table, truncate=3, vrepr=str))
    expect = """+-----+-----+
| foo | bar |
+=====+=====+
| abc | 123 |
+-----+-----+
| bcd | 234 |
+-----+-----+
"""
    eq_(expect, actual)


def test_look_width():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(look(table, width=10))
    expect = ("+-----+---\n"
              "| foo | ba\n"
              "+=====+===\n"
              "| 'a' |   \n"
              "+-----+---\n"
              "| 'b' |   \n"
              "+-----+---\n")
    eq_(expect, actual)


def test_look_style_simple():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(look(table, style='simple'))
    expect = """===  ===
foo  bar
===  ===
'a'    1
'b'    2
===  ===
"""
    eq_(expect, actual)
    etl.config.look_style = 'simple'
    actual = repr(look(table))
    eq_(expect, actual)
    etl.config.look_style = 'grid'


def test_look_no_data_rows():
    table = (('foo', 'bar'),)
    actual = repr(look(table))
    expect = """+-----+-----+
| foo | bar |
+=====+=====+
+-----+-----+
"""
    eq_(expect, actual)
    actual = repr(look(table, style='simple'))
    expect = """===  ===
foo  bar
===  ===
===  ===
"""
    eq_(expect, actual)


def test_look_style_minimal():
    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(look(table, style='minimal'))
    expect = """foo  bar
'a'    1
'b'    2
"""
    eq_(expect, actual)
    etl.config.look_style = 'minimal'
    actual = repr(look(table))
    eq_(expect, actual)
    etl.config.look_style = 'grid'


def test_see():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(see(table))
    expect = """foo: 'a', 'b'
bar: 1, 2
"""
    eq_(expect, actual)


def test_see_index_header():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(see(table, index_header=True))
    expect = """0|foo: 'a', 'b'
1|bar: 1, 2
"""
    eq_(expect, actual)


def test_see_duplicateheader():

    table = (('foo', 'bar', 'foo'), ('a', 1, 'a_prime'), ('b', 2, 'b_prime'))
    actual = repr(see(table))
    expect = """foo: 'a', 'b'
bar: 1, 2
foo: 'a_prime', 'b_prime'
"""
    eq_(expect, actual)


@pytest.mark.parametrize('header', [
    ('foo', 'bar'), ('foo', 'foo'), ('foo', '0'), (1, 0),
])
@pytest.mark.parametrize('index_header', [False, True])
@pytest.mark.parametrize('limit', [None, 2])
def test_see_irregular_rows(header, index_header, limit):
    table = (header, ('a',), ('b', 2), (), ('c', 3))
    fields = list(map(str, header))
    if index_header:
        fields = [str(i) + '|' + field for i, field in enumerate(fields)]
    if limit is None:
        expect = (fields[0] + ": 'a', 'b', , 'c'\n" +
                  fields[1] + ": , 2, , 3\n")
    else:
        expect = (fields[0] + ": 'a', 'b'...\n" +
                  fields[1] + ": , 2...\n")
    view = see(table, index_header=index_header, limit=limit)
    eq_(expect, repr(view))
    eq_(expect, repr(view))


def test_lookstr():

    table = (('foo', 'bar'), ('a', 1), ('b', 2))
    actual = repr(lookstr(table))
    expect = """+-----+-----+
| foo | bar |
+=====+=====+
| a   |   1 |
+-----+-----+
| b   |   2 |
+-----+-----+
"""
    eq_(expect, actual)


def test_look_headerless():
    table = []
    actual = repr(look(table))
    expect = ""
    eq_(expect, actual)


@pytest.mark.parametrize('style, expect', [
    ('grid', ['+-------+------+',
              '| name  | n    |',
              '+=======+======+',
              '| cafe\u0301  |    1 |',
              '+-------+------+',
              '| \u4e2d\u6587  | x    |',
              '+-------+------+',
              '| abcde | 1000 |',
              '+-------+------+']),
    ('simple', ['=====  ====',
                'name   n   ',
                '=====  ====',
                'cafe\u0301      1',
                '\u4e2d\u6587   x   ',
                'abcde  1000',
                '=====  ====']),
    ('minimal', ['name   n   ',
                 'cafe\u0301      1',
                 '\u4e2d\u6587   x   ',
                 'abcde  1000']),
])
def test_look_display_width(style, expect):
    # a combining mark takes no column, an East Asian wide character takes two
    table = (('name', 'n'), ('cafe\u0301', 1), ('\u4e2d\u6587', 'x'),
             ('abcde', 1000))
    actual = str(lookstr(table, style=style))
    eq_(''.join(line + '\n' for line in expect), actual)

@pytest.mark.parametrize('style, expect', [
    ('grid', ['+------+---+',
              '| name | n |',
              '+======+===+',
              '| \U0001f44d\U0001f3fd   | a |',
              '+------+---+',
              '| \U0001f3fd   | b |',
              '+------+---+']),
    ('simple', ['====  =',
                'name  n',
                '====  =',
                '\U0001f44d\U0001f3fd    a',
                '\U0001f3fd    b',
                '====  =']),
    ('minimal', ['name  n',
                 '\U0001f44d\U0001f3fd    a',
                 '\U0001f3fd    b']),
])
def test_look_skin_tone_modifier(style, expect):
    # a modifier merges into the emoji before it, on its own it takes two columns
    table = (('name', 'n'), ('\U0001f44d\U0001f3fd', 'a'), ('\U0001f3fd', 'b'))
    actual = str(lookstr(table, style=style))
    eq_(''.join(line + '\n' for line in expect), actual)

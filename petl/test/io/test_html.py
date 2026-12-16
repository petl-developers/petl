import io
from fractions import Fraction
from tempfile import NamedTemporaryFile

import pytest

from petl.io.html import tohtml
from petl.test.helpers import eq_


def test_tohtml_fraction(tmpdir):
    filename = str(tmpdir.join('table.html'))
    tohtml([('value',), (Fraction(1, 2),), (True,)], filename)
    with io.open(filename, encoding='utf-8') as source:
        output = source.read()
    assert "<td style='text-align: right'>1/2</td>" in output
    assert '<td>True</td>' in output


def test_tohtml():

    # exercise function
    table = (('foo', 'bar'),
             ('a', 1),
             ('b', (1, 2)),
             ('c', False))

    f = NamedTemporaryFile(delete=False)
    tohtml(table, f.name, encoding='ascii', lineterminator='\n')

    # check what it did
    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = (
            u"<table class='petl'>\n"
            u"<thead>\n"
            u"<tr>\n"
            u"<th>foo</th>\n"
            u"<th>bar</th>\n"
            u"</tr>\n"
            u"</thead>\n"
            u"<tbody>\n"
            u"<tr>\n"
            u"<td>a</td>\n"
            u"<td style='text-align: right'>1</td>\n"
            u"</tr>\n"
            u"<tr>\n"
            u"<td>b</td>\n"
            u"<td>(1, 2)</td>\n"
            u"</tr>\n"
            u"<tr>\n"
            u"<td>c</td>\n"
            u"<td>False</td>\n"
            u"</tr>\n"
            u"</tbody>\n"
            u"</table>\n"
        )
        eq_(expect, actual)


def test_tohtml_caption():

    # exercise function
    table = (('foo', 'bar'),
             ('a', 1),
             ('b', (1, 2)))
    f = NamedTemporaryFile(delete=False)
    tohtml(table, f.name, encoding='ascii', caption='my table',
           lineterminator='\n')

    # check what it did
    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = (
            u"<table class='petl'>\n"
            u"<caption>my table</caption>\n"
            u"<thead>\n"
            u"<tr>\n"
            u"<th>foo</th>\n"
            u"<th>bar</th>\n"
            u"</tr>\n"
            u"</thead>\n"
            u"<tbody>\n"
            u"<tr>\n"
            u"<td>a</td>\n"
            u"<td style='text-align: right'>1</td>\n"
            u"</tr>\n"
            u"<tr>\n"
            u"<td>b</td>\n"
            u"<td>(1, 2)</td>\n"
            u"</tr>\n"
            u"</tbody>\n"
            u"</table>\n"
        )
        eq_(expect, actual)


def test_tohtml_with_style():

    # exercise function
    table = (('foo', 'bar'),
             ('a', 1))

    f = NamedTemporaryFile(delete=False)
    tohtml(table, f.name, encoding='ascii', lineterminator='\n',
        tr_style='text-align: right', td_styles='text-align: center')

    # check what it did
    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = (
            u"<table class='petl'>\n"
            u"<thead>\n"
            u"<tr>\n"
            u"<th>foo</th>\n"
            u"<th>bar</th>\n"
            u"</tr>\n"
            u"</thead>\n"
            u"<tbody>\n"
            u"<tr style='text-align: right'>\n"
            u"<td style='text-align: center'>a</td>\n"
            u"<td style='text-align: center'>1</td>\n"
            u"</tr>\n"
            u"</tbody>\n"
            u"</table>\n"
        )
        eq_(expect, actual)


def test_tohtml_headerless():
    table = []

    f = NamedTemporaryFile(delete=False)
    tohtml(table, f.name, encoding='ascii', lineterminator='\n')

    # check what it did
    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = (
            u"<table class='petl'>\n"
            u"<tbody>\n"
            u"</tbody>\n"
            u"</table>\n"
        )
        eq_(expect, actual)


@pytest.mark.parametrize('writer', ['tohtml', 'teehtml'])
@pytest.mark.parametrize('header', [12345, None, 12.345, 'caf\u00e9'])
@pytest.mark.parametrize('index_header', [False, True])
def test_html_truncates_non_string_headers(tmpdir, writer, header, index_header):
    from petl import teehtml, tohtml
    from petl.compat import text_type

    table = [(header,), ('abcdef',)]
    filename = str(tmpdir.join('table.html'))
    write = tohtml if writer == 'tohtml' else teehtml
    result = write(table, filename, encoding='utf-8', truncate=3,
                   index_header=index_header)
    if writer == 'teehtml':
        assert list(result) == table
    expected = text_type(header)
    if index_header:
        expected = '0|' + expected
    with io.open(filename, encoding='utf-8') as source:
        output = source.read()
    assert '<th>%s</th>' % expected[:3] in output
    assert '<td>abc</td>' in output


@pytest.mark.parametrize('writer', ['tohtml', 'teehtml'])
def test_html_escapes_cell_and_header_text(tmpdir, writer):
    from petl import teehtml, tohtml

    table = [['na<b>me', 'plain'],
             ['AT&T', '<script>alert(1)</script>'],
             ['<b>bold', 3]]
    filename = str(tmpdir.join('table.html'))
    write = tohtml if writer == 'tohtml' else teehtml
    result = write(table, filename, encoding='utf-8')
    if writer == 'teehtml':
        assert list(result) == table
    with io.open(filename, encoding='utf-8') as source:
        output = source.read()
    # header and cell text is escaped, so markup characters stay in their cells
    assert '<th>na&lt;b&gt;me</th>' in output
    assert '<td>AT&amp;T</td>' in output
    assert '<td>&lt;script&gt;alert(1)&lt;/script&gt;</td>' in output
    assert '<td>&lt;b&gt;bold</td>' in output
    assert '<script>' not in output
    # numeric alignment styling still applies to the escaped value
    assert "<td style='text-align: right'>3</td>" in output


def test_html_escaping_after_truncation(tmpdir):
    from petl import tohtml

    # The value contains an escapable character at the truncation boundary.
    # Truncating first yields 'ab&c' -> 'ab&amp;c'; escaping first would
    # truncate 'ab&amp;cd' to 'ab&a', splitting the entity. The asserted
    # entity pins truncate-then-escape ordering in the writer.
    table = [('h',), ('ab&cd',)]
    filename = str(tmpdir.join('table.html'))
    tohtml(table, filename, truncate=4)
    with io.open(filename, encoding='utf-8') as source:
        output = source.read()
    assert '<td>ab&amp;c</td>' in output

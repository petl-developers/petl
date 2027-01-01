import gzip
import io
import os
import re
from tempfile import NamedTemporaryFile

import pytest

import petl as etl
from petl.io.text import fromtext, teetext, totext
from petl.test.helpers import eq_, ieq


def test_fromtext():

    # initial data
    f = NamedTemporaryFile(delete=False, mode='wb')
    f.write(b'foo\tbar\n')
    f.write(b'a\t1\n')
    f.write(b'b\t2\n')
    f.write(b'c\t3\n')
    f.close()

    actual = fromtext(f.name, encoding='ascii')
    expect = (('lines',),
              ('foo\tbar',),
              ('a\t1',),
              ('b\t2',),
              ('c\t3',))
    ieq(expect, actual)
    ieq(expect, actual)  # verify can iterate twice


def test_fromtext_generator_header():
    from petl.io.sources import MemorySource

    table = fromtext(MemorySource(b'hello\n'),
                     header=(name for name in ['text']))
    expected = [('text',), ('hello',)]
    eq_(expected, list(table))
    eq_(expected, list(table))


def test_fromregex_header_from_first_line():
    source = etl.MemorySource(b'name = score\nAlice = 4\nBob = 6\n')
    table = etl.fromregex(source, r'(\w+)\s*=\s*(\w+)')
    expected = [('name', 'score'), ('Alice', '4'), ('Bob', '6')]
    assert list(table) == expected
    assert list(table) == expected


def test_fromregex_explicit_fields():
    source = etl.MemorySource(b'Alice=4\nBob=6\n')
    fields = iter(['name', 'score'])
    pattern = re.compile(r'([a-z]+)=(\d+)', re.IGNORECASE)
    table = etl.fromregex(source, pattern, fields=fields)
    first = iter(table)
    assert next(first) == ('name', 'score')
    assert list(table) == [('name', 'score'), ('Alice', '4'), ('Bob', '6')]
    assert list(first) == [('Alice', '4'), ('Bob', '6')]


@pytest.mark.parametrize('fields', [[], ['name'], ['name', 'score', 'extra']])
def test_fromregex_mismatched_fields(fields):
    source = etl.MemorySource(b'Alice=4\n')
    with pytest.raises(ValueError, match='capturing group'):
        etl.fromregex(source, r'(\w+)=(\d+)', fields=iter(fields))


def test_fromregex_replace_header(tmp_path):
    path = tmp_path / 'scores.txt'
    path.write_bytes(b'Export\nName,Score\nAndr\xe9: 4\n')
    table = etl.fromregex(str(path), r'(.+): (\d+)', fields=['name', 'score'],
                          skip_first=2, encoding='latin-1')
    assert list(table) == [('name', 'score'), ('André', '4')]


def test_fromregex_nonmatching_line():
    from petl.transform.basics import TransformError

    source = etl.MemorySource(b'name=score\nAlice=4\ninvalid\n')
    rows = iter(etl.fromregex(source, r'(\w+)=(\w+)'))
    assert next(rows) == ('name', 'score')
    assert next(rows) == ('Alice', '4')
    with pytest.raises(TransformError, match='invalid'):
        next(rows)


@pytest.mark.parametrize('count, error', [(-1, ValueError), (0.0, TypeError)])
def test_fromregex_invalid_skip_first(count, error):
    with pytest.raises(error):
        etl.fromregex(etl.MemorySource(b''), r'(.*)', skip_first=count)


@pytest.mark.parametrize('prologue,epilogue', [('<rows>', '</rows>'),
                                             (None, 'done'), ('begin', None),
                                             ('BEGIN\n', 'END\n')])
def test_teetext_headerless(tmp_path, prologue, epilogue):
    path = tmp_path / 'export.txt'
    view = teetext(iter(()), str(path), encoding='ascii', template='{name}',
                   prologue=prologue, epilogue=epilogue)
    assert list(view) == []
    expected = (prologue or '') + (epilogue or '')
    assert path.read_bytes() == expected.replace('\n', os.linesep).encode('ascii')


def test_teetext_close_before_exhaustion(tmp_path):
    path = tmp_path / 'export.txt'
    rows = iter(teetext([('name',), ('Alice',), ('Bob',)], str(path),
                        encoding='ascii', template='{name};',
                        prologue='<rows>', epilogue='</rows>'))
    assert next(rows) == ('name',)
    assert next(rows) == ('Alice',)
    rows.close()
    assert path.read_bytes() == b'<rows>Alice;'


def test_fromtext_lineterminators():

    data = [b'foo,bar',
            b'a,1',
            b'b,2',
            b'c,2']

    expect = (('lines',),
              ('foo,bar',),
              ('a,1',),
              ('b,2',),
              ('c,2',))

    for lt in b'\r', b'\n', b'\r\n':
        f = NamedTemporaryFile(mode='wb', delete=False)
        f.write(lt.join(data))
        f.close()
        actual = fromtext(f.name, encoding='ascii')
        ieq(expect, actual)


def test_totext():

    # exercise function
    table = (('foo', 'bar'),
             ('a', 1),
             ('b', 2),
             ('c', 2))
    f = NamedTemporaryFile(delete=False)
    f.close()
    prologue = (
        "{| class='wikitable'\n"
        "|-\n"
        "! foo\n"
        "! bar\n"
    )
    template = (
        "|-\n"
        "| {foo}\n"
        "| {bar}\n"
    )
    epilogue = "|}\n"
    totext(table, f.name, encoding='ascii', template=template,
           prologue=prologue, epilogue=epilogue)

    # check what it did
    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = (
            "{| class='wikitable'\n"
            "|-\n"
            "! foo\n"
            "! bar\n"
            "|-\n"
            "| a\n"
            "| 1\n"
            "|-\n"
            "| b\n"
            "| 2\n"
            "|-\n"
            "| c\n"
            "| 2\n"
            "|}\n"
        )
        eq_(expect, actual)


def test_fromtext_gz():

    # initial data
    f = NamedTemporaryFile(delete=False)
    f.close()
    fn = f.name + '.gz'
    os.rename(f.name, fn)
    f = gzip.open(fn, 'wb')
    try:
        f.write(b'foo\tbar\n')
        f.write(b'a\t1\n')
        f.write(b'b\t2\n')
        f.write(b'c\t3\n')
    finally:
        f.close()

    actual = fromtext(fn, encoding='ascii')
    expect = (('lines',),
              ('foo\tbar',),
              ('a\t1',),
              ('b\t2',),
              ('c\t3',))
    ieq(expect, actual)
    ieq(expect, actual)  # verify can iterate twice


def test_totext_gz():

    # exercise function
    table = (('foo', 'bar'),
             ('a', 1),
             ('b', 2),
             ('c', 2))
    f = NamedTemporaryFile(delete=False)
    f.close()
    fn = f.name + '.gz'
    os.rename(f.name, fn)
    prologue = (
        "{| class='wikitable'\n"
        "|-\n"
        "! foo\n"
        "! bar\n"
    )
    template = (
        "|-\n"
        "| {foo}\n"
        "| {bar}\n"
    )
    epilogue = "|}\n"
    totext(table, fn, encoding='ascii', template=template, prologue=prologue,
           epilogue=epilogue)

    # check what it did
    o = gzip.open(fn, 'rb')
    try:
        actual = o.read()
        expect = (
            b"{| class='wikitable'\n"
            b"|-\n"
            b"! foo\n"
            b"! bar\n"
            b"|-\n"
            b"| a\n"
            b"| 1\n"
            b"|-\n"
            b"| b\n"
            b"| 2\n"
            b"|-\n"
            b"| c\n"
            b"| 2\n"
            b"|}\n"
        )
        eq_(expect, actual)
    finally:
        o.close()


def test_totext_headerless():
    table = []
    f = NamedTemporaryFile(delete=False)
    prologue = "-- START\n"
    template = "+ {f1}\n"
    epilogue = "-- END\n"
    totext(table, f.name, encoding='ascii', template=template,
           prologue=prologue, epilogue=epilogue)

    with io.open(f.name, mode='rt', encoding='ascii', newline='') as o:
        actual = o.read()
        expect = prologue + epilogue
        eq_(expect, actual)

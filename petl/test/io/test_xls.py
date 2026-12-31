from datetime import datetime, time
from tempfile import NamedTemporaryFile

import pytest

try:
    from unittest.mock import patch
except ImportError:
    from mock import patch

import petl as etl
from petl.io.xls import fromxls, toxls
from petl.test.helpers import ieq


def _get_test_xls():
    try:
        try:
            from importlib.resources import files
        except ImportError:  # Python < 3.9
            from importlib_resources import files
        return str(files('petl') / 'test/resources/test.xls')
    except:
        return None


try:
    import xlrd  # noqa: F401
    import xlwt  # noqa: F401
except ImportError as e:
    pytest.skip('SKIP xls tests: %s' % e, allow_module_level=True)
else:

    def test_fromxls():
        filename = _get_test_xls()
        if filename is None:
            return
        tbl = fromxls(filename, 'Sheet1')
        expect = (('foo', 'bar'),
                  ('A', 1),
                  ('B', 2),
                  ('C', 2),
                  ('é', datetime(2012, 1, 1)))
        ieq(expect, tbl)
        ieq(expect, tbl)

    def test_fromxls_nosheet():
        filename = _get_test_xls()
        if filename is None:
            return
        tbl = fromxls(filename)
        expect = (('foo', 'bar'),
                  ('A', 1),
                  ('B', 2),
                  ('C', 2),
                  ('é', datetime(2012, 1, 1)))
        ieq(expect, tbl)
        ieq(expect, tbl)

    def test_fromxls_milliseconds(tmp_path):
        filename = str(tmp_path / "dates.xls")
        book = xlwt.Workbook()
        sheet = book.add_sheet("Sheet1")
        date_style = xlwt.easyxf(num_format_str="YYYY-MM-DD HH:MM:SS.000")
        time_style = xlwt.easyxf(num_format_str="HH:MM:SS.000")
        day = 43832  # 2020-01-02 in the 1900 date system.
        fractional_time = (12 * 3600 + 0.6) / 86400

        # Write serials directly because xlwt drops fractions from Python values.
        sheet.write(0, 0, "datetime")
        sheet.write(0, 1, "time")
        sheet.write(0, 2, "whole second")
        sheet.write(1, 0, day + fractional_time, date_style)
        sheet.write(1, 1, fractional_time, time_style)
        sheet.write(1, 2, day + (12 * 3600 + 1) / 86400, date_style)
        book.save(filename)

        expect = (
            ("datetime", "time", "whole second"),
            (
                datetime(2020, 1, 2, 12, 0, 0, 600000),
                time(12, 0, 0, 600000),
                datetime(2020, 1, 2, 12, 0, 1),
            ),
        )
        ieq(expect, fromxls(filename, "Sheet1"))

    @pytest.mark.parametrize("dates_1904", [False, True])
    def test_fromxls_time_just_before_midnight(tmp_path, dates_1904):
        filename = str(tmp_path / "times.xls")
        book = xlwt.Workbook()
        book.dates_1904 = dates_1904
        sheet = book.add_sheet("Sheet1")
        sheet.write(0, 0, "time")
        style = xlwt.easyxf(num_format_str="HH:MM:SS.000")
        sheet.write(1, 0, (24 * 3600 - 0.4) / 86400, style)
        book.save(filename)

        expect = (("time",), (time(23, 59, 59, 600000),))
        ieq(expect, fromxls(filename, "Sheet1"))

    @pytest.mark.parametrize(
        "serial, error",
        [
            (-0.5, "XLDateNegative"),
            # 1900-02-29, a day which only exists in Excel, at 23:59:59.600
            (60 + (24 * 3600 - 0.4) / 86400, "XLDateAmbiguous"),
        ],
    )
    def test_fromxls_invalid_date(tmp_path, serial, error):
        filename = str(tmp_path / "dates.xls")
        book = xlwt.Workbook()
        sheet = book.add_sheet("Sheet1")
        sheet.write(0, 0, "datetime")
        style = xlwt.easyxf(num_format_str="YYYY-MM-DD HH:MM:SS.000")
        sheet.write(1, 0, serial, style)
        book.save(filename)

        with pytest.raises(getattr(xlrd.xldate, error)) as excinfo:
            list(fromxls(filename, "Sheet1"))
        assert excinfo.value.args == (serial,)

    def test_fromxls_use_view():
        filename = _get_test_xls()
        if filename is None:
            return
        tbl = fromxls(filename, 'Sheet1', use_view=False)
        expect = (('foo', 'bar'),
                  ('A', 1),
                  ('B', 2),
                  ('C', 2),
                  ('é', 40909.0))
        ieq(expect, tbl)
        ieq(expect, tbl)

    def test_toxls():
        expect = (('foo', 'bar'),
                  ('A', 1),
                  ('B', 2),
                  ('C', 2))
        f = NamedTemporaryFile(delete=False)
        f.close()
        toxls(expect, f.name, 'Sheet1')
        actual = fromxls(f.name, 'Sheet1')
        ieq(expect, actual)
        ieq(expect, actual)

    def test_toxls_headerless():
        expect = []
        f = NamedTemporaryFile(delete=False)
        f.close()
        toxls(expect, f.name, 'Sheet1')
        actual = fromxls(f.name, 'Sheet1')
        ieq(expect, actual)
        ieq(expect, actual)

    def test_toxls_date():
        expect = (('foo', 'bar'),
                  ('é', datetime(2012, 1, 1)),
                  ('éé', datetime(2013, 2, 22)))
        f = NamedTemporaryFile(delete=False)
        f.close()
        toxls(expect, f.name, 'Sheet1',
              styles={'bar': xlwt.easyxf(num_format_str='DD/MM/YYYY')})
        actual = fromxls(f.name, 'Sheet1')
        ieq(expect, actual)

    def test_integration():
        expect = (('foo', 'bar'),
                  ('A', 1),
                  ('B', 2),
                  ('C', 2))
        f = NamedTemporaryFile(delete=False)
        f.close()
        etl.wrap(expect).toxls(f.name, 'Sheet1')
        actual = etl.fromxls(f.name, 'Sheet1')
        ieq(expect, actual)
        ieq(expect, actual)

    def test_passing_kwargs_to_xlutils_view():
        filename = _get_test_xls()
        if filename is None:
            return

        from petl.io.xlutils_view import View
        org_init = View.__init__

        def wrapper(self, *args, **kwargs):
            assert "ignore_workbook_corruption" in kwargs
            return org_init(self, *args, **kwargs)

        with patch("petl.io.xlutils_view.View.__init__", wrapper):
            tbl = fromxls(filename, 'Sheet1', use_view=True, ignore_workbook_corruption=True)
            expect = (('foo', 'bar'),
                      ('A', 1),
                      ('B', 2),
                      ('C', 2),
                      ('é', datetime(2012, 1, 1)))
            ieq(expect, tbl)
            ieq(expect, tbl)

import pytest

import petl as etl
from petl.errors import FieldSelectionError


@pytest.mark.parametrize('append', [False, True])
@pytest.mark.parametrize('selector', [-1, [-1], (-1,)])
def test_standardize_negative_selector_matches_named_ragged_column(append, selector):
    table = [('id', 'value'), ('a', 10), ('b', 20, 1000), ('c', 30), ('d',)]
    kwargs = {'newfields': 'z'} if append else {}
    expected = list(etl.standardize(table, 'value', **kwargs))
    assert list(etl.standardize(table, selector, **kwargs)) == expected
    z = [row[2] if append else row[1] for row in expected[1:4]]
    assert z == pytest.approx([-1.224744871391589, 0.0, 1.224744871391589])
    assert expected[2][1:] == ((20, 0.0, 1000) if append else (0.0, 1000))
    assert expected[-1] == (('d', None, None) if append else ('d',))


@pytest.mark.parametrize('append', [False, True])
def test_standardize_mixed_negative_selectors_use_header_positions(append):
    table = [('a', 'b', 'note'), (10, 100, 'x'), (20, 200, 'y', 900),
             (30, 300), ()]
    kwargs = {'newfields': ['za', 'zb']} if append else {}
    assert list(etl.standardize(table, [-3, 'b'], **kwargs)) == list(
        etl.standardize(table, ['a', 'b'], **kwargs))


@pytest.mark.parametrize('selector', [-3, [-1, -3]])
def test_standardize_rejects_negative_selector_outside_header(selector):
    with pytest.raises(FieldSelectionError) as exc:
        list(etl.standardize([('a', 'b'), (10, 20, 30)], selector))
    assert exc.value.value == -3

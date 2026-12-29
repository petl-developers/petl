from decimal import Decimal

import pytest

import petl as etl

pytest.importorskip('fastavro')


@pytest.mark.parametrize('values', [[12, None, 24], [None, 'alpha'], [None],
                                  [Decimal('1.25'), None, Decimal('2.5')],
                                  [[12, None], None, [24]]])
def test_inferred_array_items_round_trip_nulls(tmp_path, values):
    path = str(tmp_path / 'arrays.avro')
    table = [('values',), (values,)]
    etl.toavro(table, path)
    assert list(etl.fromavro(path)) == table


def test_null_item_support_survives_later_nonnull_samples(tmp_path):
    path = str(tmp_path / 'arrays.avro')
    table = [('values',), ([12, None],), ([24, 36],)]
    etl.toavro(table, path)
    assert list(etl.fromavro(path)) == table


def test_regular_and_empty_arrays_keep_their_values(tmp_path):
    path = str(tmp_path / 'arrays.avro')
    table = [('values',), ([],), ([12, 24],)]
    etl.toavro(table, path)
    assert list(etl.fromavro(path)) == table


@pytest.mark.parametrize(
    'values',
    [
        [[12, 24], []],
        [[12, 24], [None]],
        [[12, 24], [], None],
        [None, [12, 24], []],
        [[Decimal('1.25')], [], [Decimal('250.5')], []],
        [[[12], []]],
        [[[12]], [[]], [[None]]],
        [[[]], [[12], []], []],
        [[], [[12]], []],
        [{'items': [12]}, {'items': []}],
        [{'items': [[12]]}, {'items': [[], None]}],
    ],
)
def test_arrays_without_values_keep_the_known_item_type(tmp_path, values):
    path = str(tmp_path / 'arrays.avro')
    table = [('values',)] + [(value,) for value in values]
    etl.toavro(table, path)
    assert list(etl.fromavro(path)) == table


@pytest.mark.parametrize(
    'values', [[[], [None], ['alpha']], [[[]], [[None], []], [['alpha']]]]
)
def test_array_items_default_to_string_when_never_sampled(tmp_path, values):
    path = str(tmp_path / 'arrays.avro')
    table = [('values',)] + [(value,) for value in values]
    etl.toavro(table, path, sample=2)
    assert list(etl.fromavro(path)) == table

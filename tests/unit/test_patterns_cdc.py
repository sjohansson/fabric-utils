"""Unit tests for fabric_utils.patterns.cdc that need no Spark session."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from fabric_utils.patterns import cdc

ON = {'properties': '{"delta.enableChangeDataFeed":"true"}'}
OFF = {'properties': '{"delta.enableChangeDataFeed":"false"}'}
# Delta 4.2 records UNSET with a JSON list under 'properties' (checked on local Spark); older builds used 'propKeys'.
UNSET = {'ifExists': 'true', 'properties': '["delta.enableChangeDataFeed"]'}


@pytest.mark.parametrize(
    ('operation', 'parameters', 'expected'),
    [
        ('SET TBLPROPERTIES', ON, True),
        ('SET TBLPROPERTIES', {'properties': '{"delta.enableChangeDataFeed":"TRUE"}'}, True),
        ('SET TBLPROPERTIES', OFF, False),
        ('SET TBLPROPERTIES', {'properties': '{"delta.appendOnly":"true"}'}, None),
        ('UNSET TBLPROPERTIES', UNSET, False),
        ('UNSET TBLPROPERTIES', {'propKeys': '["delta.appendOnly"]'}, None),
        ('UNSET TBLPROPERTIES', {'propKeys': '["delta.enableChangeDataFeed"]'}, False),
        ('CREATE TABLE AS SELECT', {'properties': '{"delta.enableDeletionVectors":"true"}'}, False),
        ('CREATE TABLE', ON, True),
        ('CREATE TABLE', {'properties': '{}'}, False),
        ('CREATE OR REPLACE TABLE AS SELECT', {'properties': '{}'}, False),
        ('WRITE', {'mode': 'Append'}, None),
        ('MERGE', {}, None),
        ('SET TBLPROPERTIES', {'properties': 'not json'}, None),
    ],
)
def test_property_change(operation, parameters, expected):
    assert cdc._property_change(operation, parameters) is expected


def test_feed_start_is_the_commit_that_turned_it_on():
    history = [
        (0, 'CREATE TABLE', {'properties': '{}'}),
        (1, 'WRITE', {}),
        (2, 'SET TBLPROPERTIES', ON),
        (3, 'WRITE', {}),
    ]
    assert cdc._feed_start_from_history(history) == (2, True)


def test_feed_start_follows_the_latest_period_on():
    history = [
        (0, 'CREATE TABLE', ON),
        (1, 'WRITE', {}),
        (2, 'UNSET TBLPROPERTIES', UNSET),
        (3, 'WRITE', {}),
        (4, 'SET TBLPROPERTIES', ON),
    ]
    assert cdc._feed_start_from_history(reversed(history)) == (4, True)


def test_feed_start_ignores_a_second_set_while_on():
    history = [(0, 'CREATE TABLE', ON), (1, 'SET TBLPROPERTIES', ON)]
    assert cdc._feed_start_from_history(history) == (0, True)


def test_feed_start_before_retained_history_is_the_oldest_version():
    history = [(7, 'WRITE', {}), (8, 'MERGE', {})]
    assert cdc._feed_start_from_history(history) == (7, False)


def test_feed_start_prefers_a_retained_enable_over_the_oldest_version():
    # The history cannot show that the feed was on at version 7, so reading starts at the commit that set it.
    history = [(7, 'WRITE', {}), (8, 'WRITE', {}), (9, 'SET TBLPROPERTIES', ON), (10, 'WRITE', {})]
    assert cdc._feed_start_from_history(history) == (9, True)


def test_feed_start_is_none_when_history_ends_off():
    assert cdc._feed_start_from_history([(0, 'CREATE TABLE', ON), (1, 'SET TBLPROPERTIES', OFF)]) == (None, False)
    assert cdc._feed_start_from_history([]) == (None, False)


@pytest.mark.parametrize(('value', 'expected'), [(None, None), (0, 0), (12, 12), ('12', 12), (' 3 ', 3)])
def test_parse_version_accepts(value, expected):
    assert cdc._parse_version('after', value) == expected


@pytest.mark.parametrize('value', [-1, '-1', 'x', '1.5', 1.0, True, '2026-01-01T00:00:00+00:00', ''])
def test_parse_version_rejects(value):
    with pytest.raises(ValueError, match='after'):
        cdc._parse_version('after', value)


def test_version_window_rejects_invalid_after_without_touching_spark():
    spark = MagicMock()
    res = cdc.version_window(spark, 'silver.t', after='2026-01-01')
    assert not res.success
    assert 'after' in (res.error_message or '')
    spark.sql.assert_not_called()


def test_read_changes_rejects_two_starts():
    with pytest.raises(ValueError, match='not both'):
        cdc.read_changes(MagicMock(), 'silver.t', from_version=1, from_timestamp='2025-01-01')


def test_read_changes_rejects_invalid_version():
    with pytest.raises(ValueError, match='to_version'):
        cdc.read_changes(MagicMock(), 'silver.t', from_version=1, to_version=-2)


@pytest.mark.parametrize(('keys', 'match'), [('id', 'list of column names'), ([], 'at least one key')])
def test_apply_changes_rejects_bad_keys(keys, match):
    res = cdc.apply_changes(MagicMock(), MagicMock(), 'silver.t', keys=keys, counts=None)
    assert not res.success
    assert match in (res.error_message or '')


def test_apply_changes_rejects_bad_retries():
    res = cdc.apply_changes(MagicMock(), MagicMock(), 'silver.t', keys=['id'], retries=-1, counts=None)
    assert not res.success
    assert 'retries' in (res.error_message or '')


def test_a_dot_inside_a_quoted_part_reaches_sql_as_one_part():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [('delta.enableChangeDataFeed', 'false')]
    cdc.enable_cdf(spark, 'lh.dbo.`odd.name`')
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert statements[0] == 'SHOW TBLPROPERTIES `lh`.`dbo`.`odd.name`'
    assert statements[1] == 'ALTER TABLE `lh`.`dbo`.`odd.name` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)'

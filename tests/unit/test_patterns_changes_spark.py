"""Spark tests for fabric_utils.patterns.changes."""

from __future__ import annotations

import pytest

from fabric_utils.metadata_conventions import DEFAULT_CONFIG as CFG
from fabric_utils.patterns import hashing
from fabric_utils.patterns.changes import detect_changes

pytestmark = pytest.mark.spark

SCHEMA = 'id int, name string'
INSERT, UPDATE, DELETE, UNCHANGED = (
    CFG.change_type_insert,
    CFG.change_type_update,
    CFG.change_type_delete,
    CFG.change_type_unchanged,
)


def _tags(df, key='id', value='name'):
    return {r[key]: (r[value], r[CFG.row_change_type]) for r in df.collect()}


def test_each_change_type(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (2, 'b'), (3, 'c')], SCHEMA)
    inc = spark_session.createDataFrame([(1, 'a'), (2, 'B'), (4, 'd')], SCHEMA)
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert _tags(out) == {1: ('a', UNCHANGED), 2: ('B', UPDATE), 3: ('c', DELETE), 4: ('d', INSERT)}


def test_defaults_drop_unchanged_and_flags_control_deletes(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (3, 'c')], SCHEMA)
    inc = spark_session.createDataFrame([(1, 'a'), (4, 'd')], SCHEMA)
    assert set(_tags(detect_changes(inc, cur, keys=['id']))) == {3, 4}
    assert set(_tags(detect_changes(inc, cur, keys=['id'], detect_deletes=False))) == {4}


def test_null_attribute_change_is_an_update_and_keeps_null(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (2, None)], SCHEMA)
    inc = spark_session.createDataFrame([(1, None), (2, None)], SCHEMA)
    assert _tags(detect_changes(inc, cur, keys=['id'])) == {1: (None, UPDATE)}


def test_null_key_matches_null_key(spark_session):
    cur = spark_session.createDataFrame([(None, 'a')], SCHEMA)
    inc = spark_session.createDataFrame([(None, 'a')], SCHEMA)
    assert detect_changes(inc, cur, keys=['id']).count() == 0


def test_duplicate_keys_raise_and_name_the_side(spark_session):
    one = spark_session.createDataFrame([(1, 'a')], SCHEMA)
    dup = spark_session.createDataFrame([(1, 'a'), (1, 'b')], SCHEMA)
    with pytest.raises(ValueError, match='incoming frame'):
        detect_changes(dup, one, keys=['id'])
    with pytest.raises(ValueError, match='current frame'):
        detect_changes(one, dup, keys=['id'])
    with pytest.raises(ValueError, match='current and incoming'):
        detect_changes(dup, dup, keys=['id'])


def test_duplicate_null_keys_raise(spark_session):
    """NULL key parts group together, as they match together in the join."""
    one = spark_session.createDataFrame([(None, 'a')], SCHEMA)
    dup = spark_session.createDataFrame([(None, 'a'), (None, 'b')], SCHEMA)
    with pytest.raises(ValueError, match='incoming frame'):
        detect_changes(dup, one, keys=['id'])


def test_validate_unique_false_skips_the_check(spark_session):
    """Regression: callers with known-unique keys can skip the duplicate-key job."""
    one = spark_session.createDataFrame([(1, 'a')], SCHEMA)
    dup = spark_session.createDataFrame([(1, 'a'), (1, 'b')], SCHEMA)
    out = detect_changes(dup, one, keys=['id'], validate_unique=False, include_unchanged=True)
    assert sorted(r[CFG.row_change_type] for r in out.collect()) == sorted([UNCHANGED, UPDATE])


def test_null_stored_checksum_is_an_update_not_an_insert_and_delete(spark_session):
    """Regression: the draft told the sides apart by the checksum, so a NULL one split a key into insert + delete."""
    schema = f'id int, name string, {CFG.row_checksum} string'
    cur = spark_session.createDataFrame([(1, 'a', None), (2, 'b', 'h2')], schema)
    inc = spark_session.createDataFrame([(1, 'a', 'h1'), (2, 'b', 'h2')], schema)
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert _tags(out) == {1: ('a', UPDATE), 2: ('b', UNCHANGED)}


def test_stored_checksums_are_compared_when_both_sides_have_them(spark_session):
    """The values are equal but the stored checksums differ: the stored ones decide."""
    schema = f'id int, name string, {CFG.row_checksum} string'
    cur = spark_session.createDataFrame([(1, 'a', 'old')], schema)
    inc = spark_session.createDataFrame([(1, 'a', 'new')], schema)
    assert _tags(detect_changes(inc, cur, keys=['id'])) == {1: ('a', UPDATE)}


def test_extra_columns_in_current_are_not_a_change(spark_session):
    """Regression: the draft hashed each side over its own columns, so a dimension's extra columns were updates."""
    cur = spark_session.createDataFrame(
        [(1, 'a', 'north', True), (2, 'b', 'south', True)],
        f'id int, name string, region string, {CFG.row_is_current} boolean',
    )
    inc = spark_session.createDataFrame([(1, 'a'), (2, 'B')], SCHEMA)
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert _tags(out) == {1: ('a', UNCHANGED), 2: ('B', UPDATE)}
    assert out.columns == ['id', 'name', CFG.row_checksum, CFG.row_change_type]


def test_column_missing_from_current_counts_as_null(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (2, 'b'), (3, 'c')], SCHEMA)
    inc = spark_session.createDataFrame([(1, 'a', None), (2, 'b', 'gold')], 'id int, name string, tier string')
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert _tags(out, value='tier') == {1: (None, UNCHANGED), 2: ('gold', UPDATE), 3: (None, DELETE)}


def test_fresh_checksum_matches_with_row_hash_and_deletes_carry_current_values(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (3, 'c')], SCHEMA)
    inc = spark_session.createDataFrame([(1, 'A')], SCHEMA)
    out = {r['id']: r for r in detect_changes(inc, cur, keys=['id']).collect()}
    hashed = hashing.with_row_hash(inc.filter('id = 1').unionByName(cur.filter('id = 3')))
    expected = {r['id']: r[CFG.row_checksum] for r in hashed.collect()}
    assert out[1][CFG.row_checksum] == expected[1]
    assert (out[3]['name'], out[3][CFG.row_checksum]) == ('c', expected[3])


def test_column_names_match_case_insensitively(spark_session):
    cur = spark_session.createDataFrame([(1, 'a'), (2, 'b')], 'ID int, Name string')
    inc = spark_session.createDataFrame([(1, 'a'), (3, 'c')], SCHEMA)
    out = detect_changes(inc, cur, keys=['Id'], include_unchanged=True)
    assert _tags(out) == {1: ('a', UNCHANGED), 2: ('b', DELETE), 3: ('c', INSERT)}


def test_existing_change_type_column_is_replaced(spark_session):
    inc = spark_session.createDataFrame([(1, 'a', 'X')], f'id int, name string, {CFG.row_change_type} string')
    cur = spark_session.createDataFrame([(1, 'a', 'Y')], f'id int, name string, {CFG.row_change_type} string')
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert out.columns.count(CFG.row_change_type) == 1
    assert _tags(out) == {1: ('a', UNCHANGED)}


def test_composite_key_with_a_dot_in_a_column_name(spark_session):
    schema = '`a.b` int, k2 string, name string'
    cur = spark_session.createDataFrame([(1, 'x', 'a'), (1, 'y', 'b')], schema)
    inc = spark_session.createDataFrame([(1, 'x', 'A'), (1, 'y', 'b')], schema)
    out = detect_changes(inc, cur, keys=['a.b', 'k2'])
    assert [(r['a.b'], r['k2'], r[CFG.row_change_type]) for r in out.collect()] == [(1, 'x', UPDATE)]


def test_custom_change_type_name_with_a_dot(spark_session):
    """Regression: the final filter used an unquoted F.col, so a dotted name did not resolve."""
    cfg = CFG.replace(row_change_type='audit.change')
    cur = spark_session.createDataFrame([(1, 'a'), (2, 'b')], SCHEMA)
    inc = spark_session.createDataFrame([(1, 'a'), (2, 'B')], SCHEMA)
    out = detect_changes(inc, cur, keys=['id'], config=cfg)
    assert [(r['id'], r['audit.change']) for r in out.collect()] == [(2, UPDATE)]


def test_keys_named_like_the_internal_count_column(spark_session):
    """Regression: a key named like the duplicate check's count alias made the filter ambiguous."""
    schema = '__chg_n int, n int, k0 int, name string'
    one = spark_session.createDataFrame([(1, 1, 1, 'a')], schema)
    dup = spark_session.createDataFrame([(1, 1, 1, 'a'), (1, 1, 1, 'b')], schema)
    keys = ['__chg_n', 'n', 'k0']
    assert detect_changes(one, one, keys=keys).count() == 0
    with pytest.raises(ValueError, match='incoming frame'):
        detect_changes(dup, one, keys=keys)


def test_business_columns_named_like_internal_columns(spark_session):
    """Regression: a column named ``__chg_hash`` or ``__chg_present`` collided with the markers."""
    names = ['__chg_hash', '__chg_present', 'i0', 'ih', 'ip', 'c0', 'ch', 'cp']
    schema = 'id int, ' + ', '.join(f'{n} string' for n in names)
    cur = spark_session.createDataFrame([(1, *['a'] * 8), (2, *['b'] * 8)], schema)
    inc = spark_session.createDataFrame([(1, *['a'] * 8), (2, *['B'] * 8), (3, *['c'] * 8)], schema)
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert _tags(out, value='ch') == {1: ('a', UNCHANGED), 2: ('B', UPDATE), 3: ('c', INSERT)}
    assert out.columns == ['id', *names, CFG.row_checksum, CFG.row_change_type]


def test_column_name_with_a_backtick_and_no_stored_checksums(spark_session):
    """Regression: the fresh hash failed on a name with a backtick (``hashing`` did not escape it)."""
    schema = 'id int, `a``b` string'
    cur = spark_session.createDataFrame([(1, 'x'), (2, 'y')], schema)
    inc = spark_session.createDataFrame([(1, 'x'), (2, 'Y')], schema)
    assert _tags(detect_changes(inc, cur, keys=['id']), value='a`b') == {2: ('Y', UPDATE)}


def test_current_is_cast_to_the_incoming_types(spark_session):
    """Regression: DECIMAL(10,2) against DECIMAL(10,1) returned 1.00 with the checksum of 1.0."""
    cur = spark_session.sql(
        'SELECT * FROM VALUES (1, CAST(1.0 AS DECIMAL(10,2))), (2, CAST(2.0 AS DECIMAL(10,2))) AS t(id, amount)'
    )
    inc = spark_session.sql('SELECT * FROM VALUES (1, CAST(1.0 AS DECIMAL(10,1))) AS t(id, amount)')
    out = detect_changes(inc, cur, keys=['id'], include_unchanged=True)
    assert dict(out.dtypes)['amount'] == 'decimal(10,1)'
    assert {r['id']: r[CFG.row_change_type] for r in out.collect()} == {1: UNCHANGED, 2: DELETE}
    rehashed = hashing.with_row_hash(out.drop(CFG.row_checksum, CFG.row_change_type))
    assert sorted(r[CFG.row_checksum] for r in out.collect()) == sorted(r[CFG.row_checksum] for r in rehashed.collect())

"""Unit tests for fabric_utils.patterns.changes that need no Spark session (Spark tests: test_patterns_changes_spark.py)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from fabric_utils.patterns import changes as c


def _frame(*columns: str) -> SimpleNamespace:
    return SimpleNamespace(columns=list(columns))


def test_keys_must_be_a_non_empty_list():
    with pytest.raises(ValueError, match='at least one key'):
        c._check_keys([])
    with pytest.raises(ValueError, match=r"pass \['id'\]"):
        c._check_keys('id')
    assert c._check_keys(('a', 'b')) == ['a', 'b']


def test_resolve_matches_case_insensitively_and_returns_actual_names():
    assert c._resolve('current', ['ID', 'Name'], ['id', 'name']) == ['ID', 'Name']


def test_resolve_names_the_side_and_the_missing_column():
    with pytest.raises(ValueError, match=r"current frame is missing column\(s\) \['nope'\]"):
        c._resolve('current', ['id'], ['nope'])


def test_missing_key_fails_before_any_spark_work():
    """Argument errors raise before a Spark job: the fake frames have no Spark methods at all."""
    with pytest.raises(ValueError, match='incoming'):
        c.detect_changes(_frame('id'), _frame('id'), keys=['nope'])  # type: ignore[arg-type]
    with pytest.raises(ValueError, match='current'):
        c.detect_changes(_frame('id', 'k'), _frame('id'), keys=['k'])  # type: ignore[arg-type]


def test_detect_changes_is_exported():
    from fabric_utils import patterns

    assert patterns.detect_changes is c.detect_changes
    assert 'detect_changes' in patterns.__all__


def test_change_type_column_cannot_be_a_key():
    with pytest.raises(ValueError, match='cannot be a key'):
        c.detect_changes(_frame('id', '__change_type'), _frame('id', '__change_type'), keys=['__change_type'])  # type: ignore[arg-type]

"""Tests for patterns/__init__.py — lazy imports smoke test."""

from __future__ import annotations


def _ruff_sort_key(name: str) -> tuple[int, str]:
    """Order used by ruff RUF022: SCREAMING_CASE constants, then CamelCase classes, then the rest."""
    if name.isupper():
        return (0, name)
    if name[:1].isupper():
        return (1, name)
    return (2, name)


class TestPatternsPackage:
    """Verify patterns package lazy imports."""

    def test_import_hashing_and_transform_helpers(self):
        from fabric_utils.patterns import calculate_row_checksum, canonical_text_expr, with_row_hash

        assert calculate_row_checksum is not None
        assert canonical_text_expr is not None
        assert with_row_hash is not None

    def test_all_is_sorted(self):
        from fabric_utils import patterns

        assert patterns.__all__ == sorted(patterns.__all__, key=_ruff_sort_key)

    def test_all_matches_lazy_attrs(self):
        from fabric_utils import patterns

        assert set(patterns.__all__) == set(patterns._LAZY_ATTRS)

    def test_bad_attr_raises(self):
        import pytest

        from fabric_utils import patterns

        with pytest.raises(AttributeError):
            _ = patterns.nonexistent_thing

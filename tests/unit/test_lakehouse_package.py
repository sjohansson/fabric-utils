"""Lakehouse package import hygiene."""

from __future__ import annotations


def test_lakehouse_package_all_in_sync():
    import fabric_utils.lakehouse as lakehouse

    assert set(lakehouse.__all__) == set(lakehouse._LAZY_ATTRS)
    for name in lakehouse.__all__:
        assert getattr(lakehouse, name) is not None

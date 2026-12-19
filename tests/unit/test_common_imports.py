"""Tests for fabric_utils.common_imports — verify all expected symbols are exported."""

from __future__ import annotations


def test_all_exports_are_resolvable():
    """Every name in __all__ should be importable from the module."""
    from fabric_utils import common_imports

    for name in common_imports.__all__:
        assert hasattr(common_imports, name), f'{name} listed in __all__ but not found on module'


def test_key_aliases():
    """Verify the critical PySpark aliases are present."""
    from fabric_utils.common_imports import F, T, W

    # F should be pyspark.sql.functions
    assert hasattr(F, 'col')
    assert hasattr(F, 'lit')
    # T should be pyspark.sql.types
    assert hasattr(T, 'StringType')
    # W should be pyspark.sql.window
    assert hasattr(W, 'Window')


def test_stdlib_imports():
    """Verify standard library re-exports."""
    from fabric_utils.common_imports import base64, dt, json, math, os, re, time

    assert hasattr(base64, 'b64encode')
    assert hasattr(dt, 'datetime')
    assert hasattr(json, 'dumps')
    assert hasattr(math, 'floor')
    assert hasattr(os, 'environ')
    assert hasattr(re, 'compile')
    assert hasattr(time, 'sleep')


def test_spark_free_all_drops_exactly_the_spark_names():
    """The unrolled __all__.remove calls must stay in step with SPARK_NAMES."""
    import ast
    from pathlib import Path

    from fabric_utils import common_imports

    tree = ast.parse(Path(common_imports.__file__).read_text(encoding='utf-8'))
    removed = {
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == 'remove'
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == '__all__'
        and isinstance(node.args[0], ast.Constant)
    }
    assert removed == set(common_imports.SPARK_NAMES)

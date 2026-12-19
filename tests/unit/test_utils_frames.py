from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

import pytest

from fabric_utils.utils.frames import create_safe_column_name, create_safe_column_names

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


@dataclass
class DummyDataFrame:
    columns: list[str]
    history: list[tuple[str, str]] = field(default_factory=list)

    def toDF(self, *columns: str):
        return DummyDataFrame(list(columns), list(self.history))


def test_create_safe_column_name_sanitizes_characters_and_digits():
    assert create_safe_column_name('customer-name') == 'customer_name'
    # Trailing underscores from replacements are trimmed in new behavior
    assert create_safe_column_name('total.value$') == 'total_value'
    assert create_safe_column_name('1bad.column') == 'col1bad_column'


def test_create_safe_column_name_trims_and_collapses_underscores():
    # Leading/trailing whitespace trimmed, punctuation replaced, multiple underscores collapsed
    assert create_safe_column_name('  my  column () name   ') == 'my_column_name'


def test_create_safe_column_name_preserves_metadata_prefix():
    assert create_safe_column_name('__row_checksum') == '__row_checksum'


def test_create_safe_column_name_no_col_after_technical_prefix():
    """Regression: ``__2024_total`` became ``__col2024_total``."""
    assert create_safe_column_name('__2024_total') == '__2024_total'


def test_create_safe_column_name_rejects_empty_sanitized_name():
    with pytest.raises(ValueError, match='contains no characters'):
        create_safe_column_name('()')


def test_create_safe_column_names_batch_rename():
    df = DummyDataFrame(['Name ', 'Order#', 'age'])
    sanitized = create_safe_column_names(cast('DataFrame', df))
    assert sanitized.columns == ['Name', 'Order', 'age']


def test_create_safe_column_names_detects_duplicates():
    # These all sanitize to 'A_B' and should trigger duplicate detection
    df = DummyDataFrame(['A B', 'A-B', 'A_B'])
    with pytest.raises(ValueError) as excinfo:
        _ = create_safe_column_names(cast('DataFrame', df))
    msg = str(excinfo.value)
    assert 'Duplicate column names detected' in msg
    assert "'A_B'" in msg


def test_create_safe_column_names_detects_case_insensitive_duplicates():
    with pytest.raises(ValueError, match='Duplicate column names detected'):
        create_safe_column_names(cast('DataFrame', DummyDataFrame(['ID', 'id'])))


def test_get_duplicate_columns_returns_original_case_variants():
    from fabric_utils.utils.frames import get_duplicate_columns

    assert get_duplicate_columns(cast('DataFrame', DummyDataFrame(['ID', 'id', 'value']))) == ['ID', 'id']

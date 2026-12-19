from __future__ import annotations

from fabric_utils.utils.strings import coalesce_str, slugify


def test_slugify_basic_and_empty():
    assert slugify('Hello, World!') == 'hello-world'
    assert slugify(None) == ''  # type: ignore[arg-type]


def test_slugify_preserves_case_and_normalizes_accents():
    assert slugify('Hello World', lower=False) == 'Hello-World'
    assert slugify('Café Ünï') == 'cafe-uni'


def test_coalesce_str_picks_first_non_empty():
    assert coalesce_str(' ', None, 'abc', default='x') == 'abc'
    assert coalesce_str(None, '', default='x') == 'x'


def test_slugify_dash_is_literal():
    """Regression: ``dash`` was used as a regex replacement template, so a backslash raised ``re.error``."""
    assert slugify('a b', dash='\\') == 'a\\b'
    assert slugify('a b', dash=r'\1') == r'a\1b'


def test_slugify_maps_letters_nfkd_does_not_decompose():
    assert slugify('Straße', dash='_') == 'strasse'
    assert slugify('Ærø Łódź', lower=False) == 'AEro-Lodz'

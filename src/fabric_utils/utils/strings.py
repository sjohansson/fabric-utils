"""String helpers for slug creation and simple coalescing."""

from __future__ import annotations

import re
import unicodedata

__all__ = ['coalesce_str', 'slugify']

_slug_rx_lower = re.compile(r'[^a-z0-9]+')
_slug_rx_any = re.compile(r'[^A-Za-z0-9]+')

# Letters that NFKD does not decompose into ASCII base letters.
_LIGATURES = str.maketrans(
    {
        'ß': 'ss',
        'ẞ': 'SS',
        'Æ': 'AE',
        'æ': 'ae',
        'Ø': 'O',
        'ø': 'o',
        'Œ': 'OE',
        'œ': 'oe',
        'Ł': 'L',
        'ł': 'l',
        'Đ': 'D',
        'đ': 'd',
    }
)


def slugify(s: str | None, *, lower: bool = True, dash: str = '-') -> str:
    """Turn free text into a safe name for files, tables or URLs, using lowercase and a separator.

    Parameters
    ----------
    s : str | None
        Input string (``None`` returns an empty string).
    lower : bool
        Lowercase the input before slugifying.
    dash : str
        Replacement for non-alphanumeric runs, inserted literally (backslashes
        are not treated as regex escapes).

    Returns
    -------
    str
        A sanitized slug string.

    Examples
    --------
    >>> slugify('Sales Q1: Zürich & Köln')
    'sales-q1-zurich-koln'
    >>> slugify('Daily Load', lower=False, dash='_')
    'Daily_Load'
    >>> slugify('Straße Ærø')
    'strasse-aero'
    >>> slugify(None)
    ''
    """
    if s is None:
        return ''
    text = unicodedata.normalize('NFKD', s.translate(_LIGATURES))
    text = ''.join(char for char in text if not unicodedata.combining(char))
    if lower:
        text = text.lower()
    regex = _slug_rx_lower if lower else _slug_rx_any
    return regex.sub(lambda _match: dash, text).strip(dash)


def coalesce_str(*vals: str | None, default: str = '') -> str:
    """Pick the first usable value from several candidates, for example a parameter with fallbacks.

    Parameters
    ----------
    *vals : str | None
        Candidate string values.
    default : str
        Fallback when all inputs are empty/null/whitespace.

    Returns
    -------
    str
        The first value that is not ``None`` and not blank, returned as given
        (untrimmed), or ``default``.

    Examples
    --------
    >>> coalesce_str(None, '  ', 'sales', 'other')
    'sales'
    >>> coalesce_str(None, '', default='n/a')
    'n/a'
    """
    for v in vals:
        if v is not None and str(v).strip() != '':
            return str(v)
    return default

"""Extract and validate sections of ``CHANGELOG.md`` (Keep a Changelog format).

Usage
-----
Print the notes for a released version (exit 1 when the section is missing or empty)::

    python scripts/changelog_section.py extract 1.2.0 > release-notes.md
    python scripts/changelog_section.py extract v1.2.0 --output release-notes.md

Check the ``[Unreleased]`` section (exit 1 when the heading is missing, or when it is
empty unless ``--allow-empty`` is given, in which case a warning is printed instead)::

    python scripts/changelog_section.py check-unreleased
    python scripts/changelog_section.py check-unreleased --allow-empty

Only the standard library is used so the script runs on any CI runner.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

__all__ = ['extract_section', 'is_empty_section', 'main', 'normalise_version', 'parse_sections']

_HEADING_RE = re.compile(r'^## \[(?P<name>[^\]]+)\].*$')
_HTML_COMMENT_RE = re.compile(r'<!--.*?-->', re.DOTALL)
DEFAULT_CHANGELOG = Path('CHANGELOG.md')


def normalise_version(version: str) -> str:
    """Return *version* without a leading ``v`` and surrounding whitespace."""
    version = version.strip()
    return version[1:] if version[:1] in ('v', 'V') else version


def parse_sections(text: str) -> dict[str, str]:
    """Split a changelog into ``{heading name: body}`` preserving document order.

    A section runs from its ``## [name]`` heading to the next ``## [`` heading or the
    end of the file. Bodies are stripped of leading/trailing blank lines.
    """
    sections: dict[str, str] = {}
    current: str | None = None
    buffer: list[str] = []

    def _flush() -> None:
        if current is not None:
            sections[current] = '\n'.join(buffer).strip('\n')

    for line in text.splitlines():
        match = _HEADING_RE.match(line)
        if match:
            _flush()
            current = match.group('name').strip()
            buffer = []
        elif current is not None:
            buffer.append(line.rstrip())
    _flush()
    return sections


def is_empty_section(body: str | None) -> bool:
    """Return True when *body* has no content once comments and whitespace are removed."""
    if body is None:
        return True
    return not _HTML_COMMENT_RE.sub('', body).strip()


def extract_section(text: str, version: str) -> str | None:
    """Return the body for *version* (``v`` prefix optional) or ``None`` when absent."""
    wanted = normalise_version(version)
    for name, body in parse_sections(text).items():
        if normalise_version(name) == wanted:
            return body
    return None


def _read(path: Path) -> str:
    if not path.is_file():
        raise SystemExit(f'error: changelog not found: {path}')
    return path.read_text(encoding='utf-8')


def _cmd_extract(args: argparse.Namespace) -> int:
    text = _read(args.changelog)
    version = normalise_version(args.version)
    body = extract_section(text, version)
    if body is None:
        print(
            f"error: {args.changelog} has no '## [{version}]' section. Move the [Unreleased] notes "
            f"into a '## [{version}] - YYYY-MM-DD' section before tagging v{version}.",
            file=sys.stderr,
        )
        return 1
    if is_empty_section(body):
        print(f"error: the '## [{version}]' section in {args.changelog} is empty.", file=sys.stderr)
        return 1
    output = body.rstrip() + '\n'
    if args.output:
        Path(args.output).write_text(output, encoding='utf-8')
    else:
        # Bytes, not text: a Windows console or pipe defaults to cp1252, which cannot encode every character
        # a changelog may hold, and release.ps1 reads this output through a pipe.
        sys.stdout.flush()
        sys.stdout.buffer.write(output.encode('utf-8'))
        sys.stdout.buffer.flush()
    return 0


def _cmd_check_unreleased(args: argparse.Namespace) -> int:
    text = _read(args.changelog)
    sections = parse_sections(text)
    if 'Unreleased' not in sections:
        print(f"error: {args.changelog} is missing a '## [Unreleased]' section.", file=sys.stderr)
        return 1
    if is_empty_section(sections['Unreleased']):
        if args.allow_empty:
            print(f"warning: the '## [Unreleased]' section in {args.changelog} is empty.", file=sys.stderr)
            return 0
        print(
            f"error: the '## [Unreleased]' section in {args.changelog} is empty; add notes for this change.",
            file=sys.stderr,
        )
        return 1
    print(f"ok: '## [Unreleased]' has content in {args.changelog}.")
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        '--changelog', type=Path, default=DEFAULT_CHANGELOG, help='path to CHANGELOG.md (default: ./CHANGELOG.md)'
    )
    sub = parser.add_subparsers(dest='command', required=True)

    p_extract = sub.add_parser('extract', help='print the notes of one version section')
    p_extract.add_argument('version', help="version such as 1.2.0 or v1.2.0 (matches '## [1.2.0]')")
    p_extract.add_argument('--output', help='write the notes to this file instead of stdout')
    p_extract.set_defaults(func=_cmd_extract)

    p_check = sub.add_parser('check-unreleased', help='verify the [Unreleased] section exists and has content')
    p_check.add_argument('--allow-empty', action='store_true', help='warn instead of failing when it is empty')
    p_check.set_defaults(func=_cmd_check_unreleased)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point; returns the process exit code."""
    args = _build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == '__main__':
    sys.exit(main())

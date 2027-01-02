"""Build the GitHub wiki from docs/ and specs/.

Usage
-----
Write the wiki pages to a directory::

    python scripts/build_wiki.py --output dist/wiki

Exit 1 when a document is missing from the navigation or a link is broken, without writing anything::

    python scripts/build_wiki.py --check

The wiki is a one-way copy: ``.github/workflows/wiki.yml`` runs this script on ``main`` and replaces the whole wiki
with the result. A wiki has one flat folder of pages and takes each page title from its file name, so the script

- names each page after its title in ``SECTIONS`` and drops the level-1 heading, which would repeat the title;
- turns links between documents into wiki links, and links to other repository files into links to ``main``;
- adds a source line to every page, and writes the sidebar and the footer.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPOSITORY = 'sjohansson/fabric-utils'
HOME = 'docs/README.md'

# Sidebar sections in order: source file -> page title. The title is also the page's URL, so renaming one breaks
# existing links to it. Every docs/*.md and specs/*.md file must be listed here.
SECTIONS: dict[str, dict[str, str]] = {
    'Guides': {
        'docs/concepts.md': 'Concepts',
        'docs/result.md': 'Result',
        'docs/maintenance.md': 'Delta table maintenance',
        'docs/delivery.md': 'Delivery',
    },
    'Reference': {
        'docs/troubleshooting.md': 'Troubleshooting',
        'docs/glossary.md': 'Glossary',
        'docs/verification.md': 'Verification status',
    },
    'Design': {
        'specs/architecture.md': 'Architecture',
        'specs/conventions.md': 'Metadata conventions',
        'specs/testing.md': 'Testing',
        'specs/roadmap.md': 'Roadmap',
    },
}
PAGES: dict[str, str] = {HOME: 'Home'} | {src: title for pages in SECTIONS.values() for src, title in pages.items()}

# Fenced blocks and inline code are copied verbatim: a link inside them is sample text.
_CODE = re.compile(
    r'(^(?P<fence> *(?:`{3,}|~{3,})).*?^(?P=fence)[`~]*[ \t]*$|(?P<ticks>`+)(?!`).+?(?<!`)(?P=ticks)(?!`))',
    re.MULTILINE | re.DOTALL,
)
_LINK = re.compile(r'\]\(\s*(?P<target>[^)\s]+)')
_HEADING = re.compile(r'^#{1,6} +(.+?) *#*$', re.MULTILINE)
_TITLE = re.compile(r'\A# .+\n+')


def _read(path: Path) -> str:
    return path.read_text(encoding='utf-8').replace('\r\n', '\n')


def _split_code(text: str) -> list[tuple[bool, str]]:
    """Split *text* into ``(is_code, part)`` pairs that join back to the original."""
    parts: list[tuple[bool, str]] = []
    position = 0
    for match in _CODE.finditer(text):
        parts += [(False, text[position : match.start()]), (True, match.group())]
        position = match.end()
    return [*parts, (False, text[position:])]


def anchors(text: str) -> set[str]:
    """Return the anchors GitHub generates for the headings in *text*."""
    prose = ''.join(
        part for is_code, part in _split_code(text) if not is_code or not part.lstrip().startswith(('```', '~~~'))
    )
    found: set[str] = set()
    for heading in _HEADING.findall(prose):
        label = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', heading)
        slug = re.sub(r'[^\w\- ]', '', label.lower()).replace(' ', '-')
        candidate, count = slug, 0
        while candidate in found:
            count += 1
            candidate = f'{slug}-{count}'
        found.add(candidate)
    return found


class WikiBuilder:
    """Render the pages of one repository; problems are collected in ``errors``."""

    def __init__(self, root: Path = ROOT, repository: str = DEFAULT_REPOSITORY) -> None:
        self.root = root.resolve()
        self.url = f'https://github.com/{repository}'
        self.errors: list[str] = []

    def page_url(self, source: str) -> str:
        # Absolute, because the home page is served from /wiki and the others from /wiki/<page>.
        title = PAGES[source]
        return f'{self.url}/wiki' if source == HOME else f'{self.url}/wiki/{title.replace(" ", "-")}'

    def _resolve(self, source: str, target: str) -> str:
        """Return the wiki or repository URL for a link *target* found in *source*."""
        if re.match(r'[a-z][a-z0-9+.-]*:', target, re.IGNORECASE):
            return target
        path_part, _, anchor = target.partition('#')
        path = (self.root / source).parent / unquote(path_part) if path_part else self.root / source
        path = path.resolve()
        if not path.is_relative_to(self.root) or not path.exists():
            self.errors.append(f'{source}: broken link {target}')
            return target
        if anchor and path.suffix == '.md' and anchor not in anchors(_read(path)):
            self.errors.append(f'{source}: no heading for the link {target}')
        if not path_part:
            return target
        relative = path.relative_to(self.root).as_posix()
        suffix = f'#{anchor}' if anchor else ''
        if relative in PAGES:
            return self.page_url(relative) + suffix
        return f'{self.url}/{"tree" if path.is_dir() else "blob"}/main/{relative}{suffix}'

    def render(self, source: str) -> str:
        """Return the wiki version of one document."""
        text = _read(self.root / source)
        if not _TITLE.match(text):
            self.errors.append(f'{source}: must start with a level-1 heading')
        if source != HOME:  # the home page is titled "Home", so it keeps its own heading
            text = _TITLE.sub('', text, count=1)
        body = ''.join(
            part if is_code else _LINK.sub(lambda m: f']({self._resolve(source, m["target"])}', part)
            for is_code, part in _split_code(text)
        )
        return f'{body.rstrip()}\n\n---\n\n<sub>Source: [{source}]({self.url}/blob/main/{source})</sub>\n'

    def sidebar(self) -> str:
        lines = [f'**[fabric-utils]({self.page_url(HOME)})**']
        for section, pages in SECTIONS.items():
            lines += ['', f'**{section}**', '', *(f'- [{title}]({self.page_url(src)})' for src, title in pages.items())]
        lines += [
            '',
            '**Project**',
            '',
            f'- [Repository]({self.url})',
            f'- [Releases]({self.url}/releases)',
            f'- [Changelog]({self.url}/blob/main/CHANGELOG.md)',
            f'- [Issues]({self.url}/issues)',
        ]
        return '\n'.join(lines) + '\n'

    def footer(self) -> str:
        return (
            f'This wiki is generated from [`docs/`]({self.url}/tree/main/docs) and [`specs/`]({self.url}/tree/main/specs) '
            'on `main`. Edits made here are overwritten; '
            f'[open a pull request]({self.url}/blob/main/CONTRIBUTING.md) to change a page.\n'
        )

    def build(self) -> dict[str, str]:
        """Return every wiki file as name -> content, filling ``errors`` with anything that is wrong."""
        on_disk = {p.relative_to(self.root).as_posix() for d in ('docs', 'specs') for p in (self.root / d).glob('*.md')}
        self.errors = [
            f'{src}: not listed in SECTIONS in scripts/build_wiki.py' for src in sorted(on_disk - set(PAGES))
        ]
        self.errors += [f'{src}: listed in scripts/build_wiki.py but missing' for src in sorted(set(PAGES) - on_disk)]
        files = {f'{title.replace(" ", "-")}.md': self.render(src) for src, title in PAGES.items() if src in on_disk}
        return files | {'_Sidebar.md': self.sidebar(), '_Footer.md': self.footer()}


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns the process exit code."""
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0] if __doc__ else None)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--output', metavar='DIR', type=Path, help='write the pages to DIR, which must be new or empty')
    action.add_argument('--check', action='store_true', help='only report missing pages and broken links')
    parser.add_argument(
        '--repository',
        default=os.environ.get('GITHUB_REPOSITORY', DEFAULT_REPOSITORY),
        help='owner/name used in links (default: %(default)s)',
    )
    args = parser.parse_args(argv)

    if args.output and args.output.exists() and any(args.output.iterdir()):
        parser.error(f'{args.output} is not empty')
    builder = WikiBuilder(repository=args.repository)
    files = builder.build()
    if builder.errors:
        print('\n'.join(builder.errors), file=sys.stderr)
        return 1
    if args.output:
        args.output.mkdir(parents=True, exist_ok=True)
        for name, content in files.items():
            (args.output / name).write_text(content, encoding='utf-8', newline='\n')
        print(f'{args.output}: wrote {len(files)} files')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

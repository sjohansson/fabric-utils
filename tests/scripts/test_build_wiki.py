from __future__ import annotations

from pathlib import Path

import build_wiki as bw
import pytest

ROOT = Path(__file__).resolve().parents[2]
WIKI = 'https://github.com/o/r/wiki'
BLOB = 'https://github.com/o/r/blob/main'


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository with a minimal version of every document."""
    for source in bw.PAGES:
        path = tmp_path / source
        path.parent.mkdir(exist_ok=True)
        path.write_text('# Title\n\nIntro.\n\n## Some `code` heading\n', encoding='utf-8')
    (tmp_path / 'LICENSE').write_text('MIT', encoding='utf-8')
    return tmp_path


def _render(repo: Path, text: str, source: str = 'docs/concepts.md') -> tuple[str, list[str]]:
    (repo / source).write_text(f'# Title\n\n{text}\n', encoding='utf-8')
    builder = bw.WikiBuilder(repo, 'o/r')
    return builder.render(source), builder.errors


def test_repository_documents_build_without_errors() -> None:
    """Fails on a broken link, or on a docs/ or specs/ file that is not in SECTIONS."""
    builder = bw.WikiBuilder(ROOT)
    files = builder.build()
    assert builder.errors == []
    assert {'Home.md', '_Sidebar.md', '_Footer.md', 'Concepts.md', 'Architecture.md'} <= set(files)


def test_home_page_and_sidebar_link_every_page() -> None:
    builder = bw.WikiBuilder(ROOT)
    files = builder.build()
    for source in bw.PAGES:
        assert f']({builder.page_url(source)})' in files['_Sidebar.md']
        if source != bw.HOME:
            assert f']({builder.page_url(source)})' in files['Home.md']


@pytest.mark.parametrize(
    ('link', 'expected'),
    [
        ('[a](result.md)', f'[a]({WIKI}/Result)'),
        ('[a](../specs/conventions.md#some-code-heading)', f'[a]({WIKI}/Metadata-conventions#some-code-heading)'),
        ('[a](README.md)', f'[a]({WIKI})'),
        ('[`a`](../LICENSE)', f'[`a`]({BLOB}/LICENSE)'),
        ('[a](../specs)', '[a](https://github.com/o/r/tree/main/specs)'),
        ('[a](\nhttps://example.com/x#y)', '[a](https://example.com/x#y)'),
        ('`[a](result.md)`', '`[a](result.md)`'),
        ('```md\n[a](missing.md)\n```', '```md\n[a](missing.md)\n```'),
    ],
)
def test_links_are_rewritten_outside_code(repo: Path, link: str, expected: str) -> None:
    text, errors = _render(repo, link)
    assert expected in text
    assert errors == []


@pytest.mark.parametrize(
    'link', ['[a](missing.md)', '[a](result.md#missing)', '[a](#missing)', '[a](../../outside.md)']
)
def test_broken_links_are_reported(repo: Path, link: str) -> None:
    _, errors = _render(repo, link)
    assert len(errors) == 1


def test_only_the_home_page_keeps_its_title(repo: Path) -> None:
    builder = bw.WikiBuilder(repo, 'o/r')
    assert builder.render('docs/concepts.md').startswith('Intro.')
    assert builder.render(bw.HOME).startswith('# Title\n')


def test_unlisted_document_is_reported(repo: Path) -> None:
    (repo / 'docs' / 'new.md').write_text('# New\n', encoding='utf-8')
    builder = bw.WikiBuilder(repo, 'o/r')
    builder.build()
    assert builder.errors == ['docs/new.md: not listed in SECTIONS in scripts/build_wiki.py']


def test_anchors_match_github_and_skip_code_blocks() -> None:
    text = '# Result: the `x_y` envelope\n## A & B\n## Same\n## Same\n```sh\n# comment\n```\n'
    assert bw.anchors(text) == {'result-the-x_y-envelope', 'a--b', 'same', 'same-1'}


def test_output_directory_must_be_empty(tmp_path: Path) -> None:
    target = tmp_path / 'wiki'
    assert bw.main(['--output', str(target)]) == 0
    with pytest.raises(SystemExit):
        bw.main(['--output', str(target)])


def test_workflow_publishes_only_from_main() -> None:
    workflow = (ROOT / '.github' / 'workflows' / 'wiki.yml').read_text(encoding='utf-8')
    assert 'pull_request' not in workflow
    assert "if: github.ref == 'refs/heads/main' &&" in workflow
    assert 'gollum:' in workflow

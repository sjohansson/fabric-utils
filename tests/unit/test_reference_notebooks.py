"""Check that every reference notebook still matches the public API.

For each code cell the test

* parses the cell (IPython magics removed) and fails on a syntax error;
* also parses an "uncommented" variant, because several walkthroughs keep Fabric-only examples as comments;
* imports every ``from fabric_utils... import name`` and asserts the name exists;
* checks ``utils.x``, ``patterns.x``, ``lakehouse.x``, ``direct_interface.x`` and ``print_helpers.x`` attribute
  access against the real module;
* compares keyword arguments of calls to public ``fabric_utils`` callables with their signatures.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import json
import re
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip('pyspark')

NOTEBOOK_DIR = Path(__file__).resolve().parents[2] / 'reference-notebooks'
NOTEBOOKS = sorted(NOTEBOOK_DIR.glob('*.ipynb'))

# Names a notebook can use after ``inject()`` and the module each one stands for.
ALIAS_MODULES = {
    'utils': 'fabric_utils.utils',
    'patterns': 'fabric_utils.patterns',
    'lakehouse': 'fabric_utils.lakehouse',
    'direct_interface': 'fabric_utils.direct_interface',
    'print_helpers': 'fabric_utils.utils.print',
}


def _code_cells(path: Path) -> list[tuple[int, str]]:
    nb = json.loads(path.read_text(encoding='utf-8'))
    return [(i, ''.join(c['source'])) for i, c in enumerate(nb['cells']) if c['cell_type'] == 'code']


def _strip_magics(source: str) -> str:
    """Replace IPython magic and shell lines with ``pass`` so the cell stays parseable."""
    return '\n'.join('pass' if line.lstrip().startswith(('%', '!')) else line for line in source.split('\n'))


_COMMENT_LINE = re.compile(r'^(\s*)#(?: ?)(.*)$')


def _try_parse(lines: list[str]) -> ast.Module | None:
    try:
        return ast.parse(_strip_magics('\n'.join(lines)))
    except SyntaxError:
        return None


def _commented_code(source: str) -> list[ast.Module]:
    """Parse commented-out code independently of the prose comments around it.

    Each run of consecutive comment lines is uncommented and parsed on its own; when the run mixes prose and code
    it is split at bare ``#`` lines and, failing that, line by line. Prose that is not Python is ignored.
    """
    runs: list[list[str]] = []
    for line in source.split('\n'):
        match = _COMMENT_LINE.match(line)
        if match is None:
            runs.append([])
        else:
            if not runs:
                runs.append([])
            runs[-1].append(f'{match.group(1)}{match.group(2)}')
    trees: list[ast.Module] = []
    for run in runs:
        if not run:
            continue
        whole = _try_parse(run)
        if whole is not None:
            trees.append(whole)
            continue
        segments: list[list[str]] = [[]]
        for line in run:
            if line.strip() == '':
                segments.append([])
            else:
                segments[-1].append(line)
        for segment in segments:
            if not segment:
                continue
            parsed = _try_parse(segment)
            if parsed is not None:
                trees.append(parsed)
                continue
            trees.extend(t for t in (_try_parse([line]) for line in segment) if t is not None)
    return trees


def _parse_cell(source: str, where: str) -> list[ast.Module]:
    """Return the cell's real code plus every commented-out code block that parses on its own."""
    try:
        real = ast.parse(_strip_magics(source))
    except SyntaxError as exc:
        pytest.fail(f'{where}: syntax error in code cell: {exc}')
    return [real, *_commented_code(source)]


def _public_attr(module: Any, name: str) -> Any:
    if name in getattr(module, '__all__', ()):
        return getattr(module, name)
    if not name.startswith('_') and hasattr(module, name):
        return getattr(module, name)
    raise AssertionError(f'{module.__name__} has no public name {name!r}')


def _check_kwargs(func: Any, call: ast.Call, label: str, where: str) -> None:
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return
    params = signature.parameters
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return
    for keyword in call.keywords:
        if keyword.arg is not None and keyword.arg not in params:
            raise AssertionError(f'{where}: {label}() has no parameter {keyword.arg!r} (has {sorted(params)})')


@pytest.mark.parametrize('path', NOTEBOOKS, ids=lambda p: p.name)
def test_notebook_matches_public_api(path: Path) -> None:
    imported: dict[str, Any] = {}  # names imported from fabric_utils anywhere in the notebook so far
    for index, source in _code_cells(path):
        where = f'{path.name} cell {index}'
        trees = _parse_cell(source, where)
        nodes = [node for tree in trees for node in ast.walk(tree)]

        for node in nodes:
            if isinstance(node, ast.ImportFrom) and node.module and node.module.split('.')[0] == 'fabric_utils':
                module = importlib.import_module(node.module)
                for alias in node.names:
                    try:
                        target = getattr(module, alias.name)
                    except AttributeError:
                        target = importlib.import_module(f'{node.module}.{alias.name}')
                    imported[alias.asname or alias.name] = target

        for node in nodes:
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in ALIAS_MODULES:
                module = importlib.import_module(ALIAS_MODULES[node.value.id])
                try:
                    _public_attr(module, node.attr)
                except AssertionError as exc:
                    raise AssertionError(f'{where}: {exc}') from exc

        for node in nodes:
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and func.value.id in ALIAS_MODULES:
                module = importlib.import_module(ALIAS_MODULES[func.value.id])
                _check_kwargs(_public_attr(module, func.attr), node, f'{func.value.id}.{func.attr}', where)
            elif isinstance(func, ast.Name) and func.id in imported and callable(imported[func.id]):
                _check_kwargs(imported[func.id], node, func.id, where)


@pytest.mark.skipif(
    not NOTEBOOK_DIR.is_dir(),
    reason='Reference notebooks are not included in the in-Fabric test archive',
)
def test_every_notebook_is_collected() -> None:
    assert len(NOTEBOOKS) >= 8, 'reference-notebooks/ should contain the walkthrough and test notebooks'


def test_commented_code_is_checked_next_to_prose() -> None:
    cell = (
        '# Refresh statistics\n'
        '# utils.refresh_delta_table_stats(table_name="x")\n'
        '\n'
        '# Fabric only: run this in a notebook\n'
        '# utils.not_a_real_function()\n'
        'x = 1\n'
    )
    names = {
        node.func.attr
        for tree in _parse_cell(cell, 'regression')
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    assert names == {'refresh_delta_table_stats', 'not_a_real_function'}


@pytest.mark.skipif(
    not NOTEBOOK_DIR.is_dir(),
    reason='Reference notebooks are not included in the in-Fabric test archive',
)
def test_the_medallion_batch_id_is_in_the_parameter_cell() -> None:
    """Regression: ``BATCH_ID`` sat in an untagged cell, so a pipeline parameter could not override it."""
    nb = json.loads((NOTEBOOK_DIR / 'walkthrough-medallion.ipynb').read_text(encoding='utf-8'))
    assigning = [
        c
        for c in nb['cells']
        if c['cell_type'] == 'code' and re.search(r'^BATCH_ID\s*=', ''.join(c['source']), re.MULTILINE)
    ]
    assert len(assigning) == 1
    assert 'parameters' in assigning[0]['metadata'].get('tags', [])

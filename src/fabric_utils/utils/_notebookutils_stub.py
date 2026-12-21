"""Local stub for Microsoft Fabric's ``notebookutils`` helpers.

This module lets local tooling (ruff, Pylance, pytest, etc.) import
``notebookutils`` without raising ``ModuleNotFoundError``. The real module is
injected by the Fabric runtime, so every method here either proxies to
environment variables or raises a clear error message when used outside
Fabric.

Environment variables honoured by the stub
------------------------------------------
``notebookutils.runtime.context`` is a read-only mapping. Outside Fabric each
key resolves to ``FABRIC_<SCREAMING_SNAKE_CASE>``; for example
``context['currentWorkspaceId']`` reads ``FABRIC_CURRENT_WORKSPACE_ID`` and
``context['defaultLakehouseName']`` reads ``FABRIC_DEFAULT_LAKEHOUSE_NAME``.
Variable-library lookups (``notebookutils.variableLibrary``) resolve each
variable name to the upper-cased environment variable of the same name.

``notebookutils.credentials.getSecret(akvName, secretName)`` resolves to
``FABRIC_SECRET_<SECRET_NAME>`` (non-alphanumeric characters become ``_``);
``notebookutils.credentials.getToken(audience)`` resolves to
``FABRIC_TOKEN_<AUDIENCE>`` where the audience may be one of the documented
keys (``storage``, ``pbi``, ``keyvault``, ``kusto``) or a resource URL such as
``https://database.windows.net`` (mapped to ``sql``).
Both raise ``RuntimeError`` with a clear message when the variable is unset.

``notebookutils.fs.exists(path)`` resolves the lakehouse-relative paths
``Files/...`` and ``Tables/...`` against the local directory named by
``FABRIC_LOCAL_LAKEHOUSE_ROOT`` and returns ``False`` when that variable is
unset or the path has another form. ``fs.ls`` and ``fs.mkdirs`` raise
``RuntimeError``.
"""

from __future__ import annotations

import importlib
import os
import re
import sys
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import builtins

IS_FABRIC_UTILS_STUB = True

_MISSING_MESSAGE = (
    "Not running in Microsoft Fabric: the Fabric-managed 'notebookutils' module is not available. "
    'Either run this code inside Fabric or set the '
    'expected environment variables for local testing.'
)

_LAKEHOUSE_HINT = (
    ' Lakehouse lookups cannot be faked with environment variables: pass a LakehouseInfo(...) instead, and set'
    ' FABRIC_DEFAULT_LAKEHOUSE_NAME and FABRIC_CURRENT_WORKSPACE_ID for the runtime context.'
)

_CONTEXT_ENV_PREFIX = 'FABRIC_'
_CAMEL_BOUNDARY = re.compile(r'(?<=[a-z0-9])(?=[A-Z])')


def context_env_var(key: str) -> str:
    """Return the environment variable name backing ``notebookutils.runtime.context[key]``."""
    return _CONTEXT_ENV_PREFIX + _CAMEL_BOUNDARY.sub('_', key).upper()


class _VariablesLibrary:
    """Read connection metadata from env vars during local runs."""

    def __getattr__(self, name: str) -> Any:
        env_key = name.upper()
        if env_key in os.environ:
            return os.environ[env_key]
        raise AttributeError(f'{_MISSING_MESSAGE} Missing env var: {env_key}.')


def _get_library(_: str) -> _VariablesLibrary:
    return _VariablesLibrary()


class _VariableLibraryAccessor:
    def getLibrary(self, name: str) -> _VariablesLibrary:  # noqa: N802 - mirror Fabric API
        return _get_library(name)


_TOKEN_AUDIENCES: dict[str, str] = {
    'keyvault': 'keyvault',
    'storage': 'storage',
    'pbi': 'pbi',
    'kusto': 'kusto',
    'sql': 'sql',
    'https://vault.azure.net': 'keyvault',
    'https://storage.azure.com': 'storage',
    'https://analysis.windows.net/powerbi/api': 'pbi',
    'https://api.fabric.microsoft.com': 'pbi',
    'https://database.windows.net': 'sql',
}
_NON_ALNUM = re.compile(r'[^A-Za-z0-9]+')


def _env_token_name(audience: str) -> str:
    key = _TOKEN_AUDIENCES.get(audience.rstrip('/').lower(), audience)
    return 'FABRIC_TOKEN_' + _NON_ALNUM.sub('_', key).strip('_').upper()


def _env_secret_name(secret_name: str) -> str:
    return 'FABRIC_SECRET_' + _NON_ALNUM.sub('_', secret_name).strip('_').upper()


class _CredentialsAccessor:
    """Stub for ``notebookutils.credentials`` (tokens/secrets come from env vars)."""

    def getToken(self, audience: str) -> str:  # noqa: N802 - Fabric API
        """Return the token for ``audience`` (a Fabric key or resource URL) from ``FABRIC_TOKEN_<AUDIENCE>``."""
        env_key = _env_token_name(audience)
        if env_key in os.environ:
            return os.environ[env_key]
        raise RuntimeError(_MISSING_MESSAGE + f' Requested token for {audience!r}; set {env_key} for local runs.')

    def getSecret(  # noqa: N802 - Fabric API
        self,
        akvName: str,  # noqa: N803 - Fabric API
        secretName: str,  # noqa: N803 - Fabric API
    ) -> str:
        """Return ``secretName`` from ``FABRIC_SECRET_<SECRET_NAME>`` (the Fabric API takes vault + secret only)."""
        env_key = _env_secret_name(secretName)
        if env_key in os.environ:
            return os.environ[env_key]
        raise RuntimeError(
            _MISSING_MESSAGE + f' Requested secret {secretName!r} from vault {akvName!r}; set {env_key} for local runs.'
        )


_LOCAL_LAKEHOUSE_ROOT_ENV = 'FABRIC_LOCAL_LAKEHOUSE_ROOT'
_LAKEHOUSE_AREAS = ('Files', 'Tables')


class _FsAccessor:
    """Stub for ``notebookutils.fs`` (``exists`` reads a local lakehouse root; the rest raises)."""

    def exists(self, path: str) -> bool:
        """Return whether ``Files/...`` or ``Tables/...`` exists under ``FABRIC_LOCAL_LAKEHOUSE_ROOT``."""
        root = os.environ.get(_LOCAL_LAKEHOUSE_ROOT_ENV)
        if not root:
            return False
        relative = path.replace('\\', '/').lstrip('/')
        if relative.split('/', 1)[0] not in _LAKEHOUSE_AREAS:
            return False
        return os.path.exists(os.path.join(root, *relative.split('/')))

    def ls(self, path: str) -> list[Any]:
        raise RuntimeError(_MISSING_MESSAGE + f' Requested listing of {path!r}.')

    def mkdirs(self, path: str) -> bool:
        raise RuntimeError(_MISSING_MESSAGE + f' Requested directory {path!r}.')


class _LakehouseAccessor:
    """Stub for ``notebookutils.lakehouse`` (always raises outside Fabric)."""

    def get(self, name: str | None = None, workspaceId: str | None = None) -> Any:  # noqa: N803 - Fabric API
        raise RuntimeError(
            _MISSING_MESSAGE + f' Requested lakehouse: {name!r} (workspace {workspaceId!r}).' + _LAKEHOUSE_HINT
        )

    def getWithProperties(  # noqa: N802 - mirror Fabric API
        self,
        name: str | None = None,
        workspaceId: str | None = None,  # noqa: N803 - Fabric API
    ) -> Any:
        raise RuntimeError(
            _MISSING_MESSAGE + f' Requested lakehouse: {name!r} (workspace {workspaceId!r}).' + _LAKEHOUSE_HINT
        )

    def list(
        self,
        workspaceId: str | None = None,  # noqa: N803 - Fabric API
        maxResults: int = 1000,  # noqa: N803 - Fabric API
    ) -> builtins.list[Any]:
        raise RuntimeError(_MISSING_MESSAGE + f' Requested workspace: {workspaceId!r}.' + _LAKEHOUSE_HINT)

    def listTables(  # noqa: N802 - mirror Fabric API
        self,
        lakehouse: str | None = None,
        workspaceId: str | None = None,  # noqa: N803 - Fabric API
        maxResults: int = 1000,  # noqa: N803 - Fabric API
    ) -> builtins.list[Any]:
        raise RuntimeError(_MISSING_MESSAGE + f' Requested tables of lakehouse: {lakehouse!r}.' + _LAKEHOUSE_HINT)


class _RuntimeContext(Mapping[str, Any]):
    """Stub for ``notebookutils.runtime.context`` backed by ``FABRIC_*`` env vars."""

    # Keep in sync with https://learn.microsoft.com/en-us/fabric/data-engineering/notebookutils/notebookutils-runtime.
    _KNOWN_KEYS: tuple[str, ...] = (
        'currentNotebookName',
        'currentNotebookId',
        'currentWorkspaceName',
        'currentWorkspaceId',
        'defaultLakehouseName',
        'defaultLakehouseId',
        'defaultLakehouseWorkspaceName',
        'defaultLakehouseWorkspaceId',
        'currentRunId',
        'parentRunId',
        'rootRunId',
        'isForPipeline',
        'isForInteractive',
        'isReferenceRun',
        'referenceTreePath',
        'rootNotebookId',
        'rootNotebookName',
        'rootWorkspaceId',
        'rootWorkspaceName',
        'activityId',
        'hcReplId',
        'clusterId',
        'poolName',
        'environmentId',
        'environmentWorkspaceId',
        'userId',
        'userName',
        'currentKernel',
        'productType',
    )

    def __getitem__(self, key: str) -> Any:
        env_key = context_env_var(key)
        if env_key in os.environ:
            return os.environ[env_key]
        if key in self._KNOWN_KEYS:
            return None
        raise KeyError(f'{key!r} is not a known runtime context key; set {env_key} to provide it outside Fabric.')

    def __iter__(self) -> Iterator[str]:
        return iter(self._KNOWN_KEYS)

    def __len__(self) -> int:
        return len(self._KNOWN_KEYS)


class _RuntimeAccessor:
    """Stub for ``notebookutils.runtime``."""

    context = _RuntimeContext()


class _NotebookUtilsStub:
    IS_FABRIC_UTILS_STUB = True
    variableLibrary = _VariableLibraryAccessor()  # noqa: N815 - mirror Fabric attribute naming
    credentials = _CredentialsAccessor()
    fs = _FsAccessor()
    lakehouse = _LakehouseAccessor()
    runtime = _RuntimeAccessor()


notebookutils = _NotebookUtilsStub()


def is_stub(module: object) -> bool:
    """Return whether ``module`` explicitly identifies as this local stub."""
    return getattr(module, 'IS_FABRIC_UTILS_STUB', False) is True


def load_notebookutils() -> Any:
    """Return the Fabric ``notebookutils`` module, or this stub outside Fabric.

    A module already in ``sys.modules`` wins (Fabric injects it there, and tests
    patch it there); otherwise the import is attempted once.
    """
    mod = sys.modules.get('notebookutils')
    if mod is None:
        try:
            mod = importlib.import_module('notebookutils')
        except ImportError:
            return notebookutils
    return mod


def real_notebookutils() -> Any | None:
    """Return the Fabric ``notebookutils`` module, or ``None`` when only the stub is available."""
    mod = load_notebookutils()
    return None if is_stub(mod) else mod


class _LazyNotebookutils:
    """Stand-in that loads ``notebookutils`` on first attribute access instead of at import.

    Fabric's ``notebookutils`` imports PySpark, so loading it while a module is imported breaks the Spark-free import
    contract. Reads, writes and deletes of attributes go to :func:`load_notebookutils` on every access, so a module
    patched into ``sys.modules`` later still wins.
    """

    __slots__ = ()

    def __getattr__(self, name: str) -> Any:
        return getattr(load_notebookutils(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(load_notebookutils(), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(load_notebookutils(), name)

    def __repr__(self) -> str:
        return f'<lazy {load_notebookutils()!r}>'


def lazy_notebookutils() -> Any:
    """Return an object that behaves like :func:`load_notebookutils`'s result but loads it on first use.

    Bind it to a module-level ``notebookutils`` name in modules that must stay Spark-free at import.
    """
    return _LazyNotebookutils()


__all__ = [
    'IS_FABRIC_UTILS_STUB',
    'context_env_var',
    'is_stub',
    'lazy_notebookutils',
    'load_notebookutils',
    'notebookutils',
    'real_notebookutils',
]

"""Direct Control orchestration helpers surfaced to Fabric notebooks.

The public API re-exports utilities that ultimately depend on ``pyodbc``,
``sqlalchemy`` and ``azure-identity``. Those are imported lazily via
``__getattr__`` so that importing this package (or lightweight helpers such as
``Config``) never loads a database driver.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - import-time only hints
    from .config import Config, ConfigError
    from .connection import DirectEngineFactory
    from .orchestrator import DirectOrchestrator
    from .procedure_models import DirectProcedure
    from .retry import RetryPolicy, is_transient_error
    from .utils import DirectDatabaseClient, DirectQueryResult, run_direct_call, run_direct_query

__all__ = [
    'Config',
    'ConfigError',
    'DirectDatabaseClient',
    'DirectEngineFactory',
    'DirectOrchestrator',
    'DirectProcedure',
    'DirectQueryResult',
    'RetryPolicy',
    'is_transient_error',
    'run_direct_call',
    'run_direct_query',
]

_LAZY_ATTRS = {
    'Config': 'config',
    'ConfigError': 'config',
    'DirectDatabaseClient': 'utils',
    'DirectEngineFactory': 'connection',
    'DirectOrchestrator': 'orchestrator',
    'DirectProcedure': 'procedure_models',
    'DirectQueryResult': 'utils',
    'RetryPolicy': 'retry',
    'is_transient_error': 'retry',
    'run_direct_call': 'utils',
    'run_direct_query': 'utils',
}


def __getattr__(name: str) -> Any:
    """Lazily import heavy helpers as they are accessed."""
    module_name = _LAZY_ATTRS.get(name)
    if not module_name:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'")

    module = import_module(f'.{module_name}', __name__)
    value = getattr(module, name)
    globals()[name] = value  # cache for future lookups
    return value

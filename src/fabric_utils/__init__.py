"""fabric-utils: shared PySpark helpers and notebook bootstrap for Microsoft Fabric.

Importing ``fabric_utils`` itself never imports PySpark, Delta, pyodbc or the
Azure SDKs. The Spark-free core (``Result``, ``MetadataConfig``,
``nb_contract`` and pattern configuration) can therefore be used from Fabric
Python notebooks (Python 3.12, installed with ``%pip``) and plain unit tests. Spark-dependent subpackages are loaded
on first attribute access.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

from .result import Result

try:
    from ._version import version as __version__
except ImportError:  # pragma: no cover - source checkout without a build
    __version__ = '0.0.0'

if TYPE_CHECKING:  # pragma: no cover - import-time only hints
    from . import autorun, direct_interface, lakehouse, nb_contract, patterns
    from .metadata_conventions import DEFAULT_CONFIG, MetadataConfig

__all__ = [
    'DEFAULT_CONFIG',
    'MetadataConfig',
    'Result',
    '__version__',
    'autorun',
    'direct_interface',
    'lakehouse',
    'nb_contract',
    'patterns',
]

_LAZY_SUBMODULES: frozenset[str] = frozenset({'autorun', 'direct_interface', 'lakehouse', 'nb_contract', 'patterns'})
_LAZY_ATTRS: dict[str, str] = {
    'DEFAULT_CONFIG': 'metadata_conventions',
    'MetadataConfig': 'metadata_conventions',
}


def __getattr__(name: str) -> Any:
    """Lazily import subpackages and selected symbols on first access."""
    if name in _LAZY_SUBMODULES:
        module = import_module(f'.{name}', __name__)
        globals()[name] = module
        return module
    owner = _LAZY_ATTRS.get(name)
    if owner is not None:
        value = getattr(import_module(f'.{owner}', __name__), name)
        globals()[name] = value
        return value
    raise AttributeError(f"module '{__name__}' has no attribute '{name}'")


def __dir__() -> list[str]:
    """Advertise lazy attributes to ``dir()`` and IDEs."""
    return sorted(set(globals()) | _LAZY_SUBMODULES | set(_LAZY_ATTRS))

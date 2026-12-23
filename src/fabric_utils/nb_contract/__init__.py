"""Central Fabric notebook to pipeline contract package.

Exposes:
- NotebookResultContract
- NotebookRowCounts
- NotebookRunInfo
- RunTimer

imported and enabled through the standard setup notebook that calls the parent fabric_utils init.

Direct use in notebooks elsewhere:
    from fabric_utils.nb_contract import NotebookResultContract, NotebookRowCounts, RunTimer
"""

from __future__ import annotations

from .nb_contract import (
    CONTRACT_SCHEMA_VERSION,
    COUNTS,
    NotebookResultContract,
    NotebookRowCounts,
    NotebookRunInfo,
    RunTimer,
    counts,
    new_timer,
    now_utc,
    reset_counts,
    reset_run_start,
    run_start,
)

__all__ = [
    'CONTRACT_SCHEMA_VERSION',
    'COUNTS',
    'NotebookResultContract',
    'NotebookRowCounts',
    'NotebookRunInfo',
    'RunTimer',
    'counts',
    'new_timer',
    'now_utc',
    'reset_counts',
    'reset_run_start',
    'run_start',
]

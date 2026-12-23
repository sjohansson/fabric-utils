"""Common Python, pandas, and optional Spark imports for notebooks.

Use ``from fabric_utils.autorun import inject; inject(globals())`` to bind
``Counter``, ``DataFrame``, ``DeltaTable``, ``F``, ``Iterator``,
``MetadataConfig``, ``Result``, ``Row``, ``StorageLevel``, ``T``, ``W``,
``ZoneInfo``, ``base64``, ``dataclass``, ``date``, ``datetime``, ``dt``,
``json``, ``math``, ``os``, ``pd``, ``re``, ``reduce``, ``relativedelta``,
``time``, ``timedelta`` and ``timezone`` in a notebook. Spark names are omitted
when PySpark is unavailable, as in Fabric Python notebooks.
"""

# ───── Standard Library ─────
from __future__ import annotations

import base64  # base64 encoding/decoding
import datetime as dt
import json  # JSON parsing and serialization
import math  # mathematical functions and constants
import os  # operating system interfaces
import re  # regular expressions
import time  # time-related functions
from collections import Counter  # counting hashable items
from collections.abc import Iterator  # type hints
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone  # datetime utilities
from functools import reduce  # functional reduction
from zoneinfo import ZoneInfo  # stdlib timezone definitions

# ───── Pandas ─────
import pandas as pd  # Standard pandas, this won't distribute, so only run where needed or the driver will choke
from dateutil.relativedelta import relativedelta  # relative date shifts

# ───── fabric_utils configurable metadata ─────
from fabric_utils.metadata_conventions import MetadataConfig
from fabric_utils.result import Result

# ───── PySpark / Delta (absent in Fabric Python notebooks; names are then skipped, not fatal) ─────
SPARK_IMPORT_ERROR: ImportError | None = None
try:
    import pyspark.sql.functions as F
    import pyspark.sql.types as T
    import pyspark.sql.window as W
    from delta.tables import DeltaTable  # Delta table operations
    from pyspark.sql import DataFrame, Row  # core DataFrame & Row types
    from pyspark.storagelevel import StorageLevel  # For persistence and snaps
except ImportError as _exc:  # pragma: no cover - exercised in a subprocess test
    SPARK_IMPORT_ERROR = _exc

SPARK_NAMES = ('DataFrame', 'DeltaTable', 'F', 'Row', 'StorageLevel', 'T', 'W')

__all__ = [
    'Counter',
    'DataFrame',
    'DeltaTable',
    'F',
    'Iterator',
    'MetadataConfig',
    'Result',
    'Row',
    'StorageLevel',
    'T',
    'W',
    'ZoneInfo',
    'base64',
    'dataclass',
    'date',
    'datetime',
    'dt',
    'json',
    'math',
    'os',
    'pd',
    're',
    'reduce',
    'relativedelta',
    'time',
    'timedelta',
    'timezone',
]

if SPARK_IMPORT_ERROR is not None:  # keep ``import *`` working without PySpark
    # One literal per call, so static analysers can follow __all__; keep in step with SPARK_NAMES.
    __all__.remove('DataFrame')
    __all__.remove('DeltaTable')
    __all__.remove('F')
    __all__.remove('Row')
    __all__.remove('StorageLevel')
    __all__.remove('T')
    __all__.remove('W')

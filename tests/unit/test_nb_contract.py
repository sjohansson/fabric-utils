from __future__ import annotations

import base64
import datetime as dt
import json
import logging
import sys
import types
from decimal import Decimal

import pytest

from fabric_utils.nb_contract.nb_contract import (
    COUNTS,
    NotebookRowCounts,
    NotebookRunInfo,
    now_utc,
    reset_counts,
    reset_run_start,
    run_start,
)
from fabric_utils.nb_contract.nb_contract import (
    NotebookResultContract as NRC,
)


def test_now_utc_is_timezone_aware_utc():
    from fabric_utils.utils.dates import now_utc as shared_now_utc

    assert now_utc is shared_now_utc
    t = now_utc()
    assert t.tzinfo is not None
    assert t.utcoffset() == dt.timedelta(0)


def test_rowcounts_validation_and_defaults():
    c = NotebookRowCounts()
    assert c.input == 0 and c.inserted == 0 and c.rejected == 0
    with pytest.raises(TypeError):
        NotebookRowCounts(input='1')  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        NotebookRowCounts(input=-1)


@pytest.mark.parametrize(
    ('value', 'error'),
    [(-5, ValueError), ('x', TypeError), (2.9, TypeError), (True, TypeError)],
)
def test_rowcounts_validate_every_assignment(value, error):
    counts = NotebookRowCounts()
    with pytest.raises(error, match=r'counts.inserted'):
        counts.inserted = value


def test_rowcounts_reject_unknown_attributes():
    counts = NotebookRowCounts()
    with pytest.raises(AttributeError):
        counts.insrted = 5


def test_counts_proxy_update_does_not_truncate_float():
    COUNTS.reset()
    with pytest.raises(TypeError, match=r'counts.rejected'):
        COUNTS.update(rejected=2.9)
    COUNTS.reset()


def test_rowcounts_accept_numpy_integer():
    numpy = pytest.importorskip('numpy')
    counts = NotebookRowCounts(input=numpy.int64(3))
    assert counts.input == 3 and type(counts.input) is int


def test_runinfo_from_timestamps_roundtrip():
    start = now_utc()
    end = start + dt.timedelta(seconds=1.234567)
    info = NotebookRunInfo.from_timestamps(start, end)
    assert info.startedAt.endswith('Z') and info.endedAt.endswith('Z')
    assert pytest.approx(info.durationSec, rel=1e-6) == 1.234567


def test_ok_to_base64_decodes_and_has_version():
    COUNTS.reset()
    COUNTS.update(input=10, inserted=7, rejected=3)
    rc = NRC.ok()
    b64 = rc.to_base64()
    raw = base64.b64decode(b64.encode('ascii')).decode('utf-8')
    data = json.loads(raw)
    assert data['success'] is True
    assert data['counts']['inserted'] == 7
    assert data['extras']['contractVersion']


def test_contract_constructor_accepts_counts_proxy():
    COUNTS.reset()
    COUNTS.update(inserted=7)
    contract = NRC(success=True, counts=COUNTS)
    COUNTS.inserted = 9
    assert contract.to_dict()['counts']['inserted'] == 7
    COUNTS.reset()


def test_ok_contract_snapshots_shared_counts():
    COUNTS.reset()
    contract = NRC.ok()
    COUNTS.inserted = 1
    assert contract.to_dict()['counts']['inserted'] == 0
    COUNTS.reset()


def test_contract_does_not_mutate_caller_extras():
    extras = {'source': 'test'}
    contract = NRC(success=True, extras=extras)
    assert extras == {'source': 'test'}
    assert contract.extras['contractVersion']


def test_fail_includes_exception_type_and_truncates():
    class Big(Exception):
        pass

    try:
        raise Big('X' * 10000)
    except Big as e:
        rc = NRC.fail(e)
    assert rc.success is False
    assert 'Big' in (rc.error or '')
    assert rc.error is not None and len(rc.error) <= 4000


def test_inspect_json_can_print_and_return_json(capsys):
    COUNTS.reset()
    COUNTS.update(inserted=2)
    rc = NRC.ok()
    json_payload = rc.inspect_json(print_to_console=True, as_dict=False)
    loaded = json.loads(json_payload)
    assert loaded['counts']['inserted'] == 2
    captured = capsys.readouterr()
    assert 'NotebookResultContract' in captured.out


def test_exit_base64_honors_pretty_print_flag(monkeypatch, capsys):
    fake_notebook = types.SimpleNamespace(payload=None)
    fake_module = types.ModuleType('notebookutils')

    def _exit(payload):
        fake_notebook.payload = payload

    fake_module.notebook = types.SimpleNamespace(exit=_exit)
    monkeypatch.setitem(sys.modules, 'notebookutils', fake_module)

    COUNTS.reset()
    rc = NRC.ok(pretty_print=True)
    rc.exit_base64()

    captured = capsys.readouterr()
    assert 'NotebookResultContract' in captured.out
    assert fake_notebook.payload is not None


def test_exit_base64_reads_only_shared_pretty_environment_variable(monkeypatch, capsys):
    fake_module = types.ModuleType('notebookutils')
    fake_module.notebook = types.SimpleNamespace(exit=lambda payload: None)
    monkeypatch.setitem(sys.modules, 'notebookutils', fake_module)
    monkeypatch.setenv('NB_CONTRACT_PRETTY_JSON', '1')
    monkeypatch.delenv('FABRIC_UTILS_PRETTY_JSON', raising=False)

    NRC.ok().exit_base64()
    assert 'NotebookResultContract' not in capsys.readouterr().out

    monkeypatch.setenv('FABRIC_UTILS_PRETTY_JSON', '1')
    NRC.ok().exit_base64()
    assert 'NotebookResultContract' in capsys.readouterr().out


def test_exit_base64_warns_for_large_payload(monkeypatch, caplog):
    import fabric_utils.nb_contract.nb_contract as nb_contract

    fake_module = types.ModuleType('notebookutils')
    fake_module.notebook = types.SimpleNamespace(exit=lambda payload: None)
    monkeypatch.setitem(sys.modules, 'notebookutils', fake_module)
    monkeypatch.setattr(nb_contract, 'EXIT_PAYLOAD_WARN_BYTES', 1)

    with caplog.at_level(logging.WARNING, logger=nb_contract.__name__):
        NRC.ok(extras={'large': 'payload'}).exit_base64()

    assert 'move large data out of extras' in caplog.text


def test_ok_defaults_to_global_run_start():
    baseline = now_utc() - dt.timedelta(minutes=10)
    reset_run_start(baseline)
    try:
        rc = NRC.ok()
        expected = run_start().isoformat().replace('+00:00', 'Z')
        assert rc.run.startedAt == expected
    finally:
        reset_run_start()


def test_ok_can_override_start_time():
    reset_run_start(now_utc() - dt.timedelta(hours=1))
    override = now_utc() - dt.timedelta(minutes=1)
    try:
        rc = NRC.ok(start_utc=override)
        expected = override.isoformat().replace('+00:00', 'Z')
        assert rc.run.startedAt == expected
    finally:
        reset_run_start()


def test_reset_counts_can_refresh_run_start():
    earlier = now_utc() - dt.timedelta(hours=1)
    reset_run_start(earlier)
    reset_counts(reset_run_start=True)
    assert run_start() > earlier


def test_counts_proxy_reset_can_refresh_run_start():
    earlier = now_utc() - dt.timedelta(hours=2)
    reset_run_start(earlier)
    COUNTS.reset(reset_run_start=True)
    assert run_start() > earlier


def test_to_dict_survives_uncopyable_extras():
    import json
    import threading

    from fabric_utils.nb_contract import NotebookResultContract

    c = NotebookResultContract.ok(extras={'lock': threading.Lock(), 'n': 1})
    d = c.to_dict()
    assert d['extras']['n'] == 1
    assert isinstance(d['extras']['lock'], str)
    assert 'pretty_print' not in d
    json.loads(c.to_json())


def test_to_json_scrubs_extras_to_valid_json():
    timestamp = dt.datetime(2025, 1, 2, 3, 4, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    contract = NRC.ok(
        extras={
            'nan': float('nan'),
            'infinity': float('inf'),
            'timestamp': timestamp,
            'naive_timestamp': dt.datetime(2025, 1, 2, 3, 4),
            'date': dt.date(2025, 1, 2),
            'decimal': Decimal('1.25'),
            'values': {3, 1, 2},
            'frozen_values': frozenset({'b', 'a'}),
            'bytes': b'abc',
        }
    )

    payload = json.loads(contract.to_json())
    extras = payload['extras']
    assert extras['nan'] is None
    assert extras['infinity'] is None
    assert extras['timestamp'] == '2025-01-02T01:04:00Z'
    assert extras['naive_timestamp'] == '2025-01-02T03:04:00Z'
    assert extras['date'] == '2025-01-02'
    assert extras['decimal'] == '1.25'
    assert extras['values'] == [1, 2, 3]
    assert extras['frozen_values'] == ['a', 'b']
    assert extras['bytes'] == 'YWJj'

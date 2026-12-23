from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta, timezone

import pytest

from fabric_utils.direct_interface import DirectOrchestrator, DirectProcedure
from fabric_utils.direct_interface.batch_procedures import BatchProceduresMixin
from fabric_utils.direct_interface.event_log_procedures import EventLogProceduresMixin
from fabric_utils.direct_interface.module_procedures import ModuleProceduresMixin
from fabric_utils.direct_interface.procedure_models import ProcedureInvoker


class _FakeClient:
    def __init__(self, *, payload=None, raise_exc: Exception | None = None, attempts: int = 1):
        self.payload = payload
        self.raise_exc = raise_exc
        self.calls: list[dict] = []
        self.last_attempts = attempts
        self.entered = 0
        self.exited = 0

    def execute_json(self, query, parameters, *, retryable=False, timeout=None, label=None):
        self.calls.append(
            {
                'query': query.strip()[:30],
                'sql': query,
                'parameters': tuple(parameters),
                'retryable': retryable,
                'timeout': timeout,
                'label': label,
            }
        )
        if self.raise_exc:
            raise self.raise_exc
        if callable(self.payload):
            return self.payload()
        return self.payload

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, *exc):
        self.exited += 1


def test_create_batch_instance_success_metadata_enriched():
    payload = {
        'SuccessIndicator': 'Y',
        'Metadata': {'BatchInstanceId': '101'},
    }
    client = _FakeClient(payload=payload, attempts=2)
    orchestrator = DirectOrchestrator(debug=True, client=client)

    response = orchestrator.create_batch_instance('BATCH', 0, 'ctx')

    assert response.success is True
    assert response.metadata['procedure'] == 'omd.CreateBatchInstance'
    assert response.metadata['BatchInstanceId'] == 101
    assert response.metadata['success_indicator'] == 'Y'
    assert response.metadata['attempts'] == 2
    assert response.metadata['retryable'] is False
    assert client.calls[0]['parameters'] == ('BATCH', 0, 'ctx', 'Y')
    assert client.calls[0]['label'] == 'omd.CreateBatchInstance'
    assert client.calls[0]['retryable'] is False
    assert client.calls[0]['timeout'] is None


def test_create_module_instance_keeps_nonnumeric_id_in_result():
    payload = {'SuccessIndicator': 'Y', 'Metadata': {'ModuleInstanceId': 'external-id'}}
    response = DirectOrchestrator(client=_FakeClient(payload=payload)).create_module_instance('MODULE')

    assert response.success
    assert response.metadata['ModuleInstanceId'] == 'external-id'


def test_update_batch_instance_failure_surface_indicator():
    payload = {
        'SuccessIndicator': 'N',
        'Metadata': {'BatchInstanceId': '22'},
    }
    client = _FakeClient(payload=payload)
    orchestrator = DirectOrchestrator(client=client)

    response = orchestrator.update_batch_instance(99, 'STOP')

    assert response.success is False
    assert response.error_message.endswith('SuccessIndicator=N')
    assert response.metadata['success_indicator'] == 'N'
    assert response.metadata['BatchInstanceId'] == '22'


def test_failure_includes_parsed_message_log():
    message_log = '[{"Message": "Batch not found"}]'
    payload = {'SuccessIndicator': 'N', 'Metadata': {'MessageLog': message_log}}
    response = DirectOrchestrator(client=_FakeClient(payload=payload)).batch_evaluation(5)

    assert response.error_message == 'omd.BatchEvaluation returned SuccessIndicator=N: Batch not found'
    assert response.messages == ['Batch not found']
    assert response.metadata['MessageLog'] == [{'Message': 'Batch not found'}]


def test_success_includes_message_log_entries():
    payload = {'SuccessIndicator': 'Y', 'Metadata': {'MessageLog': '["Batch started"]'}}
    response = DirectOrchestrator(client=_FakeClient(payload=payload)).batch_evaluation(5)

    assert response.success
    assert response.messages == ['Batch started']
    assert response.metadata['MessageLog'] == ['Batch started']


def test_get_batch_handles_exceptions_with_metadata():
    client = _FakeClient(raise_exc=RuntimeError('boom'))
    orchestrator = DirectOrchestrator(client=client)

    response = orchestrator.get_batch('ABC')

    assert response.success is False
    assert response.error_message == 'omd.GetBatch execution failed'
    assert response.exception is not None
    assert response.metadata['procedure'] == 'omd.GetBatch'


def test_get_batch_empty_details_returns_success_with_none():
    orchestrator = DirectOrchestrator(client=_FakeClient(payload={'SuccessIndicator': 'Y', 'BatchDetails': ''}))

    response = orchestrator.get_batch('UNKNOWN')

    assert response.success
    assert response.data['BatchDetails'] is None


def test_log_event_no_payload_fails_cleanly():
    client = _FakeClient(payload=None)
    orchestrator = DirectOrchestrator(client=client)

    response = orchestrator.log_event(1, 'detail', batch_instance_id=2, event_timestamp=datetime.now(tz=UTC))

    assert response.success is False
    assert response.error_message == 'No response received from the database.'
    assert response.metadata['procedure'] == 'omd.InsertIntoEventLog'


# ---------------------------------------------------------------------------
# Success indicator strictness
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    'payload', [{}, {'SuccessIndicator': None}, {'SuccessIndicator': ''}, {'SuccessIndicator': '  '}]
)
def test_missing_or_empty_success_indicator_is_failure(payload):
    orchestrator = DirectOrchestrator(client=_FakeClient(payload=dict(payload, Metadata={'x': 1})))

    response = orchestrator.batch_evaluation(5)

    assert response.success is False
    assert response.error_message == 'omd.BatchEvaluation returned SuccessIndicator=NULL'
    assert response.metadata['success_indicator'] is None
    assert response.metadata['x'] == 1
    assert response.data == dict(payload, Metadata={'x': 1})


@pytest.mark.parametrize('indicator', ['Y', 'y', '1', 'true', 'TRUE', ' Y '])
def test_affirmative_indicators_are_success(indicator):
    orchestrator = DirectOrchestrator(client=_FakeClient(payload={'SuccessIndicator': indicator}))
    assert orchestrator.batch_evaluation(5).success is True


@pytest.mark.parametrize('indicator', ['N', '0', 'false', 'maybe'])
def test_negative_indicators_are_failure(indicator):
    orchestrator = DirectOrchestrator(client=_FakeClient(payload={'SuccessIndicator': indicator}))
    assert orchestrator.batch_evaluation(5).success is False


def test_unexpected_payload_type_is_failure():
    orchestrator = DirectOrchestrator(client=_FakeClient(payload=['not', 'a', 'dict']))
    response = orchestrator.batch_evaluation(5)
    assert response.success is False
    assert 'unexpected payload type' in (response.error_message or '')


def test_procedure_without_success_field_succeeds_on_any_payload():
    client = _FakeClient(payload={'Rows': [1, 2, 3]})
    orchestrator = DirectOrchestrator(client=client)
    proc = DirectProcedure(name='omd.NoIndicator', query='SELECT 1 FOR JSON PATH', success_field=None)

    response = orchestrator._invoke_procedure(proc, ())

    assert response.success is True
    assert response.data == {'Rows': [1, 2, 3]}
    assert 'success_indicator' not in response.metadata


def test_procedure_flags_propagate_to_client():
    client = _FakeClient(payload={'Done': 'Y'})
    orchestrator = DirectOrchestrator(client=client)
    proc = DirectProcedure(
        name='omd.Idempotent',
        query='EXEC omd.Idempotent',
        success_field='Done',
        retryable=True,
        timeout=45,
    )

    response = orchestrator._invoke_procedure(proc, (1, 2), transform=lambda p: p['Done'])

    assert response.success is True
    assert response.data == 'Y'
    assert response.metadata['retryable'] is True
    assert client.calls[0] == {
        'query': 'EXEC omd.Idempotent',
        'sql': 'EXEC omd.Idempotent',
        'parameters': (1, 2),
        'retryable': True,
        'timeout': 45,
        'label': 'omd.Idempotent',
    }


def test_builtin_procedures_are_not_retryable_by_default():
    for mixin in (BatchProceduresMixin, ModuleProceduresMixin, EventLogProceduresMixin):
        module = __import__(mixin.__module__, fromlist=['*'])
        procs = [v for v in vars(module).values() if isinstance(v, DirectProcedure)]
        assert procs, mixin
        for proc in procs:
            assert proc.retryable is False, proc.name
            assert proc.success_field == 'SuccessIndicator', proc.name


def test_direct_procedure_defaults():
    proc = DirectProcedure(name='n', query='q')
    assert proc.success_field == 'SuccessIndicator'
    assert proc.retryable is False
    assert proc.timeout is None


def test_shared_invoker_protocol_is_used_by_all_mixins():
    import fabric_utils.direct_interface.batch_procedures as b
    import fabric_utils.direct_interface.event_log_procedures as e
    import fabric_utils.direct_interface.module_procedures as m

    for module in (b, m, e):
        assert not hasattr(module, '_ProcedureInvoker')
    assert hasattr(ProcedureInvoker, '_invoke_procedure')


def test_orchestrator_context_manager_delegates_to_client():
    client = _FakeClient(payload={'SuccessIndicator': 'Y'})
    with DirectOrchestrator(client=client) as orchestrator:
        assert orchestrator.client is client
        assert orchestrator.update_batch_instance(1, 'GO').success is True
    assert client.entered == 1
    assert client.exited == 1


def test_outcome_logging_records_procedure_duration_and_attempt(caplog):
    client = _FakeClient(payload={'SuccessIndicator': 'Y'}, attempts=3)
    orchestrator = DirectOrchestrator(client=client)

    with caplog.at_level('INFO', logger='fabric_utils.direct_interface.orchestrator'):
        orchestrator.update_batch_instance(1, 'GO')

    messages = [r.getMessage() for r in caplog.records]
    assert any('omd.UpdateBatchInstance ok' in m and 'attempt 3' in m and 'ms' in m for m in messages)


def test_end_batch_module_instances_accepts_load_window_datetimes():
    """Regression: a datetime in a module result raised TypeError instead of reaching DIRECT or returning a Result."""
    client = _FakeClient(payload={'SuccessIndicator': 'Y'})
    orchestrator = DirectOrchestrator(client=client)
    sydney = timezone(timedelta(hours=10))

    response = orchestrator.end_batch_module_instances(
        7,
        [
            {
                'ModuleInstanceId': 1,
                'StartValue': datetime(2026, 1, 1, 6, 30, 15, 250, tzinfo=UTC),
                'EndValue': datetime(2026, 2, 1, 10, 0, tzinfo=sydney),
            },
            {'ModuleInstanceId': 2, 'StartValue': datetime(2026, 1, 1), 'RowCountInsert': 3},
        ],
    )

    assert response.success is True
    sent = json.loads(client.calls[0]['parameters'][1])
    assert sent[0]['StartValue'] == '2026-01-01 06:30:15.000250'
    assert sent[0]['EndValue'] == '2026-02-01 00:00:00'
    assert sent[1] == {'ModuleInstanceId': 2, 'StartValue': '2026-01-01 00:00:00', 'RowCountInsert': 3}


def test_end_batch_module_instances_without_results_sends_null():
    client = _FakeClient(payload={'SuccessIndicator': 'Y'})

    DirectOrchestrator(client=client).end_batch_module_instances(7, None, 'Failure')

    assert client.calls[0]['parameters'][:3] == (7, None, 'Failure')


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------
def _sent_arguments(client: _FakeClient) -> dict[str, object]:
    """Pair each ``@Name = ?`` in the executed SQL with the value bound to it."""
    names = re.findall(r'@(\w+)\s*=\s*\?', client.calls[0]['sql'])
    return dict(zip(names, client.calls[0]['parameters'], strict=True))


def test_register_batch_defaults_match_the_procedure():
    client = _FakeClient(payload={'SuccessIndicator': 'Y', 'Metadata': {'BatchId': 12}})

    response = DirectOrchestrator(client=client).register_batch('DAILY_LOAD')

    assert response.success is True
    assert response.metadata['procedure'] == 'omd.RegisterBatch'
    assert response.metadata['BatchId'] == 12
    assert _sent_arguments(client) == {
        'BatchCode': 'DAILY_LOAD',
        'BatchType': None,
        'BatchFrequency': 'On-demand',
        'BatchActiveIndicator': 'Y',
        'BatchDescription': None,
        'Debug': 'N',
    }


def test_register_batch_binds_every_argument_to_its_parameter():
    client = _FakeClient(payload={'SuccessIndicator': 'Y', 'Metadata': {'BatchId': '12'}})

    response = DirectOrchestrator(debug=True, client=client).register_batch(
        'DAILY_LOAD',
        batch_type='Notebook',
        batch_frequency='Scheduled',
        batch_active_indicator='N',
        batch_description='Nightly load',
    )

    assert response.metadata['BatchId'] == 12
    assert _sent_arguments(client) == {
        'BatchCode': 'DAILY_LOAD',
        'BatchType': 'Notebook',
        'BatchFrequency': 'Scheduled',
        'BatchActiveIndicator': 'N',
        'BatchDescription': 'Nightly load',
        'Debug': 'Y',
    }


def test_register_module_defaults_match_the_procedure():
    client = _FakeClient(payload={'SuccessIndicator': 'Y', 'Metadata': {'ModuleId': 34}})

    response = DirectOrchestrator(client=client).register_module('LOAD_CUSTOMERS', 'STG')

    assert response.success is True
    assert response.metadata['procedure'] == 'omd.RegisterModule'
    assert response.metadata['ModuleId'] == 34
    assert _sent_arguments(client) == {
        'ModuleCode': 'LOAD_CUSTOMERS',
        'ModuleAreaCode': 'STG',
        'ModuleType': 'SQL',
        'Executable': '',
        'ModuleDescription': '',
        'ModuleSourceDataObject': 'N/A',
        'ModuleTargetDataObject': 'N/A',
        'ModuleFrequency': 'On-demand',
        'ModuleActiveIndicator': 'Y',
        'Debug': 'N',
    }


def test_register_module_binds_every_argument_to_its_parameter():
    client = _FakeClient(payload={'SuccessIndicator': 'Y', 'Metadata': {'ModuleId': '34'}})

    response = DirectOrchestrator(debug=True, client=client).register_module(
        'LOAD_CUSTOMERS',
        module_area_code='INT',
        module_type='Spark SQL',
        executable='SELECT 1',
        module_description='Load customers',
        module_source_data_object='[dbo].[source]',
        module_target_data_object='[dbo].[target]',
        module_frequency='Scheduled',
        module_active_indicator='N',
    )

    assert response.metadata['ModuleId'] == 34
    assert _sent_arguments(client) == {
        'ModuleCode': 'LOAD_CUSTOMERS',
        'ModuleAreaCode': 'INT',
        'ModuleType': 'Spark SQL',
        'Executable': 'SELECT 1',
        'ModuleDescription': 'Load customers',
        'ModuleSourceDataObject': '[dbo].[source]',
        'ModuleTargetDataObject': '[dbo].[target]',
        'ModuleFrequency': 'Scheduled',
        'ModuleActiveIndicator': 'N',
        'Debug': 'Y',
    }


def test_register_module_derives_success_from_the_module_id():
    """DIRECT before 2.2.5 returns SuccessIndicator N for a module it has just created."""
    client = _FakeClient(payload={'SuccessIndicator': 'Y', 'Metadata': {'ModuleId': 34}})

    DirectOrchestrator(client=client).register_module('LOAD_CUSTOMERS', 'STG')

    assert "CASE WHEN @ModuleId IS NOT NULL THEN N'Y'" in client.calls[0]['sql']


@pytest.mark.parametrize(
    ('method', 'arguments', 'procedure'),
    [
        ('register_batch', ('DAILY_LOAD',), 'omd.RegisterBatch'),
        ('register_module', ('LOAD_CUSTOMERS', 'UNKNOWN_AREA'), 'omd.RegisterModule'),
    ],
)
def test_registration_returns_a_failed_result_when_the_procedure_throws(method, arguments, procedure):
    client = _FakeClient(raise_exc=RuntimeError('FOREIGN KEY constraint'))

    response = getattr(DirectOrchestrator(client=client), method)(*arguments)

    assert response.success is False
    assert response.error_message == f'{procedure} execution failed'
    assert 'FOREIGN KEY constraint' in str(response.exception)

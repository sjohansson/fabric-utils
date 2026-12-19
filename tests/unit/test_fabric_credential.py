"""Tests for the Fabric-native SQL credential helpers."""

from __future__ import annotations

import base64
import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from fabric_utils.utils import _fabric_credential as fc
from fabric_utils.utils._fabric_credential import (
    TOKEN_REFRESH_MARGIN,
    FabricFirstCredential,
    FabricNotebookCredential,
    FabricUnavailableError,
    _AccessToken,
    _is_fabric_runtime,
    _jwt_expiry,
    resolve_fabric_audience,
)


def _jwt(exp: int | None = None, **claims) -> str:
    payload = dict(claims)
    if exp is not None:
        payload['exp'] = exp

    def seg(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip('=')

    return f'{seg({"alg": "none"})}.{seg(payload)}.sig'


def _fabric(get_token):
    return SimpleNamespace(credentials=SimpleNamespace(getToken=get_token))


# ---------------------------------------------------------------------------
# _is_fabric_runtime / _jwt_expiry
# ---------------------------------------------------------------------------
class TestIsFabricRuntime:
    def test_true_when_real_module_loaded(self):
        fake_nb = _fabric(MagicMock())
        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            assert _is_fabric_runtime() is True

    def test_false_when_module_missing(self):
        with patch.dict('sys.modules', {'notebookutils': None}):
            assert _is_fabric_runtime() is False

    def test_false_when_stub_loaded(self):
        from fabric_utils.utils._notebookutils_stub import notebookutils

        with patch.dict('sys.modules', {'notebookutils': notebookutils}):
            assert _is_fabric_runtime() is False

    def test_package_name_in_module_path_does_not_make_it_a_stub(self):
        fake_nb = _fabric(MagicMock())
        fake_nb.__file__ = '/workspace/fabric_utils/notebookutils.py'
        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            assert _is_fabric_runtime() is True


class TestJwtExpiry:
    def test_reads_exp_claim(self):
        assert _jwt_expiry(_jwt(exp=1700000000)) == 1700000000

    def test_none_for_opaque_or_missing_exp(self):
        assert _jwt_expiry('opaque-token') is None
        assert _jwt_expiry(_jwt(sub='x')) is None
        assert _jwt_expiry('a.!!!.c') is None


# ---------------------------------------------------------------------------
# FabricNotebookCredential
# ---------------------------------------------------------------------------
class TestFabricNotebookCredential:
    def test_returns_access_token_from_notebookutils(self):
        fake_nb = _fabric(MagicMock(return_value='fake-jwt-token'))

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricNotebookCredential()
            result = cred.get_token('https://database.windows.net/.default')

        assert result.token == 'fake-jwt-token'
        assert result.expires_on > 0
        fake_nb.credentials.getToken.assert_called_once_with('https://database.windows.net/')

    def test_expires_on_defaults_to_one_hour_for_opaque_tokens(self):
        fake_nb = _fabric(MagicMock(return_value='tok'))
        before = int(time.time()) + 3600

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            result = FabricNotebookCredential().get_token('https://database.windows.net/.default')

        after = int(time.time()) + 3600
        assert before <= result.expires_on <= after

    def test_expires_on_read_from_jwt(self):
        exp = int(time.time()) + 1800
        fake_nb = _fabric(MagicMock(return_value=_jwt(exp=exp)))

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            result = FabricNotebookCredential().get_token('https://database.windows.net/.default')

        assert result.expires_on == exp

    def test_scope_is_required(self):
        with pytest.raises(ValueError, match='OAuth scope is required'):
            FabricNotebookCredential().get_token()

    @pytest.mark.parametrize(
        ('scope', 'audience'),
        [
            ('https://database.windows.net/.default', 'https://database.windows.net/'),
            ('https://database.windows.net//.default', 'https://database.windows.net/'),
            ('HTTPS://DATABASE.WINDOWS.NET/.default', 'https://database.windows.net/'),
            ('https://vault.azure.net/.default', 'keyvault'),
            ('https://storage.azure.com/.default', 'storage'),
            ('https://api.fabric.microsoft.com/.default', 'pbi'),
            ('https://analysis.windows.net/powerbi/api/.default', 'pbi'),
            ('https://graph.microsoft.com/.default', 'https://graph.microsoft.com/.default'),
            ('api://custom-app/.default', 'api://custom-app/.default'),
        ],
    )
    def test_scope_maps_to_notebookutils_audience(self, scope, audience):
        assert resolve_fabric_audience(scope) == audience
        fake_nb = _fabric(MagicMock(return_value='tok'))
        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            FabricNotebookCredential().get_token(scope, 'ignored-second-scope')

        fake_nb.credentials.getToken.assert_called_once_with(audience)

    def test_tokens_cached_per_audience(self):
        get_token = MagicMock(side_effect=lambda audience: f'tok-for-{audience}')
        with patch.dict('sys.modules', {'notebookutils': _fabric(get_token)}):
            cred = FabricNotebookCredential()
            sql = cred.get_token('https://database.windows.net/.default')
            kv = cred.get_token('https://vault.azure.net/.default')
            assert cred.get_token('https://database.windows.net/.default') is sql
            assert cred.get_token('https://vault.azure.net/.default') is kv

        assert sql.token == 'tok-for-https://database.windows.net/'
        assert kv.token == 'tok-for-keyvault'
        assert get_token.call_count == 2

    def test_raises_fabric_unavailable_when_notebookutils_missing(self):
        with patch.dict('sys.modules', {'notebookutils': None}):
            cred = FabricNotebookCredential()
            with pytest.raises(FabricUnavailableError, match='Not running inside Microsoft Fabric'):
                cred.get_token('https://database.windows.net/.default')

    def test_token_is_cached_until_refresh_margin(self, monkeypatch):
        now = 1_000_000.0
        monkeypatch.setattr(fc.time, 'time', lambda: now)
        exp = int(now) + 1000
        get_token = MagicMock(side_effect=[_jwt(exp=exp, n=1), _jwt(exp=exp + 5000, n=2)])
        fake_nb = _fabric(get_token)

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricNotebookCredential()
            first = cred.get_token('https://database.windows.net/.default')
            second = cred.get_token('https://database.windows.net/.default')
            assert first is second
            assert get_token.call_count == 1

            # Just before the refresh margin: still cached.
            now = exp - TOKEN_REFRESH_MARGIN - 1
            assert cred.get_token('https://database.windows.net/.default') is first
            assert get_token.call_count == 1

            # Inside the refresh margin: refreshed.
            now = exp - TOKEN_REFRESH_MARGIN + 1
            third = cred.get_token('https://database.windows.net/.default')
            assert third is not first
            assert third.expires_on == exp + 5000
            assert get_token.call_count == 2

    def test_clear_cache_forces_refresh(self):
        get_token = MagicMock(return_value=_jwt(exp=int(time.time()) + 3600))
        with patch.dict('sys.modules', {'notebookutils': _fabric(get_token)}):
            cred = FabricNotebookCredential()
            cred.get_token('https://database.windows.net/.default')
            cred.clear_cache()
            cred.get_token('https://database.windows.net/.default')
        assert get_token.call_count == 2


# ---------------------------------------------------------------------------
# FabricFirstCredential
# ---------------------------------------------------------------------------
class TestFabricFirstCredential:
    def test_uses_fabric_token_when_available(self):
        fake_nb = _fabric(MagicMock(return_value='fabric-token'))
        fallback = MagicMock()

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            result = cred.get_token('https://database.windows.net/.default')

        assert result.token == 'fabric-token'
        assert cred._fabric_available is True
        fallback.get_token.assert_not_called()

    def test_logs_audience_of_fabric_token(self, caplog):
        """Regression: every Fabric-issued token was logged as a SQL token."""
        fake_nb = _fabric(MagicMock(return_value='fabric-token'))

        with patch.dict('sys.modules', {'notebookutils': fake_nb}), caplog.at_level('DEBUG', logger=fc.__name__):
            FabricFirstCredential(fallback=MagicMock()).get_token('https://vault.azure.net/.default')

        assert "Obtained token for audience 'keyvault'" in caplog.text
        assert 'SQL' not in caplog.text

    def test_transient_fabric_failure_falls_back_but_does_not_disable(self):
        fabric_get_token = MagicMock(side_effect=[RuntimeError('Py4J timeout'), 'fabric-token'])
        fake_nb = _fabric(fabric_get_token)
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='fallback-token', expires_on=int(time.time()) + 10)

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            first = cred.get_token('https://database.windows.net/.default')
            assert first.token == 'fallback-token'
            assert cred._fabric_available is None  # not disabled
            fallback.get_token.assert_called_once_with('https://database.windows.net/.default')

            second = cred.get_token('https://database.windows.net/.default')

        assert second.token == 'fabric-token'
        assert cred._fabric_available is True
        assert fabric_get_token.call_count == 2
        assert fallback.get_token.call_count == 1

    def test_transient_fabric_failure_logs_audience(self, caplog):
        fake_nb = _fabric(MagicMock(side_effect=RuntimeError('token unavailable')))
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='fallback-token', expires_on=0)

        with (
            patch.dict('sys.modules', {'notebookutils': fake_nb}),
            caplog.at_level('WARNING', logger='fabric_utils.utils._fabric_credential'),
        ):
            FabricFirstCredential(fallback=fallback).get_token('https://database.windows.net/.default')

        assert "audience 'https://database.windows.net/'" in caplog.text

    def test_fallback_failure_includes_transient_fabric_error_note(self):
        fake_nb = _fabric(MagicMock(side_effect=RuntimeError('Fabric token failed')))
        fallback = MagicMock()
        fallback.get_token.side_effect = RuntimeError('fallback token failed')

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            with pytest.raises(RuntimeError, match='fallback token failed') as exc_info:
                cred.get_token('https://database.windows.net/.default')

        assert any('notebookutils.credentials.getToken failed first' in note for note in exc_info.value.__notes__)
        assert any('Fabric token failed' in note for note in exc_info.value.__notes__)

    def test_falls_back_when_notebookutils_missing_and_disables_fabric(self):
        fallback_token = _AccessToken(token='dac-token', expires_on=9999999999)
        fallback = MagicMock()
        fallback.get_token.return_value = fallback_token

        with patch.dict('sys.modules', {'notebookutils': None}):
            cred = FabricFirstCredential(fallback=fallback)
            result = cred.get_token('scope1', 'scope2')

        assert result.token == 'dac-token'
        assert cred._fabric_available is False
        fallback.get_token.assert_called_once_with('scope1', 'scope2')

    @pytest.mark.parametrize('exc', [ImportError('no notebookutils'), FabricUnavailableError('no credentials')])
    def test_definitive_errors_disable_fabric_path(self, exc):
        fabric_get_token = MagicMock(side_effect=exc)
        fake_nb = _fabric(fabric_get_token)
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='dac', expires_on=0)

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            cred.get_token('s')
            assert cred._fabric_available is False
            cred.get_token('s')

        assert fabric_get_token.call_count == 1
        assert fallback.get_token.call_count == 2

    def test_falls_back_on_generic_exception(self):
        fake_nb = _fabric(MagicMock(side_effect=Exception('Py4J error')))
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='dac-token', expires_on=0)

        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            result = cred.get_token('https://database.windows.net/.default')

        assert result.token == 'dac-token'

    def test_fallback_token_cached_until_refresh_margin(self, monkeypatch):
        now = 2_000_000.0
        monkeypatch.setattr(fc.time, 'time', lambda: now)
        fallback = MagicMock()
        fallback.get_token.side_effect = [
            _AccessToken(token='one', expires_on=int(now) + 1000),
            _AccessToken(token='two', expires_on=int(now) + 9000),
        ]

        with patch.dict('sys.modules', {'notebookutils': None}):
            cred = FabricFirstCredential(fallback=fallback)
            assert cred.get_token('s').token == 'one'
            assert cred.get_token('s').token == 'one'
            now = now + 1000 - TOKEN_REFRESH_MARGIN + 1
            assert cred.get_token('s').token == 'two'

        assert fallback.get_token.call_count == 2

    def test_fabric_path_uses_requested_scope_audience(self):
        get_token = MagicMock(side_effect=lambda audience: f'tok-{audience}')
        fallback = MagicMock()
        with patch.dict('sys.modules', {'notebookutils': _fabric(get_token)}):
            cred = FabricFirstCredential(fallback=fallback)
            kv = cred.get_token('https://vault.azure.net/.default')
            storage = cred.get_token('https://storage.azure.com/.default')
            pbi = cred.get_token('https://api.fabric.microsoft.com/.default')
            assert cred.get_token('https://vault.azure.net/.default') is kv

        assert (kv.token, storage.token, pbi.token) == ('tok-keyvault', 'tok-storage', 'tok-pbi')
        assert get_token.call_count == 3
        fallback.get_token.assert_not_called()

    def test_fallback_cache_is_per_scope(self):
        fallback = MagicMock()
        fallback.get_token.side_effect = lambda *scopes, **_: _AccessToken(token=scopes[0], expires_on=9999999999)
        with patch.dict('sys.modules', {'notebookutils': None}):
            cred = FabricFirstCredential(fallback=fallback)
            assert cred.get_token('a').token == 'a'
            assert cred.get_token('b').token == 'b'
            assert cred.get_token('a').token == 'a'
        assert fallback.get_token.call_count == 2

    def test_fabric_token_refreshed_before_expiry(self, monkeypatch):
        now = 3_000_000.0
        monkeypatch.setattr(fc.time, 'time', lambda: now)
        exp = int(now) + 600
        fabric_get_token = MagicMock(side_effect=[_jwt(exp=exp, n=1), _jwt(exp=exp + 3600, n=2)])
        fallback = MagicMock()

        with patch.dict('sys.modules', {'notebookutils': _fabric(fabric_get_token)}):
            cred = FabricFirstCredential(fallback=fallback)
            first = cred.get_token('s')
            now = exp - TOKEN_REFRESH_MARGIN + 1
            second = cred.get_token('s')

        assert first.token != second.token
        assert second.expires_on == exp + 3600
        fallback.get_token.assert_not_called()


# ---------------------------------------------------------------------------
# _AccessToken
# ---------------------------------------------------------------------------
class TestAccessToken:
    def test_fields(self):
        tok = _AccessToken(token='abc', expires_on=123)
        assert tok.token == 'abc'
        assert tok.expires_on == 123
        assert tok[0] == 'abc'
        assert tok[1] == 123


class TestFabricFirstCredentialAttributeError:
    def test_attribute_error_from_get_token_is_transient(self):
        fake_nb = _fabric(MagicMock(side_effect=AttributeError('py4j proxy closing')))
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='dac', expires_on=0)
        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            cred.get_token('s')
            assert cred._fabric_available is None

    def test_missing_get_token_api_disables_fabric_path(self):
        fake_nb = SimpleNamespace(credentials=SimpleNamespace())
        fallback = MagicMock()
        fallback.get_token.return_value = _AccessToken(token='dac', expires_on=0)
        with patch.dict('sys.modules', {'notebookutils': fake_nb}):
            cred = FabricFirstCredential(fallback=fallback)
            cred.get_token('s')
            assert cred._fabric_available is False

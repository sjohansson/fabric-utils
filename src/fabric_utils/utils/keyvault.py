"""Azure Key Vault secret retrieval.

Inside a Fabric notebook, identity-based lookups go through
``notebookutils.credentials.getSecret`` (the workspace/user identity, no SDK
round-trip). Outside Fabric they fall back to ``azure-keyvault-secrets`` with
:class:`~fabric_utils.utils._fabric_credential.FabricFirstCredential` wrapping
``DefaultAzureCredential`` (``az login``, environment variables, ...).
Service-principal lookups always use the explicit ``ClientSecretCredential``.

Which function to use

* :func:`get_secret` returns the secret or raises. Use it in a notebook that cannot continue without the secret.
  It authenticates as the runtime identity (the workspace identity or the notebook user), or as a service principal
  when you pass ``tenant_id``, ``client_id`` and ``client_secret``.
* :func:`try_get_secret` takes the same arguments but returns a :class:`~fabric_utils.result.Result` instead of
  raising, so you can handle a missing secret yourself.
* :func:`get_secret_sp` always uses an explicit service principal. :func:`get_secret_identity` always uses the
  runtime identity.

The vault is given as a name (``myvault``) or a full URL; the URL form is ``https://<name>.vault.azure.net/``
(see :func:`vault_url`).

Inside Fabric, ``DefaultAzureCredential`` cannot find a managed identity because Fabric exposes no IMDS endpoint.
That is why the identity path uses ``notebookutils`` there and only falls back to ``DefaultAzureCredential`` outside
Fabric.

:class:`SecretStr` hides its value only in ``repr``; ``str(secret)``, f-strings, ``print`` and JSON return the real
value. Never print or log a secret. The utils readme (``src/fabric_utils/utils/readme.md``) has the details.

All SDK imports are lazy so this module is importable without the Azure
packages installed.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from ..result import Result

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = [
    'SecretStr',
    'get_secret',
    'get_secret_identity',
    'get_secret_sp',
    'try_get_secret',
    'vault_url',
]

logger = logging.getLogger(__name__)

_VAULT_SUFFIX = '.vault.azure.net'


class SecretStr(str):
    """``str`` subclass whose ``repr`` is redacted, so a ``Result`` holding it cannot leak the value.

    It behaves as the plain string everywhere a ``str`` is accepted (SDK calls,
    ``str()``, concatenation); only ``repr()`` (used by dataclass reprs, notebook
    cell output and ``'%r'`` logging) is masked. Use :meth:`get_secret_value` to
    obtain a plain ``str``.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        """Return a redacted representation."""
        return "SecretStr('**********')"

    def get_secret_value(self) -> str:
        """Return the secret as a plain ``str``."""
        return str.__str__(self)


def vault_url(vault_name: str) -> str:
    """Normalise a Key Vault name, host or URL to an ``https://`` vault URL.

    A bare name (no dot) means the public cloud and becomes
    ``https://<name>.vault.azure.net``. Vaults in other Azure clouds (for
    example ``myvault.vault.azure.cn``) are given as the host or full URL,
    which are used as they are.

    Parameters
    ----------
    vault_name : str
        ``'myvault'``, a host such as ``'myvault.vault.azure.net'`` or a full ``https://`` URL.

    Returns
    -------
    str
        Vault URL without a trailing slash.
    """
    name = vault_name.strip()
    if not name:
        raise ValueError('vault_name must not be empty')
    if '://' in name:
        return name.rstrip('/')
    name = name.rstrip('/')
    if '.' in name:
        return f'https://{name}'
    return f'https://{name}{_VAULT_SUFFIX}'


def _fabric_notebookutils() -> Any | None:
    """Return the real Fabric ``notebookutils`` module, or ``None`` outside Fabric."""
    from ._notebookutils_stub import real_notebookutils

    mod = real_notebookutils()
    if mod is None:
        return None
    credentials = getattr(mod, 'credentials', None)
    if credentials is None or not hasattr(credentials, 'getSecret'):
        return None
    return mod


def _require_value(value: str | None, vault: str, secret_name: str) -> SecretStr:
    if value is None:
        raise LookupError(f'secret {secret_name!r} in {vault} has no value')
    return SecretStr(value)


def _close_quietly(resource: Any) -> None:
    close = getattr(resource, 'close', None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - best effort cleanup
            logger.debug('Failed to close %s', type(resource).__name__, exc_info=True)


def _fetch_with_sdk(vault: str, secret_name: str, credential_factory: Callable[[], Any]) -> SecretStr:
    from azure.keyvault.secrets import SecretClient

    credential = credential_factory()
    client = None
    try:
        client = SecretClient(vault_url=vault, credential=credential)
        return _require_value(client.get_secret(secret_name).value, vault, secret_name)
    finally:
        if client is not None:
            _close_quietly(client)
        _close_quietly(credential)


def _identity_credential() -> Any:
    from azure.identity import DefaultAzureCredential

    from ._fabric_credential import FabricFirstCredential

    return FabricFirstCredential(fallback=DefaultAzureCredential())


def _fetch_identity(vault_name: str, secret_name: str) -> SecretStr:
    vault = vault_url(vault_name)
    nbu = _fabric_notebookutils()
    if nbu is not None:
        logger.debug('Reading secret %r from %s via notebookutils.credentials.getSecret', secret_name, vault)
        return _require_value(nbu.credentials.getSecret(vault, secret_name), vault, secret_name)
    logger.debug('Reading secret %r from %s via azure-keyvault-secrets (identity)', secret_name, vault)
    return _fetch_with_sdk(vault, secret_name, _identity_credential)


def _fetch_sp(tenant_id: str, client_id: str, client_secret: str, vault_name: str, secret_name: str) -> SecretStr:
    vault = vault_url(vault_name)

    def _credential() -> Any:
        from azure.identity import ClientSecretCredential

        return ClientSecretCredential(tenant_id=tenant_id, client_id=client_id, client_secret=client_secret)

    logger.debug('Reading secret %r from %s via service principal %s', secret_name, vault, client_id)
    return _fetch_with_sdk(vault, secret_name, _credential)


def get_secret_sp(
    tenant_id: str,
    client_id: str,
    client_secret: str,
    vault_name: str,
    secret_name: str,
) -> Result[SecretStr]:
    """Retrieve a Key Vault secret using Service Principal credentials.

    Parameters
    ----------
    tenant_id : str
        Azure AD tenant ID.
    client_id : str
        Service principal application (client) ID.
    client_secret : str
        Service principal client secret.
    vault_name : str
        Key Vault name or URL (see :func:`vault_url`).
    secret_name : str
        Name of the secret to retrieve.

    Returns
    -------
    Result[SecretStr]
        The secret value (a redacted-repr ``str`` subclass); ``.unwrap()`` raises the underlying exception on failure.
    """
    return Result.wrap(_fetch_sp, tenant_id, client_id, client_secret, vault_name, secret_name)


def get_secret_identity(vault_name: str, secret_name: str) -> Result[SecretStr]:
    """Retrieve a Key Vault secret using the workspace/managed/developer identity.

    In Fabric this is ``notebookutils.credentials.getSecret``; elsewhere it is
    ``SecretClient`` with ``DefaultAzureCredential`` (via ``FabricFirstCredential``).

    Parameters
    ----------
    vault_name : str
        Key Vault name or URL (see :func:`vault_url`).
    secret_name : str
        Name of the secret to retrieve.

    Returns
    -------
    Result[SecretStr]
        The secret value (a redacted-repr ``str`` subclass); ``.unwrap()`` raises the underlying exception on failure.
    """
    return Result.wrap(_fetch_identity, vault_name, secret_name)


def try_get_secret(
    vault_name: str,
    secret_name: str,
    *,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> Result[SecretStr]:
    """Retrieve a secret, choosing service-principal or identity auth from the arguments.

    Parameters
    ----------
    vault_name : str
        Key Vault name or URL (see :func:`vault_url`).
    secret_name : str
        Name of the secret to retrieve.
    tenant_id, client_id, client_secret : str | None
        Give all three to authenticate as a service principal; give none to
        use the runtime identity. Giving only some of them is an error.

    Returns
    -------
    Result[SecretStr]
        The secret value, or a failed result carrying the exception.
    """
    sp_args = (tenant_id, client_id, client_secret)
    if all(sp_args):
        return get_secret_sp(str(tenant_id), str(client_id), str(client_secret), vault_name, secret_name)
    if any(sp_args):
        return Result.from_exception(
            ValueError('tenant_id, client_id and client_secret must be given together (or none of them)')
        )
    return get_secret_identity(vault_name, secret_name)


def get_secret(
    vault_name: str,
    secret_name: str,
    *,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> SecretStr:
    """Retrieve a secret or raise (convenience wrapper over :func:`try_get_secret`).

    Parameters
    ----------
    vault_name : str
        Key Vault name or URL (see :func:`vault_url`).
    secret_name : str
        Name of the secret to retrieve.
    tenant_id, client_id, client_secret : str | None
        Optional service-principal credentials; see :func:`try_get_secret`.

    Returns
    -------
    SecretStr
        The secret value (a ``str`` whose ``repr`` is redacted).
    """
    return try_get_secret(
        vault_name, secret_name, tenant_id=tenant_id, client_id=client_id, client_secret=client_secret
    ).unwrap()

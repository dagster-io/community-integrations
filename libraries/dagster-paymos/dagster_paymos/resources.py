"""Dagster ConfigurableResource for the Paymos Merchant API."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

import dagster as dg
import httpx
from pydantic import Field, field_serializer, field_validator

from .client import (
    PaymosClient,
    PaymosConfigurationError,
    PaymosKeyScopeError,
    _is_payment_key,
    _is_payout_key,
)
from .constants import (
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
    MAX_TIMEOUT_SECONDS,
    MIN_TIMEOUT_SECONDS,
    PAYMOS_BASE_URL,
)
from .signing import WebhookVerifier, normalize_base_url


def _format_env_var(value: dg.EnvVar) -> str:
    return f"EnvVar({value.env_var_name!r})"


def _mask_key(value: str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, dg.EnvVar):
        return _format_env_var(value)
    if not isinstance(value, str) or not value:
        return None
    if len(value) > 8:
        return f"{value[:8]}***"
    return "***"


def _format_public_field(value: str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, dg.EnvVar):
        return _format_env_var(value)
    return value


def _format_secret_field(value: str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, dg.EnvVar):
        return _format_env_var(value)
    if isinstance(value, str) and value == "":
        return ""
    return "[REDACTED]"


class PaymosResource(dg.ConfigurableResource):
    """Dagster :class:`~dagster.ConfigurableResource` for the Paymos Merchant API.

    Supports both literal credentials and Dagster :class:`~dagster.EnvVar`
    definitions (for example ``api_key=dg.EnvVar("PAYMOS_API_KEY")``).

    Maintains strict least-privilege separation between:
    - Payment credentials (``api_key`` / ``api_secret``, ``pk_live_*`` or ``pk_test_*``)
      accessed via :meth:`get_client` for invoices, refunds, and payment channels.
    - Payout credentials (``payout_api_key`` / ``payout_api_secret``,
      ``rk_live_*`` or ``rk_test_*``) accessed via :meth:`get_payout_client`
      for unified balances and withdrawals.
    - Webhook signing secret (``webhook_secret``, ``whsec_*``) used by
      :meth:`verify_webhook` and :meth:`construct_webhook_event`.

    Secret values are redacted from ``repr()``, ``str()``, ``model_dump()``,
    and ``model_dump_json()`` so they are never leaked into Dagster logs or
    serialized diagnostics.
    """

    api_key: str | None = Field(
        default=None,
        description=(
            "Paymos Payment API key (pk_live_* or pk_test_*) for invoices, "
            "refunds, and payment channels. Supports dagster.EnvVar."
        ),
    )
    api_secret: str | None = Field(
        default=None,
        repr=False,
        description=(
            "HMAC-SHA256 signing secret paired with api_key (sk_*). "
            "Supports dagster.EnvVar. Redacted in repr/logs/model_dump."
        ),
    )
    project_id: str | None = Field(
        default=None,
        description=(
            "Default Paymos project ID (prj_*) applied when creating invoices or payment channels."
        ),
    )
    payout_api_key: str | None = Field(
        default=None,
        description=(
            "Paymos Payout API key (rk_live_* or rk_test_*) for unified balances "
            "and withdrawals. Supports dagster.EnvVar."
        ),
    )
    payout_api_secret: str | None = Field(
        default=None,
        repr=False,
        description=(
            "HMAC-SHA256 signing secret paired with payout_api_key (sk_*). "
            "Supports dagster.EnvVar. Redacted in repr/logs/model_dump."
        ),
    )
    webhook_secret: str | None = Field(
        default=None,
        repr=False,
        description=(
            "Paymos webhook signing secret (whsec_*) for verifying "
            "X-Webhook-Signature headers. Supports dagster.EnvVar."
        ),
    )
    base_url: str = Field(
        default=PAYMOS_BASE_URL,
        description=(
            "Paymos Merchant API root HTTPS origin (https://api.paymos.io for "
            "both Sandbox and Production). Supports dagster.EnvVar."
        ),
    )
    timeout_seconds: float = Field(
        default=DEFAULT_TIMEOUT_SECONDS,
        ge=MIN_TIMEOUT_SECONDS,
        le=MAX_TIMEOUT_SECONDS,
        description=(
            f"HTTP request timeout in seconds ({MIN_TIMEOUT_SECONDS} to {MAX_TIMEOUT_SECONDS})."
        ),
    )
    max_retries: int = Field(
        default=DEFAULT_MAX_RETRIES,
        ge=0,
        description=(
            "Maximum retries for idempotent GET/HEAD/OPTIONS calls and "
            "idempotent HTTP 429 responses."
        ),
    )

    @field_validator("base_url", mode="before")
    @classmethod
    def _validate_base_url(cls, value: Any) -> Any:
        if isinstance(value, dg.EnvVar):
            return value
        if not isinstance(value, str):
            raise ValueError("base_url must be a string or dagster.EnvVar.")
        return normalize_base_url(value)

    @field_validator("timeout_seconds", mode="before")
    @classmethod
    def _reject_bool_timeout_seconds(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("timeout_seconds must be a finite number, not a boolean.")
        return value

    @field_validator("timeout_seconds")
    @classmethod
    def _validate_timeout_seconds(cls, value: float) -> float:
        if (
            isinstance(value, bool)
            or not math.isfinite(value)
            or value < MIN_TIMEOUT_SECONDS
            or value > MAX_TIMEOUT_SECONDS
        ):
            raise ValueError(
                f"timeout_seconds must be a finite number between "
                f"{MIN_TIMEOUT_SECONDS} and {MAX_TIMEOUT_SECONDS}."
            )
        return float(value)

    @field_validator("max_retries", mode="before")
    @classmethod
    def _reject_bool_max_retries(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("max_retries must be a non-negative integer, not a boolean.")
        return value

    @field_serializer("api_secret", "payout_api_secret", "webhook_secret")
    def _serialize_secrets(self, value: str | None) -> str | None:
        return _format_secret_field(value)

    @field_serializer("api_key", "project_id", "payout_api_key", "base_url")
    def _serialize_public_fields(self, value: str | None) -> str | None:
        return _format_public_field(value)

    def __repr__(self) -> str:
        return (
            f"PaymosResource("
            f"api_key={_mask_key(self.api_key)!r}, "
            f"api_secret={_format_secret_field(self.api_secret)!r}, "
            f"project_id={_format_public_field(self.project_id)!r}, "
            f"payout_api_key={_mask_key(self.payout_api_key)!r}, "
            f"payout_api_secret={_format_secret_field(self.payout_api_secret)!r}, "
            f"webhook_secret={_format_secret_field(self.webhook_secret)!r}, "
            f"base_url={_format_public_field(self.base_url)!r}, "
            f"timeout_seconds={self.timeout_seconds!r})"
        )

    def __str__(self) -> str:
        return self.__repr__()

    def _ensure_resolved_base_url(self) -> str:
        if isinstance(self.base_url, dg.EnvVar):
            raise PaymosConfigurationError(
                "PaymosResource base_url EnvVar must be resolved by Dagster execution before use."
            )
        return self.base_url

    def get_client(
        self,
        *,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> PaymosClient:
        """Build a :class:`PaymosClient` scoped strictly to Payment operations (``pk_*``).

        Raises :class:`PaymosKeyScopeError` if ``api_key``/``api_secret`` are
        missing or if ``api_key`` is not a Payment key (``pk_live_*`` / ``pk_test_*``).
        """
        if (
            isinstance(self.api_key, dg.EnvVar)
            or isinstance(self.api_secret, dg.EnvVar)
            or isinstance(self.project_id, dg.EnvVar)
        ):
            raise PaymosConfigurationError(
                "PaymosResource EnvVar credentials must be resolved by Dagster execution "
                "before calling get_client()."
            )
        if not self.api_key or not self.api_secret:
            raise PaymosKeyScopeError(
                "Payment credentials (api_key and api_secret) must be configured on "
                "PaymosResource before calling get_client()."
            )
        if _is_payout_key(self.api_key) or not _is_payment_key(self.api_key):
            raise PaymosKeyScopeError(
                "PaymosResource.get_client() requires a Payment API key "
                "(pk_live_* or pk_test_*); use get_payout_client() for rk_* keys."
            )
        return PaymosClient(
            api_key=self.api_key,
            api_secret=self.api_secret,
            project_id=self.project_id,
            base_url=self._ensure_resolved_base_url(),
            timeout_seconds=self.timeout_seconds,
            max_retries=self.max_retries,
            transport=transport,
            clock=clock,
            sleep=sleep,
        )

    def get_payout_client(
        self,
        *,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> PaymosClient:
        """Build a :class:`PaymosClient` scoped strictly to Payout operations (``rk_*``).

        Raises :class:`PaymosKeyScopeError` if ``payout_api_key``/``payout_api_secret``
        are missing or if ``payout_api_key`` is not a Payout key (``rk_live_*`` / ``rk_test_*``).
        """
        if isinstance(self.payout_api_key, dg.EnvVar) or isinstance(
            self.payout_api_secret, dg.EnvVar
        ):
            raise PaymosConfigurationError(
                "PaymosResource payout EnvVar credentials must be resolved by Dagster execution "
                "before calling get_payout_client()."
            )
        if not self.payout_api_key or not self.payout_api_secret:
            raise PaymosKeyScopeError(
                "Payout credentials (payout_api_key and payout_api_secret) must be configured "
                "on PaymosResource before calling get_payout_client()."
            )
        if _is_payment_key(self.payout_api_key) or not _is_payout_key(self.payout_api_key):
            raise PaymosKeyScopeError(
                "PaymosResource.get_payout_client() requires a Payout API key "
                "(rk_live_* or rk_test_*); use get_client() for pk_* keys."
            )
        return PaymosClient(
            payout_api_key=self.payout_api_key,
            payout_api_secret=self.payout_api_secret,
            base_url=self._ensure_resolved_base_url(),
            timeout_seconds=self.timeout_seconds,
            max_retries=self.max_retries,
            transport=transport,
            clock=clock,
            sleep=sleep,
        )

    def _get_unauthenticated_client(
        self,
        *,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> PaymosClient:
        return PaymosClient(
            base_url=self._ensure_resolved_base_url(),
            timeout_seconds=self.timeout_seconds,
            max_retries=self.max_retries,
            transport=transport,
            clock=clock,
            sleep=sleep,
        )

    # ── High-level convenience methods (Payment scope: pk_*) ──────────────────

    def create_invoice(
        self,
        *,
        amount: str,
        currency: str,
        external_order_id: str,
        project_id: str | None = None,
        network: str | None = None,
        customer_fee_percent: int | None = None,
        client_id: str | None = None,
        products: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Create an invoice via ``POST /v1/invoices``."""
        with self.get_client() as client:
            return client.create_invoice(
                amount=amount,
                currency=currency,
                external_order_id=external_order_id,
                project_id=project_id,
                network=network,
                customer_fee_percent=customer_fee_percent,
                client_id=client_id,
                products=products,
            )

    def get_invoice(self, invoice_id: str) -> dict[str, Any]:
        """Fetch an invoice via ``GET /v1/invoices/{id}``."""
        with self.get_client() as client:
            return client.get_invoice(invoice_id)

    def list_invoices(
        self,
        *,
        project_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_order_id: str | None = None,
        created_from: int | None = None,
        created_to: int | None = None,
    ) -> dict[str, Any]:
        """List invoices via ``GET /v1/invoices``."""
        with self.get_client() as client:
            return client.list_invoices(
                project_id=project_id,
                limit=limit,
                cursor=cursor,
                status=status,
                external_order_id=external_order_id,
                created_from=created_from,
                created_to=created_to,
            )

    def iter_invoices(
        self,
        *,
        project_id: str | None = None,
        limit: int = 100,
        status: str | Sequence[str] | None = None,
        external_order_id: str | None = None,
        created_from: int | None = None,
        created_to: int | None = None,
        max_pages: int = DEFAULT_MAX_PAGES,
    ) -> Iterator[dict[str, Any]]:
        """Iterate across invoice pages via ``GET /v1/invoices``."""
        with self.get_client() as client:
            yield from client.iter_invoices(
                project_id=project_id,
                limit=limit,
                status=status,
                external_order_id=external_order_id,
                created_from=created_from,
                created_to=created_to,
                max_pages=max_pages,
            )

    def cancel_invoice(self, invoice_id: str, reason: str) -> dict[str, Any]:
        """Cancel an invoice via ``POST /v1/invoices/{id}/cancel``."""
        with self.get_client() as client:
            return client.cancel_invoice(invoice_id, reason)

    def confirm_invoice_payment(
        self,
        invoice_id: str,
        *,
        currency: str,
        network: str,
    ) -> dict[str, Any]:
        """Lock asset and network via ``POST /v1/invoices/{id}/confirm-payment``."""
        with self.get_client() as client:
            return client.confirm_invoice_payment(
                invoice_id,
                currency=currency,
                network=network,
            )

    def create_refund(
        self,
        *,
        invoice_id: str,
        mode: str,
        external_order_id: str,
    ) -> dict[str, Any]:
        """Create a server-calculated refund via ``POST /v1/refunds``."""
        with self.get_client() as client:
            return client.create_refund(
                invoice_id=invoice_id,
                mode=mode,
                external_order_id=external_order_id,
            )

    def get_refund(self, refund_id: str) -> dict[str, Any]:
        """Fetch a refund via ``GET /v1/refunds/{id}``."""
        with self.get_client() as client:
            return client.get_refund(refund_id)

    def list_refunds(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        invoice_id: str | None = None,
        status: str | Sequence[str] | None = None,
        created_from: str | None = None,
        created_to: str | None = None,
    ) -> dict[str, Any]:
        """List refunds via ``GET /v1/refunds``."""
        with self.get_client() as client:
            return client.list_refunds(
                limit=limit,
                cursor=cursor,
                invoice_id=invoice_id,
                status=status,
                created_from=created_from,
                created_to=created_to,
            )

    def create_payment_channel(
        self,
        *,
        external_id: str,
        project_id: str | None = None,
    ) -> dict[str, Any]:
        """Create or fetch a Payment Channel via ``POST /v1/payment-channels``."""
        with self.get_client() as client:
            return client.create_payment_channel(
                external_id=external_id,
                project_id=project_id,
            )

    def get_payment_channel(self, payment_channel_id: str) -> dict[str, Any]:
        """Fetch a Payment Channel via ``GET /v1/payment-channels/{id}``."""
        with self.get_client() as client:
            return client.get_payment_channel(payment_channel_id)

    def list_payment_channels(
        self,
        *,
        project_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_id: str | None = None,
    ) -> dict[str, Any]:
        """List Payment Channels via ``GET /v1/payment-channels``."""
        with self.get_client() as client:
            return client.list_payment_channels(
                project_id=project_id,
                limit=limit,
                cursor=cursor,
                status=status,
                external_id=external_id,
            )

    def list_payment_channel_deposits(
        self,
        *,
        project_id: str | None = None,
        payment_channel_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        confirmed_from: int | None = None,
    ) -> dict[str, Any]:
        """Read one page of the confirmed Payment Channel deposit feed."""
        with self.get_client() as client:
            return client.list_payment_channel_deposits(
                project_id=project_id,
                payment_channel_id=payment_channel_id,
                limit=limit,
                cursor=cursor,
                confirmed_from=confirmed_from,
            )

    def get_payment_channel_deposit(self, deposit_id: str) -> dict[str, Any]:
        """Fetch a single Payment Channel deposit via ``GET /v1/payment-channel-deposits/{id}``."""
        with self.get_client() as client:
            return client.get_payment_channel_deposit(deposit_id)

    # ── High-level convenience methods (Payout scope: rk_*) ───────────────────

    def get_balances(self) -> list[dict[str, Any]] | dict[str, Any]:
        """Fetch unified merchant asset balances via ``GET /v1/balances``."""
        with self.get_payout_client() as client:
            return client.get_balances()

    def create_withdrawal(
        self,
        *,
        destination_address: str,
        network: str,
        currency: str,
        amount: str,
        external_order_id: str,
    ) -> dict[str, Any]:
        """Create a single-recipient withdrawal via ``POST /v1/withdrawals``."""
        with self.get_payout_client() as client:
            return client.create_withdrawal(
                destination_address=destination_address,
                network=network,
                currency=currency,
                amount=amount,
                external_order_id=external_order_id,
            )

    def get_withdrawal(self, withdrawal_id: str) -> dict[str, Any]:
        """Fetch a withdrawal via ``GET /v1/withdrawals/{id}``."""
        with self.get_payout_client() as client:
            return client.get_withdrawal(withdrawal_id)

    def list_withdrawals(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_order_id: str | None = None,
        created_from: int | None = None,
        created_to: int | None = None,
    ) -> dict[str, Any]:
        """List withdrawals via ``GET /v1/withdrawals``."""
        with self.get_payout_client() as client:
            return client.list_withdrawals(
                limit=limit,
                cursor=cursor,
                status=status,
                external_order_id=external_order_id,
                created_from=created_from,
                created_to=created_to,
            )

    def cancel_withdrawal(self, withdrawal_id: str, reason: str) -> dict[str, Any]:
        """Cancel a withdrawal via ``POST /v1/withdrawals/{id}/cancel``."""
        with self.get_payout_client() as client:
            return client.cancel_withdrawal(withdrawal_id, reason)

    # ── System & Webhook helpers ──────────────────────────────────────────────

    def get_time(self) -> dict[str, Any]:
        """Fetch Paymos API server Unix timestamp via ``GET /v1/time``."""
        with self._get_unauthenticated_client() as client:
            return client.get_time()

    def verify_webhook(
        self,
        raw_body: bytes | bytearray | memoryview | str,
        signature_header: str | None,
        *,
        tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
        now_seconds: int | None = None,
    ) -> bool:
        """Verify a Paymos ``X-Webhook-Signature`` header using ``webhook_secret``."""
        if isinstance(self.webhook_secret, dg.EnvVar):
            raise PaymosConfigurationError(
                "PaymosResource webhook_secret EnvVar must be resolved by Dagster execution "
                "before verifying webhooks."
            )
        if not self.webhook_secret:
            raise PaymosConfigurationError(
                "webhook_secret must be configured on PaymosResource before verifying webhooks."
            )
        return WebhookVerifier.verify(
            raw_body,
            signature_header,
            self.webhook_secret,
            tolerance_seconds=tolerance_seconds,
            now_seconds=now_seconds,
        )

    def construct_webhook_event(
        self,
        raw_body: bytes | bytearray | memoryview | str,
        signature_header: str | None,
        *,
        tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
        now_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Verify ``X-Webhook-Signature`` and parse the Paymos webhook JSON event object."""
        if isinstance(self.webhook_secret, dg.EnvVar):
            raise PaymosConfigurationError(
                "PaymosResource webhook_secret EnvVar must be resolved by Dagster execution "
                "before verifying webhooks."
            )
        if not self.webhook_secret:
            raise PaymosConfigurationError(
                "webhook_secret must be configured on PaymosResource before verifying webhooks."
            )
        return WebhookVerifier.construct_event(
            raw_body,
            signature_header,
            self.webhook_secret,
            tolerance_seconds=tolerance_seconds,
            now_seconds=now_seconds,
        )

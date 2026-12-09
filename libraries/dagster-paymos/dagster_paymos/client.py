"""Synchronous httpx client for the Paymos Merchant API (/v1/*).

Provides:
- Canonical HMAC-SHA256 request signing via :func:`~dagster_paymos.signing.sign_request`
- Strict HTTPS-only public origin validation (no cleartext HTTP, no SSRF, no redirects)
- Strict Payment (``pk_*``) vs Payout (``rk_*``) key-scope guards
- Safe idempotent-only 5xx/transport retries and Retry-After-capped 429 retries
- RFC 9457 Problem Details error hierarchy with automatic secret redaction
"""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx

from .constants import (
    DEFAULT_BASE_DELAY_SECONDS,
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    INVOICE_STATUSES,
    MAX_PARSED_RETRY_AFTER_SECONDS,
    MAX_RESPONSE_BYTES,
    MAX_RETRY_DELAY_SECONDS,
    MAX_TIMEOUT_SECONDS,
    MIN_TIMEOUT_SECONDS,
    PAYMENT_CHANNEL_STATUSES,
    PAYMENT_KEY_PREFIXES,
    PAYMOS_BASE_URL,
    PAYOUT_KEY_PREFIXES,
    REFUND_MODES,
    USER_AGENT,
    WITHDRAWAL_STATUSES,
    is_crypto_currency,
    is_deposit_network,
    is_deposit_only_network,
    is_supported_currency,
    is_withdrawal_network,
)
from .signing import (
    PAYMOS_TIMESTAMP_HEADER,
    canonicalize_query,
    encode_path_segment,
    is_valid_payment_url,
    normalize_base_url,
    redact_secrets,
    sign_request,
    utf16_len,
    validate_api_key,
    validate_api_secret,
    validate_request_path,
)

KeyScope = Literal["payment", "payout", "none"]

_MAX_INT32 = 2_147_483_647
_MAX_CLIENT_ID_UTF16 = 200
_MAX_PRODUCT_TITLE_SCALARS = 200
_MAX_PRODUCT_DESCRIPTION_SCALARS = 2000

_INVOICE_STATUS_SET = frozenset(INVOICE_STATUSES)
_WITHDRAWAL_STATUS_SET = frozenset(WITHDRAWAL_STATUSES)
_CHANNEL_STATUS_SET = frozenset(PAYMENT_CHANNEL_STATUSES)
_REFUND_MODE_SET = frozenset(REFUND_MODES)

_NON_NEGATIVE_DECIMAL_RE = re.compile(r"^(?:0|[1-9]\d{0,19})(?:\.\d{1,18})?$", re.ASCII)
_POSITIVE_DIGIT_RE = re.compile(r"[1-9]", re.ASCII)
_ASCII_METHOD_RE = re.compile(r"^[A-Za-z]+$", re.ASCII)
_CONTROL_OR_C1_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")


class PaymosError(Exception):
    """Base exception for all dagster-paymos errors."""


class PaymosConfigurationError(PaymosError):
    """Raised when credentials, base URL, settings, or API call parameters are invalid."""


class PaymosKeyScopeError(PaymosConfigurationError):
    """Raised when a Payment key (``pk_*``) or Payout key (``rk_*``) violates scope boundaries."""


class PaymosInvalidPaymentUrlError(PaymosError):
    """Raised when an invoice response contains a missing or non-HTTPS ``payment_url``."""


def _redact_json_value(value: Any, secrets: Sequence[str]) -> Any:
    """Recursively redact secrets from parsed JSON structures (keys and values)."""
    if isinstance(value, str):
        return redact_secrets(value, secrets)
    if isinstance(value, Mapping):
        return {
            redact_secrets(str(k), secrets): _redact_json_value(v, secrets)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_redact_json_value(item, secrets) for item in value]
    if isinstance(value, tuple):
        return tuple(_redact_json_value(item, secrets) for item in value)
    return value


def parse_problem_details(raw_body: str, status: int | None = None) -> dict[str, Any] | None:
    """Parse RFC 9457 / RFC 7807 Paymos Problem Details without mutating nested codes."""
    if not isinstance(raw_body, str) or not raw_body.strip():
        return None
    try:
        parsed = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return None
    if not isinstance(parsed, dict):
        return None

    parsed_status = parsed.get("status")
    if status is not None and parsed_status is not None:
        if (
            isinstance(parsed_status, bool)
            or not isinstance(parsed_status, int)
            or parsed_status != status
        ):
            return None

    has_marker = any(
        isinstance(parsed.get(k), str) for k in ("type", "title", "detail", "code")
    ) or isinstance(parsed.get("errors"), list)
    if not has_marker:
        return None

    raw_errors = parsed.get("errors")
    errors: list[dict[str, Any]] = (
        [dict(item) for item in raw_errors if isinstance(item, dict)]
        if isinstance(raw_errors, list)
        else []
    )
    raw_field = parsed.get("field")
    result: dict[str, Any] = {
        "type": str(parsed["type"]) if isinstance(parsed.get("type"), str) else None,
        "title": str(parsed["title"]) if isinstance(parsed.get("title"), str) else None,
        "status": (
            parsed_status
            if isinstance(parsed_status, int) and not isinstance(parsed_status, bool)
            else status
        ),
        "detail": str(parsed["detail"]) if isinstance(parsed.get("detail"), str) else None,
        "code": str(parsed["code"]) if isinstance(parsed.get("code"), str) else None,
        "field": str(raw_field) if isinstance(raw_field, str) else None,
        "errors": errors,
    }
    if isinstance(parsed.get("trace_id"), str):
        result["trace_id"] = parsed["trace_id"]
    return result


def parse_retry_after_seconds(
    headers: Mapping[str, str],
    *,
    now: float | None = None,
) -> float | None:
    """Parse HTTP ``Retry-After`` (delta-seconds or HTTP-date) into non-negative seconds."""
    value: str | None = None
    for key, raw in headers.items():
        if key.lower() == "retry-after":
            value = str(raw).strip()
            break
    if not value:
        return None
    if value.isascii() and value.isdigit():
        significant = value.lstrip("0") or "0"
        if len(significant) > 10:
            return MAX_PARSED_RETRY_AFTER_SECONDS
        try:
            return min(float(int(significant)), MAX_PARSED_RETRY_AFTER_SECONDS)
        except (ValueError, OverflowError):
            return None
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now_ts = time.time() if now is None else float(now)
        delta = max(0.0, dt.timestamp() - now_ts)
        return min(delta, MAX_PARSED_RETRY_AFTER_SECONDS)
    except (TypeError, ValueError, OverflowError):
        return None


class PaymosApiError(PaymosError):
    """Represents a non-2xx HTTP response returned by the Paymos Merchant API.

    Automatically parses RFC 9457 Problem Details (``type``, ``title``, ``status``,
    ``detail``, ``code``, ``field``, ``errors``) and redacts all secret values.
    """

    def __init__(
        self,
        status: int,
        raw_body: str,
        headers: Mapping[str, str] | None = None,
        *,
        secrets_to_redact: Sequence[str] = (),
    ) -> None:
        self.status = status
        raw_text = raw_body if isinstance(raw_body, str) else ""
        self.headers = {
            str(k).lower(): redact_secrets(str(v), secrets_to_redact)
            for k, v in (headers or {}).items()
            if str(k).lower() != "authorization"
        }

        # Parse JSON BEFORE redaction so JSON unicode escapes (e.g. \u0073k_live_...)
        # are decoded and recursively redacted across both parsed fields and raw_body.
        parsed_raw_json: Any = None
        if raw_text.strip():
            try:
                parsed_raw_json = json.loads(raw_text)
            except (json.JSONDecodeError, ValueError, RecursionError):
                parsed_raw_json = None

        if parsed_raw_json is not None:
            redacted_json = _redact_json_value(parsed_raw_json, secrets_to_redact)
            safe_body = redact_secrets(
                json.dumps(redacted_json, separators=(",", ":"), ensure_ascii=False),
                secrets_to_redact,
            )
        else:
            safe_body = redact_secrets(raw_text, secrets_to_redact)

        self.raw_body = safe_body
        parsed = parse_problem_details(safe_body, status=status)
        if parsed is not None:
            parsed = _redact_json_value(parsed, secrets_to_redact)
        self.problem = parsed

        self.problem_type: str | None = (
            redact_secrets(self.problem["type"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("type"), str)
            else None
        )
        self.title: str | None = (
            redact_secrets(self.problem["title"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("title"), str)
            else None
        )
        self.detail: str | None = (
            redact_secrets(self.problem["detail"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("detail"), str)
            else None
        )
        self.code: str | None = (
            redact_secrets(self.problem["code"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("code"), str)
            else None
        )
        self.field: str | None = (
            redact_secrets(self.problem["field"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("field"), str)
            else None
        )
        self.trace_id: str | None = (
            redact_secrets(self.problem["trace_id"], secrets_to_redact)
            if self.problem and isinstance(self.problem.get("trace_id"), str)
            else None
        )
        self.errors: tuple[dict[str, Any], ...] = (
            tuple(self.problem.get("errors", [])) if self.problem else ()
        )

        summary = self.detail or self.title or self.code or f"HTTP {status}"
        message = f"Paymos API {status}"
        if self.code:
            message += f" ({self.code})"
        message += f": {summary}"
        super().__init__(redact_secrets(message, secrets_to_redact))

    @property
    def retry_after_seconds(self) -> int | None:
        seconds = parse_retry_after_seconds(self.headers)
        return None if seconds is None else math.ceil(seconds)


class PaymosValidationError(PaymosApiError):
    """HTTP 400 Bad Request returned by the Paymos API."""


class PaymosAuthenticationError(PaymosApiError):
    """HTTP 401 Unauthorized returned by the Paymos API."""


class PaymosPermissionError(PaymosAuthenticationError):
    """HTTP 403 Forbidden returned by the Paymos API."""


class PaymosNotFoundError(PaymosApiError):
    """HTTP 404 Not Found returned by the Paymos API."""


class PaymosConflictError(PaymosApiError):
    """HTTP 409 Conflict returned by the Paymos API."""


class PaymosGoneError(PaymosApiError):
    """HTTP 410 Gone returned by the Paymos API."""


class PaymosRateLimitError(PaymosApiError):
    """HTTP 429 Too Many Requests returned by the Paymos API."""


class PaymosServerError(PaymosApiError):
    """HTTP 5xx server error returned by the Paymos API."""


class PaymosUnavailableError(PaymosServerError):
    """HTTP 503 Service Unavailable returned by the Paymos API."""


_STATUS_ERROR_MAP: dict[int, type[PaymosApiError]] = {
    400: PaymosValidationError,
    401: PaymosAuthenticationError,
    403: PaymosPermissionError,
    404: PaymosNotFoundError,
    409: PaymosConflictError,
    410: PaymosGoneError,
    429: PaymosRateLimitError,
    503: PaymosUnavailableError,
}


def build_api_error(
    status: int,
    raw_body: str,
    headers: Mapping[str, str] | None = None,
    *,
    secrets_to_redact: Sequence[str] = (),
) -> PaymosApiError:
    """Instantiate the most specific :class:`PaymosApiError` subclass for an HTTP status."""
    error_cls = _STATUS_ERROR_MAP.get(
        status,
        PaymosServerError if status >= 500 else PaymosApiError,
    )
    return error_cls(status, raw_body, headers, secrets_to_redact=secrets_to_redact)


def is_valid_non_negative_decimal_amount(value: str) -> bool:
    """Validate a non-negative decimal string (1..20 integer digits, 0..18 fractional digits)."""
    if not isinstance(value, str):
        return False
    return bool(_NON_NEGATIVE_DECIMAL_RE.fullmatch(value))


def is_valid_decimal_amount(value: str) -> bool:
    """Validate a strictly positive decimal string (1..20 integer digits, 0..18 fractional)."""
    if not is_valid_non_negative_decimal_amount(value):
        return False
    return bool(_POSITIVE_DIGIT_RE.search(value))


def _require_non_empty_str(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise PaymosConfigurationError(f"Parameter '{field_name}' must be a non-empty string.")
    if "\x00" in value or _CONTROL_OR_C1_RE.search(value):
        raise PaymosConfigurationError(
            f"Parameter '{field_name}' must not contain control characters."
        )
    return value.strip()


_FORBIDDEN_PATH_ID_CHARS = frozenset("%/\\?#;")


def _require_path_id(value: Any, field_name: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or not value.isascii()
        or _CONTROL_OR_C1_RE.search(value)
        or value == "."
        or ".." in value
        or any(ch.isspace() or ch in _FORBIDDEN_PATH_ID_CHARS for ch in value)
    ):
        raise PaymosConfigurationError(f"Parameter '{field_name}' is invalid.")
    return value


def _optional_str_filter(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise PaymosConfigurationError(f"Parameter '{field_name}' must be a string.")
    if "\x00" in value or _CONTROL_OR_C1_RE.search(value):
        raise PaymosConfigurationError(
            f"Parameter '{field_name}' must not contain control characters."
        )
    stripped = value.strip()
    if not stripped:
        raise PaymosConfigurationError(f"Parameter '{field_name}' cannot be empty.")
    return stripped


def _validate_reason(reason: str) -> str:
    if (
        not isinstance(reason, str)
        or "\x00" in reason
        or not reason.strip()
        or utf16_len(reason) > 500
    ):
        raise PaymosConfigurationError(
            "Parameter 'reason' is required and must be 1 to 500 UTF-16 code units "
            "without NUL bytes."
        )
    return reason.strip()


def _parse_status_filter(status: Any, allowed: frozenset[str] | None) -> str | list[str]:
    if isinstance(status, str):
        if "\x00" in status or _CONTROL_OR_C1_RE.search(status) or not status.strip():
            raise PaymosConfigurationError("Parameter 'status' must be a non-empty string.")
        statuses = [status.strip()]
    elif isinstance(status, Sequence) and not isinstance(status, (bytes, bytearray)):
        if len(status) == 0:
            raise PaymosConfigurationError("Parameter 'status' cannot be empty.")
        statuses = []
        seen: set[str] = set()
        for item in status:
            if (
                not isinstance(item, str)
                or "\x00" in item
                or _CONTROL_OR_C1_RE.search(item)
                or not item.strip()
            ):
                raise PaymosConfigurationError("Each item in 'status' must be a non-empty string.")
            clean_item = item.strip()
            if clean_item in seen:
                raise PaymosConfigurationError(f"Duplicate status filter: '{clean_item}'.")
            seen.add(clean_item)
            statuses.append(clean_item)
    else:
        raise PaymosConfigurationError(
            "Parameter 'status' must be a string or sequence of strings."
        )

    if allowed is not None:
        invalid = [s for s in statuses if s not in allowed]
        if invalid:
            raise PaymosConfigurationError(f"Invalid status filter(s): {', '.join(invalid)}.")
    return statuses[0] if len(statuses) == 1 else statuses


def _normalize_invoice_product(item: Any) -> dict[str, Any]:
    if not isinstance(item, Mapping):
        raise PaymosConfigurationError("Each invoice product item must be a mapping.")
    raw_title = item.get("title")
    if not isinstance(raw_title, str) or "\x00" in raw_title or not raw_title.strip():
        raise PaymosConfigurationError(
            "products[].title must be a non-empty string without NUL bytes."
        )
    if len(raw_title) > _MAX_PRODUCT_TITLE_SCALARS:
        raise PaymosConfigurationError(
            f"products[].title must be at most {_MAX_PRODUCT_TITLE_SCALARS} characters."
        )
    quantity = item.get("quantity")
    if (
        isinstance(quantity, bool)
        or not isinstance(quantity, int)
        or quantity < 1
        or quantity > _MAX_INT32
    ):
        raise PaymosConfigurationError(
            f"products[].quantity must be an integer between 1 and {_MAX_INT32}."
        )
    unit_amount = item.get("unit_amount")
    if not isinstance(unit_amount, str) or not is_valid_non_negative_decimal_amount(unit_amount):
        raise PaymosConfigurationError(
            "products[].unit_amount must be a non-negative decimal string "
            "(1..20 integer digits, 0..18 fractional digits)."
        )
    serialized: dict[str, Any] = {
        "title": raw_title.strip(),
        "quantity": quantity,
        "unit_amount": unit_amount,
    }
    description = item.get("description")
    if description is not None:
        if not isinstance(description, str) or "\x00" in description:
            raise PaymosConfigurationError(
                "products[].description must be a string without NUL bytes."
            )
        if len(description) > _MAX_PRODUCT_DESCRIPTION_SCALARS:
            raise PaymosConfigurationError(
                f"products[].description must be at most {_MAX_PRODUCT_DESCRIPTION_SCALARS} "
                "characters."
            )
        serialized["description"] = description
    return serialized


def _is_idempotent_http_method(method: str) -> bool:
    return method in {"GET", "HEAD", "OPTIONS"}


def _is_payment_key(api_key: str) -> bool:
    return any(
        api_key.startswith(prefix) and len(api_key) > len(prefix) for prefix in PAYMENT_KEY_PREFIXES
    )


def _is_payout_key(api_key: str) -> bool:
    return any(
        api_key.startswith(prefix) and len(api_key) > len(prefix) for prefix in PAYOUT_KEY_PREFIXES
    )


class PaymosClient:
    """Canonical HMAC-SHA256 client for the Paymos Merchant API (``/v1/*``).

    Enforces Paymos's strict key-scope boundaries:
    - Payment operations (invoices, refunds, payment channels, channel deposits)
      require a Payment API key (``pk_live_*`` or ``pk_test_*``).
    - Payout operations (balances, withdrawals) require a Payout API key
      (``rk_live_*`` or ``rk_test_*``).

    Uses ``https://api.paymos.io`` for both Sandbox (``pk_test_*`` / ``rk_test_*``)
    and Production (``pk_live_*`` / ``rk_live_*``), with ``follow_redirects=False``
    and ``verify=True``.
    """

    def __init__(
        self,
        api_key: str | None = None,
        api_secret: str | None = None,
        *,
        project_id: str | None = None,
        payout_api_key: str | None = None,
        payout_api_secret: str | None = None,
        base_url: str = PAYMOS_BASE_URL,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        base_delay_seconds: float = DEFAULT_BASE_DELAY_SECONDS,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self._api_key = self._validate_optional_key(api_key, "api_key")
        self._api_secret = self._validate_optional_secret(api_secret, "api_secret")
        self._payout_api_key = self._validate_optional_key(payout_api_key, "payout_api_key")
        self._payout_api_secret = self._validate_optional_secret(
            payout_api_secret,
            "payout_api_secret",
        )

        try:
            self.base_url = normalize_base_url(base_url)
        except ValueError as exc:
            raise PaymosConfigurationError(str(exc)) from exc
        self._base_origin = urlsplit(self.base_url)

        if project_id is None:
            self.project_id: str | None = None
        else:
            if not isinstance(project_id, str):
                raise PaymosConfigurationError("project_id must be a string or None.")
            if "\x00" in project_id or _CONTROL_OR_C1_RE.search(project_id):
                raise PaymosConfigurationError("project_id must not contain control characters.")
            stripped_project = project_id.strip()
            if not stripped_project:
                raise PaymosConfigurationError("project_id cannot be empty when provided.")
            self.project_id = stripped_project

        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds < MIN_TIMEOUT_SECONDS
            or timeout_seconds > MAX_TIMEOUT_SECONDS
        ):
            raise PaymosConfigurationError(
                f"timeout_seconds must be a finite number between "
                f"{MIN_TIMEOUT_SECONDS} and {MAX_TIMEOUT_SECONDS}."
            )
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise PaymosConfigurationError("max_retries must be a non-negative integer.")
        if (
            isinstance(base_delay_seconds, bool)
            or not isinstance(base_delay_seconds, (int, float))
            or not math.isfinite(base_delay_seconds)
            or base_delay_seconds < 0
        ):
            raise PaymosConfigurationError(
                "base_delay_seconds must be a non-negative finite number."
            )

        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = max_retries
        self.base_delay_seconds = float(base_delay_seconds)
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._sleep: Callable[[float], None] = sleep if sleep is not None else time.sleep
        self._http = httpx.Client(
            verify=True,
            follow_redirects=False,
            timeout=httpx.Timeout(self.timeout_seconds),
            transport=transport,
        )

    @staticmethod
    def _validate_optional_key(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        try:
            return validate_api_key(value)
        except ValueError as exc:
            raise PaymosConfigurationError(f"Invalid {field_name}: {exc}") from exc

    @staticmethod
    def _validate_optional_secret(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        try:
            return validate_api_secret(value)
        except ValueError as exc:
            raise PaymosConfigurationError(f"Invalid {field_name}: {exc}") from exc

    @property
    def api_key(self) -> str | None:
        """Primary configured API key identifier (never the secret)."""
        return self._api_key

    @property
    def payout_api_key(self) -> str | None:
        """Configured Payout API key identifier (never the secret)."""
        return self._payout_api_key

    def _collect_secrets(self) -> tuple[str, ...]:
        secrets: list[str] = []
        if self._api_secret:
            secrets.append(self._api_secret)
        if self._payout_api_secret:
            secrets.append(self._payout_api_secret)
        return tuple(secrets)

    def __repr__(self) -> str:
        key_hint = (
            f"{self._api_key[:8]}***"
            if self._api_key and len(self._api_key) > 8
            else ("***" if self._api_key else None)
        )
        payout_hint = (
            f"{self._payout_api_key[:8]}***"
            if self._payout_api_key and len(self._payout_api_key) > 8
            else ("***" if self._payout_api_key else None)
        )
        return (
            f"PaymosClient(api_key={key_hint!r}, api_secret='[REDACTED]', "
            f"payout_api_key={payout_hint!r}, payout_api_secret='[REDACTED]', "
            f"project_id={self.project_id!r}, base_url={self.base_url!r})"
        )

    def __enter__(self) -> PaymosClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying httpx connection pool."""
        self._http.close()

    def _resolve_credentials(self, scope: KeyScope) -> tuple[str, str] | None:
        if scope == "none":
            return None

        if scope == "payment":
            key, secret = self._api_key, self._api_secret
            if not key or not secret:
                raise PaymosKeyScopeError(
                    "Payment API credentials (pk_live_* / pk_test_* key and secret) "
                    "are required for this operation."
                )
            if _is_payout_key(key):
                raise PaymosKeyScopeError(
                    "Payout key (rk_*) cannot be used on Payment endpoints; "
                    "configure a Payment key (pk_live_* or pk_test_*)."
                )
            if not _is_payment_key(key):
                raise PaymosKeyScopeError(
                    "Payment endpoints require a Payment API key starting with "
                    "'pk_live_' or 'pk_test_'."
                )
            return key, secret

        if scope == "payout":
            if self._payout_api_key is not None or self._payout_api_secret is not None:
                key, secret = self._payout_api_key, self._payout_api_secret
            else:
                key, secret = self._api_key, self._api_secret
            if not key or not secret:
                raise PaymosKeyScopeError(
                    "Payout API credentials (rk_live_* / rk_test_* key and secret) "
                    "are required for this operation."
                )
            if _is_payment_key(key):
                raise PaymosKeyScopeError(
                    "Payment key (pk_*) cannot be used on Payout endpoints (balances/withdrawals); "
                    "configure a Payout key (rk_live_* or rk_test_*)."
                )
            if not _is_payout_key(key):
                raise PaymosKeyScopeError(
                    "Payout endpoints require a Payout API key starting with "
                    "'rk_live_' or 'rk_test_'."
                )
            return key, secret

        raise PaymosConfigurationError(f"Unsupported key scope: {scope!r}")

    def request(
        self,
        method: str,
        path: str,
        *,
        scope: KeyScope = "payment",
        query: Mapping[str, Any] | str | None = None,
        payload: Mapping[str, Any] | None = None,
        idempotent: bool = False,
        max_retries: int | None = None,
    ) -> Any:
        """Execute a signed (or unauthenticated) Paymos Merchant API request.

        Retry policy:
        - Idempotent read methods (``GET``, ``HEAD``, ``OPTIONS``): retry on
          ``httpx.TransportError``, HTTP ``5xx``, and HTTP ``429`` (honoring
          ``Retry-After``, capped at :data:`MAX_RETRY_DELAY_SECONDS`).
        - ``POST`` requests: NEVER retried on transport errors or ``5xx``;
          retried on HTTP ``429`` ONLY when ``idempotent=True``.
        - HTTP ``3xx`` redirects are never followed.
        """
        if not isinstance(method, str) or not _ASCII_METHOD_RE.fullmatch(method):
            raise PaymosConfigurationError(
                "HTTP method must be a non-empty ASCII alphabetic token."
            )
        upper_method = method.upper()

        credentials = self._resolve_credentials(scope)

        try:
            clean_path = validate_request_path(path)
        except ValueError as exc:
            raise PaymosConfigurationError(str(exc)) from exc

        try:
            query_str = canonicalize_query(query)
        except (TypeError, ValueError) as exc:
            raise PaymosConfigurationError(str(exc)) from exc

        if payload is None:
            body_bytes: bytes | None = None
        else:
            if not isinstance(payload, Mapping):
                raise PaymosConfigurationError(
                    "Request payload must be a JSON object mapping or None."
                )
            try:
                body_text = json.dumps(
                    payload,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )
                body_bytes = body_text.encode("utf-8")
            except (TypeError, ValueError, UnicodeEncodeError) as exc:
                raise PaymosConfigurationError(
                    f"Request payload could not be serialized to strict JSON: {exc}"
                ) from exc

        url = f"{self.base_url}{clean_path}{query_str}"
        parsed_target = urlsplit(url)
        if (
            parsed_target.scheme != self._base_origin.scheme
            or parsed_target.netloc != self._base_origin.netloc
        ):
            raise PaymosConfigurationError(
                "Constructed request URL does not match configured base_url origin."
            )

        retries = self.max_retries if max_retries is None else max_retries
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise PaymosConfigurationError("max_retries must be a non-negative integer.")

        can_retry_transport_and_5xx = _is_idempotent_http_method(upper_method)
        can_retry_429 = _is_idempotent_http_method(upper_method) or (
            upper_method == "POST" and idempotent
        )

        expected_raw_path = f"{clean_path}{query_str}".encode("ascii")
        expected_netloc = self._base_origin.netloc.encode("ascii")
        secrets_tuple = self._collect_secrets()

        for attempt in range(retries + 1):
            headers: dict[str, str] = {
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            }
            if credentials is not None:
                api_key, api_secret = credentials
                timestamp = int(self._clock())
                try:
                    signed = sign_request(
                        api_key=api_key,
                        api_secret=api_secret,
                        timestamp=timestamp,
                        method=upper_method,
                        path=clean_path,
                        query=query_str,
                        body=body_bytes if body_bytes is not None else b"",
                    )
                except (TypeError, ValueError) as exc:
                    raise PaymosConfigurationError(redact_secrets(str(exc), secrets_tuple)) from exc
                headers["Authorization"] = signed.authorization
                headers[PAYMOS_TIMESTAMP_HEADER] = signed.timestamp

            if body_bytes is not None:
                headers["Content-Type"] = "application/json"

            built = self._http.build_request(
                method=upper_method,
                url=url,
                headers=headers,
                content=body_bytes,
            )
            if (
                built.url.raw_path != expected_raw_path
                or built.url.scheme != self._base_origin.scheme
                or built.url.netloc != expected_netloc
            ):
                raise PaymosConfigurationError(
                    "Constructed HTTP request URL diverged from signed canonical path or origin."
                )

            try:
                response = self._http.send(
                    built,
                    stream=True,
                    follow_redirects=False,
                )
            except httpx.DecodingError as exc:
                safe_msg = redact_secrets(str(exc), secrets_tuple)
                raise PaymosError(f"Paymos API response could not be decoded: {safe_msg}") from exc
            except httpx.TransportError as exc:
                if attempt < retries and can_retry_transport_and_5xx:
                    delay = min(self.base_delay_seconds * (2**attempt), MAX_RETRY_DELAY_SECONDS)
                    if delay > 0:
                        self._sleep(delay)
                    continue
                safe_msg = redact_secrets(str(exc), secrets_tuple)
                raise PaymosError(f"Paymos request failed: {safe_msg}") from exc

            retry_delay: float | None = None
            raw_bytes = b""
            try:
                status_code = response.status_code
                resp_headers = dict(response.headers.items())
                should_retry = (status_code == 429 and can_retry_429) or (
                    500 <= status_code <= 599 and can_retry_transport_and_5xx
                )
                if attempt < retries and should_retry:
                    retry_after = parse_retry_after_seconds(resp_headers, now=self._clock())
                    backoff = self.base_delay_seconds * (2**attempt)
                    retry_delay = min(max(backoff, retry_after or 0.0), MAX_RETRY_DELAY_SECONDS)
                else:
                    content_length_raw = response.headers.get("content-length")
                    if content_length_raw is not None:
                        cl_clean = content_length_raw.strip()
                        if cl_clean.isascii() and cl_clean.isdigit():
                            if len(cl_clean) > 20 or int(cl_clean) > MAX_RESPONSE_BYTES:
                                raise PaymosError(
                                    f"Paymos API response exceeded maximum allowed size of "
                                    f"{MAX_RESPONSE_BYTES} bytes."
                                )

                    buf = bytearray()
                    try:
                        for chunk in response.iter_bytes():
                            if len(buf) + len(chunk) > MAX_RESPONSE_BYTES:
                                raise PaymosError(
                                    f"Paymos API response exceeded maximum allowed size of "
                                    f"{MAX_RESPONSE_BYTES} bytes."
                                )
                            buf.extend(chunk)
                    except httpx.DecodingError as exc:
                        safe_msg = redact_secrets(str(exc), secrets_tuple)
                        raise PaymosError(
                            f"Paymos API response could not be decoded: {safe_msg}"
                        ) from exc
                    except httpx.TransportError as exc:
                        if attempt < retries and can_retry_transport_and_5xx:
                            retry_delay = min(
                                self.base_delay_seconds * (2**attempt),
                                MAX_RETRY_DELAY_SECONDS,
                            )
                        else:
                            safe_msg = redact_secrets(str(exc), secrets_tuple)
                            raise PaymosError(f"Paymos request failed: {safe_msg}") from exc
                    else:
                        raw_bytes = bytes(buf)
            finally:
                response.close()

            if retry_delay is not None:
                if retry_delay > 0:
                    self._sleep(retry_delay)
                continue

            if not (200 <= status_code < 300):
                raw_text = raw_bytes.decode("utf-8", errors="replace")
                raise build_api_error(
                    status_code,
                    raw_text,
                    resp_headers,
                    secrets_to_redact=secrets_tuple,
                )

            try:
                raw_text = raw_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise PaymosError("Paymos API returned non-UTF-8 response body.") from exc

            if not raw_text.strip():
                return {}

            try:
                return json.loads(raw_text)
            except (json.JSONDecodeError, ValueError, RecursionError) as exc:
                raise PaymosError("Paymos API returned invalid JSON.") from exc

        raise AssertionError("unreachable")  # pragma: no cover

    # ── System ────────────────────────────────────────────────────────────────

    def get_time(self) -> dict[str, Any]:
        """Fetch Paymos API server Unix time via unauthenticated ``GET /v1/time``."""
        result = self.request("GET", "/v1/time", scope="none")
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object time response.")
        return result

    # ── Invoices (Payment API key: pk_*) ──────────────────────────────────────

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
        """Create a Paymos invoice via ``POST /v1/invoices`` (requires Payment key ``pk_*``)."""
        resolved_project = project_id if project_id is not None else self.project_id
        clean_project = _require_non_empty_str(resolved_project, "project_id")

        if not isinstance(amount, str) or not is_valid_decimal_amount(amount):
            raise PaymosConfigurationError(
                "Parameter 'amount' must be a strictly positive decimal string without whitespace "
                "(1..20 integer digits, 0..18 fractional digits)."
            )

        clean_currency = _require_non_empty_str(currency, "currency").upper()
        if not is_supported_currency(clean_currency):
            raise PaymosConfigurationError(f"Unsupported Paymos currency: '{clean_currency}'.")

        if (
            not isinstance(external_order_id, str)
            or "\x00" in external_order_id
            or _CONTROL_OR_C1_RE.search(external_order_id)
            or not external_order_id.strip()
            or utf16_len(external_order_id) > 128
        ):
            raise PaymosConfigurationError(
                "Parameter 'external_order_id' must be a non-empty string without control "
                "characters of 1 to 128 UTF-16 code units."
            )
        clean_order_id = external_order_id.strip()
        if clean_order_id.startswith("wgt_"):
            raise PaymosConfigurationError(
                "Parameter 'external_order_id' must not start with the reserved 'wgt_' prefix."
            )

        body: dict[str, Any] = {
            "project_id": clean_project,
            "amount": amount,
            "currency": clean_currency,
            "external_order_id": clean_order_id,
        }

        if network is not None:
            clean_network = _require_non_empty_str(network, "network").upper()
            if not is_crypto_currency(clean_currency):
                raise PaymosConfigurationError(
                    "Parameter 'network' cannot be set for fiat-priced invoices; "
                    "omit 'network' when pricing in fiat."
                )
            if not is_deposit_network(clean_network):
                raise PaymosConfigurationError(
                    f"Unsupported Paymos deposit network: '{clean_network}'."
                )
            body["network"] = clean_network

        if customer_fee_percent is not None:
            if (
                isinstance(customer_fee_percent, bool)
                or not isinstance(customer_fee_percent, int)
                or customer_fee_percent < 0
                or customer_fee_percent > 100
            ):
                raise PaymosConfigurationError(
                    "Parameter 'customer_fee_percent' must be an integer between 0 and 100."
                )
            body["customer_fee_percent"] = customer_fee_percent

        if client_id is not None:
            if (
                not isinstance(client_id, str)
                or "\x00" in client_id
                or _CONTROL_OR_C1_RE.search(client_id)
            ):
                raise PaymosConfigurationError(
                    "Parameter 'client_id' must be a string without control characters."
                )
            if utf16_len(client_id) > _MAX_CLIENT_ID_UTF16:
                raise PaymosConfigurationError(
                    f"Parameter 'client_id' must be at most {_MAX_CLIENT_ID_UTF16} "
                    "UTF-16 code units."
                )
            if client_id.strip():
                body["client_id"] = client_id.strip()

        if products is not None:
            if isinstance(products, (str, bytes, bytearray)) or not isinstance(products, Sequence):
                raise PaymosConfigurationError(
                    "Parameter 'products' must be a sequence of product mappings."
                )
            if len(products) < 1 or len(products) > 50:
                raise PaymosConfigurationError(
                    "Parameter 'products' must contain between 1 and 50 items."
                )
            body["products"] = [_normalize_invoice_product(item) for item in products]

        result = self.request(
            "POST",
            "/v1/invoices",
            scope="payment",
            payload=body,
            idempotent=True,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object invoice response.")

        if "payment_url" in result:
            payment_url = result.get("payment_url")
            if not isinstance(payment_url, str) or not is_valid_payment_url(payment_url):
                raise PaymosInvalidPaymentUrlError(
                    "Paymos API returned an invalid or non-HTTPS payment_url."
                )

        return result

    def get_invoice(self, invoice_id: str) -> dict[str, Any]:
        """Fetch an invoice via ``GET /v1/invoices/{id}`` (requires Payment key ``pk_*``)."""
        clean_id = _require_path_id(invoice_id, "invoice_id")
        result = self.request(
            "GET",
            f"/v1/invoices/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object invoice response.")
        return result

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
        """List invoices via ``GET /v1/invoices`` (requires Payment key ``pk_*``)."""
        filters: dict[str, Any] = {}
        clean_project = _optional_str_filter(project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 100:
                raise PaymosConfigurationError(
                    "Parameter 'limit' must be an integer between 1 and 100."
                )
            filters["limit"] = limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if status is not None:
            filters["status"] = _parse_status_filter(status, _INVOICE_STATUS_SET)
        clean_order = _optional_str_filter(external_order_id, "external_order_id")
        if clean_order is not None:
            filters["external_order_id"] = clean_order
        if created_from is not None:
            if (
                isinstance(created_from, bool)
                or not isinstance(created_from, int)
                or created_from < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'created_from' must be a non-negative integer."
                )
            filters["created_from"] = created_from
        if created_to is not None:
            if isinstance(created_to, bool) or not isinstance(created_to, int) or created_to < 0:
                raise PaymosConfigurationError(
                    "Parameter 'created_to' must be a non-negative integer."
                )
            filters["created_to"] = created_to

        result = self.request("GET", "/v1/invoices", scope="payment", query=filters)
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object invoice list response.")
        return result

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
        """Iterate across invoice pages with repeated-cursor protection."""
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1:
            raise PaymosConfigurationError("max_pages must be a positive integer.")

        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(max_pages):
            page = self.list_invoices(
                project_id=project_id,
                limit=limit,
                cursor=cursor,
                status=status,
                external_order_id=external_order_id,
                created_from=created_from,
                created_to=created_to,
            )
            items = page.get("items") or []
            if not isinstance(items, list):
                raise PaymosError("Paymos API returned malformed invoice page items.")
            for item in items:
                if isinstance(item, dict):
                    yield item

            next_cursor = page.get("next_cursor")
            if not next_cursor:
                break
            if not isinstance(next_cursor, str) or next_cursor in seen_cursors:
                raise PaymosError("Paymos API returned a repeated or invalid pagination cursor.")
            seen_cursors.add(next_cursor)
            cursor = next_cursor

    def cancel_invoice(self, invoice_id: str, reason: str) -> dict[str, Any]:
        """Cancel an invoice via ``POST /v1/invoices/{id}/cancel`` (requires Payment key)."""
        clean_id = _require_path_id(invoice_id, "invoice_id")
        clean_reason = _validate_reason(reason)
        result = self.request(
            "POST",
            f"/v1/invoices/{encode_path_segment(clean_id)}/cancel",
            scope="payment",
            payload={"reason": clean_reason},
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object cancel invoice response.")
        return result

    def confirm_invoice_payment(
        self,
        invoice_id: str,
        *,
        currency: str,
        network: str,
    ) -> dict[str, Any]:
        """Lock asset and network via ``POST /v1/invoices/{id}/confirm-payment``."""
        clean_id = _require_path_id(invoice_id, "invoice_id")
        clean_currency = _require_non_empty_str(currency, "currency").upper()
        if not is_crypto_currency(clean_currency):
            raise PaymosConfigurationError(
                f"Unsupported Paymos payment currency: '{clean_currency}'."
            )
        clean_network = _require_non_empty_str(network, "network").upper()
        if not is_deposit_network(clean_network):
            raise PaymosConfigurationError(
                f"Unsupported Paymos deposit network: '{clean_network}'."
            )
        result = self.request(
            "POST",
            f"/v1/invoices/{encode_path_segment(clean_id)}/confirm-payment",
            scope="payment",
            payload={"currency": clean_currency, "network": clean_network},
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object confirm-payment response.")
        return result

    # ── Refunds (Payment API key: pk_*) ───────────────────────────────────────

    def create_refund(
        self,
        *,
        invoice_id: str,
        mode: str,
        external_order_id: str,
    ) -> dict[str, Any]:
        """Create a server-calculated refund via ``POST /v1/refunds`` (requires Payment key)."""
        clean_invoice_id = _require_non_empty_str(invoice_id, "invoice_id")
        if not isinstance(mode, str) or mode not in _REFUND_MODE_SET:
            raise PaymosConfigurationError("Parameter 'mode' must be 'full' or 'overpayment'.")
        if (
            not isinstance(external_order_id, str)
            or "\x00" in external_order_id
            or _CONTROL_OR_C1_RE.search(external_order_id)
            or not external_order_id.strip()
            or utf16_len(external_order_id) > 200
        ):
            raise PaymosConfigurationError(
                "Parameter 'external_order_id' is required and must be 1 to 200 UTF-16 "
                "code units without control characters."
            )
        result = self.request(
            "POST",
            "/v1/refunds",
            scope="payment",
            payload={
                "invoice_id": clean_invoice_id,
                "mode": mode,
                "external_order_id": external_order_id.strip(),
            },
            idempotent=True,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object refund response.")
        return result

    def get_refund(self, refund_id: str) -> dict[str, Any]:
        """Fetch a refund by ``withdrawal_id`` via ``GET /v1/refunds/{id}`` (Payment key)."""
        clean_id = _require_path_id(refund_id, "refund_id")
        result = self.request(
            "GET",
            f"/v1/refunds/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object refund response.")
        return result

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
        """List refunds via ``GET /v1/refunds`` (requires Payment key ``pk_*``)."""
        filters: dict[str, Any] = {}
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 100:
                raise PaymosConfigurationError(
                    "Parameter 'limit' must be an integer between 1 and 100."
                )
            filters["limit"] = limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        clean_inv = _optional_str_filter(invoice_id, "invoice_id")
        if clean_inv is not None:
            filters["invoice_id"] = clean_inv
        if status is not None:
            filters["status"] = _parse_status_filter(status, _WITHDRAWAL_STATUS_SET)
        clean_from = _optional_str_filter(created_from, "created_from")
        if clean_from is not None:
            filters["created_from"] = clean_from
        clean_to = _optional_str_filter(created_to, "created_to")
        if clean_to is not None:
            filters["created_to"] = clean_to

        result = self.request("GET", "/v1/refunds", scope="payment", query=filters)
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object refund list response.")
        return result

    # ── Payment Channels & Deposits (Payment API key: pk_*) ───────────────────

    def create_payment_channel(
        self,
        *,
        external_id: str,
        project_id: str | None = None,
    ) -> dict[str, Any]:
        """Idempotently create or fetch a Payment Channel via ``POST /v1/payment-channels``."""
        resolved_project = project_id if project_id is not None else self.project_id
        payload = {
            "project_id": _require_non_empty_str(resolved_project, "project_id"),
            "external_id": _require_non_empty_str(external_id, "external_id"),
        }
        result = self.request(
            "POST",
            "/v1/payment-channels",
            scope="payment",
            payload=payload,
            idempotent=True,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object payment channel response.")
        return result

    def get_payment_channel(self, payment_channel_id: str) -> dict[str, Any]:
        """Fetch a Payment Channel via ``GET /v1/payment-channels/{id}`` (Payment key)."""
        clean_id = _require_path_id(payment_channel_id, "payment_channel_id")
        result = self.request(
            "GET",
            f"/v1/payment-channels/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object payment channel response.")
        return result

    def list_payment_channels(
        self,
        *,
        project_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_id: str | None = None,
    ) -> dict[str, Any]:
        """List Payment Channels via ``GET /v1/payment-channels`` (Payment key ``pk_*``)."""
        filters: dict[str, Any] = {}
        clean_project = _optional_str_filter(project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 100:
                raise PaymosConfigurationError(
                    "Parameter 'limit' must be an integer between 1 and 100."
                )
            filters["limit"] = limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if status is not None:
            filters["status"] = _parse_status_filter(status, _CHANNEL_STATUS_SET)
        clean_ext = _optional_str_filter(external_id, "external_id")
        if clean_ext is not None:
            filters["external_id"] = clean_ext

        result = self.request("GET", "/v1/payment-channels", scope="payment", query=filters)
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object payment channel list response.")
        return result

    def list_payment_channel_deposits(
        self,
        *,
        project_id: str | None = None,
        payment_channel_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        confirmed_from: int | None = None,
    ) -> dict[str, Any]:
        """Read one page of the confirmed Payment Channel deposit cursor feed."""
        filters: dict[str, Any] = {}
        clean_project = _optional_str_filter(project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        clean_ch = _optional_str_filter(payment_channel_id, "payment_channel_id")
        if clean_ch is not None:
            filters["payment_channel_id"] = clean_ch
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 100:
                raise PaymosConfigurationError(
                    "Parameter 'limit' must be an integer between 1 and 100."
                )
            filters["limit"] = limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if confirmed_from is not None:
            if (
                isinstance(confirmed_from, bool)
                or not isinstance(confirmed_from, int)
                or confirmed_from < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'confirmed_from' must be a non-negative integer."
                )
            filters["confirmed_from"] = confirmed_from

        result = self.request(
            "GET",
            "/v1/payment-channel-deposits",
            scope="payment",
            query=filters,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object deposit feed response.")
        return result

    def get_payment_channel_deposit(self, deposit_id: str) -> dict[str, Any]:
        """Fetch a single Payment Channel deposit via ``GET /v1/payment-channel-deposits/{id}``."""
        clean_id = _require_path_id(deposit_id, "deposit_id")
        result = self.request(
            "GET",
            f"/v1/payment-channel-deposits/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object deposit response.")
        return result

    # ── Balances & Withdrawals (Payout API key: rk_*) ─────────────────────────

    def get_balances(self) -> list[dict[str, Any]] | dict[str, Any]:
        """Fetch unified merchant asset balances via ``GET /v1/balances`` (Payout key ``rk_*``)."""
        result = self.request("GET", "/v1/balances", scope="payout")
        if not isinstance(result, (list, dict)):
            raise PaymosError("Paymos API returned an unexpected balances response type.")
        return result

    def create_withdrawal(
        self,
        *,
        destination_address: str,
        network: str,
        currency: str,
        amount: str,
        external_order_id: str,
    ) -> dict[str, Any]:
        """Create a single-recipient withdrawal via ``POST /v1/withdrawals`` (Payout key).

        Validates that ``currency`` is one of the 5 accepted crypto assets
        (``USDT``, ``USDC``, ``USD1``, ``DAI``, ``XAUT``) and that ``network`` is
        one of the 11 withdrawal networks (``NEAR`` and ``SUI`` are deposit-only).
        """
        clean_addr = _require_non_empty_str(destination_address, "destination_address")
        clean_currency = _require_non_empty_str(currency, "currency").upper()
        if not is_crypto_currency(clean_currency):
            raise PaymosConfigurationError(
                f"Unsupported Paymos withdrawal currency: '{clean_currency}'."
            )
        clean_network = _require_non_empty_str(network, "network").upper()
        if is_deposit_only_network(clean_network):
            raise PaymosConfigurationError(
                f"Network '{clean_network}' is deposit-only and cannot be used for withdrawals "
                "(NEAR and SUI do not support withdrawals)."
            )
        if not is_withdrawal_network(clean_network):
            raise PaymosConfigurationError(
                f"Unsupported Paymos withdrawal network: '{clean_network}'."
            )
        if not isinstance(amount, str) or not is_valid_decimal_amount(amount):
            raise PaymosConfigurationError(
                "Parameter 'amount' must be a strictly positive decimal string without whitespace."
            )
        if (
            not isinstance(external_order_id, str)
            or "\x00" in external_order_id
            or _CONTROL_OR_C1_RE.search(external_order_id)
            or not external_order_id.strip()
            or utf16_len(external_order_id) > 200
        ):
            raise PaymosConfigurationError(
                "Parameter 'external_order_id' is required and must be 1 to 200 UTF-16 "
                "code units without control characters."
            )
        clean_order = external_order_id.strip()

        payload = {
            "destination_address": clean_addr,
            "network": clean_network,
            "currency": clean_currency,
            "amount": amount,
            "external_order_id": clean_order,
        }
        result = self.request(
            "POST",
            "/v1/withdrawals",
            scope="payout",
            payload=payload,
            idempotent=True,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object withdrawal response.")
        return result

    def get_withdrawal(self, withdrawal_id: str) -> dict[str, Any]:
        """Fetch a withdrawal via ``GET /v1/withdrawals/{id}`` (requires Payout key ``rk_*``)."""
        clean_id = _require_path_id(withdrawal_id, "withdrawal_id")
        result = self.request(
            "GET",
            f"/v1/withdrawals/{encode_path_segment(clean_id)}",
            scope="payout",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object withdrawal response.")
        return result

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
        """List withdrawals via ``GET /v1/withdrawals`` (requires Payout key ``rk_*``)."""
        filters: dict[str, Any] = {}
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 100:
                raise PaymosConfigurationError(
                    "Parameter 'limit' must be an integer between 1 and 100."
                )
            filters["limit"] = limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if status is not None:
            filters["status"] = _parse_status_filter(status, _WITHDRAWAL_STATUS_SET)
        clean_order = _optional_str_filter(external_order_id, "external_order_id")
        if clean_order is not None:
            filters["external_order_id"] = clean_order
        if created_from is not None:
            if (
                isinstance(created_from, bool)
                or not isinstance(created_from, int)
                or created_from < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'created_from' must be a non-negative integer."
                )
            filters["created_from"] = created_from
        if created_to is not None:
            if isinstance(created_to, bool) or not isinstance(created_to, int) or created_to < 0:
                raise PaymosConfigurationError(
                    "Parameter 'created_to' must be a non-negative integer."
                )
            filters["created_to"] = created_to

        result = self.request("GET", "/v1/withdrawals", scope="payout", query=filters)
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object withdrawal list response.")
        return result

    def cancel_withdrawal(self, withdrawal_id: str, reason: str) -> dict[str, Any]:
        """Cancel a withdrawal via ``POST /v1/withdrawals/{id}/cancel`` (Payout key ``rk_*``)."""
        clean_id = _require_path_id(withdrawal_id, "withdrawal_id")
        clean_reason = _validate_reason(reason)
        result = self.request(
            "POST",
            f"/v1/withdrawals/{encode_path_segment(clean_id)}/cancel",
            scope="payout",
            payload={"reason": clean_reason},
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object cancel withdrawal response.")
        return result

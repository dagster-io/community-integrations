# dagster-paymos

[![PyPI version](https://img.shields.io/badge/version-1.0.0-FF6B35)](https://github.com/Paymos-labs/dagster-paymos)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13-blue)](https://github.com/Paymos-labs/dagster-paymos)
[![Dagster](https://img.shields.io/badge/dagster-%3E%3D1.8.0-4F43DD)](https://docs.dagster.io/integrations/libraries)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](https://github.com/Paymos-labs/dagster-paymos/blob/main/LICENSE)

Official **Dagster** community integration for [Paymos](https://paymos.io) — a custodial crypto payment processor for stablecoins and tokenized gold.

Materialize invoice ledgers, reconcile Payment Channel deposits via Dagster sensors, inspect unified per-asset merchant balances, initiate single-recipient withdrawals, issue server-calculated invoice refunds, and verify signed Paymos webhooks using `PaymosResource(dagster.ConfigurableResource)`.

---

## Why Paymos with Dagster

- **4 stablecoins + 1 gold-backed asset:** Accept **USDT, USDC, USD1, DAI** (stablecoins) and **XAUT** (a gold-backed asset) across **13 mainnet deposit networks** (`TRON`, `ETH`, `BSC`, `POLYGON`, `ARBITRUM`, `OPTIMISM`, `BASE`, `AVALANCHE`, `SOLANA`, `TON`, `NEAR`, `SUI`, `PLASMA`) and **11 withdrawal networks** (`NEAR` and `SUI` are deposit-only).
- **Unified merchant balance per asset:** Double-entry ledger kept separately per merchant account in the Paymos ledger, with no reserves, no rolling reserves, and no settlement holding periods. Custodied balances are never lent out, staked, or used to generate yield.
- **Transparent fees:** **1.0%** standard incoming processing fee (floored to the token's smallest unit, configurable `0–100%` pass-through to the payer; **0.3%** available on request for high-volume merchants), **0% Paymos withdrawal commission** (subsidised network fee only), and **100% of `amount + fee` returned** on failed or cancelled withdrawals.
- **Strict key-scope isolation:** `PaymosResource` separates **Payment API keys (`pk_live_*` / `pk_test_*`)** via `get_client()` from **Payout API keys (`rk_live_*` / `rk_test_*`)** via `get_payout_client()`, plus **Webhook secrets (`whsec_*`)** for `X-Webhook-Signature` verification. Cross-scope calls fail closed locally with `PaymosKeyScopeError` before any network request is sent.
- **Single canonical API origin:** `https://api.paymos.io` serves both Sandbox (`pk_test_*` / `rk_test_*`) and Production (`pk_live_*` / `rk_live_*`), with self-serve onboarding and no KYC or KYB documents gating sign-up or Production access.

---

## Installation

```bash
pip install dagster-paymos
```

Requires **Python 3.10+**, **`dagster>=1.8.0`**, **`httpx>=0.27.0`**, and **`pydantic>=2.0.0`**.

---

## Quick Start

### 1. Configure `PaymosResource` with `dg.EnvVar`

```python
import dagster as dg
from dagster_paymos import PaymosResource

paymos_resource = PaymosResource(
    api_key=dg.EnvVar("PAYMOS_API_KEY"),  # pk_live_... or pk_test_...
    api_secret=dg.EnvVar("PAYMOS_API_SECRET"),  # sk_live_... or sk_test_...
    project_id=dg.EnvVar("PAYMOS_PROJECT_ID"),  # prj_...
    payout_api_key=dg.EnvVar("PAYMOS_PAYOUT_API_KEY"),  # rk_live_... or rk_test_...
    payout_api_secret=dg.EnvVar("PAYMOS_PAYOUT_SECRET"),  # sk_live_... or sk_test_...
    webhook_secret=dg.EnvVar("PAYMOS_WEBHOOK_SECRET"),  # whsec_...
)
```

> **Least-privilege deployments:** If a Dagster code location only ingests invoices or Payment Channel deposits, omit `payout_api_key` and `payout_api_secret`. Any accidental call to `get_balances()` or `create_withdrawal()` raises `PaymosKeyScopeError` locally without issuing an HTTP request.

### 2. Materialize Invoices & Treasury Balances as Dagster Assets

```python
from decimal import Decimal
import dagster as dg
from dagster_paymos import PaymosResource


@dg.asset(description="Fetch paid Paymos invoices for settlement reconciliation.")
def paymos_paid_invoices(
    context: dg.AssetExecutionContext,
    paymos: PaymosResource,
) -> list[dict]:
    with paymos.get_client() as client:
        page = client.list_invoices(
            project_id=paymos.project_id,
            status=["paid", "paid_over"],
            limit=100,
        )
    items = page.get("items", [])
    context.add_output_metadata(
        {
            "invoice_count": len(items),
            "next_cursor": page.get("next_cursor") or "",
        }
    )
    return items


@dg.asset(
    deps=[paymos_paid_invoices],
    description="Snapshot unified available Paymos balances per asset (requires rk_* key).",
)
def paymos_treasury_balances(
    context: dg.AssetExecutionContext,
    paymos: PaymosResource,
) -> list[dict]:
    with paymos.get_payout_client() as payout_client:
        balances = payout_client.get_balances()
    context.add_output_metadata({"asset_count": len(balances)})
    return balances


@dg.asset(
    description="Initiate an idempotent single-recipient treasury withdrawal when threshold is met.",
)
def paymos_treasury_sweep(
    paymos: PaymosResource,
    paymos_treasury_balances: list[dict],
) -> dict | None:
    usdt = next((b for b in paymos_treasury_balances if b["currency"] == "USDT"), None)
    if usdt is None or Decimal(usdt["available"]) < Decimal("500"):
        return None
    with paymos.get_payout_client() as payout_client:
        return payout_client.create_withdrawal(
            destination_address="TExampleTronRecipientAddress1234567",
            network="TRON",
            currency="USDT",
            amount="250.00",
            external_order_id="dagster-sweep-2026-12-09",
        )


defs = dg.Definitions(
    assets=[paymos_paid_invoices, paymos_treasury_balances, paymos_treasury_sweep],
    resources={"paymos": paymos_resource},
)
```

### 3. Poll Payment Channel Deposits with a Dagster `@sensor`

Paymos Payment Channels expose a continuous confirmed deposit feed with a 24-hour cursor (`next_cursor` is returned even on empty pages). Persist `next_cursor` in Dagster's sensor cursor:

```python
import dagster as dg
from dagster_paymos import PaymosResource


class DepositConfig(dg.Config):
    deposit_id: str


@dg.asset(description="Process a confirmed Paymos Payment Channel deposit.")
def paymos_confirmed_deposit(
    config: DepositConfig,
    paymos: PaymosResource,
) -> dict:
    with paymos.get_client() as client:
        return client.get_payment_channel_deposit(config.deposit_id)


reconcile_deposits_job = dg.define_asset_job(
    "reconcile_paymos_deposits",
    selection=[paymos_confirmed_deposit],
)


@dg.sensor(job=reconcile_deposits_job, minimum_interval_seconds=60)
def paymos_deposit_sensor(
    context: dg.SensorEvaluationContext,
    paymos: PaymosResource,
):
    with paymos.get_client() as client:
        page = client.list_payment_channel_deposits(
            project_id=paymos.project_id,
            cursor=context.cursor or None,
            limit=100,
        )

    next_cursor = page.get("next_cursor")
    if next_cursor:
        context.update_cursor(next_cursor)

    items = page.get("items", [])
    if not items:
        yield dg.SkipReason("No new confirmed Paymos Payment Channel deposits.")
        return

    for deposit in items:
        yield dg.RunRequest(
            run_key=deposit["id"],
            run_config=dg.RunConfig(
                ops={"paymos_confirmed_deposit": DepositConfig(deposit_id=deposit["id"])}
            ),
        )
```

### 4. Fail-Closed Webhook Verification

Verify `X-Webhook-Signature` over exact raw request bytes with dual-`v1=` rotation and replay-window protection (`tolerance_seconds=300` by default):

```python
from dagster_paymos import WebhookVerifier

event = WebhookVerifier.construct_event(
    raw_body=request_body_bytes,
    signature_header=request_headers.get("X-Webhook-Signature"),
    secret=webhook_secret,
    tolerance_seconds=300,
)
print(event["event_type"], event["data"])
```

---

## API Coverage & Key Scopes

| Method (`PaymosClient` / `PaymosResource`) | Endpoint | Required Key Scope |
|---|---|---|
| `create_invoice` | `POST /v1/invoices` | Payment (`pk_*`) |
| `get_invoice` | `GET /v1/invoices/{id}` | Payment (`pk_*`) |
| `list_invoices` / `iter_invoices` | `GET /v1/invoices` | Payment (`pk_*`) |
| `cancel_invoice` | `POST /v1/invoices/{id}/cancel` | Payment (`pk_*`) |
| `confirm_invoice_payment` | `POST /v1/invoices/{id}/confirm-payment` | Payment (`pk_*`) |
| `create_refund` | `POST /v1/refunds` | Payment (`pk_*`) |
| `get_refund` | `GET /v1/refunds/{id}` | Payment (`pk_*`) |
| `list_refunds` | `GET /v1/refunds` | Payment (`pk_*`) |
| `create_payment_channel` | `POST /v1/payment-channels` | Payment (`pk_*`) |
| `get_payment_channel` | `GET /v1/payment-channels/{id}` | Payment (`pk_*`) |
| `list_payment_channels` | `GET /v1/payment-channels` | Payment (`pk_*`) |
| `list_payment_channel_deposits` | `GET /v1/payment-channel-deposits` | Payment (`pk_*`) |
| `get_payment_channel_deposit` | `GET /v1/payment-channel-deposits/{id}` | Payment (`pk_*`) |
| `get_balances` | `GET /v1/balances` | Payout (`rk_*`) |
| `create_withdrawal` | `POST /v1/withdrawals` | Payout (`rk_*`) |
| `get_withdrawal` | `GET /v1/withdrawals/{id}` | Payout (`rk_*`) |
| `list_withdrawals` | `GET /v1/withdrawals` | Payout (`rk_*`) |
| `cancel_withdrawal` | `POST /v1/withdrawals/{id}/cancel` | Payout (`rk_*`) |
| `get_time` | `GET /v1/time` | Unauthenticated |
| `WebhookVerifier.verify` / `construct_event` | Local HMAC | Webhook (`whsec_*`) |

---

## Security & Protocol Guarantees

- **Canonical HMAC-SHA256 Request Signing:** Every signed call sends `Authorization: HMAC-SHA256 <api_key_id>:<base64_signature>` and `X-Request-Timestamp: <unix_seconds>`, computed over `"{timestamp}\n{METHOD}\n{path}\n{canonical_query}\n{body_sha256_hex}"` where `body_sha256_hex` is lowercase hex SHA-256 of the exact UTF-8 request body bytes or `""` when empty.
- **RFC 3986 Query Canonicalization:** Keys and repeated parameter values are sorted lexicographically and RFC 3986 percent-encoded (`+` becomes `%2B`), with a leading `?` included in the signed string whenever parameters are present.
- **Strict HTTPS, TLS, Anti-SSRF & No-Redirect Hardening:** `PaymosClient` uses `httpx.Client(verify=True, follow_redirects=False)`, accepts only public root `https://` origins, and rejects cleartext `http://`, embedded credentials (`user:pass@`), CRLF/control characters, path traversal (`.` / `..` / `%2e` / `%2f`), private/loopback/link-local/metadata IPs, and non-root paths.
- **RFC 9457 `ProblemDetails` & Zero Secret Leaks:** Non-2xx responses parse `type`, `title`, `status`, `detail`, `code`, `field`, and `errors` into typed `PaymosApiError` subclasses while redacting `HMAC-SHA256` headers, `sk_*`, `whsec_*`, and configured secrets from exceptions, headers, and `repr()`.
- **Safe Idempotent Retries:** `GET`, `HEAD`, and `OPTIONS` retry on transport errors, HTTP `5xx`, and HTTP `429` (honoring `Retry-After` capped at 30 seconds). `POST` never retries on ambiguous `5xx` or transport errors and retries `429` only on idempotent endpoints carrying a caller idempotency key.

---

## Development

```bash
make install   # Install editable package + dev dependencies
make ruff      # Run Ruff lint and format checks
make test      # Run pytest suite against real Dagster
make build     # Build wheel/sdist and run twine check
make check     # Run ruff + pytest
```

---

## Documentation & Support

- Website: [paymos.io](https://paymos.io)
- API Overview: [paymos.io/docs/overview](https://paymos.io/docs/overview)
- Server SDKs & Signing: [paymos.io/docs/server-sdks](https://paymos.io/docs/server-sdks)
- Webhooks Guide: [paymos.io/docs/webhooks](https://paymos.io/docs/webhooks)
- Error Codes (RFC 9457): [paymos.io/docs/errors/codes](https://paymos.io/docs/errors/codes)
- Support: `support@paymos.io`

---

## License

MIT License — Copyright (c) 2026 Paymos Labs. See [LICENSE](https://github.com/Paymos-labs/dagster-paymos/blob/main/LICENSE).

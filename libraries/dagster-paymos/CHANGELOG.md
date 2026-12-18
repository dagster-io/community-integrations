# Changelog

All notable changes to `dagster-paymos` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-09

### Added
- Initial release of `dagster-paymos`, the Dagster community integration for the Paymos custodial crypto payment processor.
- `PaymosResource(dagster.ConfigurableResource)` with Pydantic v2 field configuration, Dagster `EnvVar` compatibility, secret-redacted `repr`/`str`, separate Payment (`pk_*`) and Payout (`rk_*`) client factories (`get_client()` and `get_payout_client()`), and high-level convenience methods.
- `PaymosClient` over `httpx.Client` (`verify=True`, `follow_redirects=False`, strict public `https://` origin validation) covering invoices, refunds, payment channels, channel deposit feeds, unified balances, withdrawals, and server time.
- Canonical HMAC-SHA256 request signing (`Authorization: HMAC-SHA256 <api_key_id>:<base64_signature>` + `X-Request-Timestamp`), RFC 3986 query canonicalization, and dual-`v1=` fail-closed `WebhookVerifier` (`X-Webhook-Signature`).
- RFC 9457 `ProblemDetails` error hierarchy (`PaymosApiError` and status-specific subclasses) with automatic secret redaction.
- Conformance test suite pinning all four canonical Paymos SDK contract vectors plus end-to-end Dagster `@asset` and `@sensor` materialization tests.

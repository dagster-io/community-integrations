"""Unit tests for PaymosClient: strict HTTPS / anti-SSRF / no-redirect / CRLF /
path-traversal guards, pk_* vs rk_* scope boundaries, retries, RFC 9457 error
parsing, secret redaction, and endpoint contracts.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from dagster_paymos import (
    USER_AGENT,
    PaymosApiError,
    PaymosClient,
    PaymosConfigurationError,
    PaymosConflictError,
    PaymosError,
    PaymosInvalidPaymentUrlError,
    PaymosKeyScopeError,
    PaymosNotFoundError,
    PaymosRateLimitError,
    PaymosUnavailableError,
    PaymosValidationError,
    is_valid_base_url,
    redact_secrets,
    validate_request_path,
)

# ── Strict HTTPS, Anti-SSRF, CRLF, Userinfo, Path Traversal Guards ────────────


@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        "http://api.paymos.io",
        "HTTP://api.paymos.io",
        "ftp://api.paymos.io",
        "https://user:pass@api.paymos.io",
        "https://token@api.paymos.io",
        "https://api.paymos.io/v1",
        "https://api.paymos.io/api",
        "https://api.paymos.io?foo=bar",
        "https://api.paymos.io#frag",
        "https://api.paymos.io\r\nX-Injected: 1",
        " https://api.paymos.io",
        "https://localhost",
        "https://sub.localhost",
        "https://127.0.0.1",
        "https://169.254.169.254",
        "https://10.0.0.1",
        "https://172.16.0.1",
        "https://192.168.1.1",
        "https://100.64.0.1",
        "https://[::1]",
        "https://[fe80::1]",
        "https://[fc00::1]",
        "https://metadata.google.internal",
        "https://service.local",
        "https://service.internal",
        "https://0x7f000001",
        "https://2130706433",
        "https://api.paymos.io:0",
        "https://api.paymos.io:99999",
    ],
)
def test_base_url_rejects_http_ssrf_userinfo_crlf_and_paths(bad_url: str) -> None:
    assert not is_valid_base_url(bad_url)
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1", api_secret="sk_test_1", base_url=bad_url)


def test_base_url_normalizes_valid_https_origins(monkeypatch: pytest.MonkeyPatch) -> None:
    captured_kwargs: dict[str, Any] = {}
    real_httpx_client = httpx.Client

    def spy_client(*args: Any, **kwargs: Any) -> httpx.Client:
        captured_kwargs.update(kwargs)
        return real_httpx_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", spy_client)

    client = PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        base_url="HTTPS://API.PAYMOS.IO:443/",
    )
    assert client.base_url == "https://api.paymos.io"
    assert client._http.follow_redirects is False
    assert captured_kwargs.get("verify") is True
    assert captured_kwargs.get("follow_redirects") is False
    client.close()


@pytest.mark.parametrize(
    "bad_path",
    [
        "v1/invoices",
        "//evil.example/v1/invoices",
        "/v1/invoices/../balances",
        "/v1/invoices/./list",
        "/v1/invoices/%2e%2e/balances",
        "/v1/invoices/%2E%2E/balances",
        "/v1/invoices/inv%2f1",
        "/v1/invoices/inv%5c1",
        "/v1/invoices/inv%001",
        "/v1/invoices?limit=1",
        "/v1/invoices#frag",
        "/v1/invoices\r\nX-Injected: 1",
        "/v1/invoices/inv 1",
        "/v1/invoices/%ZZ",
    ],
)
def test_validate_request_path_blocks_traversal_and_crlf(bad_path: str) -> None:
    with pytest.raises(ValueError):
        validate_request_path(bad_path)


def test_header_injection_rejected_in_credentials_and_ids() -> None:
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1\r\nX-Evil: 1", api_secret="sk_test_1")
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1:colon", api_secret="sk_test_1")
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1", api_secret="sk_test_1\nnewline")

    client = PaymosClient(api_key="pk_test_1", api_secret="sk_test_1")
    for bad_id in (
        "",
        "   ",
        " inv_1",
        "inv_1 ",
        "\u00a0inv_1",
        "inv_1\u2028",
        "../balances",
        ".",
        "..",
        "%2e%2e",
        "inv_1%2f..%2fbalances",
        "inv_1;admin=true",
        "inv_1?limit=1",
        "inv_1#frag",
        "inv 1",
        "inv_é",
        "inv_1\r\nX-Evil: 1",
    ):
        with pytest.raises(PaymosConfigurationError):
            client.get_invoice(bad_id)
    client.close()


def test_timeout_bounds_enforced_on_client() -> None:
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1", api_secret="sk_test_1", timeout_seconds=0.5)
    with pytest.raises(PaymosConfigurationError):
        PaymosClient(api_key="pk_test_1", api_secret="sk_test_1", timeout_seconds=121.0)

    c_min = PaymosClient(api_key="pk_test_1", api_secret="sk_test_1", timeout_seconds=1.0)
    c_max = PaymosClient(api_key="pk_test_1", api_secret="sk_test_1", timeout_seconds=120.0)
    assert c_min.timeout_seconds == 1.0
    assert c_max.timeout_seconds == 120.0
    c_min.close()
    c_max.close()


def test_redirects_never_followed() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(302, headers={"Location": "https://attacker.example/steal"})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_supersecret_value",
        transport=httpx.MockTransport(handler),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosApiError) as exc_info:
            client.list_invoices()

    assert exc_info.value.status == 302
    assert len(seen) == 1
    assert str(seen[0].url) == "https://api.paymos.io/v1/invoices"


# ── Strict pk_* vs rk_* Key Scope Guards ──────────────────────────────────────


def test_payment_key_blocked_from_payout_endpoints_before_network() -> None:
    calls = 0

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={})

    with PaymosClient(
        api_key="pk_test_payment_only",
        api_secret="sk_test_payment_secret",
        transport=httpx.MockTransport(fail_if_called),
    ) as client:
        with pytest.raises(PaymosKeyScopeError):
            client.get_balances()
        with pytest.raises(PaymosKeyScopeError):
            client.create_withdrawal(
                destination_address="TExampleAddr123456789012345678901",
                network="TRON",
                currency="USDT",
                amount="25.00",
                external_order_id="wdr-1",
            )
        with pytest.raises(PaymosKeyScopeError):
            client.get_withdrawal("wdr_1")
        with pytest.raises(PaymosKeyScopeError):
            client.list_withdrawals()
        with pytest.raises(PaymosKeyScopeError):
            client.cancel_withdrawal("wdr_1", "Duplicate")

    assert calls == 0


def test_payout_key_blocked_from_payment_endpoints_before_network() -> None:
    calls = 0

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={})

    with PaymosClient(
        api_key="rk_test_payout_only",
        api_secret="sk_test_payout_secret",
        transport=httpx.MockTransport(fail_if_called),
    ) as client:
        with pytest.raises(PaymosKeyScopeError):
            client.list_invoices()
        with pytest.raises(PaymosKeyScopeError):
            client.get_invoice("inv_1")
        with pytest.raises(PaymosKeyScopeError):
            client.create_invoice(
                project_id="prj_1",
                amount="10.00",
                currency="USD",
                external_order_id="ord-1",
            )
        with pytest.raises(PaymosKeyScopeError):
            client.create_refund(
                invoice_id="inv_1",
                mode="full",
                external_order_id="ref-1",
            )
        with pytest.raises(PaymosKeyScopeError):
            client.list_payment_channels()

    assert calls == 0


def test_invalid_and_bare_key_prefixes_rejected_for_both_scopes() -> None:
    for bad_key in ("unknown_prefix_key", "pk_live_", "pk_test_", "rk_live_", "rk_test_"):
        with PaymosClient(api_key=bad_key, api_secret="sk_test_1") as client:
            with pytest.raises(PaymosKeyScopeError):
                client.list_invoices()
            with pytest.raises(PaymosKeyScopeError):
                client.get_balances()


def test_deposit_only_networks_blocked_for_withdrawals() -> None:
    calls = 0

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={})

    with PaymosClient(
        payout_api_key="rk_test_payout",
        payout_api_secret="sk_test_payout",
        transport=httpx.MockTransport(fail_if_called),
    ) as client:
        for net in ("NEAR", "SUI"):
            with pytest.raises(PaymosConfigurationError, match="deposit-only"):
                client.create_withdrawal(
                    destination_address="alice.near",
                    network=net,
                    currency="USDT",
                    amount="10.00",
                    external_order_id=f"wdr-{net}",
                )

    assert calls == 0


# ── Endpoint Contracts & Canonical Wire Requests ──────────────────────────────


def test_all_payment_and_payout_endpoints_wire_contract() -> None:
    recorded: list[tuple[str, str, dict[str, str], Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded.append((request.method, str(request.url), dict(request.headers), body))
        path = request.url.path
        if path == "/v1/time":
            return httpx.Response(200, json={"server_time": 1700000000})
        if path == "/v1/invoices" and request.method == "POST":
            return httpx.Response(
                201,
                json={
                    "invoice_id": "inv_1",
                    "status": "awaiting_client",
                    "payment_url": "https://pay.paymos.io/i/inv_1",
                },
            )
        if path == "/v1/invoices/inv_1":
            return httpx.Response(200, json={"invoice_id": "inv_1", "status": "paid"})
        if path == "/v1/invoices/inv_1/cancel":
            return httpx.Response(200, json={"invoice_id": "inv_1", "status": "cancelled"})
        if path == "/v1/invoices" and request.method == "GET":
            return httpx.Response(
                200,
                json={"items": [{"invoice_id": "inv_1"}], "next_cursor": None},
            )
        if path == "/v1/refunds" and request.method == "POST":
            return httpx.Response(
                201,
                json={"withdrawal_id": "wdr_ref_1", "invoice_id": "inv_1", "mode": "full"},
            )
        if path == "/v1/refunds/wdr_ref_1":
            return httpx.Response(
                200,
                json={"withdrawal_id": "wdr_ref_1", "status": "completed"},
            )
        if path == "/v1/payment-channels" and request.method == "GET":
            return httpx.Response(
                200,
                json={"items": [{"id": "pch_1", "status": "active"}], "next_cursor": None},
            )
        if path == "/v1/balances":
            return httpx.Response(
                200,
                json=[{"currency": "USDT", "available": "1250.50"}],
            )
        if path == "/v1/withdrawals" and request.method == "POST":
            return httpx.Response(
                201,
                json={"withdrawal_id": "wdr_1", "status": "created"},
            )
        if path == "/v1/withdrawals/wdr_1":
            return httpx.Response(
                200,
                json={"withdrawal_id": "wdr_1", "status": "completed"},
            )
        if path == "/v1/withdrawals/wdr_1/cancel":
            return httpx.Response(
                200,
                json={"withdrawal_id": "wdr_1", "status": "cancelled"},
            )
        return httpx.Response(404, json={"title": "Not Found", "status": 404})

    with PaymosClient(
        api_key="pk_test_pay",
        api_secret="sk_test_pay_secret",
        project_id="prj_default",
        payout_api_key="rk_test_out",
        payout_api_secret="sk_test_out_secret",
        transport=httpx.MockTransport(handler),
        clock=lambda: 1700000000.0,
    ) as client:
        assert client.get_time() == {"server_time": 1700000000}

        inv = client.create_invoice(
            amount="47.00",
            currency="USD",
            external_order_id="ord-1",
            products=[{"title": "Pro Plan", "quantity": 1, "unit_amount": "47.00"}],
        )
        assert inv["invoice_id"] == "inv_1"
        assert client.get_invoice("inv_1")["status"] == "paid"
        assert client.list_invoices(status=["paid_over", "paid"], limit=50)["items"] == [
            {"invoice_id": "inv_1"}
        ]
        assert client.cancel_invoice("inv_1", "Customer request")["status"] == "cancelled"

        ref = client.create_refund(
            invoice_id="inv_1",
            mode="full",
            external_order_id="ref-1",
        )
        assert ref["withdrawal_id"] == "wdr_ref_1"
        assert client.get_refund("wdr_ref_1")["status"] == "completed"
        assert client.list_payment_channels(project_id="prj_default")["items"][0]["id"] == "pch_1"

        balances = client.get_balances()
        assert balances == [{"currency": "USDT", "available": "1250.50"}]
        wdr = client.create_withdrawal(
            destination_address="TExampleAddr123456789012345678901",
            network="TRON",
            currency="USDT",
            amount="100.00",
            external_order_id="wdr-ord-1",
        )
        assert wdr["withdrawal_id"] == "wdr_1"
        assert client.get_withdrawal("wdr_1")["status"] == "completed"
        assert client.cancel_withdrawal("wdr_1", "Treasury cancelled")["status"] == "cancelled"

    # Verify /v1/time was unauthenticated and all signed requests used the exact key scope.
    assert "authorization" not in {k.lower() for k in recorded[0][2]}
    for _method, url, hdrs, _ in recorded[1:]:
        assert hdrs["user-agent"] == USER_AGENT
        assert hdrs["x-request-timestamp"] == "1700000000"
        if "/v1/balances" in url or "/v1/withdrawals" in url:
            assert hdrs["authorization"].startswith("HMAC-SHA256 rk_test_out:")
        else:
            assert hdrs["authorization"].startswith("HMAC-SHA256 pk_test_pay:")


def test_create_invoice_rejects_unsafe_payment_url_and_fiat_network() -> None:
    def bad_payment_url(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            201,
            json={"invoice_id": "inv_bad", "payment_url": "http://pay.paymos.io/i/inv_bad"},
        )

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        project_id="prj_1",
        transport=httpx.MockTransport(bad_payment_url),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosConfigurationError, match="fiat-priced"):
            client.create_invoice(
                amount="10.00",
                currency="USD",
                network="TRON",
                external_order_id="ord-fiat",
            )
        with pytest.raises(PaymosInvalidPaymentUrlError):
            client.create_invoice(
                amount="10.00",
                currency="USDT",
                network="TRON",
                external_order_id="ord-bad-url",
            )


def test_external_order_id_and_cancel_reason_utf16_boundaries() -> None:
    def ok_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/invoices":
            return httpx.Response(
                201,
                json={"invoice_id": "inv_ok", "payment_url": "https://pay.paymos.io/i/inv_ok"},
            )
        if request.url.path == "/v1/withdrawals":
            return httpx.Response(201, json={"withdrawal_id": "wdr_ok", "status": "created"})
        return httpx.Response(200, json={"status": "cancelled"})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        project_id="prj_1",
        payout_api_key="rk_test_1",
        payout_api_secret="sk_test_2",
        transport=httpx.MockTransport(ok_handler),
        clock=lambda: 1700000000.0,
    ) as client:
        # Case-sensitive reserved 'wgt_' prefix rejected on create_invoice, 'WGT_' allowed.
        for reserved_id in ("wgt_123", " wgt_checkout_1"):
            with pytest.raises(PaymosConfigurationError, match="wgt_"):
                client.create_invoice(
                    amount="10.00",
                    currency="USD",
                    external_order_id=reserved_id,
                )
        assert (
            client.create_invoice(
                amount="10.00",
                currency="USD",
                external_order_id="WGT_123",
            )["invoice_id"]
            == "inv_ok"
        )

        # create_withdrawal external_order_id max 200 UTF-16 code units (emoji = 2 units).
        assert (
            client.create_withdrawal(
                destination_address="TExampleAddr123456789012345678901",
                network="TRON",
                currency="USDT",
                amount="10.00",
                external_order_id="😀" * 100,
            )["withdrawal_id"]
            == "wdr_ok"
        )
        with pytest.raises(PaymosConfigurationError, match="200 UTF-16"):
            client.create_withdrawal(
                destination_address="TExampleAddr123456789012345678901",
                network="TRON",
                currency="USDT",
                amount="10.00",
                external_order_id="😀" * 101,
            )
        with pytest.raises(PaymosConfigurationError, match="200 UTF-16"):
            client.create_withdrawal(
                destination_address="TExampleAddr123456789012345678901",
                network="TRON",
                currency="USDT",
                amount="10.00",
                external_order_id="a" * 201,
            )

        # cancel_invoice & cancel_withdrawal reason 1..500 UTF-16 code units (emoji = 2 units).
        assert client.cancel_invoice("inv_1", "😀" * 250)["status"] == "cancelled"
        assert client.cancel_withdrawal("wdr_1", "😀" * 250)["status"] == "cancelled"
        with pytest.raises(PaymosConfigurationError, match="500 UTF-16"):
            client.cancel_invoice("inv_1", "😀" * 251)
        with pytest.raises(PaymosConfigurationError, match="500 UTF-16"):
            client.cancel_withdrawal("wdr_1", "😀" * 251)
        with pytest.raises(PaymosConfigurationError):
            client.cancel_invoice("inv_1", "   ")
        with pytest.raises(PaymosConfigurationError):
            client.cancel_withdrawal("wdr_1", "")


def test_2xx_response_strict_utf8_decoding() -> None:
    def bad_utf8_200(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b'{"ok": "\xff\xfe"}')

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(bad_utf8_200),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosError, match="non-UTF-8"):
            client.list_invoices()


def test_iter_invoices_paginates_and_rejects_repeated_cursor() -> None:
    pages = [
        {"items": [{"invoice_id": "inv_1"}], "next_cursor": "cur_2"},
        {"items": [{"invoice_id": "inv_2"}], "next_cursor": None},
    ]
    idx = 0

    def ok_handler(_: httpx.Request) -> httpx.Response:
        nonlocal idx
        resp = pages[idx]
        idx += 1
        return httpx.Response(200, json=resp)

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(ok_handler),
        clock=lambda: 1700000000.0,
    ) as client:
        items = list(client.iter_invoices())
        assert [i["invoice_id"] for i in items] == ["inv_1", "inv_2"]

    def loop_handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"items": [{"invoice_id": "inv_loop"}], "next_cursor": "stuck_cursor"},
        )

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(loop_handler),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosError, match="repeated"):
            list(client.iter_invoices())


# ── Idempotent Retry Policy & Retry-After Cap ─────────────────────────────────


def test_retries_get_5xx_and_caps_retry_after_and_never_retries_post_5xx() -> None:
    sleeps: list[float] = []
    attempts = 0

    def get_retry_handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, json={"title": "Unavailable", "status": 503})
        if attempts == 2:
            return httpx.Response(
                429,
                headers={"Retry-After": "999999"},
                json={"title": "Rate Limit", "status": 429, "code": "rate_limit"},
            )
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        max_retries=2,
        base_delay_seconds=0.1,
        transport=httpx.MockTransport(get_retry_handler),
        clock=lambda: 1700000000.0,
        sleep=sleeps.append,
    ) as client:
        assert client.list_invoices() == {"items": [], "next_cursor": None}

    assert attempts == 3
    assert sleeps == [0.1, 30.0]  # Retry-After capped at 30.0s

    # POST MUST NOT retry on 5xx!
    post_attempts = 0

    def post_503(_: httpx.Request) -> httpx.Response:
        nonlocal post_attempts
        post_attempts += 1
        return httpx.Response(503, json={"title": "Service Unavailable", "status": 503})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        project_id="prj_1",
        max_retries=2,
        transport=httpx.MockTransport(post_503),
        clock=lambda: 1700000000.0,
        sleep=lambda _: None,
    ) as client:
        with pytest.raises(PaymosUnavailableError):
            client.create_invoice(amount="10.00", currency="USD", external_order_id="ord-1")
    assert post_attempts == 1

    # Idempotent POST (create_invoice) retries on 429; cancel_invoice does not.
    post_429_attempts = 0

    def post_429(_: httpx.Request) -> httpx.Response:
        nonlocal post_429_attempts
        post_429_attempts += 1
        if post_429_attempts == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "1"},
                json={"title": "Too Many Requests", "status": 429},
            )
        return httpx.Response(
            201,
            json={"invoice_id": "inv_ok", "payment_url": "https://pay.paymos.io/i/inv_ok"},
        )

    post_sleeps: list[float] = []
    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        project_id="prj_1",
        max_retries=2,
        transport=httpx.MockTransport(post_429),
        clock=lambda: 1700000000.0,
        sleep=post_sleeps.append,
    ) as client:
        assert (
            client.create_invoice(amount="10.00", currency="USD", external_order_id="ord-2")[
                "invoice_id"
            ]
            == "inv_ok"
        )
    assert post_429_attempts == 2
    assert post_sleeps == [1.0]

    cancel_attempts = 0

    def cancel_429(_: httpx.Request) -> httpx.Response:
        nonlocal cancel_attempts
        cancel_attempts += 1
        return httpx.Response(429, json={"title": "Too Many Requests", "status": 429})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        max_retries=2,
        transport=httpx.MockTransport(cancel_429),
        clock=lambda: 1700000000.0,
        sleep=lambda _: None,
    ) as client:
        with pytest.raises(PaymosRateLimitError):
            client.cancel_invoice("inv_1", "No longer needed")
    assert cancel_attempts == 1


# ── RFC 9457 ProblemDetails & Zero Secret Leakage ─────────────────────────────


def test_rfc9457_problem_details_and_secret_redaction() -> None:
    secret = "sk_live_ultra_sensitive_secret_999"
    whsec = "whsec_ultra_sensitive_webhook_888"

    # Contract flat 409 conflict + secret echoed back by hypothetical broken proxy
    def handler_409(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            409,
            headers={
                "X-Echo": f"HMAC-SHA256 pk_live_abc:sig {secret}",
                "Authorization": f"HMAC-SHA256 pk_live_abc:{secret}",
            },
            json={
                "type": "about:blank",
                "title": "Conflict",
                "status": 409,
                "detail": f"Conflict with {secret} and {whsec}.",
                "code": "conflict",
                "field": "client_request_id",
            },
        )

    with PaymosClient(
        api_key="pk_live_abc123456",
        api_secret=secret,
        transport=httpx.MockTransport(handler_409),
        clock=lambda: 1700000000.0,
    ) as client:
        assert secret not in repr(client)
        with pytest.raises(PaymosConflictError) as exc_409:
            client.list_invoices()

    err = exc_409.value
    assert err.status == 409
    assert err.problem_type == "about:blank"
    assert err.title == "Conflict"
    assert err.code == "conflict"
    assert err.field == "client_request_id"
    assert "authorization" not in err.headers
    for surface in (str(err), err.raw_body, err.detail or "", err.headers.get("x-echo", "")):
        assert secret not in surface
        assert whsec not in surface
        assert "[REDACTED]" in surface

    # Contract multi-error 400 validation
    def handler_400(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            json={
                "type": "about:blank",
                "title": "Bad Request",
                "status": 400,
                "detail": "Validation failed.",
                "code": "validation_failed",
                "errors": [
                    {
                        "code": "field_required",
                        "field": "address",
                        "message": "Required.",
                    }
                ],
            },
        )

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(handler_400),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosValidationError) as exc_400:
            client.list_invoices()

    assert exc_400.value.code == "validation_failed"
    assert exc_400.value.errors == (
        {"code": "field_required", "field": "address", "message": "Required."},
    )

    # 404 Not Found subclass
    def handler_404(_: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"title": "Not Found", "status": 404, "code": "not_found"})

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(handler_404),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosNotFoundError):
            client.get_invoice("inv_missing")

    # Direct redact_secrets verification including base64 '+'/'/'/'=' and underscore prefix.
    b64_secret = "sk_live_abc+def/ghi=="
    b64_whsec = "whsec_x+y/z=="
    cleaned = redact_secrets(
        f"Authorization: HMAC-SHA256 pk_live_x:abc secret={secret} wh={whsec} "
        f"prefix=_{b64_secret} wh2={b64_whsec}",
        (secret,),
    )
    assert secret not in cleaned
    assert whsec not in cleaned
    assert b64_secret not in cleaned
    assert "abc+def/ghi==" not in cleaned
    assert b64_whsec not in cleaned
    assert "pk_live_x:abc" not in cleaned

    # Repeated redact_secrets() calls MUST be strictly idempotent (no [REDACTED]]]]] corruption).
    auth_sample = 'Header: "HMAC-SHA256 pk_live_abc:sig123==" and HMAC-SHA256 pk_test_x:y'
    once = redact_secrets(auth_sample)
    twice = redact_secrets(once)
    thrice = redact_secrets(twice)
    assert once == 'Header: "HMAC-SHA256 [REDACTED]" and HMAC-SHA256 [REDACTED]'
    assert twice == once
    assert thrice == once

    # Unicode-escaped secrets in BOTH JSON dict keys and values MUST be redacted post-json.loads.
    escaped_body = (
        '{"type":"about:blank","title":"Bad \\u0073k_live_escaped+tok/1==",'
        '"status":400,"detail":"Leak \\u0073k_live_escaped+tok/1== and \\u0077hsec_esc+2==",'
        '"code":"validation_failed","field":"\\u0073k_test_field+3==",'
        '"trace_id":"tr_\\u0073k_live_trace+4==",'
        '"\\u0073k_live_top_key+6==":"v",'
        '"errors":[{"code":"err","field":"f","\\u0073k_live_err_key+7==":"v",'
        '"message":"nested \\u0073k_live_nested+5=="}]}'
    )

    def handler_escaped(_: httpx.Request) -> httpx.Response:
        return httpx.Response(400, content=escaped_body.encode("utf-8"))

    with PaymosClient(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        transport=httpx.MockTransport(handler_escaped),
        clock=lambda: 1700000000.0,
    ) as client:
        with pytest.raises(PaymosValidationError) as exc_esc:
            client.list_invoices()

    esc_err = exc_esc.value
    for leaked in (
        "sk_live_escaped+tok/1==",
        "whsec_esc+2==",
        "sk_test_field+3==",
        "sk_live_trace+4==",
        "sk_live_nested+5==",
        "sk_live_top_key+6==",
        "sk_live_err_key+7==",
    ):
        assert leaked not in str(esc_err)
        assert leaked not in esc_err.raw_body
        assert leaked not in (esc_err.detail or "")
        assert leaked not in (esc_err.title or "")
        assert leaked not in (esc_err.field or "")
        assert leaked not in (esc_err.trace_id or "")
        assert leaked not in json.dumps(esc_err.problem)
        assert leaked not in json.dumps(list(esc_err.errors))

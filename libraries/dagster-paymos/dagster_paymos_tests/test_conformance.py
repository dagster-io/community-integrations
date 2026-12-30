"""Conformance tests pinning all 4 canonical Paymos SDK contract vectors
from ``plugins/sdk-conformance/contract.json``, RFC 3986 query edge cases,
dual-v1 webhook rotation & hardening, and product-fact constant invariants.
"""

from __future__ import annotations

from typing import Any

import pytest

from dagster_paymos import (
    CRYPTO_CURRENCIES,
    DEPOSIT_NETWORKS,
    DEPOSIT_ONLY_NETWORKS,
    FIAT_CURRENCIES,
    GOLD_BACKED_ASSETS,
    PAYMOS_BASE_URL,
    STABLECOINS,
    SUPPORTED_CURRENCIES,
    USER_AGENT,
    WITHDRAWAL_NETWORKS,
    WebhookPayloadError,
    WebhookVerificationError,
    WebhookVerifier,
    __version__,
    build_webhook_signature_header,
    canonicalize_query,
    is_crypto_currency,
    is_deposit_network,
    is_deposit_only_network,
    is_fiat_currency,
    is_supported_currency,
    is_withdrawal_network,
    parse_webhook_signature_header,
    sha256_hex,
    sign_request,
    sign_webhook_payload,
    to_wire_network,
    verify_webhook_signature_detailed,
)

# ── Canonical test vectors from plugins/sdk-conformance/contract.json ─────────


def test_contract_vector_1_post_signing() -> None:
    """Pin contract.json vectors.post_signing verbatim."""
    signed = sign_request(
        api_key="pk_test_key",
        api_secret="sk_test_secret",
        timestamp="1700000000",
        method="POST",
        path="/v1/invoices",
        query="",
        body='{"amount":"10.00"}',
    )
    assert signed.body_hash == "e9eb495accbce2a0e95bbe079b9f9e42ccae20371c1516e3ed3036d2a787cf53"
    assert signed.signature == "AS+pbf8GlSGee9Oh5XhpasBpXB488AGEoqjDMx+dwak="
    assert (
        signed.authorization
        == "HMAC-SHA256 pk_test_key:AS+pbf8GlSGee9Oh5XhpasBpXB488AGEoqjDMx+dwak="
    )
    assert signed.headers == {
        "Authorization": "HMAC-SHA256 pk_test_key:AS+pbf8GlSGee9Oh5XhpasBpXB488AGEoqjDMx+dwak=",
        "X-Request-Timestamp": "1700000000",
    }


def test_contract_vector_2_post_empty_body_signing() -> None:
    """Pin contract.json vectors.post_empty_body_signing verbatim.

    Empty body hash MUST be empty string "" (never sha256("") = e3b0c442...).
    """
    assert sha256_hex(b"") == ""
    assert sha256_hex("") == ""
    assert sha256_hex(None) == ""

    signed = sign_request(
        api_key="pk_test_key",
        api_secret="sk_test_secret",
        timestamp="1700000000",
        method="POST",
        path="/v1/invoices/inv_74BPZFhr9qy9Uz2fbRkdJX/cancel",
        query="",
        body="",
    )
    assert signed.body_hash == ""
    assert signed.string_to_sign.endswith("\n")
    assert signed.signature == "3vOr/bIyVDPQWapX33E1H5tdzAseP+orHIX0q/HNuR8="
    assert (
        signed.authorization
        == "HMAC-SHA256 pk_test_key:3vOr/bIyVDPQWapX33E1H5tdzAseP+orHIX0q/HNuR8="
    )


def test_contract_vector_3_get_query_signing() -> None:
    """Pin contract.json vectors.get_query_signing verbatim (string and dict forms)."""
    expected_sig = "O8M5GGSzzJAgj5w1jDViIWS4njJvohvnZi7+twuG+e0="

    signed_from_str = sign_request(
        api_key="pk_test_key",
        api_secret="sk_test_secret",
        timestamp="1700000000",
        method="GET",
        path="/v1/invoices",
        query="?limit=50&project_id=prj%2Fa&status=paid&status=paid_over",
        body="",
    )
    assert signed_from_str.signature == expected_sig

    signed_from_dict = sign_request(
        api_key="pk_test_key",
        api_secret="sk_test_secret",
        timestamp=1700000000,
        method="get",
        path="/v1/invoices",
        query={
            "status": ["paid_over", "paid"],
            "project_id": "prj/a",
            "limit": 50,
            "ignored_none": None,
        },
        body=None,
    )
    assert signed_from_dict.signature == expected_sig
    assert signed_from_dict.string_to_sign == (
        "1700000000\nGET\n/v1/invoices\n?limit=50&project_id=prj%2Fa&status=paid&status=paid_over\n"
    )


def test_contract_vector_4_webhook_dual_v1() -> None:
    """Pin contract.json vectors.webhook verbatim (dual-v1 secret rotation)."""
    secret = "whsec_test_secret"
    raw_body = (
        '{"event_id":"evt_123","event_type":"invoice.paid","version":1,'
        '"occurred_at":1700000000,"data":{"invoice_id":"inv_123"}}'
    )
    expected_hex = "8f62822925c2d12af1b822edcc1e9392ce064c20d003cbbc11f131485348005b"
    header = (
        "t=1700000000,"
        "v1=ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff,"
        f"v1={expected_hex}"
    )

    assert sign_webhook_payload(secret, 1700000000, raw_body) == expected_hex
    assert WebhookVerifier.verify(
        raw_body.encode("utf-8"),
        header,
        secret,
        tolerance_seconds=300,
        now_seconds=1700000000,
    )

    detailed = verify_webhook_signature_detailed(
        raw_body.encode("utf-8"),
        header,
        secret,
        tolerance_seconds=300,
        now_seconds=1700000000,
    )
    assert detailed.valid is True
    assert detailed.matched_index == 1
    assert detailed.signature_count == 2
    assert detailed.skew_seconds == 0

    event = WebhookVerifier.construct_event(
        raw_body.encode("utf-8"),
        header,
        secret,
        tolerance_seconds=300,
        now_seconds=1700000000,
    )
    assert event["event_id"] == "evt_123"
    assert event["event_type"] == "invoice.paid"
    assert event["data"] == {"invoice_id": "inv_123"}


def test_contract_ton_webhook_vectors() -> None:
    """Verify synthetic TON raw and friendly webhook vectors from contract.json."""
    secret = "whsec_sdk_fixture"
    invoice_raw = (
        '{"event_id":"evt_invoice_raw","event_type":"invoice.paid","version":1,'
        '"occurred_at":1700000000,"data":{"invoice_id":"inv_1","status":"paid",'
        '"is_test":false,"payment":{"network":"TON","currency":"USDT",'
        '"address":"0:ca6e321c7cce9ecedf0a8ca2492ec8592494aa5fb5ce0387dff96ef6af982a3e",'
        '"contract_address":"0:b113a994b5024a16719f69139328eb759596c38a25f59028b146fecdc3621dfe",'
        '"expected":"10.50"}}}'
    )
    event_raw = WebhookVerifier.construct_event(
        invoice_raw.encode("utf-8"),
        "t=1700000000,v1=a4fa25190387f446a419bb30ab7e77845a420ca711044b55c4e2cc9cb0face4c",
        secret,
        now_seconds=1700000000,
    )
    assert event_raw["data"]["payment"]["network"] == "TON"

    invoice_friendly = (
        '{"event_id":"evt_invoice_friendly","event_type":"invoice.paid","version":1,'
        '"occurred_at":1700000000,"data":{"invoice_id":"inv_1","status":"paid",'
        '"is_test":false,"payment":{"network":"TON","currency":"USDT",'
        '"address":"UQDKbjIcfM6ezt8KjKJJLshZJJSqX7XOA4ff-W72r5gqPuwA",'
        '"contract_address":"EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs",'
        '"expected":"10.50"}}}'
    )
    event_friendly = WebhookVerifier.construct_event(
        invoice_friendly.encode("utf-8"),
        "t=1700000000,v1=443f23a357da0190dbe80a62a3543cbe31d901d94a56fbb02164b9670755b4e3",
        secret,
        now_seconds=1700000000,
    )
    assert (
        event_friendly["data"]["payment"]["address"]
        == "UQDKbjIcfM6ezt8KjKJJLshZJJSqX7XOA4ff-W72r5gqPuwA"
    )


# ── RFC 3986 Query Canonicalization Edge Cases ────────────────────────────────


def test_canonicalize_query_rfc3986_sorting_and_encoding() -> None:
    assert canonicalize_query(None) == ""
    assert canonicalize_query("") == ""
    assert canonicalize_query("?") == ""
    assert canonicalize_query({}) == ""

    # Literal '+' becomes '%2B', space becomes '%20', '/' becomes '%2F', unreserved '-._~' kept.
    encoded = canonicalize_query(
        {
            "z_key": "a+b c/d~e-f_g.h",
            "a_key": ["z", "a", "m"],
            "skip": None,
        }
    )
    assert encoded == "?a_key=a&a_key=m&a_key=z&z_key=a%2Bb%20c%2Fd~e-f_g.h"

    # String form preserves literal '+' as '%2B' and sorts repeated keys/values.
    from_str = canonicalize_query("status=paid_over&a=x+y&status=paid")
    assert from_str == "?a=x%2By&status=paid&status=paid_over"

    # Percent-encode BEFORE sorting: '%' (0x25) < '.' (0x2E), so 'a/' ('a%2F') precedes 'a.'
    # identically in both mapping and string branches.
    assert canonicalize_query({"k": ["a.", "a/"]}) == "?k=a%2F&k=a."
    assert canonicalize_query("k=a.&k=a%2F") == "?k=a%2F&k=a."
    assert canonicalize_query({"a.": "2", "a/": "1"}) == "?a%2F=1&a.=2"
    assert canonicalize_query("a.=2&a%2F=1") == "?a%2F=1&a.=2"


@pytest.mark.parametrize(
    "bad_query",
    [
        "?a=1#frag",
        "?a=1\r\nb=2",
        "?a=1&",
        "?a=1&&b=2",
        "?a",
        "?=val",
        "?a=",
        "?a=%ZZ",
        "?a=%C0%AF",
        "?a=1?b=2",
        "?a=has space",
        {"a": True},
        {"a": []},
        {"a": ""},
        {"bad\nkey": "1"},
        {"a": "bad\x00val"},
    ],
)
def test_canonicalize_query_rejects_malformed_inputs(bad_query: Any) -> None:
    with pytest.raises((ValueError, TypeError)):
        canonicalize_query(bad_query)


# ── Webhook Security & Edge Cases ─────────────────────────────────────────────


def test_webhook_rotation_replay_overflow_and_payload_hardening() -> None:
    primary = "whsec_primary_key_1"
    secondary = "whsec_secondary_key_2"
    body = b'{"event_id":"evt_rot","event_type":"invoice.paid","version":1,"data":{}}'
    ts = 1_700_000_000

    header = build_webhook_signature_header(primary, ts, body, secondary_secret=secondary)
    assert WebhookVerifier.verify(body, header, primary, tolerance_seconds=300, now_seconds=ts)
    assert WebhookVerifier.verify(body, header, secondary, tolerance_seconds=300, now_seconds=ts)

    # Exact replay boundary passes; 1 second past boundary fails.
    assert WebhookVerifier.verify(
        body, header, primary, tolerance_seconds=300, now_seconds=ts + 300
    )
    assert not WebhookVerifier.verify(
        body, header, primary, tolerance_seconds=300, now_seconds=ts + 301
    )
    # Future skew beyond tolerance fails.
    assert not WebhookVerifier.verify(
        body, header, primary, tolerance_seconds=300, now_seconds=ts - 301
    )

    # Tampering a single byte fails.
    assert not WebhookVerifier.verify(
        body + b" ", header, primary, tolerance_seconds=300, now_seconds=ts
    )

    # Malformed headers fail closed.
    for bad_header in [
        None,
        "",
        "   ",
        "t=1700000000",
        "v1=" + "a" * 64,
        f"t=1700000000,t=1700000000,v1={'a' * 64}",
        f"t=01700000000,v1={'a' * 64}",
        f"t=0,v1={'a' * 64}",
        f"t=-1,v1={'a' * 64}",
        f"t=9999999999999,v1={'a' * 64}",  # >12-digit timestamp overflow
        "t=1700000000,v1=short",
        f"t=1700000000,v1={'g' * 64}",  # non-hex
        f"t=1700000000,v1={'a' * 64}\r\nX-Injected: 1",
        f"t=1700000000,,v1={'a' * 64}",
        f"t= 1700000000 ,v1={'a' * 64}",
        f"t =1700000000,v1={'a' * 64}",
        f"t=1700000000, v1={'a' * 64}",
        f"t=\u00a01700000000,v1={'a' * 64}",
        f"t=1700000000,v1=\u00a0{'a' * 64}",
    ]:
        assert parse_webhook_signature_header(bad_header) is None
        assert not WebhookVerifier.verify(body, bad_header, primary, now_seconds=ts)

    # Empty secret fails closed.
    with pytest.raises(WebhookVerificationError) as exc_empty:
        WebhookVerifier.construct_event(body, header, "", now_seconds=ts)
    assert exc_empty.value.reason == "empty_secret"

    # Non-UTF-8 raw bytes signed with valid HMAC -> WebhookPayloadError.
    non_utf8 = b"\xff\xfe\xfd"
    non_utf8_hdr = build_webhook_signature_header(primary, ts, non_utf8)
    with pytest.raises(WebhookPayloadError) as exc_utf8:
        WebhookVerifier.construct_event(non_utf8, non_utf8_hdr, primary, now_seconds=ts)
    assert exc_utf8.value.reason == "invalid_utf8"

    # Valid JSON array (non-object) -> WebhookPayloadError.
    arr_body = b"[1,2,3]"
    arr_hdr = build_webhook_signature_header(primary, ts, arr_body)
    with pytest.raises(WebhookPayloadError) as exc_arr:
        WebhookVerifier.construct_event(arr_body, arr_hdr, primary, now_seconds=ts)
    assert exc_arr.value.reason == "invalid_payload"

    # Non-standard JSON NaN -> WebhookPayloadError.
    nan_body = b'{"amount": NaN}'
    nan_hdr = build_webhook_signature_header(primary, ts, nan_body)
    with pytest.raises(WebhookPayloadError) as exc_nan:
        WebhookVerifier.construct_event(nan_body, nan_hdr, primary, now_seconds=ts)
    assert exc_nan.value.reason == "invalid_json"


# ── Product Facts & Canonical Constant Invariants ─────────────────────────────


def test_product_fact_constants() -> None:
    assert __version__ == "1.0.0"
    assert PAYMOS_BASE_URL == "https://api.paymos.io"
    assert USER_AGENT == "paymos-dagster/1.0.0"

    assert STABLECOINS == ("USDT", "USDC", "USD1", "DAI")
    assert GOLD_BACKED_ASSETS == ("XAUT",)
    assert "XAUT" not in STABLECOINS
    assert CRYPTO_CURRENCIES == ("USDT", "USDC", "USD1", "DAI", "XAUT")
    assert len(FIAT_CURRENCIES) == 45
    assert len(SUPPORTED_CURRENCIES) == 50

    assert len(DEPOSIT_NETWORKS) == 13
    assert len(WITHDRAWAL_NETWORKS) == 11
    assert DEPOSIT_ONLY_NETWORKS == ("NEAR", "SUI")
    assert set(DEPOSIT_NETWORKS) - set(WITHDRAWAL_NETWORKS) == {"NEAR", "SUI"}

    for net in DEPOSIT_NETWORKS:
        assert is_deposit_network(net)
    for net in WITHDRAWAL_NETWORKS:
        assert is_withdrawal_network(net)
    for net in ("NEAR", "SUI"):
        assert is_deposit_network(net)
        assert is_deposit_only_network(net)
        assert not is_withdrawal_network(net)

    assert to_wire_network("TRON") == "TRC20"
    assert to_wire_network("TRC20") == "TRC20"
    assert to_wire_network("ETH") == "ERC20"
    assert to_wire_network("BSC") == "BEP20"
    assert to_wire_network("AVALANCHE") == "AVAX"
    assert to_wire_network("SOLANA") == "SOL"
    assert is_crypto_currency("XAUT")
    assert is_fiat_currency("USD")
    assert is_supported_currency("USDT")
    assert is_supported_currency("EUR")
    assert not is_supported_currency("BTC")

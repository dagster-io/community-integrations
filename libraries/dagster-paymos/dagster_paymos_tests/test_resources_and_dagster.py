"""Real Dagster integration tests for PaymosResource(ConfigurableResource),
EnvVar resolution, secret redaction, key-scope enforcement, @dg.asset
materialization, and @dg.sensor evaluation against the installed Dagster runtime.
"""

import json
from typing import Any

import dagster as dg
import httpx
import pytest
from pydantic import ValidationError

from dagster_paymos import (
    PaymosConfigurationError,
    PaymosKeyScopeError,
    PaymosResource,
    build_webhook_signature_header,
)


def test_resource_repr_str_and_model_dump_never_expose_secrets() -> None:
    pay_secret = "sk_live_payment_secret_never_show"
    payout_secret = "sk_live_payout_secret_never_show"
    wh_secret = "whsec_webhook_secret_never_show"

    resource = PaymosResource(
        api_key="pk_live_1234567890",
        api_secret=pay_secret,
        project_id="prj_demo",
        payout_api_key="rk_live_0987654321",
        payout_api_secret=payout_secret,
        webhook_secret=wh_secret,
    )

    dumped = resource.model_dump()
    dumped_json = resource.model_dump_json()

    assert dumped["api_secret"] == "[REDACTED]"
    assert dumped["payout_api_secret"] == "[REDACTED]"
    assert dumped["webhook_secret"] == "[REDACTED]"

    for rendered in (repr(resource), str(resource), dumped_json, json.dumps(dumped)):
        assert pay_secret not in rendered
        assert payout_secret not in rendered
        assert wh_secret not in rendered
        assert "[REDACTED]" in rendered

    assert "pk_live_***" in repr(resource)
    assert "rk_live_***" in repr(resource)


def test_resource_envvar_on_all_fields_never_crashes_repr_or_dump() -> None:
    resource = PaymosResource(
        api_key=dg.EnvVar("PAYMOS_API_KEY"),
        api_secret=dg.EnvVar("PAYMOS_API_SECRET"),
        project_id=dg.EnvVar("PAYMOS_PROJECT_ID"),
        payout_api_key=dg.EnvVar("PAYMOS_PAYOUT_API_KEY"),
        payout_api_secret=dg.EnvVar("PAYMOS_PAYOUT_SECRET"),
        webhook_secret=dg.EnvVar("PAYMOS_WEBHOOK_SECRET"),
        base_url=dg.EnvVar("PAYMOS_BASE_URL"),
    )

    rendered_repr = repr(resource)
    rendered_str = str(resource)
    dumped = resource.model_dump()
    dumped_json = resource.model_dump_json()

    assert rendered_repr == rendered_str
    assert "EnvVar('PAYMOS_API_KEY')" in rendered_repr
    assert "EnvVar('PAYMOS_API_SECRET')" in rendered_repr
    assert "EnvVar('PAYMOS_PROJECT_ID')" in rendered_repr
    assert "EnvVar('PAYMOS_PAYOUT_API_KEY')" in rendered_repr
    assert "EnvVar('PAYMOS_PAYOUT_SECRET')" in rendered_repr
    assert "EnvVar('PAYMOS_WEBHOOK_SECRET')" in rendered_repr
    assert "EnvVar('PAYMOS_BASE_URL')" in rendered_repr

    assert dumped["api_key"] == "EnvVar('PAYMOS_API_KEY')"
    assert dumped["api_secret"] == "EnvVar('PAYMOS_API_SECRET')"
    assert dumped["base_url"] == "EnvVar('PAYMOS_BASE_URL')"
    assert json.loads(dumped_json)["base_url"] == "EnvVar('PAYMOS_BASE_URL')"

    # Calling client/webhook methods directly on unresolved EnvVar fails closed cleanly.
    with pytest.raises(PaymosConfigurationError):
        resource.get_client()
    with pytest.raises(PaymosConfigurationError):
        resource.get_payout_client()
    with pytest.raises(PaymosConfigurationError):
        resource.verify_webhook(b"{}", "t=1700000000,v1=" + "a" * 64)


def test_resource_rejects_invalid_base_url_and_timeout() -> None:
    with pytest.raises(ValidationError):
        PaymosResource(base_url="http://api.paymos.io")

    with pytest.raises(ValidationError):
        PaymosResource(base_url="https://user:pass@api.paymos.io")

    with pytest.raises(ValidationError):
        PaymosResource(base_url="https://169.254.169.254")

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=0.0)

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=0.5)

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=121.0)

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=float("nan"))

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError):
        PaymosResource(timeout_seconds=False)  # type: ignore[arg-type]

    with pytest.raises(ValidationError):
        PaymosResource(max_retries=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError):
        PaymosResource(max_retries=False)  # type: ignore[arg-type]


def test_resource_scope_guards_fail_closed() -> None:
    # Payment-only resource fails closed on get_payout_client()
    pay_only = PaymosResource(api_key="pk_test_1", api_secret="sk_test_1")
    with pytest.raises(PaymosKeyScopeError):
        pay_only.get_payout_client()
    with pay_only.get_client() as client:
        assert client.api_key == "pk_test_1"
        with pytest.raises(PaymosKeyScopeError):
            client.get_balances()

    # Payout-only resource fails closed on get_client()
    payout_only = PaymosResource(payout_api_key="rk_test_1", payout_api_secret="sk_test_2")
    with pytest.raises(PaymosKeyScopeError):
        payout_only.get_client()
    with payout_only.get_payout_client() as pclient:
        assert pclient.payout_api_key == "rk_test_1"
        with pytest.raises(PaymosKeyScopeError):
            pclient.list_invoices()

    # Swapped keys rejected immediately
    swapped = PaymosResource(
        api_key="rk_test_wrong_slot",
        api_secret="sk_test_1",
        payout_api_key="pk_test_wrong_slot",
        payout_api_secret="sk_test_2",
    )
    with pytest.raises(PaymosKeyScopeError):
        swapped.get_client()
    with pytest.raises(PaymosKeyScopeError):
        swapped.get_payout_client()

    # Missing webhook secret fails closed
    with pytest.raises(PaymosConfigurationError):
        pay_only.verify_webhook(b"{}", "t=1700000000,v1=" + "a" * 64)


def test_resource_webhook_verification_helpers() -> None:
    secret = "whsec_dagster_test"
    body = (
        b'{"event_id":"evt_dg_1","event_type":"invoice.paid","version":1,'
        b'"occurred_at":1700000000,"data":{"invoice_id":"inv_dg_1"}}'
    )
    header = build_webhook_signature_header(secret, 1700000000, body)
    resource = PaymosResource(webhook_secret=secret)

    assert resource.verify_webhook(body, header, now_seconds=1700000000) is True
    event = resource.construct_webhook_event(body, header, now_seconds=1700000000)
    assert event["event_id"] == "evt_dg_1"
    assert event["data"]["invoice_id"] == "inv_dg_1"


def test_real_dagster_materialize_assets_with_envvar_and_key_separation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end Dagster dg.materialize() executing real @dg.asset definitions
    backed by PaymosResource with dg.EnvVar resolution and mock HTTPS transport.
    """
    monkeypatch.setenv("TEST_PAYMOS_API_KEY", "pk_test_dagster_asset")
    monkeypatch.setenv("TEST_PAYMOS_API_SECRET", "sk_test_dagster_asset_secret")
    monkeypatch.setenv("TEST_PAYMOS_PAYOUT_KEY", "rk_test_dagster_payout")
    monkeypatch.setenv("TEST_PAYMOS_PAYOUT_SECRET", "sk_test_dagster_payout_secret")
    monkeypatch.setenv("TEST_PAYMOS_BASE_URL", "https://api.paymos.io")
    monkeypatch.setenv("TEST_PAYMOS_MAX_RETRIES", "3")

    recorded_auth: list[tuple[str, str]] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        recorded_auth.append((request.url.path, request.headers.get("authorization", "")))
        if request.url.path == "/v1/invoices" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "invoice_id": "inv_dg_101",
                            "status": "paid",
                            "amount": "150.00",
                            "currency": "USDT",
                        },
                        {
                            "invoice_id": "inv_dg_102",
                            "status": "paid_over",
                            "amount": "200.00",
                            "currency": "USDC",
                        },
                    ],
                    "next_cursor": None,
                },
            )
        if request.url.path == "/v1/balances":
            return httpx.Response(
                200,
                json=[
                    {"currency": "USDT", "available": "1500.00"},
                    {"currency": "USDC", "available": "750.00"},
                    {"currency": "XAUT", "available": "1.25"},
                ],
            )
        if request.url.path == "/v1/refunds" and request.method == "POST":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                201,
                json={
                    "withdrawal_id": "wdr_refund_dg_1",
                    "invoice_id": payload["invoice_id"],
                    "mode": payload["mode"],
                    "status": "created",
                },
            )
        return httpx.Response(404, json={"title": "Not Found", "status": 404})

    transport = httpx.MockTransport(mock_handler)
    original_get_client = PaymosResource.get_client
    original_get_payout_client = PaymosResource.get_payout_client

    def patched_get_client(self: PaymosResource, **kwargs: Any) -> Any:
        kwargs.setdefault("transport", transport)
        kwargs.setdefault("clock", lambda: 1700000000.0)
        return original_get_client(self, **kwargs)

    def patched_get_payout_client(self: PaymosResource, **kwargs: Any) -> Any:
        kwargs.setdefault("transport", transport)
        kwargs.setdefault("clock", lambda: 1700000000.0)
        return original_get_payout_client(self, **kwargs)

    monkeypatch.setattr(PaymosResource, "get_client", patched_get_client)
    monkeypatch.setattr(PaymosResource, "get_payout_client", patched_get_payout_client)

    @dg.asset
    def paymos_invoices_asset(
        context: dg.AssetExecutionContext,
        paymos: PaymosResource,
    ) -> list[dict[str, Any]]:
        assert paymos.max_retries == 3
        assert "sk_test_dagster_asset_secret" not in repr(paymos)
        assert "sk_test_dagster_asset_secret" not in paymos.model_dump_json()
        assert paymos.model_dump()["api_secret"] == "[REDACTED]"
        assert paymos.model_dump()["payout_api_secret"] == "[REDACTED]"
        items = list(
            paymos.iter_invoices(
                project_id=paymos.project_id,
                status=["paid", "paid_over"],
                limit=50,
            )
        )
        context.add_output_metadata({"invoice_count": len(items)})
        return items

    @dg.asset
    def paymos_balances_asset(
        context: dg.AssetExecutionContext,
        paymos: PaymosResource,
        paymos_invoices_asset: list[dict[str, Any]],
    ) -> dict[str, Any]:
        balances = paymos.get_balances()
        context.add_output_metadata({"asset_count": len(balances)})
        return {
            "invoice_ids": [i["invoice_id"] for i in paymos_invoices_asset],
            "balances": balances,
        }

    @dg.asset
    def paymos_overpayment_refunds_asset(
        paymos: PaymosResource,
        paymos_invoices_asset: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        refunds = []
        for inv in paymos_invoices_asset:
            if inv["status"] == "paid_over":
                refunds.append(
                    paymos.create_refund(
                        invoice_id=inv["invoice_id"],
                        mode="overpayment",
                        external_order_id=f"dagster-refund-{inv['invoice_id']}",
                    )
                )
        return refunds

    paymos_res = PaymosResource(
        api_key=dg.EnvVar("TEST_PAYMOS_API_KEY"),
        api_secret=dg.EnvVar("TEST_PAYMOS_API_SECRET"),
        project_id="prj_dagster",
        payout_api_key=dg.EnvVar("TEST_PAYMOS_PAYOUT_KEY"),
        payout_api_secret=dg.EnvVar("TEST_PAYMOS_PAYOUT_SECRET"),
        base_url=dg.EnvVar("TEST_PAYMOS_BASE_URL"),
        max_retries=dg.EnvVar.int("TEST_PAYMOS_MAX_RETRIES"),
    )

    result = dg.materialize(
        [paymos_invoices_asset, paymos_balances_asset, paymos_overpayment_refunds_asset],
        resources={"paymos": paymos_res},
    )
    assert result.success

    invoices_out = result.output_for_node("paymos_invoices_asset")
    assert len(invoices_out) == 2

    balances_out = result.output_for_node("paymos_balances_asset")
    assert balances_out["invoice_ids"] == ["inv_dg_101", "inv_dg_102"]
    assert len(balances_out["balances"]) == 3

    refunds_out = result.output_for_node("paymos_overpayment_refunds_asset")
    assert len(refunds_out) == 1
    assert refunds_out[0]["invoice_id"] == "inv_dg_102"
    assert refunds_out[0]["mode"] == "overpayment"

    # Confirm exact key-scope separation on the wire during Dagster execution.
    auth_by_path = dict(recorded_auth)
    assert auth_by_path["/v1/invoices"].startswith("HMAC-SHA256 pk_test_dagster_asset:")
    assert auth_by_path["/v1/refunds"].startswith("HMAC-SHA256 pk_test_dagster_asset:")
    assert auth_by_path["/v1/balances"].startswith("HMAC-SHA256 rk_test_dagster_payout:")

    # Verify base_url EnvVar resolving to an invalid HTTP/SSRF URL fails closed at execution.
    monkeypatch.setenv("TEST_PAYMOS_BAD_BASE_URL", "http://127.0.0.1")
    bad_res = PaymosResource(
        api_key="pk_test_1",
        api_secret="sk_test_1",
        base_url=dg.EnvVar("TEST_PAYMOS_BAD_BASE_URL"),
    )
    with pytest.raises((ValidationError, dg.DagsterResourceFunctionError)):
        dg.materialize([paymos_invoices_asset], resources={"paymos": bad_res})


def test_real_dagster_sensor_polls_payment_channel_deposits_and_advances_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end Dagster @dg.sensor evaluation verifying cursor progression
    on both non-empty and empty Payment Channel deposit feed pages.
    """
    pages = [
        {
            "items": [
                {
                    "id": "pcd_101",
                    "currency": "USDT",
                    "network": "TRC20",
                    "gross": "50.00",
                    "status": "confirmed",
                }
            ],
            "next_cursor": "cursor_page_2",
        },
        {
            "items": [],
            "next_cursor": "cursor_page_3",
        },
    ]
    seen_queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_queries.append(str(request.url.query.decode("ascii")))
        return httpx.Response(200, json=pages.pop(0))

    transport = httpx.MockTransport(handler)
    original_get_client = PaymosResource.get_client

    def patched_get_client(self: PaymosResource, **kwargs: Any) -> Any:
        kwargs.setdefault("transport", transport)
        kwargs.setdefault("clock", lambda: 1700000000.0)
        return original_get_client(self, **kwargs)

    monkeypatch.setattr(PaymosResource, "get_client", patched_get_client)

    @dg.asset
    def deposit_ledger_asset() -> str:
        return "ok"

    deposit_job = dg.define_asset_job("paymos_deposit_job", selection=[deposit_ledger_asset])

    @dg.sensor(job=deposit_job)
    def paymos_deposit_sensor(
        context: dg.SensorEvaluationContext,
        paymos: PaymosResource,
    ):
        page = paymos.list_payment_channel_deposits(
            project_id=paymos.project_id,
            cursor=context.cursor or None,
            limit=100,
        )
        next_cursor = page.get("next_cursor")
        if next_cursor:
            context.update_cursor(next_cursor)
        items = page.get("items", [])
        if not items:
            return dg.SkipReason("No new confirmed deposits.")
        return [dg.RunRequest(run_key=dep["id"]) for dep in items]

    resource = PaymosResource(
        api_key="pk_test_sensor",
        api_secret="sk_test_sensor_secret",
        project_id="prj_sensor",
    )

    # First tick: yields RunRequest and updates cursor to cursor_page_2.
    ctx1 = dg.build_sensor_context(resources={"paymos": resource})
    result1 = paymos_deposit_sensor(ctx1)
    assert isinstance(result1, list)
    assert len(result1) == 1
    assert isinstance(result1[0], dg.RunRequest)
    assert result1[0].run_key == "pcd_101"
    assert ctx1.cursor == "cursor_page_2"

    # Second tick: empty page still advances cursor to cursor_page_3 and returns SkipReason.
    ctx2 = dg.build_sensor_context(cursor=ctx1.cursor, resources={"paymos": resource})
    result2 = paymos_deposit_sensor(ctx2)
    assert isinstance(result2, dg.SkipReason)
    assert ctx2.cursor == "cursor_page_3"
    assert "cursor=cursor_page_2" in seen_queries[1]

    # Verify Definitions validates cleanly with assets + sensor + PaymosResource.
    defs = dg.Definitions(
        assets=[deposit_ledger_asset],
        jobs=[deposit_job],
        sensors=[paymos_deposit_sensor],
        resources={"paymos": resource},
    )
    assert defs.resolve_sensor_def("paymos_deposit_sensor") is not None

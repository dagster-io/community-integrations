from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

JsonObject = dict[str, Any]
RequestOpener = Callable[..., Any]

DEFAULT_BASE_URL = "https://api.foxapis.com"


class FoxAPIsError(Exception):
    """Raised when FoxAPIs returns an error response or invalid JSON."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class FoxAPIsClient:
    """Small client for FoxAPIs company records.

    Calls that return records use credits from the key's account, so the
    default page sizes are small. Nothing is retried automatically.
    """

    api_key: str
    base_url: str = DEFAULT_BASE_URL
    timeout_seconds: float = 60.0
    opener: RequestOpener | None = None

    def __post_init__(self) -> None:
        if not self.api_key:
            raise ValueError("api_key is required")
        if not self.base_url.startswith("https://"):
            raise ValueError("base_url must start with https://")
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")

    def list_form_d_raises(
        self,
        *,
        state: str | None = None,
        industry: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int = 10,
        cursor: str | None = None,
    ) -> JsonObject:
        """New private raise notices (Form D)."""

        return self._post(
            "/v1/raises/form-d/list",
            state=state,
            industry=industry,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            cursor=cursor,
        )

    def list_layoff_notices(
        self,
        *,
        state: str | None = None,
        company: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        min_employees: int | None = None,
        limit: int = 10,
        cursor: str | None = None,
    ) -> JsonObject:
        """Layoff notices."""

        return self._post(
            "/v1/layoffs/list",
            state=state,
            company=company,
            date_from=date_from,
            date_to=date_to,
            min_employees=min_employees,
            limit=limit,
            cursor=cursor,
        )

    def list_executive_changes(
        self,
        *,
        company: str | None = None,
        person: str | None = None,
        filed_from: str | None = None,
        filed_to: str | None = None,
        page: int = 1,
        page_size: int = 5,
    ) -> JsonObject:
        """Appointments and departures that listed companies reported."""

        return self._post(
            "/v1/executive_changes",
            company=company,
            person=person,
            filed_from=filed_from,
            filed_to=filed_to,
            page=page,
            page_size=page_size,
        )

    def check_vendor(
        self,
        *,
        domain: str | None = None,
        company: str | None = None,
        cik: int | None = None,
    ) -> JsonObject:
        """Warning signs found in public records for one company."""

        if not (domain or company or cik):
            raise ValueError("send a domain, a company name or a cik")
        return self._post("/v1/vendor_risk", domain=domain, company=company, cik=cik)

    def _post(self, path: str, **fields: Any) -> JsonObject:
        body = {key: value for key, value in fields.items() if value is not None}
        request = Request(
            self.base_url.rstrip("/") + path,
            data=json.dumps(body).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "dagster-foxapis",
            },
            method="POST",
        )
        opener = self.opener or urlopen
        try:
            with opener(request, timeout=self.timeout_seconds) as response:
                payload = response.read()
        except HTTPError as error:
            detail = error.read().decode("utf-8", "replace")[:300]
            raise FoxAPIsError(
                f"FoxAPIs answered {error.code}: {detail}", status_code=error.code
            ) from error
        except (URLError, TimeoutError) as error:
            raise FoxAPIsError(f"FoxAPIs could not be reached: {error}") from error
        try:
            data = json.loads(payload)
        except ValueError as error:
            raise FoxAPIsError("FoxAPIs returned invalid JSON") from error
        if not isinstance(data, dict):
            raise FoxAPIsError("FoxAPIs returned an unexpected shape")
        return data

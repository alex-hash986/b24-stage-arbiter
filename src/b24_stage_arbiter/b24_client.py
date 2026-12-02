"""Rate-limited Bitrix24 REST client."""

import asyncio
import hmac
import random
import time
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

_NOTE_PREFIX = "[b24-stage-arbiter] "


class B24Error(RuntimeError):
    """A REST failure with a message safe for the audit log."""


def _object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise B24Error("Bitrix24 returned an invalid object")
    return dict(value)


class B24Client:
    """Share one client and request limiter across webhook deliveries."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        webhook_url: str,
        rate_limit_rps: float = 2.0,
        *,
        observe: Callable[[str, dict[str, Any], dict[str, Any]], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if not 0 < rate_limit_rps <= 2:
            raise ValueError("B24_RATE_LIMIT_RPS must be greater than 0 and at most 2")
        self._client = client
        self._observe = observe
        self._url = webhook_url.rstrip("/")
        self._interval = 1 / rate_limit_rps
        self._clock = clock
        self._sleep = sleep
        self._next_request = 0.0
        self._lock = asyncio.Lock()

    def sign_control_note(self, deal_id: int, message: str) -> str:
        """Mark a generated note so it does not change the evidence fingerprint."""
        message = message.replace("\r\n", "\n")
        signature = hmac.digest(
            self._url.encode(), f"{deal_id}:{message}".encode(), "sha256"
        ).hex()
        return f"{_NOTE_PREFIX}{signature}\n{message}"

    def is_control_note(self, deal_id: int, value: Any) -> bool:
        """Recognize authenticated notes for this deal."""
        if not isinstance(value, str) or not value.startswith(_NOTE_PREFIX):
            return False
        value = value.replace("\r\n", "\n")
        _, _, message = value.partition("\n")
        return hmac.compare_digest(
            value.encode(), self.sign_control_note(deal_id, message).encode()
        )

    async def _request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(4):
            async with self._lock:
                delay = self._next_request - self._clock()
                while delay > 0:
                    await self._sleep(delay)
                    delay = self._next_request - self._clock()
                self._next_request = self._clock() + self._interval
            try:
                response = await self._client.post(
                    f"{self._url}/{method}.json", json=params, timeout=10
                )
            except httpx.RequestError:
                raise B24Error(f"{method}: transport failure") from None
            try:
                body = _object(response.json())
            except (ValueError, B24Error):
                body = {}
            limited = (
                response.status_code == 429
                or body.get("error") == "QUERY_LIMIT_EXCEEDED"
            )
            transient = response.status_code in {502, 503, 504}
            # A gateway error after a create can mean the write already happened.
            safe_to_retry = limited or (transient and not method.endswith(".add"))
            if safe_to_retry and attempt < 3:
                await self._sleep(0.5 * 2**attempt + random.uniform(0, 0.25))
                continue
            if not response.is_success or "error" in body or "result" not in body:
                raise B24Error(
                    f"{method}: Bitrix24 REST failure ({response.status_code})"
                )
            if self._observe is not None:
                self._observe(method, params, body)
            return body
        raise AssertionError("retry loop exhausted")

    async def _list(
        self, method: str, filters: dict[str, Any], select: list[str]
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        start = 0
        while True:
            body = await self._request(
                method,
                {
                    "filter": filters,
                    "order": {"ID": "ASC"},
                    "start": start,
                    "select": select,
                },
            )
            result = body["result"]
            if not isinstance(result, list):
                raise B24Error(f"{method}: invalid result")
            rows.extend(_object(row) for row in result)
            next_page = body.get("next")
            if next_page is None:
                return rows
            if type(next_page) is not int or next_page <= start:
                raise B24Error(f"{method}: invalid pagination cursor")
            start = next_page

    async def get_deal(self, deal_id: int) -> dict[str, Any]:
        """Get the current deal."""
        return _object((await self._request("crm.deal.get", {"id": deal_id}))["result"])

    async def get_timeline_comments(self, deal_id: int) -> list[dict[str, Any]]:
        """List all deal timeline comments."""
        return await self._list(
            "crm.timeline.comment.list",
            {"ENTITY_ID": deal_id, "ENTITY_TYPE": "deal"},
            ["ID", "AUTHOR_ID", "CREATED", "COMMENT"],
        )

    async def get_deal_activities(self, deal_id: int) -> list[dict[str, Any]]:
        """List CRM activities owned by the deal."""
        return await self._list(
            "crm.activity.list",
            {"OWNER_ID": deal_id, "OWNER_TYPE_ID": 2},
            [
                "ID",
                "TYPE_ID",
                "PROVIDER_ID",
                "SUBJECT",
                "DESCRIPTION",
                "COMPLETED",
                "STATUS",
                "RESPONSIBLE_ID",
                "DEADLINE",
            ],
        )

    async def rollback_deal_stage(self, deal_id: int, target_stage_id: str) -> None:
        """Move the deal to the configured rollback stage."""
        body = await self._request(
            "crm.deal.update", {"id": deal_id, "fields": {"STAGE_ID": target_stage_id}}
        )
        if body["result"] is not True:
            raise B24Error("crm.deal.update: stage update was not confirmed")

    async def add_timeline_comment(self, deal_id: int, comment: str) -> None:
        """Publish the decision to the deal timeline."""
        body = await self._request(
            "crm.timeline.comment.add",
            {
                "fields": {
                    "ENTITY_ID": deal_id,
                    "ENTITY_TYPE": "deal",
                    "COMMENT": comment,
                }
            },
        )
        if not body["result"]:
            raise B24Error("crm.timeline.comment.add: creation was not confirmed")

    async def create_control_task(
        self, deal_id: int, responsible_id: int, title: str, description: str
    ) -> int:
        """Assign a follow-up task and bind it to the deal."""
        body = await self._request(
            "tasks.task.add",
            {
                "fields": {
                    "TITLE": title,
                    "DESCRIPTION": description,
                    "RESPONSIBLE_ID": responsible_id,
                    "UF_CRM_TASK": [f"D_{deal_id}"],
                }
            },
        )
        task = _object(_object(body["result"]).get("task"))
        try:
            task_id = int(task["id"])
        except (KeyError, TypeError, ValueError):
            raise B24Error("tasks.task.add: invalid task ID") from None
        if task_id <= 0:
            raise B24Error("tasks.task.add: invalid task ID")
        return task_id

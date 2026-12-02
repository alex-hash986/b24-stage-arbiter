"""Offline HTTP replay of the sanitized Bitrix24 captures."""

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, tzinfo
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest

from b24_stage_arbiter import app, arbiter
from b24_stage_arbiter.b24_client import B24Client
from b24_stage_arbiter.storage import Storage

ROOT = Path(__file__).resolve().parents[1]
READ_METHODS = ("crm.deal.get", "crm.timeline.comment.list", "crm.activity.list")
WRITE_METHODS = ("crm.deal.update", "crm.timeline.comment.add", "tasks.task.add")
QUOTE = "Обещал клиенту скидку 15%"
PRIVATE_DETAIL = "synthetic-private-upstream-detail"
TOKEN = "synthetic-token"


def snapshot(name: str) -> Any:
    """Read an independent copy of a published snapshot."""
    return json.loads(
        (ROOT / "fixtures" / "live_snapshots" / f"{name}.json").read_text("utf-8")
    )


class ReplayClock:
    """Hold the UTC clock fixed while HTTP deliveries are replayed."""

    @staticmethod
    def now(tz: tzinfo) -> datetime:
        return datetime(2026, 1, 1, tzinfo=UTC).astimezone(tz)


class LiveReplay:
    """Serve captured REST responses and retain successful simulated writes."""

    def __init__(self, db: Path) -> None:
        self.storage = Storage(db)
        self.form: dict[str, str] = snapshot("webhook_on_deal_update")
        self.deal: dict[str, str] = snapshot("deal_get")["result"]
        self.comments: list[dict[str, str]] = snapshot("timeline_comments")["result"]
        self.activities: list[dict[str, str]] = snapshot("deal_activities")["result"]
        self.calls: list[str] = []
        self.llm_inputs: list[dict[str, Any]] = []
        self.fail_method: str | None = None
        self.fail_status = 200
        self.llm_outcome = "approve"

    @property
    def deal_id(self) -> int:
        return int(self.deal["ID"])

    def discount(self) -> None:
        """Replay the discount gate with a quoted promise in the timeline."""
        self.deal["STAGE_ID"] = "PROPOSAL"
        self.comments[0]["COMMENT"] = QUOTE
        self.llm_outcome = "rollback"

    def rows(self, query: str) -> list[tuple[Any, ...]]:
        """Read committed state through a separate SQLite connection."""
        with self.storage.reader() as connection:
            return [tuple(row) for row in connection.execute(query)]

    def b24(self, request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1].removesuffix(".json")
        self.calls.append(method)
        body = json.loads(request.content)
        if method == READ_METHODS[0]:
            assert body == {"id": self.deal_id}
            return httpx.Response(200, json={"result": self.deal})
        if method == READ_METHODS[1]:
            assert body["filter"] == {"ENTITY_ID": self.deal_id, "ENTITY_TYPE": "deal"}
            return httpx.Response(200, json={"result": self.comments})
        if method == READ_METHODS[2]:
            assert body["filter"] == {"OWNER_ID": self.deal_id, "OWNER_TYPE_ID": 2}
            return httpx.Response(200, json={"result": self.activities})
        assert method in WRITE_METHODS
        fields = body["fields"]
        if method == WRITE_METHODS[0]:
            assert body == {"id": self.deal_id, "fields": {"STAGE_ID": "PREPARATION"}}
            assert self.rows(
                "SELECT deal_id, category_id, stage_id FROM suppressed_transitions"
            ) == [(self.deal_id, 0, "PREPARATION")]
            assert self.rows("SELECT 1 FROM audit_log WHERE effect_errors = 'pending'")
        if method == self.fail_method:
            return httpx.Response(
                self.fail_status,
                json={"error": "ACCESS_DENIED", "error_description": PRIVATE_DETAIL},
            )
        if method == WRITE_METHODS[0]:
            self.deal.update(fields)
            return httpx.Response(200, json={"result": True})
        if method == WRITE_METHODS[1]:
            assert fields["ENTITY_ID"] == self.deal_id
            assert fields["ENTITY_TYPE"] == "deal"
            assert QUOTE in fields["COMMENT"]
            self.comments.append(dict(self.comments[0], COMMENT=fields["COMMENT"]))
            return httpx.Response(200, json={"result": len(self.comments)})
        assert fields["RESPONSIBLE_ID"] == int(self.deal["ASSIGNED_BY_ID"])
        assert fields["UF_CRM_TASK"] == [f"D_{self.deal_id}"]
        assert fields["TITLE"] == "Получить письменное согласование скидки"
        assert QUOTE in fields["DESCRIPTION"]
        task_id = str(len(self.activities) + 1)
        self.activities.append(
            dict(self.activities[0], ID=task_id, DESCRIPTION=fields["DESCRIPTION"])
        )
        return httpx.Response(200, json={"result": {"task": {"id": task_id}}})

    def llm(self, request: httpx.Request) -> httpx.Response:
        assert request.url == "https://llm.example.invalid/v1/chat/completions"
        payload = json.loads(request.content)
        policy, context = payload["messages"][-1]["content"].split("\nDeal:\n")
        self.llm_inputs.append(json.loads(context))
        rollback = self.llm_outcome == "rollback"
        if rollback:
            assert (
                json.loads(policy.split("\nPolicy:\n")[1])["rules"][0]["rule_id"]
                == "discount_cap"
            )
            assert QUOTE in context
        if self.llm_outcome == "timeout":
            raise httpx.ReadTimeout(PRIVATE_DETAIL, request=request)
        content = json.dumps(
            {
                "verdict": self.llm_outcome,
                "violated_rule_id": "discount_cap" if rollback else None,
                "reasoning": "Policy evaluated",
                "evidence_quote": QUOTE if rollback else None,
                "confidence": 1,
            }
        )
        if self.llm_outcome == "invalid_json":
            content = "{"
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"content": content}}]
            },
        )

    @asynccontextmanager
    async def session(self) -> AsyncIterator[httpx.AsyncClient]:
        """Open the normal app lifespan with both outbound transports isolated."""
        application = app.create_app(
            self.storage.path,
            ROOT / "policies",
            b24_transport=httpx.MockTransport(self.b24),
            llm_transport=httpx.MockTransport(self.llm),
        )
        async with (
            application.router.lifespan_context(application),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=application),
                base_url="http://test",
            ) as client,
        ):
            yield client

    async def deliver(
        self, client: httpx.AsyncClient, event_id: str | None = None
    ) -> dict[str, Any]:
        """Send the captured form and decode a successful verdict."""
        form = dict(self.form)
        if event_id is not None:
            form["event_id"] = event_id
        response = await client.post("/webhooks/b24", data=form)
        assert response.status_code == 200, response.text
        result: dict[str, Any] = response.json()
        return result


@pytest.fixture
def replay(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LiveReplay:
    """Configure local credentials, a fixed clock and virtual REST rate limiting."""
    monkeypatch.setenv("B24_OUTBOUND_TOKEN", TOKEN)
    monkeypatch.setenv("B24_WEBHOOK_URL", "https://b24.example.invalid/rest/1/test/")
    monkeypatch.setenv("B24_RATE_LIMIT_RPS", "2")
    monkeypatch.delenv("B24_SNAPSHOT_DEAL_ID", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "synthetic-key")
    monkeypatch.setenv("OPENAI_MODEL", "synthetic-model")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://llm.example.invalid/v1")
    monkeypatch.setattr(arbiter, "datetime", ReplayClock)
    elapsed = 0.0

    def clock() -> float:
        return elapsed

    async def sleep(delay: float) -> None:
        nonlocal elapsed
        elapsed += delay

    monkeypatch.setattr(app, "B24Client", partial(B24Client, clock=clock, sleep=sleep))
    return LiveReplay(tmp_path / "replay.sqlite")

"""Transport-level tests for the live Bitrix24 and LLM integrations."""

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from b24_stage_arbiter.app import create_app
from b24_stage_arbiter.b24_client import B24Client
from b24_stage_arbiter.context_builder import build_context
from b24_stage_arbiter.judge import LLMJudge
from b24_stage_arbiter.policies import load_policies
from b24_stage_arbiter.storage import Storage

POLICIES = Path("policies")
DEAL: dict[str, Any] = {
    "ID": "123",
    "TITLE": "Demo",
    "OPPORTUNITY": "900.00",
    "ASSIGNED_BY_ID": "9",
    "CURRENCY_ID": "RUB",
    "CATEGORY_ID": "0",
    "STAGE_ID": "PREPARATION",
}


class Clock:
    """Advance virtual time for REST start spacing and backoff."""

    time = 0.0

    def read(self) -> float:
        return self.time

    async def sleep(self, delay: float) -> None:
        self.time += delay


def test_rate_limit_and_retry() -> None:
    clock = Clock()
    times: list[float] = []

    def respond(request: httpx.Request) -> httpx.Response:
        times.append(clock.time)
        replies = [
            (429, {"error": "QUERY_LIMIT_EXCEEDED"}),
            (200, {"error": "QUERY_LIMIT_EXCEEDED"}),
            (503, {}),
        ]
        status, body = (
            replies[len(times) - 1]
            if len(times) <= len(replies)
            else (200, {"result": DEAL})
        )
        return httpx.Response(status, json=body)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
            client = B24Client(
                http,
                "https://b24.test/rest/1/token",
                clock=clock.read,
                sleep=clock.sleep,
            )
            assert await client.get_deal(123) == DEAL
            assert all(
                row == DEAL
                for row in await asyncio.gather(
                    client.get_deal(123), client.get_deal(123)
                )
            )

    asyncio.run(run())
    assert len(times) == 6
    intervals = [right - left for left, right in zip(times, times[1:], strict=False)]
    assert all(interval >= 0.5 - 1e-12 for interval in intervals)
    assert intervals[1] >= 1
    assert intervals[2] >= 2


def test_snapshot_fingerprint() -> None:
    policy = load_policies(POLICIES)[0].model_copy(
        update={"context_fields": ["UF_TEST"]}
    )
    clock = Clock()
    deal = dict(DEAL, UF_TEST={"a": [1, 2], "b": "текст"})
    comments = [
        {"AUTHOR_ID": "2", "CREATED": "2026-12-02T00:00:00Z", "COMMENT": "Первый"},
        {"AUTHOR_ID": "1", "CREATED": "2026-12-02T00:00:00Z", "COMMENT": "Второй"},
    ]
    activities = [
        {"ID": "4", "SUBJECT": "Call", "COMPLETED": "N"},
        {"ID": "3", "SUBJECT": "Follow up", "STATUS": "2"},
    ]

    def respond(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1]
        result = {
            "crm.deal.get.json": deal,
            "crm.timeline.comment.list.json": comments,
            "crm.activity.list.json": activities,
        }[method]
        return httpx.Response(200, json={"result": result})

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
            client = B24Client(
                http,
                "https://b24.test/rest/1/token",
                clock=clock.read,
                sleep=clock.sleep,
            )
            first = await build_context(client, 123, policy)
            comments.reverse()
            activities.reverse()
            comments[0]["CREATED"] = "2026-12-02T03:00:00+03:00"
            comments.append(
                {
                    "COMMENT": client.sign_control_note(123, "Generated"),
                    "CREATED": "2026-12-02T01:00:00Z",
                }
            )
            activities[0]["LAST_UPDATED"] = "2026-12-02T01:00:00Z"
            deal.update(
                DATE_MODIFY="new",
                OPPORTUNITY="900",
                STAGE_ID="NEW",
                UF_TEST={"b": "текст", "a": [1, 2]},
            )
            second = await build_context(client, 123, policy)
            assert first.context_sha256 == second.context_sha256
            activities[1]["COMPLETED"] = "Y"
            assert (await build_context(client, 123, policy)).context_sha256 != (
                first.context_sha256
            )

    asyncio.run(run())


@pytest.mark.parametrize("fail_rollback", [False, True])
def test_webhook_and_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail_rollback: bool
) -> None:
    db = tmp_path / "test.sqlite"
    storage = Storage(db)
    monkeypatch.setenv("B24_OUTBOUND_TOKEN", "outbound-secret")
    monkeypatch.setenv("B24_WEBHOOK_URL", "https://b24.test/rest/1/inbound-secret/")
    monkeypatch.setenv("B24_RATE_LIMIT_RPS", "2")
    effects = []
    methods: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1]
        methods.append(method)
        params = json.loads(request.content)
        if method == "crm.deal.get.json":
            assert params == {"id": 123}
            return httpx.Response(200, json={"result": DEAL})
        if method in {"crm.timeline.comment.list.json", "crm.activity.list.json"}:
            return httpx.Response(200, json={"result": []})
        effects.append(method)
        if method == "crm.deal.update.json":
            with storage.transaction() as connection:
                assert connection.execute(
                    "SELECT deal_id, stage_id FROM suppressed_transitions"
                ).fetchone() == (123, "NEW")
            if fail_rollback:
                return httpx.Response(
                    200, json={"error": "ACCESS_DENIED", "error_description": "secret"}
                )
            assert params == {"id": 123, "fields": {"STAGE_ID": "NEW"}}
            return httpx.Response(200, json={"result": True})
        if method == "crm.timeline.comment.add.json":
            assert "900.00 RUB < 1000.00" in params["fields"]["COMMENT"]
            return httpx.Response(200, json={"result": 7})
        assert method == "tasks.task.add.json"
        assert params["fields"]["UF_CRM_TASK"] == ["D_123"]
        assert params["fields"]["RESPONSIBLE_ID"] == 9
        return httpx.Response(200, json={"result": {"task": {"id": "8"}}})

    app = create_app(
        db, POLICIES, judge_mode="mock", b24_transport=httpx.MockTransport(respond)
    )

    async def run() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            form = {
                "event": "ONCRMDEALUPDATE",
                "data[FIELDS][ID]": "123",
                "ts": "1796169600",
                "event_handler_id": "1",
                "auth[domain]": "portal.example.invalid",
                "auth[client_endpoint]": "https://portal.example.invalid/rest/",
                "auth[server_endpoint]": "https://oauth.example.invalid/rest/",
                "auth[member_id]": "synthetic-member",
                "auth[application_token]": "wrong",
            }
            assert (await client.post("/webhooks/b24", data=form)).status_code == 401
            assert not methods
            assert (await client.get("/health")).json()["journal_mode"] == "wal"
            form["auth[application_token]"] = "outbound-secret"
            response = await client.post("/webhooks/b24", data=form)
            assert response.status_code == 200
            expected = "manual_review" if fail_rollback else "rollback"
            assert response.json()["verdict"] == expected
            replay = await client.post(
                "/webhooks/b24",
                json={
                    "event": "ONCRMDEALUPDATE",
                    "data": {"FIELDS": {"ID": 123}},
                    "ts": 1796169600,
                    "auth": {"application_token": "outbound-secret"},
                },
            )
            assert replay.json() == response.json()

    asyncio.run(run())

    assert effects == (
        ["crm.deal.update.json"]
        if fail_rollback
        else [
            "crm.deal.update.json",
            "crm.timeline.comment.add.json",
            "tasks.task.add.json",
        ]
    )
    with storage.transaction() as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM suppressed_transitions"
        ).fetchone() == (0 if fail_rollback else 1,)
        rows = connection.execute(
            "SELECT event_json, effect_errors FROM audit_log"
        ).fetchall()
        assert len(rows) == 1
        assert "outbound-secret" not in rows[0][0]
        if fail_rollback:
            assert "crm.deal.update" in rows[0][1]
            assert "secret" not in rows[0][1]
            assert connection.execute(
                "SELECT COUNT(*) FROM bounce_tracker"
            ).fetchone() == (0,)
        else:
            assert rows[0][1] is None


@pytest.mark.parametrize("timeout", [False, True])
def test_llm_structured_output_and_timeout(timeout: bool) -> None:
    policy = load_policies(POLICIES)[0]
    clock = Clock()

    def respond_b24(request: httpx.Request) -> httpx.Response:
        result = DEAL if request.url.path.endswith("crm.deal.get.json") else []
        return httpx.Response(200, json={"result": result})

    def respond_llm(request: httpx.Request) -> httpx.Response:
        schema = json.loads(request.content)["response_format"]["json_schema"]
        assert schema["strict"] is True
        assert schema["schema"]["additionalProperties"] is False
        assert set(schema["schema"]["properties"]) == set(schema["schema"]["required"])
        if timeout:
            raise httpx.ReadTimeout("private detail", request=request)
        result = {
            "verdict": "rollback",
            "violated_rule_id": "minimum_amount",
            "reasoning": "Below minimum",
            "evidence_quote": "900.00",
            "confidence": 0.9,
        }
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {"content": json.dumps(result)},
                    }
                ]
            },
        )

    async def run() -> None:
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(respond_b24)) as b24,
            httpx.AsyncClient(transport=httpx.MockTransport(respond_llm)) as llm,
        ):
            client = B24Client(
                b24,
                "https://b24.test/rest/1/token",
                clock=clock.read,
                sleep=clock.sleep,
            )
            context = await build_context(client, 123, policy)
            verdict = await LLMJudge(llm, "key", "model", "https://llm.test/v1")(
                context, policy
            )
            assert verdict.verdict == ("manual_review" if timeout else "rollback")
            assert "private detail" not in verdict.reasoning

    asyncio.run(run())

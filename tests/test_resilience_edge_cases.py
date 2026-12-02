"""Exercise webhook rejection and failure recovery at the HTTP boundary."""

import asyncio
import json
from urllib.parse import urlencode

import pytest
from conftest import PRIVATE_DETAIL, READ_METHODS, WRITE_METHODS, LiveReplay


@pytest.mark.parametrize(
    ("method", "status"),
    [(method, status) for method in WRITE_METHODS[1:] for status in (200, 503)],
)
def test_partial_rollback_retains_suppression(
    replay: LiveReplay, method: str, status: int
) -> None:
    replay.discount()
    replay.fail_method = method
    replay.fail_status = status

    async def run() -> None:
        async with replay.session() as client:
            assert (await replay.deliver(client, "partial"))["verdict"] == "rollback"
            assert replay.deal["STAGE_ID"] == "PREPARATION"
            assert replay.calls == [*READ_METHODS, *WRITE_METHODS]
            assert replay.rows(
                "SELECT deal_id, stage_id FROM suppressed_transitions"
            ) == [(replay.deal_id, "PREPARATION")]
            [(verdict, errors)] = replay.rows(
                "SELECT verdict_json, effect_errors FROM audit_log"
            )
            assert json.loads(verdict)["verdict"] == "rollback"
            assert json.loads(errors) == [f"{method}: Bitrix24 REST failure ({status})"]
            assert (await replay.deliver(client, "echo"))["verdict"] == (
                "ignored_self_rollback"
            )
            assert replay.calls == [*READ_METHODS, *WRITE_METHODS, "crm.deal.get"]
            assert len(replay.llm_inputs) == 1

    asyncio.run(run())


def test_stage_update_failure_clears_suppression(replay: LiveReplay) -> None:
    replay.discount()
    replay.fail_method = "crm.deal.update"

    async def run() -> None:
        async with replay.session() as client:
            verdict = await replay.deliver(client, "failed-update")
            assert verdict["verdict"] == "manual_review"
            assert replay.deal["STAGE_ID"] == "PROPOSAL"
            assert replay.calls == [*READ_METHODS, "crm.deal.update"]
            assert replay.rows("SELECT stage_id FROM suppressed_transitions") == []
            assert replay.rows("SELECT retries FROM bounce_tracker") == []
            [(saved, errors)] = replay.rows(
                "SELECT verdict_json, effect_errors FROM audit_log"
            )
            assert json.loads(saved) == verdict
            assert json.loads(errors) == [
                "crm.deal.update: Bitrix24 REST failure (200)"
            ]

    asyncio.run(run())


@pytest.mark.parametrize("outcome", ["invalid_json", "timeout"])
def test_llm_failure_does_not_change_stage(replay: LiveReplay, outcome: str) -> None:
    replay.discount()
    replay.llm_outcome = outcome

    async def run() -> None:
        async with replay.session() as client:
            verdict = await replay.deliver(client, "llm-failure")
            assert verdict["verdict"] == "manual_review"
            assert PRIVATE_DETAIL not in json.dumps(verdict)
            assert replay.deal["STAGE_ID"] == "PROPOSAL"
            assert replay.calls == list(READ_METHODS)
            assert len(replay.llm_inputs) == 1
            assert replay.rows("SELECT stage_id FROM suppressed_transitions") == []
            assert replay.rows("SELECT retries FROM bounce_tracker") == []
            [(saved, errors)] = replay.rows(
                "SELECT verdict_json, effect_errors FROM audit_log"
            )
            assert json.loads(saved) == verdict
            assert errors is None

    asyncio.run(run())


@pytest.mark.parametrize(
    ("case", "status"), [("wrong_token", 401), ("bad_utf8", 422), ("bad_id", 422)]
)
def test_rejected_form_leaves_database_empty(
    replay: LiveReplay, case: str, status: int
) -> None:
    form = dict(replay.form)
    if case == "wrong_token":
        form["auth[application_token]"] = "synthetic-wrong-token"
    if case == "bad_id":
        form["data[FIELDS][ID]"] = "broken-id"
    body = urlencode(form).encode()
    if case == "bad_utf8":
        body += b"&broken=%FF"

    async def run() -> None:
        async with replay.session() as client:
            response = await client.post(
                "/webhooks/b24",
                content=body,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            assert response.status_code == status
            assert replay.calls == []
            assert replay.llm_inputs == []
            assert replay.rows("SELECT event_id FROM audit_log") == []
            assert replay.rows("SELECT stage_id FROM suppressed_transitions") == []
            assert replay.rows("SELECT retries FROM bounce_tracker") == []

    asyncio.run(run())

"""Replay sanitized portal deliveries through FastAPI, REST and the LLM judge."""

import asyncio
import json

from conftest import READ_METHODS, TOKEN, WRITE_METHODS, LiveReplay


def test_approve_from_captured_form(replay: LiveReplay) -> None:
    replay.deal["OPPORTUNITY"] = "1500.00"

    async def run() -> None:
        async with replay.session() as client:
            response = await replay.deliver(client)
            assert response["verdict"] == "approve"

        assert replay.calls == list(READ_METHODS)
        assert replay.deal["STAGE_ID"] == "PREPARATION"
        (context,) = replay.llm_inputs
        assert [row["text"] for row in context["timeline_comments"]] == [
            row["COMMENT"] for row in replay.comments
        ]
        assert [str(row["activity_id"]) for row in context["activities"]] == [
            row["ID"] for row in replay.activities
        ]
        [(event, fingerprint, verdict, errors)] = replay.rows(
            "SELECT event_json, context_sha256, verdict_json, effect_errors"
            " FROM audit_log"
        )
        assert json.loads(verdict) == response
        assert fingerprint == context["context_sha256"]
        assert TOKEN not in event
        assert json.loads(event)["raw_payload"] == {}
        assert errors is None

    asyncio.run(run())


def test_rollback_and_immediate_self_suppression(replay: LiveReplay) -> None:
    replay.discount()

    async def run() -> None:
        async with replay.session() as client:
            rollback = await replay.deliver(client, "rollback")
            assert rollback["verdict"] == "rollback"
            assert rollback["violated_rule_id"] == "discount_cap"
            assert replay.deal["STAGE_ID"] == "PREPARATION"
            suppressed = await replay.deliver(client, "rollback-echo")
            assert suppressed["verdict"] == "ignored_self_rollback"

        assert replay.calls == [*READ_METHODS, *WRITE_METHODS, "crm.deal.get"]
        assert len(replay.llm_inputs) == 1
        assert replay.rows("SELECT retries FROM bounce_tracker") == [(0,)]
        rows = replay.rows(
            "SELECT event_id, verdict_json, effect_errors FROM audit_log ORDER BY rowid"
        )
        assert [
            (key, json.loads(verdict), errors) for key, verdict, errors in rows
        ] == [
            ("rollback", rollback, None),
            ("rollback-echo", suppressed, None),
        ]

    asyncio.run(run())


def test_three_bounces_then_new_timeline_evidence(replay: LiveReplay) -> None:
    replay.discount()

    async def run() -> None:
        async with replay.session() as client:
            assert (await replay.deliver(client, "initial"))["verdict"] == "rollback"
            initial_hash = replay.llm_inputs[0]["context_sha256"]
            for attempt, expected in enumerate(
                ("rollback", "rollback", "manual_review"), start=1
            ):
                replay.deal["STAGE_ID"] = "PROPOSAL"
                start = len(replay.calls)
                result = await replay.deliver(client, f"bounce-{attempt}")
                assert result["verdict"] == expected
                assert len(replay.llm_inputs) == 1
                assert replay.rows(
                    "SELECT context_sha256, retries FROM bounce_tracker"
                ) == [(initial_hash, attempt)]
                writes = WRITE_METHODS if attempt < 3 else ()
                assert replay.calls[start:] == [*READ_METHODS, *writes]
                stage = "PREPARATION" if attempt < 3 else "PROPOSAL"
                assert replay.deal["STAGE_ID"] == stage

            note = "Руководитель добавил новое уточнение"
            replay.comments.append(dict(replay.comments[0], COMMENT=note))
            replay.llm_outcome = "approve"
            assert (await replay.deliver(client, "new-evidence"))[
                "verdict"
            ] == "approve"
            assert len(replay.llm_inputs) == 2
            refreshed = replay.llm_inputs[-1]
            assert note in [row["text"] for row in refreshed["timeline_comments"]]
            assert refreshed["context_sha256"] != initial_hash
            assert replay.rows("SELECT retries FROM bounce_tracker") == []
            assert replay.rows(
                "SELECT context_sha256 FROM audit_log ORDER BY rowid"
            ) == [
                *[(initial_hash,)] * 4,
                (refreshed["context_sha256"],),
            ]

    asyncio.run(run())


def test_duplicate_returns_saved_bounce_verdict_without_io(replay: LiveReplay) -> None:
    replay.discount()

    async def run() -> None:
        async with replay.session() as client:
            assert (await replay.deliver(client, "original"))["verdict"] == "rollback"
            replay.deal["STAGE_ID"] = "PROPOSAL"
            verdict = await replay.deliver(client, "bounce")
            assert verdict["verdict"] == "rollback"
            calls = list(replay.calls)
            assert replay.rows("SELECT retries FROM bounce_tracker") == [(1,)]
            assert await replay.deliver(client, "bounce") == verdict
            assert replay.calls == calls
            assert len(replay.llm_inputs) == 1
            assert replay.rows("SELECT retries FROM bounce_tracker") == [(1,)]
            assert replay.rows("SELECT event_id FROM audit_log ORDER BY rowid") == [
                ("original",),
                ("bounce",),
            ]

    asyncio.run(run())

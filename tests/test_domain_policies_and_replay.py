"""Exercise the Stage 04 CLI on sanitized Stage 03 evidence."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import httpx
import pytest

from b24_stage_arbiter.cli import main

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOTS = ROOT / "fixtures" / "live_snapshots"
POLICIES = ROOT / "policies"


def _run(capsys: pytest.CaptureFixture[str], *args: str) -> Any:
    assert main(list(args)) == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    return json.loads(captured.out)


def _replay(
    capsys: pytest.CaptureFixture[str],
    db: Path,
    policy: str,
    **overrides: Any,
) -> Any:
    path = db.with_suffix(".json")
    path.write_text(json.dumps(overrides), "utf-8")
    return _run(
        capsys,
        "replay-snapshot",
        str(SNAPSHOTS),
        "--db",
        str(db),
        "--policy",
        str(POLICIES / f"{policy}.yaml"),
        "--overrides",
        str(path),
    )


def _comment(text: str, author: int = 201, day: int = 1) -> dict[str, Any]:
    return {
        "COMMENT": text,
        "AUTHOR_ID": author,
        "CREATED": f"2026-01-{day:02d}T00:00:00Z",
    }


def test_validate_all_policies(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(capsys, "validate-policies", "--policies", str(POLICIES)) == {
        "validated_policies": 4
    }


def test_snapshot_replay_and_audit(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def forbidden(*args: Any, **kwargs: Any) -> httpx.Response:
        pytest.fail("offline replay attempted an HTTP request")

    monkeypatch.setattr(httpx.AsyncClient, "send", forbidden)
    db = tmp_path / "replay.db"
    first = _replay(capsys, db, "demo_stage_gate")
    assert first["deal_id"] == 101
    assert first["stage_id"] == "PREPARATION"
    assert first["verdict"] == "rollback"
    assert first["evidence_quote"] == "900.00 RUB < 1000.00"
    assert first["anti_loop"] == "evaluated"
    assert len(first["context_sha256"]) == 64
    duplicate = _replay(
        capsys, db, "demo_stage_gate", deal_fields={"TITLE": "Different"}
    )
    assert duplicate["event_id"] == first["event_id"]
    assert duplicate["context_sha256"] == first["context_sha256"]
    assert duplicate["anti_loop"] == "duplicate"
    suppressed = _replay(
        capsys,
        db,
        "demo_stage_gate",
        event_id="self",
        deal_fields={"STAGE_ID": "NEW"},
    )
    assert suppressed["anti_loop"] == "ignored_self_rollback"
    for attempt in range(1, 4):
        bounce = _replay(capsys, db, "demo_stage_gate", event_id=f"attempt-{attempt}")
        assert bounce["context_sha256"] == first["context_sha256"]
        assert bounce["bounce_retries"] == attempt
        assert bounce["anti_loop"] == ("bounce_limit" if attempt == 3 else "bounce")
        assert bounce["verdict"] == ("manual_review" if attempt == 3 else "rollback")

    report = _run(
        capsys,
        "inspect-audit",
        "--db",
        str(db),
        "--limit",
        "1",
        "--deal-id",
        "101",
        "--verdict",
        "rollback",
    )
    assert [row["event_id"] for row in report["audit_log"]] == ["attempt-2"]
    assert report["bounce_tracker"][0]["retries"] == 3
    assert report["suppressed_transitions"][0]["stage_id"] == "NEW"
    with closing(sqlite3.connect(db)) as connection, connection:
        connection.execute("UPDATE suppressed_transitions SET expires_at = 0")
    expired = _run(capsys, "inspect-audit", "--db", str(db))
    assert expired["suppressed_transitions"] == []
    assert len(expired["audit_log"]) == 5
    assert all(
        not rows
        for rows in _run(
            capsys, "inspect-audit", "--db", str(db), "--deal-id", "999"
        ).values()
    )
    missing = tmp_path / "missing.db"
    assert main(["inspect-audit", "--db", str(missing)]) == 1
    assert capsys.readouterr().err
    assert not missing.exists()


def test_snapshot_llm_uses_only_configured_judge(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    monkeypatch.setenv("OPENAI_MODEL", "test-model")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://judge.example.invalid/v1")
    calls = 0

    async def send(
        client: httpx.AsyncClient, request: httpx.Request, **_: Any
    ) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == "https://judge.example.invalid/v1/chat/completions"
        payload = json.loads(request.content)
        assert "minimum_amount" in payload["messages"][-1]["content"]
        assert "synthetic-token" not in request.content.decode()
        result = {
            "verdict": "rollback",
            "violated_rule_id": "minimum_amount",
            "reasoning": "Below threshold",
            "evidence_quote": "900.00 RUB < 1000.00",
            "confidence": 1.0,
        }
        return httpx.Response(
            200,
            request=request,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {"content": json.dumps(result)},
                    }
                ]
            },
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    args = (
        "replay-snapshot",
        str(SNAPSHOTS),
        "--judge",
        "llm",
        "--db",
        str(tmp_path / "llm.db"),
        "--policy",
        str(POLICIES / "demo_stage_gate.yaml"),
    )
    assert _run(capsys, *args)["verdict"] == "rollback"
    assert _run(capsys, *args)["anti_loop"] == "duplicate"
    assert calls == 1


@pytest.mark.parametrize(
    ("policy", "stage", "fields", "comments", "activities", "rule", "quote"),
    [
        (
            "discount_cap",
            "PROPOSAL",
            {},
            [_comment("Обещал скидку 10%")],
            [],
            None,
            None,
        ),
        (
            "discount_cap",
            "PROPOSAL",
            {},
            [
                _comment("Обещал клиенту скидку 10,5%"),
                _comment("Согласовываю скидку 10,5%"),
            ],
            [],
            "discount_cap",
            "Обещал клиенту скидку 10,5%",
        ),
        (
            "discount_cap",
            "PROPOSAL",
            {},
            [_comment("Согласовываю скидку 15%", 202)],
            [{"ID": "1", "DESCRIPTION": "Обещали скидку 15%"}],
            None,
            None,
        ),
        (
            "discount_cap",
            "PROPOSAL",
            {},
            [_comment("Согласовываю скидку 12%", 202)],
            [{"ID": "1", "DESCRIPTION": "Обещали скидку 15%"}],
            "discount_cap",
            "Обещали скидку 15%",
        ),
        (
            "tz_confirmation",
            "PREPAYMENT_INVOICE",
            {},
            [_comment("Клиент подтвердил ТЗ")],
            [],
            "tz_required_fields",
            "UF_CRM_TZ_VERSION=<пусто>, UF_CRM_SPECIFICATION=<пусто>",
        ),
        (
            "tz_confirmation",
            "PREPAYMENT_INVOICE",
            {"UF_CRM_TZ_VERSION": "v2", "UF_CRM_SPECIFICATION": "spec-2"},
            [_comment("ТЗ отправлено клиенту на согласование")],
            [],
            "tz_confirmation",
            "ТЗ отправлено клиенту на согласование",
        ),
        (
            "tz_confirmation",
            "PREPAYMENT_INVOICE",
            {"UF_CRM_TZ_VERSION": "v2", "UF_CRM_SPECIFICATION": "spec-2"},
            [],
            [{"ID": "1", "DESCRIPTION": "Клиент подтвердил спецификацию"}],
            None,
            None,
        ),
        (
            "negative_sentiment_gate",
            "WON",
            {},
            [_comment("Жалоба не решена")],
            [],
            "negative_sentiment_gate",
            "Жалоба не решена",
        ),
        (
            "negative_sentiment_gate",
            "WON",
            {},
            [],
            [
                {
                    "ID": "1",
                    "SUBJECT": "Перезвонить",
                    "COMPLETED": "N",
                    "DEADLINE": "2001-01-01T00:00:00Z",
                }
            ],
            "negative_sentiment_gate",
            "Дело #1, DEADLINE=2001-01-01T00:00:00+00:00",
        ),
        (
            "negative_sentiment_gate",
            "WON",
            {},
            [_comment("Жалоба решена")],
            [{"ID": "1", "COMPLETED": "Y", "DEADLINE": "2001-01-01T00:00:00Z"}],
            None,
            None,
        ),
    ],
)
def test_domain_gates(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    policy: str,
    stage: str,
    fields: dict[str, Any],
    comments: list[dict[str, Any]],
    activities: list[dict[str, Any]],
    rule: str | None,
    quote: str | None,
) -> None:
    result = _replay(
        capsys,
        tmp_path / "policy.db",
        policy,
        deal_fields={"STAGE_ID": stage, **fields},
        comments=comments,
        activities=activities,
    )
    assert result["verdict"] == ("approve" if rule is None else "rollback")
    assert result["violated_rule_id"] == rule
    assert result["evidence_quote"] == quote

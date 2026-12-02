"""Exercise the CLI through its argparse entry point."""

import json
from pathlib import Path

import pytest

from b24_stage_arbiter.cli import main


def test_simulator(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = str(tmp_path / "test.db")
    payload = tmp_path / "event.json"
    payload.write_text(
        json.dumps(
            {
                "event": {
                    "event_id": "1",
                    "event_type": "stage_changed",
                    "deal_id": 1,
                    "category_id": 0,
                    "stage_id": "PREPARATION",
                    "timestamp": "2026-12-02T00:00:00Z",
                    "raw_payload": {},
                },
                "context": {
                    "deal_id": 1,
                    "title": "Demo",
                    "stage_id": "PREPARATION",
                    "amount": "10",
                    "currency": "RUB",
                    "assigned_by_id": 1,
                    "fields": {},
                    "timeline_comments": [],
                    "context_sha256": "a" * 64,
                },
            }
        ),
        encoding="utf-8",
    )
    assert main(["init-db", "--db", db]) == 0
    assert json.loads(capsys.readouterr().out)["journal_mode"] == "wal"
    assert main(["validate-policies"]) == 0
    assert json.loads(capsys.readouterr().out) == {"validated_policies": 4}
    assert main(["simulate-event", str(payload), "--db", db]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["event_id"] == "1"
    assert output["verdict"] == "rollback"


def test_reject_invalid_policy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "bad.yaml").write_text("unexpected: true", encoding="utf-8")
    assert main(["validate-policies", "--policies", str(tmp_path)]) == 1
    assert "extra_forbidden" in json.loads(capsys.readouterr().err)["error"]

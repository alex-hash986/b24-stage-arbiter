"""Contract, SQLite, and arbitration tests."""

import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from b24_stage_arbiter.arbiter import Arbiter, mock_judge
from b24_stage_arbiter.contracts import (
    ArbiterVerdict,
    B24WebhookEvent,
    DealContext,
    StagePolicy,
)
from b24_stage_arbiter.policies import load_policies
from b24_stage_arbiter.storage import Storage

NOW = datetime(2026, 12, 2, tzinfo=UTC)


def event(event_id: str, stage: str = "PREPARATION") -> B24WebhookEvent:
    """Build a normalized event."""
    return B24WebhookEvent(
        event_id=event_id,
        event_type="stage_changed",
        deal_id=1,
        category_id=0,
        stage_id=stage,
        timestamp=NOW,
        raw_payload={},
    )


def snapshot(fingerprint: str = "a", amount: str = "10") -> DealContext:
    """Build a simulator snapshot."""
    return DealContext.model_validate(
        dict(
            deal_id=1,
            title="Demo",
            amount=amount,
            currency="RUB",
            stage_id="PREPARATION",
            assigned_by_id=1,
            fields={},
            timeline_comments=[],
            context_sha256=fingerprint * 64,
        )
    )


def test_contracts() -> None:
    with pytest.raises(ValidationError, match="extra_forbidden"):
        B24WebhookEvent.model_validate({**event("1").model_dump(), "unexpected": 1})
    with pytest.raises(ValidationError, match="timezone"):
        B24WebhookEvent.model_validate(
            {**event("1").model_dump(), "timestamp": NOW.date()}
        )
    with pytest.raises(ValidationError, match="context_sha256"):
        snapshot("z")
    with pytest.raises(ValidationError, match="confidence"):
        ArbiterVerdict(verdict="approve", reasoning="test", confidence=2)


def test_storage(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "arbiter.sqlite")
    storage.initialize()
    storage.initialize()
    with storage.transaction() as connection:
        for pragma, expected in [
            ("journal_mode", "wal"),
            ("foreign_keys", 1),
            ("busy_timeout", 5000),
        ]:
            assert connection.execute(f"PRAGMA {pragma}").fetchone() == (expected,)
    with closing(sqlite3.connect(storage.path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_anti_loop(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "arbiter.sqlite")
    storage.initialize()
    calls: list[str] = []

    def judge(context: DealContext, policy: StagePolicy) -> ArbiterVerdict:
        calls.append(context.context_sha256)
        return mock_judge(context, policy)

    policies = load_policies(Path("policies"))
    arbiter = Arbiter(storage, policies, judge)
    assert arbiter.process(event("1", "NEW"), now=NOW).verdict == "ignored_non_target"
    assert arbiter.process(event("2"), snapshot(), now=NOW).verdict == "rollback"
    assert (
        arbiter.process(event("3", "NEW"), now=NOW).verdict == "ignored_self_rollback"
    )
    later = NOW + timedelta(seconds=60)
    assert arbiter.process(event("4", "NEW"), now=later).verdict == "ignored_non_target"
    arbiter = Arbiter(storage, policies, judge)
    assert arbiter.process(event("2"), snapshot(), now=later).verdict == "rollback"
    for number, expected in enumerate(
        ["rollback", "rollback", "manual_review", "manual_review"]
    ):
        verdict = arbiter.process(event(f"retry-{number}"), snapshot(), now=later)
        assert verdict.verdict == expected
        assert verdict.violated_rule_id == "minimum_amount"
    assert calls == ["a" * 64]
    assert (
        arbiter.process(event("5"), snapshot("b", "1000"), now=later).verdict
        == "approve"
    )
    assert arbiter.process(event("6"), snapshot(), now=later).verdict == "rollback"
    assert calls == ["a" * 64, "b" * 64, "a" * 64]
    with storage.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM audit_log").fetchone() == (10,)
        assert connection.execute(
            "SELECT context_sha256 FROM audit_log WHERE event_id = '2'"
        ).fetchone() == ("a" * 64,)

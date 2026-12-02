"""Replay sanitized Bitrix24 snapshots and read operational audit state."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import Field, TypeAdapter

from b24_stage_arbiter.app import parse_delivery
from b24_stage_arbiter.arbiter import Arbiter
from b24_stage_arbiter.context_builder import normalize_context
from b24_stage_arbiter.contracts import (
    ArbiterVerdict,
    B24WebhookEvent,
    Contract,
    NonEmpty,
    StagePolicy,
    VerdictKind,
)
from b24_stage_arbiter.judge import JudgeProtocol
from b24_stage_arbiter.storage import Storage

_OBJECT = TypeAdapter(dict[str, Any])
_ROWS = TypeAdapter(list[dict[str, Any]])


class ReplayOverrides(Contract):
    """Replace snapshot collections or merge deal fields for a replay case."""

    event_id: NonEmpty | None = None
    deal_fields: dict[str, Any] = Field(default_factory=dict)
    comments: list[dict[str, Any]] | None = None
    activities: list[dict[str, Any]] | None = None


def _object_file(path: Path) -> dict[str, Any]:
    return _OBJECT.validate_json(path.read_text("utf-8"))


def _result(directory: Path, name: str) -> Any:
    payload = _object_file(directory / f"{name}.json")
    if "result" not in payload:
        raise ValueError(f"{name}.json has no result")
    return payload["result"]


async def replay_snapshot(
    directory: Path,
    storage: Storage,
    policy: StagePolicy,
    judge: JudgeProtocol,
    overrides: ReplayOverrides,
) -> dict[str, Any]:
    """Resolve the webhook and arbitrate offline using the normal SQLite gates."""
    payload = _object_file(directory / "webhook_on_deal_update.json")
    if overrides.event_id is not None:
        payload["event_id"] = overrides.event_id
    delivery = parse_delivery(payload)
    deal = _OBJECT.validate_python(_result(directory, "deal_get"))
    deal.update(overrides.deal_fields)
    event = B24WebhookEvent.model_validate(
        {
            "event_id": delivery.identity(b"b24-stage-arbiter-snapshot"),
            "event_type": delivery.event_type,
            "deal_id": delivery.deal_id,
            "category_id": (
                deal.get("CATEGORY_ID")
                if delivery.category_id is None
                else delivery.category_id
            ),
            "stage_id": delivery.stage_id or deal.get("STAGE_ID"),
            "timestamp": delivery.timestamp,
            "raw_payload": {},
        }
    )
    if (
        str(deal.get("ID")) != str(event.deal_id)
        or str(deal.get("CATEGORY_ID")) != str(event.category_id)
        or deal.get("STAGE_ID") != event.stage_id
    ):
        raise ValueError("snapshot deal, category and stage must match the webhook")
    comments = overrides.comments
    if comments is None:
        comments = _ROWS.validate_python(_result(directory, "timeline_comments"))
    activities = overrides.activities
    if activities is None:
        activities = _ROWS.validate_python(_result(directory, "deal_activities"))
    try:
        context = normalize_context(deal, comments, activities, policy)
    except KeyError as exc:
        raise ValueError(f"missing snapshot field: {exc}") from None

    storage.initialize()
    arbiter = Arbiter(storage, [policy])
    with storage.reader() as connection:
        prior = connection.execute(
            "SELECT context_sha256 FROM audit_log WHERE event_id = ?", (event.event_id,)
        ).fetchone()
    verdict = await arbiter.simulate(event, context, judge)
    with storage.reader() as connection:
        bounce = connection.execute(
            "SELECT retries FROM bounce_tracker WHERE deal_id = ? AND category_id = ?"
            " AND stage_id = ? AND context_sha256 = ?",
            (event.deal_id, event.category_id, event.stage_id, context.context_sha256),
        ).fetchone()
    retries = None if bounce is None else int(bounce["retries"])
    if prior is not None:
        anti_loop = "duplicate"
    elif verdict.verdict in ("ignored_self_rollback", "ignored_non_target"):
        anti_loop = verdict.verdict
    elif retries:
        anti_loop = "bounce_limit" if retries == 3 else "bounce"
    else:
        anti_loop = "evaluated"
    return {
        "event_id": event.event_id,
        "deal_id": event.deal_id,
        "category_id": event.category_id,
        "stage_id": event.stage_id,
        **verdict.model_dump(mode="json"),
        "context_sha256": context.context_sha256 if prior is None else prior[0],
        "anti_loop": anti_loop,
        "bounce_retries": retries if prior is None else None,
    }


def inspect_audit(
    storage: Storage,
    *,
    limit: int,
    deal_id: int | None = None,
    verdict: VerdictKind | None = None,
    now: datetime | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Read recent decisions, bounce counters and currently active windows."""
    if limit < 1 or (deal_id is not None and deal_id < 1):
        raise ValueError("limit and deal ID must be positive")
    evaluated_at = datetime.now(UTC) if now is None else now
    with storage.reader() as connection:
        audit = connection.execute(
            "SELECT event_id, deal_id, category_id, stage_id, context_sha256,"
            " processed_at, verdict_json"
            " FROM audit_log WHERE (? IS NULL OR deal_id = ?)"
            " AND (? IS NULL OR json_extract(verdict_json, '$.verdict') = ?)"
            " ORDER BY processed_at DESC, rowid DESC LIMIT ?",
            (deal_id, deal_id, verdict, verdict, limit),
        ).fetchall()
        bounce = connection.execute(
            "SELECT deal_id, category_id, stage_id, context_sha256, retries,"
            " json_extract(verdict_json, '$.verdict') AS verdict FROM bounce_tracker"
            " WHERE (? IS NULL OR deal_id = ?)"
            " ORDER BY deal_id, category_id, stage_id LIMIT ?",
            (deal_id, deal_id, limit),
        ).fetchall()
        suppressed = connection.execute(
            "SELECT deal_id, category_id, stage_id, expires_at"
            " FROM suppressed_transitions WHERE expires_at > ?"
            " AND (? IS NULL OR deal_id = ?) ORDER BY expires_at DESC,"
            " deal_id, category_id, stage_id LIMIT ?",
            (evaluated_at.timestamp(), deal_id, deal_id, limit),
        ).fetchall()
    decisions = []
    for row in audit:
        decision = dict(row)
        result = ArbiterVerdict.model_validate_json(decision.pop("verdict_json"))
        decisions.append({**decision, **result.model_dump(mode="json")})
    return {
        "audit_log": decisions,
        "bounce_tracker": [dict(row) for row in bounce],
        "suppressed_transitions": [
            {
                **dict(row),
                "expires_at": datetime.fromtimestamp(
                    row["expires_at"], UTC
                ).isoformat(),
            }
            for row in suppressed
        ],
    }

"""Build and fingerprint the deal content relevant to arbitration."""

import hashlib
import json
from collections.abc import Callable
from datetime import UTC
from typing import Any

from b24_stage_arbiter.b24_client import B24Client
from b24_stage_arbiter.contracts import (
    ActivityEntry,
    DealContext,
    StagePolicy,
    TimelineEntry,
)


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)


async def build_context(
    client: B24Client,
    deal_id: int,
    policy: StagePolicy,
    *,
    deal: dict[str, Any] | None = None,
) -> DealContext:
    """Load the deal and its timeline, then hash the normalized content."""
    if deal is None:
        deal = await client.get_deal(deal_id)
    comments = await client.get_timeline_comments(deal_id)
    activities = await client.get_deal_activities(deal_id)
    return normalize_context(
        deal,
        comments,
        activities,
        policy,
        is_control_note=lambda text: client.is_control_note(deal_id, text),
    )


def normalize_context(
    deal: dict[str, Any],
    comments: list[dict[str, Any]],
    activities: list[dict[str, Any]],
    policy: StagePolicy,
    *,
    is_control_note: Callable[[Any], bool] = lambda _: False,
) -> DealContext:
    """Normalize REST-shaped evidence and compute the arbitration fingerprint."""
    context = DealContext(
        deal_id=deal["ID"],
        title=deal["TITLE"],
        amount=deal["OPPORTUNITY"],
        currency=deal["CURRENCY_ID"],
        stage_id=deal["STAGE_ID"],
        assigned_by_id=deal["ASSIGNED_BY_ID"],
        fields={name: deal.get(name) for name in policy.context_fields},
        timeline_comments=[
            TimelineEntry(
                timestamp=row["CREATED"],
                text=row["COMMENT"],
                author_id=row.get("AUTHOR_ID"),
            )
            for row in comments
            if not is_control_note(row.get("COMMENT"))
        ],
        activities=[
            ActivityEntry(
                activity_id=row["ID"],
                type_id=row.get("TYPE_ID"),
                provider_id=row.get("PROVIDER_ID"),
                subject=row.get("SUBJECT") or "",
                description=row.get("DESCRIPTION") or "",
                completed=row.get("COMPLETED"),
                status=row.get("STATUS"),
                responsible_id=row.get("RESPONSIBLE_ID"),
                deadline=row.get("DEADLINE") or None,
            )
            for row in activities
            if not is_control_note(row.get("DESCRIPTION"))
        ],
        context_sha256="0" * 64,
    )
    for comment in context.timeline_comments:
        comment.timestamp = comment.timestamp.astimezone(UTC)
    context.timeline_comments.sort(
        key=lambda entry: (entry.timestamp, entry.author_id or 0, entry.text)
    )
    context.activities.sort(key=lambda entry: entry.activity_id)
    for activity in context.activities:
        if activity.deadline is not None:
            activity.deadline = activity.deadline.astimezone(UTC)
    content = context.model_dump(mode="json", exclude={"context_sha256", "stage_id"})
    for activity_data in content["activities"]:
        if activity_data["deadline"] is None:
            del activity_data["deadline"]
    amount = format(context.amount, "f")
    if "." in amount:
        amount = amount.rstrip("0").rstrip(".")
    content["amount"] = amount if context.amount else "0"
    context.context_sha256 = hashlib.sha256(
        _canonical(content).encode("utf-8")
    ).hexdigest()
    return context

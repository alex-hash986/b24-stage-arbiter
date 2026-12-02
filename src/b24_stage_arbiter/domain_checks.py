"""Evaluate declarative domain checks against normalized deal evidence."""

import re
from datetime import datetime
from decimal import Decimal

from b24_stage_arbiter.contracts import (
    DealContext,
    DiscountCheck,
    PolicyRule,
    QualityCheck,
    RequiredFieldsCheck,
    compile_pattern,
)


def _percent(match: re.Match[str]) -> Decimal | None:
    value = match["percent"]
    if value and re.fullmatch(r"[0-9]+(?:[.,][0-9]+)?", value):
        return Decimal(value.replace(",", "."))
    return None


def _discount(context: DealContext, check: DiscountCheck) -> str | None:
    approval = compile_pattern(check.approval_pattern)
    promise = compile_pattern(check.promise_pattern)
    approvals: list[tuple[Decimal, datetime]] = []
    for comment in context.timeline_comments:
        if comment.author_id in check.approver_ids:
            for match in approval.finditer(comment.text):
                percent = _percent(match)
                if percent is not None and percent <= 100:
                    approvals.append((percent, comment.timestamp))
    evidence: list[tuple[str, datetime | None]] = [
        (comment.text, comment.timestamp) for comment in context.timeline_comments
    ]
    evidence.extend(
        (text, None)
        for activity in context.activities
        for text in (activity.subject, activity.description)
    )
    for text, timestamp in evidence:
        for match in promise.finditer(text):
            percent = _percent(match)
            if (
                percent is not None
                and percent > check.max_percent
                and not any(
                    approved == percent
                    and (timestamp is None or approved_at >= timestamp)
                    for approved, approved_at in approvals
                )
            ):
                return match[0]
    return None


def _quality(context: DealContext, check: QualityCheck, now: datetime) -> str | None:
    complaint = compile_pattern(check.complaint_pattern)
    resolved = compile_pattern(check.resolved_pattern)
    for comment in context.timeline_comments:
        if complaint.search(comment.text) and not resolved.search(comment.text):
            return comment.text
    for activity in context.activities:
        if activity.completed != "N":
            continue
        text = "\n".join(filter(None, (activity.subject, activity.description)))
        if complaint.search(text) and not resolved.search(text):
            return text
        if activity.deadline is not None and activity.deadline < now:
            return (
                f"Дело #{activity.activity_id}, "
                f"DEADLINE={activity.deadline.isoformat()}"
            )
    return None


def violation(context: DealContext, rule: PolicyRule, now: datetime) -> str | None:
    """Return evidence for the first failure within this rule."""
    if rule.min_amount is not None:
        if context.amount < rule.min_amount:
            return f"{context.amount} {context.currency} < {rule.min_amount}"
        return None
    check = rule.check
    if isinstance(check, DiscountCheck):
        return _discount(context, check)
    if isinstance(check, RequiredFieldsCheck):
        missing = []
        for field in check.fields:
            value = context.fields.get(field)
            if (
                value is None
                or value in ("", [], {})
                or (isinstance(value, str) and not value.strip())
            ):
                missing.append(field)
        return ", ".join(f"{field}=<пусто>" for field in missing) or None
    if isinstance(check, QualityCheck):
        return _quality(context, check, now)
    if check is not None:
        pattern = compile_pattern(check.pattern)
        texts = [comment.text for comment in context.timeline_comments]
        texts.extend(
            activity.description
            for activity in context.activities
            if activity.description
        )
        if not any(pattern.search(text) for text in texts):
            return texts[-1] if texts else "Комментарии и описания дел отсутствуют"
    return None

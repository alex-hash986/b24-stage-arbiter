"""Persist arbitration decisions and coordinate live CRM effects."""

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from b24_stage_arbiter.b24_client import B24Client, B24Error
from b24_stage_arbiter.context_builder import build_context
from b24_stage_arbiter.contracts import (
    ArbiterVerdict,
    B24WebhookEvent,
    DealContext,
    StagePolicy,
)
from b24_stage_arbiter.judge import JudgeProtocol
from b24_stage_arbiter.judge import mock_judge as mock_judge
from b24_stage_arbiter.policies import index_policies
from b24_stage_arbiter.storage import Storage

Judge = Callable[[DealContext, StagePolicy], ArbiterVerdict]


class Arbiter:
    """Process normalized events with persistent loop protection."""

    def __init__(
        self,
        storage: Storage,
        policies: Iterable[StagePolicy],
        judge: Judge = mock_judge,
        suppression_ttl: timedelta = timedelta(seconds=60),
    ) -> None:
        if suppression_ttl <= timedelta(0):
            raise ValueError("suppression TTL must be positive")
        self.storage = storage
        self.policies = index_policies(policies)
        self.judge = judge
        self.suppression_ttl = suppression_ttl

    def process(
        self,
        event: B24WebhookEvent,
        context: DealContext | None = None,
        *,
        now: datetime | None = None,
        decision: ArbiterVerdict | None = None,
        _live: bool = False,
    ) -> ArbiterVerdict:
        """Return the decision and record one audit row per unique event ID."""
        if now is not None and now.utcoffset() is None:
            raise ValueError("processing time must include a timezone")
        with self.storage.transaction() as connection:
            processed_at = datetime.now(UTC) if now is None else now.astimezone(UTC)
            prior = connection.execute(
                "SELECT verdict_json FROM audit_log WHERE event_id = ?",
                (event.event_id,),
            ).fetchone()
            if prior is not None:
                return ArbiterVerdict.model_validate_json(prior[0])

            if context is not None:
                self._validate_context(event, context)
            result = self._decide(connection, event, context, processed_at, decision)
            connection.execute(
                "INSERT INTO audit_log (event_id, deal_id, category_id, stage_id,"
                " event_json, context_sha256, verdict_json, processed_at,"
                " effect_errors)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    event.event_id,
                    event.deal_id,
                    event.category_id,
                    event.stage_id,
                    event.model_dump_json(),
                    None if context is None else context.context_sha256,
                    result.model_dump_json(),
                    processed_at.isoformat(),
                    "pending" if _live and result.verdict == "rollback" else None,
                ),
            )
            return result

    async def simulate(
        self,
        event: B24WebhookEvent,
        context: DealContext | None,
        judge: JudgeProtocol,
    ) -> ArbiterVerdict:
        """Simulate with an asynchronous judge and the same persistent gates."""
        if context is None:
            return self.process(event)
        policy = self.policies.get((event.category_id, event.stage_id))
        with self.storage.transaction() as connection:
            prior = connection.execute(
                "SELECT verdict_json FROM audit_log WHERE event_id = ?",
                (event.event_id,),
            ).fetchone()
            if prior is not None:
                return ArbiterVerdict.model_validate_json(prior[0])
            blocked = self._stage_gate(connection, event, datetime.now(UTC))
            previous = self._bounce(connection, event)
        self._validate_context(event, context)
        decision = None
        if (
            blocked is None
            and policy is not None
            and (previous is None or previous[0] != context.context_sha256)
        ):
            decision = await judge(context, policy)
        return self.process(event, context, decision=decision)

    @staticmethod
    def _validate_context(event: B24WebhookEvent, context: DealContext) -> None:
        if context.deal_id != event.deal_id or context.stage_id != event.stage_id:
            raise ValueError("context deal and stage must match the event")

    def _stage_gate(
        self, connection: sqlite3.Connection, event: B24WebhookEvent, now: datetime
    ) -> ArbiterVerdict | None:
        candidate = (event.category_id, event.stage_id) in self.policies
        suppressed = connection.execute(
            "SELECT 1 FROM suppressed_transitions"
            " WHERE deal_id = ? AND category_id = ? AND stage_id = ?"
            " AND expires_at > ?",
            (event.deal_id, event.category_id, event.stage_id, now.timestamp()),
        ).fetchone()
        if suppressed is not None:
            return ArbiterVerdict(
                verdict="ignored_self_rollback",
                reasoning="Active rollback window",
                confidence=1,
            )
        if not candidate:
            return ArbiterVerdict(
                verdict="ignored_non_target",
                reasoning="No active stage policy",
                confidence=1,
            )
        return None

    def _bounce(
        self, connection: sqlite3.Connection, event: B24WebhookEvent
    ) -> tuple[str, int, str] | None:
        row = connection.execute(
            "SELECT context_sha256, retries, verdict_json FROM bounce_tracker"
            " WHERE deal_id = ? AND category_id = ? AND stage_id = ?",
            (event.deal_id, event.category_id, event.stage_id),
        ).fetchone()
        return None if row is None else (str(row[0]), int(row[1]), str(row[2]))

    def _decide(
        self,
        connection: sqlite3.Connection,
        event: B24WebhookEvent,
        context: DealContext | None,
        now: datetime,
        decision: ArbiterVerdict | None,
    ) -> ArbiterVerdict:
        connection.execute(
            "DELETE FROM suppressed_transitions WHERE expires_at <= ?",
            (now.timestamp(),),
        )
        blocked = self._stage_gate(connection, event, now)
        if blocked is not None:
            return blocked
        key = (event.deal_id, event.category_id, event.stage_id)
        policy = self.policies[(event.category_id, event.stage_id)]
        if context is None:
            if decision is not None:
                return decision
            return ArbiterVerdict(
                verdict="manual_review",
                reasoning="Deal context is missing",
                confidence=0,
            )

        previous = self._bounce(connection, event)
        retries = 0
        if previous is not None and previous[0] == context.context_sha256:
            retries = min(previous[1] + 1, 3)
            result = ArbiterVerdict.model_validate_json(previous[2])
            if retries == 3 and result.verdict == "rollback":
                result = ArbiterVerdict(
                    verdict="manual_review",
                    violated_rule_id=result.violated_rule_id,
                    reasoning="Third retry with unchanged context",
                    evidence_quote=result.evidence_quote,
                    confidence=result.confidence,
                )
        else:
            result = decision if decision is not None else self.judge(context, policy)
            connection.execute(
                "DELETE FROM bounce_tracker"
                " WHERE deal_id = ? AND category_id = ? AND stage_id = ?",
                key,
            )
            if result.verdict != "rollback":
                return result

        connection.execute(
            "INSERT INTO bounce_tracker VALUES (?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(deal_id, category_id, stage_id) DO UPDATE SET"
            " context_sha256 = excluded.context_sha256, retries = excluded.retries,"
            " verdict_json = excluded.verdict_json",
            (*key, context.context_sha256, retries, result.model_dump_json()),
        )
        if result.verdict == "rollback":
            connection.execute(
                "INSERT INTO suppressed_transitions VALUES (?, ?, ?, ?)"
                " ON CONFLICT(deal_id, category_id, stage_id) DO UPDATE SET"
                " expires_at = excluded.expires_at",
                (
                    event.deal_id,
                    event.category_id,
                    policy.rollback_stage_id,
                    (now + self.suppression_ttl).timestamp(),
                ),
            )
        return result


class LiveArbiter(Arbiter):
    """Fetch evidence and apply CRM effects for authenticated deliveries."""

    def __init__(
        self,
        storage: Storage,
        policies: Iterable[StagePolicy],
        client: B24Client,
        judge: JudgeProtocol,
    ) -> None:
        super().__init__(storage, policies)
        self.client = client
        self.live_judge = judge
        self._deal_locks = tuple(asyncio.Lock() for _ in range(64))

    async def handle(
        self,
        event_id: str,
        event_type: str,
        deal_id: int,
        timestamp: datetime,
        *,
        category_id: int | None = None,
        stage_id: str | None = None,
    ) -> ArbiterVerdict:
        """Resolve the stage if needed and serialize work for the same deal."""
        async with self._deal_locks[deal_id % len(self._deal_locks)]:
            with self.storage.transaction() as connection:
                prior = connection.execute(
                    "SELECT verdict_json, effect_errors FROM audit_log"
                    " WHERE event_id = ?",
                    (event_id,),
                ).fetchone()
                if prior is not None:
                    if prior[1] == "pending":
                        return ArbiterVerdict(
                            verdict="manual_review",
                            reasoning="Previous rollback effects require verification",
                            confidence=0,
                        )
                    return ArbiterVerdict.model_validate_json(prior[0])
            deal = None
            if category_id is None or stage_id is None:
                deal = await self.client.get_deal(deal_id)
                category_id, stage_id = deal["CATEGORY_ID"], deal["STAGE_ID"]
            event = B24WebhookEvent(
                event_id=event_id,
                event_type=event_type,
                deal_id=deal_id,
                category_id=category_id,
                stage_id=stage_id,
                timestamp=timestamp,
                raw_payload={},
            )
            return await self._handle_event(event, deal)

    async def _handle_event(
        self,
        event: B24WebhookEvent,
        deal: dict[str, Any] | None,
    ) -> ArbiterVerdict:
        with self.storage.transaction() as connection:
            blocked = self._stage_gate(connection, event, datetime.now(UTC))
            previous = None if blocked is not None else self._bounce(connection, event)
        if blocked is not None:
            return self.process(event)
        policy = self.policies[(event.category_id, event.stage_id)]
        try:
            if deal is None:
                deal = await self.client.get_deal(event.deal_id)
            if (
                int(deal["ID"]) != event.deal_id
                or int(deal["CATEGORY_ID"]) != event.category_id
                or deal["STAGE_ID"] != event.stage_id
            ):
                return self.process(
                    event,
                    decision=ArbiterVerdict(
                        verdict="manual_review",
                        reasoning="Deal stage no longer matches event",
                        confidence=0,
                    ),
                )
            context = await build_context(self.client, event.deal_id, policy, deal=deal)
        except (B24Error, ValueError, TypeError, KeyError):
            return self.process(
                event,
                decision=ArbiterVerdict(
                    verdict="manual_review",
                    reasoning="Deal context unavailable",
                    confidence=0,
                ),
            )
        decision = None
        if previous is None or previous[0] != context.context_sha256:
            decision = await self.live_judge(context, policy)
        now = datetime.now(UTC)
        result = self.process(event, context, now=now, decision=decision, _live=True)
        if result.verdict == "rollback":
            return await self._apply_rollback(
                event, context, policy, result, now, previous
            )
        return result

    async def _apply_rollback(
        self,
        event: B24WebhookEvent,
        context: DealContext,
        policy: StagePolicy,
        result: ArbiterVerdict,
        now: datetime,
        previous: tuple[str, int, str] | None,
    ) -> ArbiterVerdict:
        try:
            await self.client.rollback_deal_stage(
                event.deal_id, policy.rollback_stage_id
            )
        except B24Error as exc:
            failed = ArbiterVerdict(
                verdict="manual_review",
                reasoning="Bitrix24 stage rollback failed",
                violated_rule_id=result.violated_rule_id,
                evidence_quote=result.evidence_quote,
                confidence=result.confidence,
            )
            with self.storage.transaction() as connection:
                connection.execute(
                    "DELETE FROM suppressed_transitions WHERE deal_id = ?"
                    " AND category_id = ? AND stage_id = ? AND expires_at = ?",
                    (
                        event.deal_id,
                        event.category_id,
                        policy.rollback_stage_id,
                        (now + self.suppression_ttl).timestamp(),
                    ),
                )
                key = (event.deal_id, event.category_id, event.stage_id)
                connection.execute(
                    "DELETE FROM bounce_tracker WHERE deal_id = ?"
                    " AND category_id = ? AND stage_id = ?",
                    key,
                )
                if previous is not None:
                    connection.execute(
                        "INSERT INTO bounce_tracker VALUES (?, ?, ?, ?, ?, ?)",
                        (*key, *previous),
                    )
                connection.execute(
                    "UPDATE audit_log SET verdict_json = ?, effect_errors = ?"
                    " WHERE event_id = ?",
                    (failed.model_dump_json(), json.dumps([str(exc)]), event.event_id),
                )
            return failed

        rule = next(
            rule for rule in policy.rules if rule.rule_id == result.violated_rule_id
        )
        explanation = (
            f"{result.reasoning}\n\nEvidence: {result.evidence_quote or ''}".strip()
        )
        comment = self.client.sign_control_note(
            event.deal_id, f"{rule.comment_template}\n\n{explanation}"
        )
        description = self.client.sign_control_note(event.deal_id, explanation)
        errors = []
        try:
            await self.client.add_timeline_comment(event.deal_id, comment)
        except B24Error as exc:
            errors.append(str(exc))
        try:
            await self.client.create_control_task(
                event.deal_id, context.assigned_by_id, rule.task_template, description
            )
        except B24Error as exc:
            errors.append(str(exc))
        with self.storage.transaction() as connection:
            connection.execute(
                "UPDATE audit_log SET effect_errors = ? WHERE event_id = ?",
                (json.dumps(errors) if errors else None, event.event_id),
            )
        return result

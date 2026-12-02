"""Validated contracts for deal stage arbitration."""

import re
from decimal import Decimal
from typing import Annotated, Any, Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

NonEmpty = Annotated[str, Field(min_length=1)]
VerdictKind = Literal[
    "approve",
    "rollback",
    "manual_review",
    "ignored_non_target",
    "ignored_self_rollback",
]


class Contract(BaseModel):
    """Common input validation settings."""

    model_config = ConfigDict(
        extra="forbid", allow_inf_nan=False, hide_input_in_errors=True
    )


class B24WebhookEvent(Contract):
    """Normalized stage change."""

    event_id: NonEmpty
    event_type: NonEmpty
    deal_id: int = Field(gt=0)
    category_id: int = Field(ge=0)
    stage_id: NonEmpty
    timestamp: AwareDatetime
    raw_payload: dict[str, Any]


class TimelineEntry(Contract):
    """A comment from the deal timeline."""

    timestamp: AwareDatetime
    text: NonEmpty
    author_id: int | None = None


class ActivityEntry(Contract):
    """Stable activity fields used during arbitration."""

    activity_id: int = Field(gt=0)
    type_id: int | None = None
    provider_id: str | None = None
    subject: str = ""
    description: str = ""
    completed: Literal["Y", "N"] | None = None
    status: int | None = None
    responsible_id: int | None = None
    deadline: AwareDatetime | None = None


class DealContext(Contract):
    """Deal snapshot and its upstream content fingerprint."""

    deal_id: int = Field(gt=0)
    title: NonEmpty
    amount: Decimal
    currency: Annotated[str, Field(pattern=r"^[A-Z]{3}$")]
    stage_id: NonEmpty
    assigned_by_id: int = Field(gt=0)
    fields: dict[str, Any]
    timeline_comments: list[TimelineEntry]
    activities: list[ActivityEntry] = Field(default_factory=list)
    context_sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class DiscountCheck(Contract):
    """Discount promise and written approval evidence."""

    kind: Literal["discount"]
    max_percent: Decimal = Field(ge=0, le=100)
    promise_pattern: NonEmpty
    approval_pattern: NonEmpty
    approver_ids: list[Annotated[int, Field(gt=0)]] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_patterns(self) -> Self:
        """Require a named percentage capture in each expression."""
        for pattern in (self.promise_pattern, self.approval_pattern):
            if "percent" not in compile_pattern(pattern).groupindex:
                raise ValueError("discount patterns require a named percent group")
        return self


def compile_pattern(pattern: str) -> re.Pattern[str]:
    """Compile a case-insensitive policy expression."""
    try:
        return re.compile(pattern, re.IGNORECASE)
    except re.error as exc:
        raise ValueError(f"invalid policy expression: {exc}") from exc


class RequiredFieldsCheck(Contract):
    """Require values for specific deal fields."""

    kind: Literal["required_fields"]
    fields: list[NonEmpty] = Field(min_length=1)


class ConfirmationCheck(Contract):
    """Require a recorded customer confirmation."""

    kind: Literal["confirmation"]
    pattern: NonEmpty

    @model_validator(mode="after")
    def validate_pattern(self) -> Self:
        """Reject invalid confirmation expressions."""
        compile_pattern(self.pattern)
        return self


class QualityCheck(Contract):
    """Reject open complaints and open overdue activities."""

    kind: Literal["quality"]
    complaint_pattern: NonEmpty
    resolved_pattern: NonEmpty

    @model_validator(mode="after")
    def validate_patterns(self) -> Self:
        """Reject invalid complaint or resolution expressions."""
        compile_pattern(self.complaint_pattern)
        compile_pattern(self.resolved_pattern)
        return self


DomainCheck = Annotated[
    DiscountCheck | RequiredFieldsCheck | ConfirmationCheck | QualityCheck,
    Field(discriminator="kind"),
]


class PolicyRule(Contract):
    """A criterion and templates for a failed gate."""

    rule_id: NonEmpty
    criterion: NonEmpty
    min_amount: Decimal | None = Field(default=None, ge=0)
    check: DomainCheck | None = None
    task_template: NonEmpty
    comment_template: NonEmpty

    @model_validator(mode="after")
    def validate_check(self) -> Self:
        """Require exactly one executable check."""
        if (self.min_amount is None) == (self.check is None):
            raise ValueError("set exactly one of min_amount and check")
        return self


class StagePolicy(Contract):
    """Rules for one controlled stage within a pipeline."""

    category_id: int = Field(ge=0)
    control_stage_id: NonEmpty
    rollback_stage_id: NonEmpty
    context_fields: list[NonEmpty] = Field(default_factory=list)
    rules: list[PolicyRule] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_gate(self) -> Self:
        """Check stage separation and rule identifier uniqueness."""
        if any(not name.startswith("UF_") for name in self.context_fields):
            raise ValueError("context_fields must contain Bitrix24 custom field names")
        if self.control_stage_id == self.rollback_stage_id:
            raise ValueError("rollback stage must differ from control stage")
        if len({rule.rule_id for rule in self.rules}) != len(self.rules):
            raise ValueError("duplicate rule_id")
        for rule in self.rules:
            if isinstance(rule.check, RequiredFieldsCheck) and (
                set(rule.check.fields) - set(self.context_fields)
            ):
                raise ValueError("required fields must be listed in context_fields")
        return self


class ArbiterVerdict(Contract):
    """An arbitration outcome with supporting evidence."""

    verdict: VerdictKind
    violated_rule_id: NonEmpty | None = None
    reasoning: NonEmpty
    evidence_quote: str | None = None
    confidence: float = Field(ge=0, le=1)


class SimulationInput(Contract):
    """Offline event with context supplied when a gate needs it."""

    event: B24WebhookEvent
    context: DealContext | None = None

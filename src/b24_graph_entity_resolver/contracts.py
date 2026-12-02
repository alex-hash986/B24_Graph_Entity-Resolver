"""Validated inputs, evidence, decisions and persistence records."""

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Self

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
UnitDecimal = Annotated[Decimal, Field(strict=True, ge=0, le=1, decimal_places=6)]
Money = Annotated[Decimal, Field(strict=True, ge=0, allow_inf_nan=False)]


def as_utc(value: datetime) -> datetime:
    """Canonicalize an aware timestamp."""
    return value.astimezone(UTC)


UtcDatetime = Annotated[AwareDatetime, AfterValidator(as_utc)]


class Contract(BaseModel):
    """Shared validation configuration."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class EntityType(StrEnum):
    LEAD = "LEAD"
    CONTACT = "CONTACT"
    COMPANY = "COMPANY"
    DEAL = "DEAL"


class EntityRef(Contract):
    entity_type: EntityType
    entity_id: Identifier


class ContactChannels(Contract):
    phones: tuple[str, ...] = ()
    emails: tuple[str, ...] = ()
    messengers: tuple[str, ...] = ()


class Requisites(Contract):
    inn: str | None = None
    kpp: str | None = None


class Address(Contract):
    text: str


class TimelineEntry(Contract):
    occurred_at: UtcDatetime
    channel: Identifier
    text: str | None = None


class EntityCard(EntityRef):
    responsible_id: Identifier | None = None
    full_name: str | None = None
    company_name: str | None = None
    contacts: ContactChannels = Field(default_factory=ContactChannels)
    requisites: Requisites = Field(default_factory=Requisites)
    addresses: tuple[Address, ...] = ()
    timeline: tuple[TimelineEntry, ...] = ()
    inquiry_text: str | None = None

    def ref(self) -> EntityRef:
        """Return the CRM identity without card data."""
        return EntityRef(entity_type=self.entity_type, entity_id=self.entity_id)


class Signal(StrEnum):
    PHONE = "phone"
    EMAIL = "email"
    MESSENGER = "messenger"
    FULL_NAME = "full_name"
    COMPANY_NAME = "company_name"
    INN = "inn"


class SignalWeights(Contract):
    phone: UnitDecimal
    email: UnitDecimal
    messenger: UnitDecimal
    full_name: UnitDecimal
    company_name: UnitDecimal
    inn: UnitDecimal


class HygienePolicy(Contract):
    manager_minutes_per_duplicate: Money = Decimal(0)
    supervisor_minutes_per_duplicate: Money = Decimal(0)
    manager_hourly_rub: Money = Decimal(0)
    supervisor_hourly_rub: Money = Decimal(0)
    monthly_hours_per_seat: Annotated[Decimal, Field(gt=0, allow_inf_nan=False)] = Decimal(160)
    monthly_license_rub: Money = Decimal(0)


class ResolverPolicy(Contract):
    auto_merge_threshold: UnitDecimal
    manual_review_threshold: UnitDecimal
    weights: SignalWeights
    hygiene: HygienePolicy = Field(default_factory=HygienePolicy)
    block_auto_merge_on_inn_conflict: bool = True
    block_auto_merge_on_responsible_conflict: bool = True

    @model_validator(mode="after")
    def validate_limits(self) -> Self:
        """Require ordered positive thresholds and at least one enabled signal."""
        if not 0 < self.manual_review_threshold < self.auto_merge_threshold:
            raise ValueError("thresholds must satisfy 0 < manual_review < auto_merge <= 1")
        if not any(getattr(self.weights, signal.value) > 0 for signal in Signal):
            raise ValueError("at least one signal weight must be positive")
        return self


class GraphSignal(StrEnum):
    ADDRESS = "address"
    BANK_ACCOUNT = "bank_account"
    CONTACT_BINDING = "contact_binding"
    REQUISITE_LINK = "requisite_link"
    TIMELINE = "timeline"
    CONTACT_ROLE = "contact_role"


class EvidenceQuote(Contract):
    signal: Signal | GraphSignal
    left_field: Identifier
    left_quote: str = Field(min_length=1)
    right_field: Identifier
    right_quote: str = Field(min_length=1)


class PairScoreResult(Contract):
    confidence: UnitDecimal
    evidence: tuple[EvidenceQuote, ...] = ()


class MergeDecision(StrEnum):
    AUTO_MERGE = "AUTO_MERGE"
    MANUAL_REVIEW = "MANUAL_REVIEW"
    IGNORE = "IGNORE"


class SafetyGuardVerdict(Contract):
    decision: MergeDecision
    reasons: tuple[str, ...] = ()


class MergeUndoRecord(Contract):
    operation_id: Identifier
    left_before: EntityCard
    right_before: EntityCard
    created_at: UtcDatetime

    @model_validator(mode="after")
    def validate_pair(self) -> Self:
        """Require two distinct cards for the pre-merge snapshot."""
        if self.left_before.ref() == self.right_before.ref():
            raise ValueError("undo snapshot requires two distinct cards")
        return self


class FinOpsTelemetryRecord(Contract):
    transaction_id: Identifier
    occurred_at: UtcDatetime
    duration_ms: Annotated[int, Field(ge=0, le=2**63 - 1)]
    tokens_in: Annotated[int, Field(ge=0, le=2**63 - 1)] = 0
    tokens_out: Annotated[int, Field(ge=0, le=2**63 - 1)] = 0
    cost_rub: Money | None = Decimal("0")


class AuditRecord(Contract):
    transaction_id: Identifier
    occurred_at: UtcDatetime
    left: EntityRef
    right: EntityRef
    confidence: UnitDecimal
    verdict: SafetyGuardVerdict


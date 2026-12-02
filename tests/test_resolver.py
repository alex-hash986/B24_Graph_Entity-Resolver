"""Policy, strict contract and deterministic scoring tests."""

from datetime import UTC, datetime
from decimal import Decimal, localcontext
from pathlib import Path

import pytest
from pydantic import ValidationError
from yaml import YAMLError

from b24_graph_entity_resolver.contracts import (
    ContactChannels,
    EntityCard,
    EntityType,
    MergeDecision,
    Requisites,
    TimelineEntry,
)
from b24_graph_entity_resolver.policy import load_policy
from b24_graph_entity_resolver.scorer import (
    DeterministicScorer,
    EvidenceQuoteGuard,
    MergeSafetyGuard,
)

POLICY = Path(__file__).resolve().parents[1] / "policies" / "default_resolver.yaml"


def test_policy(tmp_path: Path) -> None:
    policy = load_policy(POLICY)
    assert policy.weights.phone == Decimal("0.50")
    data = POLICY.read_text(encoding="utf-8")
    invalid = tmp_path / "invalid.yaml"
    invalid.write_text(data + "\nunknown: true\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_policy(invalid)
    invalid.write_text(data + "\nauto_merge_threshold: 0.99\n", encoding="utf-8")
    with pytest.raises(YAMLError):
        load_policy(invalid)
    invalid.write_text(data.replace("0.90", "0.40"), encoding="utf-8")
    with pytest.raises(ValidationError, match="thresholds"):
        load_policy(invalid)
    invalid.write_text(data.replace("0.50", '"0.50"'), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_policy(invalid)


def test_utc_contract() -> None:
    entry = TimelineEntry.model_validate_json(
        '{"occurred_at":"2026-12-02T12:00:00+07:00","channel":"call"}'
    )
    assert entry.occurred_at == datetime(2026, 12, 2, 5, tzinfo=UTC)
    assert entry.occurred_at.tzinfo is UTC
    with pytest.raises(ValidationError):
        TimelineEntry(occurred_at=datetime(2026, 12, 2), channel="call")


def test_exact_quotes_and_conflict_vetoes() -> None:
    policy = load_policy(POLICY)
    left = EntityCard(
        entity_type=EntityType.CONTACT, entity_id="1", responsible_id="A",
        contacts=ContactChannels(
            phones=("8 (913) 000-00-00", "79130000000"), emails=(" SALES@EXAMPLE.ORG ",),
        ),
        requisites=Requisites(inn="5401000001", kpp="540101001"),
    )
    right = EntityCard(
        entity_type=EntityType.CONTACT, entity_id="2", responsible_id="B",
        contacts=ContactChannels(phones=("+7 913 000 00 00",), emails=("sales@example.org",)),
        requisites=Requisites(inn="5401000002", kpp="540102002"),
    )
    scorer = DeterministicScorer(policy)
    with localcontext() as context:
        context.prec = 1
        score = scorer.score(left, right)
    assert score.confidence == Decimal("0.9500")
    phone, email = score.evidence
    assert (phone.left_field, phone.left_quote, phone.right_quote) == (
        "contacts.phones[0]", "8 (913) 000-00-00", "+7 913 000 00 00",
    )
    assert email.left_quote == " SALES@EXAMPLE.ORG "
    evidence_guard = EvidenceQuoteGuard()
    assert all(evidence_guard.validate(quote, left, right) for quote in score.evidence)
    altered = phone.model_copy(update={"left_quote": "79130000000"})
    assert not evidence_guard.validate(altered, left, right)
    guard = MergeSafetyGuard(policy)
    verdict = guard.evaluate(left, right, score)
    assert verdict.decision == MergeDecision.MANUAL_REVIEW
    assert verdict.reasons == ("inn_conflict", "kpp_conflict", "responsible_conflict")
    resolved = right.model_copy(update={"responsible_id": "A", "requisites": Requisites()})
    assert guard.evaluate(left, resolved, scorer.score(left, resolved)).decision == (
        MergeDecision.AUTO_MERGE
    )
    assert guard.evaluate(left, left, scorer.score(left, left)).decision == MergeDecision.IGNORE
    forged = score.model_copy(update={"confidence": Decimal("1")})
    assert guard.evaluate(left, right, forged).reasons == ("invalid_score",)


def test_names_messenger_and_half_up() -> None:
    policy = load_policy(POLICY)
    weights = policy.weights.model_copy(update={"messenger": Decimal("0.20005")})
    scorer = DeterministicScorer(policy.model_copy(update={"weights": weights}))
    left = EntityCard(
        entity_type=EntityType.LEAD, entity_id="1", full_name="Семён  Иванов",
        company_name="ООО «Бета»", contacts=ContactChannels(messengers=("@Office",)),
    )
    right = EntityCard(
        entity_type=EntityType.LEAD, entity_id="2", full_name="семен иванов",
        company_name="ооо бета", contacts=ContactChannels(messengers=("office",)),
    )
    assert scorer.score(left, right).confidence == Decimal("0.4501")

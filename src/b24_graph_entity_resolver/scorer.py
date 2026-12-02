"""Deterministic signal matching and pre-merge safety checks."""

import re
import unicodedata
from decimal import ROUND_HALF_UP, Context, Decimal, localcontext

from .contracts import (
    EntityCard,
    EvidenceQuote,
    GraphSignal,
    MergeDecision,
    PairScoreResult,
    ResolverPolicy,
    SafetyGuardVerdict,
    Signal,
)

_SCORE_CONTEXT = Context(prec=32, rounding=ROUND_HALF_UP)
_SCORE_STEP = Decimal("0.0001")


def _text(value: str) -> str:
    return unicodedata.normalize("NFKC", value).casefold().strip()


def _digits(value: str) -> str:
    return re.sub(r"[^0-9]", "", unicodedata.normalize("NFKC", value))


def _normalize(signal: Signal | GraphSignal, value: str) -> str:
    match signal:
        case Signal.PHONE:
            text = _text(value)
            if not re.fullmatch(r"\+?[0-9 ().-]+", text):
                return ""
            digits = _digits(text)
            if len(digits) == 11 and digits.startswith("8") and not text.startswith("+"):
                return "7" + digits[1:]
            if len(digits) == 10 and not text.startswith("+"):
                return "7" + digits
            return digits if 10 <= len(digits) <= 15 else ""
        case Signal.EMAIL:
            text = _text(value)
            return text if re.fullmatch(r"[^\s@]+@[^\s@]+", text) else ""
        case Signal.MESSENGER:
            text = _text(value).removeprefix("@")
            return text if re.fullmatch(r"[\w.-]+(?::@?[\w.-]+)?", text) else ""
        case GraphSignal.BANK_ACCOUNT:
            return re.sub(r"\s+", "", _text(value))
        case GraphSignal.CONTACT_BINDING | GraphSignal.REQUISITE_LINK:
            return _text(value)
        case (Signal.FULL_NAME | Signal.COMPANY_NAME | GraphSignal.ADDRESS |
              GraphSignal.TIMELINE | GraphSignal.CONTACT_ROLE):
            return " ".join(re.findall(r"[^\W_]+", _text(value).replace("ё", "е")))
        case Signal.INN:
            digits = _digits(value)
            return digits if len(digits) in (10, 12) else ""


def _sources(card: EntityCard) -> dict[Signal, dict[str, str]]:
    return {
        Signal.PHONE: {
            f"contacts.phones[{i}]": value for i, value in enumerate(card.contacts.phones)
        },
        Signal.EMAIL: {
            f"contacts.emails[{i}]": value for i, value in enumerate(card.contacts.emails)
        },
        Signal.MESSENGER: {
            f"contacts.messengers[{i}]": value
            for i, value in enumerate(card.contacts.messengers)
        },
        Signal.FULL_NAME: {"full_name": card.full_name or ""},
        Signal.COMPANY_NAME: {"company_name": card.company_name or ""},
        Signal.INN: {"requisites.inn": card.requisites.inn or ""},
    }


class EvidenceQuoteGuard:
    """Verify complete, original field values and a shared normalized signal."""

    def validate(self, quote: EvidenceQuote, left: EntityCard, right: EntityCard) -> bool:
        """Return whether the cited fields and values substantiate the match."""
        if not isinstance(quote.signal, Signal):
            return False
        return self.validate_fields(
            quote, _sources(left)[quote.signal], _sources(right)[quote.signal],
        )

    @staticmethod
    def normalize_graph(signal: GraphSignal, value: str) -> str:
        """Normalize a graph evidence value using the same rules as validation."""
        return _normalize(signal, value)

    @staticmethod
    def validate_fields(
        quote: EvidenceQuote, left: dict[str, str], right: dict[str, str], *,
        fragments: bool = False,
    ) -> bool:
        """Verify source values or explicitly extracted, verbatim fragments."""
        left_value = left.get(quote.left_field, "")
        right_value = right.get(quote.right_field, "")
        if fragments:
            located = quote.left_quote in left_value and quote.right_quote in right_value
        else:
            located = quote.left_quote == left_value and quote.right_quote == right_value
        normalized = _normalize(quote.signal, quote.left_quote)
        return located and bool(normalized) and normalized == _normalize(
            quote.signal, quote.right_quote,
        )


def _indexed(signal: Signal, values: dict[str, str]) -> dict[str, tuple[str, str]]:
    indexed: dict[str, tuple[str, str]] = {}
    for field, value in values.items():
        normalized = _normalize(signal, value)
        if normalized:
            indexed.setdefault(normalized, (field, value))
    return indexed


class DeterministicScorer:
    """Score one pair, counting a matching signal at most once."""

    def __init__(self, policy: ResolverPolicy) -> None:
        self.policy = policy

    def candidate_keys(self, card: EntityCard) -> set[tuple[Signal, str]]:
        """Index all normalized values that can contribute to pair scoring."""
        return {(signal, value) for signal, fields in _sources(card).items()
                if getattr(self.policy.weights, signal.value) > 0
                for value in _indexed(signal, fields)}

    def score(self, left: EntityCard, right: EntityCard) -> PairScoreResult:
        """Return confidence and verbatim quotes from both cards."""
        left_sources, right_sources = _sources(left), _sources(right)
        evidence: list[EvidenceQuote] = []
        for signal in Signal:
            if not getattr(self.policy.weights, signal.value):
                continue
            left_values = _indexed(signal, left_sources[signal])
            right_values = _indexed(signal, right_sources[signal])
            shared = left_values.keys() & right_values.keys()
            if shared:
                match = min(shared)
                left_field, left_quote = left_values[match]
                right_field, right_quote = right_values[match]
                evidence.append(EvidenceQuote(
                    signal=signal,
                    left_field=left_field,
                    left_quote=left_quote,
                    right_field=right_field,
                    right_quote=right_quote,
                ))
        with localcontext(_SCORE_CONTEXT):
            total = sum(
                (getattr(self.policy.weights, quote.signal.value) for quote in evidence),
                Decimal(0),
            )
            confidence = min(Decimal(1), total).quantize(_SCORE_STEP)
        return PairScoreResult(confidence=confidence, evidence=tuple(evidence))


def _conflict(left: str | None, right: str | None) -> bool:
    return bool(left and right and left != right)


class MergeSafetyGuard:
    """Apply conflict vetoes and thresholds to a scored pair."""

    def __init__(self, policy: ResolverPolicy) -> None:
        self.policy = policy

    def blocking_conflicts(self, left: EntityCard, right: EntityCard) -> tuple[str, ...]:
        """Check pairwise vetoes independently of shared scoring evidence."""
        reasons: list[str] = []
        if self.policy.block_auto_merge_on_inn_conflict and _conflict(
            _digits(left.requisites.inn or ""), _digits(right.requisites.inn or ""),
        ):
            reasons.append("inn_conflict")
        if _conflict(_digits(left.requisites.kpp or ""), _digits(right.requisites.kpp or "")):
            reasons.append("kpp_conflict")
        if self.policy.block_auto_merge_on_responsible_conflict and _conflict(
            left.responsible_id, right.responsible_id,
        ):
            reasons.append("responsible_conflict")
        if left.entity_type != right.entity_type:
            reasons.append("entity_type_conflict")
        return tuple(reasons)

    def evaluate(
        self, left: EntityCard, right: EntityCard, score: PairScoreResult,
    ) -> SafetyGuardVerdict:
        """Return the highest permitted decision for the supplied evidence."""
        if left.ref() == right.ref():
            return SafetyGuardVerdict(decision=MergeDecision.IGNORE, reasons=("same_entity",))
        reasons = self.blocking_conflicts(left, right)
        if score != DeterministicScorer(self.policy).score(left, right):
            return SafetyGuardVerdict(decision=MergeDecision.IGNORE, reasons=("invalid_score",))
        if score.confidence < self.policy.manual_review_threshold:
            return SafetyGuardVerdict(decision=MergeDecision.IGNORE, reasons=tuple(reasons))
        if reasons or score.confidence < self.policy.auto_merge_threshold:
            return SafetyGuardVerdict(
                decision=MergeDecision.MANUAL_REVIEW, reasons=tuple(reasons),
            )
        return SafetyGuardVerdict(decision=MergeDecision.AUTO_MERGE)

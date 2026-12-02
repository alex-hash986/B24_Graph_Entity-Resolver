"""G1 event processing, review transitions, and journaled merge execution."""

import hmac
import json
from collections.abc import Callable
from datetime import UTC, datetime
from sqlite3 import Connection
from threading import RLock
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import Field

from .b24_client import BitrixClient, BitrixError, project
from .contracts import (
    Contract,
    EntityCard,
    EntityRef,
    EntityType,
    MergeDecision,
    MergeUndoRecord,
    ResolverPolicy,
    Signal,
)
from .llm_gateway import LLMGateway
from .scorer import DeterministicScorer, MergeSafetyGuard
from .storage import SQLiteStore, _timestamp, transition

EVENTS = {"ONCRMCONTACTADD": EntityType.CONTACT, "ONCRMLEADADD": EntityType.LEAD,
          "ONCRMDEALADD": EntityType.DEAL}


class WebhookEvent(Contract):
    event: str
    entity_id: str = Field(pattern=r"^[1-9][0-9]{0,17}$")
    ts: str = Field(default="", max_length=128)
    event_id: str = Field(default="", max_length=256)


class RevisionConflict(RuntimeError):
    """The requested mutation no longer matches the current state."""


class G1Resolver:
    """Evaluate event candidates and own the review and merge state machine."""

    def __init__(self, store: SQLiteStore, crm: BitrixClient, policy: ResolverPolicy,
                 gateway: LLMGateway, secret: bytes,
                 restore: Callable[[str, list[dict[str, Any]]], None] | None = None) -> None:
        self.store, self.crm, self.gateway, self.secret = store, crm, gateway, secret
        self.scorer, self.guard = DeterministicScorer(policy), MergeSafetyGuard(policy)
        self.restore = restore
        self.lock = RLock()

    def handle(self, event: WebhookEvent) -> dict[str, Any]:
        """Authenticate upstream, then suppress and claim each supported event once."""
        kind = EVENTS.get(event.event)
        if kind is None:
            return {"status": "ignored_event"}
        ref = EntityRef(entity_type=kind, entity_id=event.entity_id)
        now = datetime.now(UTC)
        if self.store.is_suppressed(transition(ref), now):
            return {"status": "ignored_self_action"}
        identity = ["id", event.event_id] if event.event_id else [
            "derived", event.event, event.entity_id, event.ts]
        cycle = hmac.digest(self.secret, json.dumps(identity).encode(), "sha256").hex()
        if not self.store.claim_idempotency(cycle, now):
            return {"status": "duplicate"}
        try:
            with self.lock:
                source = self.crm.snapshot(ref)
                if self.store.is_compensating_card(ref, str(source["card"].get("COMMENTS") or "")):
                    return {"status": "ignored_self_action"}
                candidates = self.crm.candidates(ref, source["card"])
                edges = []
                for target in candidates:
                    edges.append(self._evaluate(ref, source, target, cycle))
                    if self.store.is_suppressed(transition(ref), datetime.now(UTC)):
                        break
        except Exception:
            with self.store._write() as db:
                db.execute("DELETE FROM idempotency_keys WHERE key=? AND claimed_at=?",
                           (cycle, _timestamp(now)))
            raise
        return {"status": "processed", "edges": [edge for edge in edges if edge is not None]}

    def _evaluate(self, ref: EntityRef, source: dict[str, Any], target: EntityRef,
                  cycle: str) -> str | None:
        left, right = project(ref, source), project(target, self.crm.snapshot(target))
        score = self.scorer.score(left, right)
        policy = self.scorer.policy
        reasons: list[str] = []
        evidence: list[Any] = [quote.model_dump(mode="json") for quote in score.evidence]
        semantic = any(quote.signal == Signal.MESSENGER for quote in score.evidence) or (
            score.confidence > 0 and bool(left.timeline or right.timeline or left.inquiry_text or right.inquiry_text))
        judgment = None
        if semantic or policy.manual_review_threshold <= score.confidence < policy.auto_merge_threshold:
            judgment, outcome = self.gateway.judge(left, right, cycle)
            evidence.extend(quote.model_dump(mode="json") for quote in judgment.evidence)
            if outcome != "OK":
                reasons.append(outcome)
            elif judgment.verdict != "match":
                reasons.append("LLM_" + judgment.verdict.upper())
        verdict = self.guard.evaluate(left, right, score)
        reasons.extend(verdict.reasons)
        decision = verdict.decision
        if judgment is not None:
            if decision == MergeDecision.AUTO_MERGE and reasons:
                decision = MergeDecision.MANUAL_REVIEW
            elif decision == MergeDecision.IGNORE and semantic:
                decision = MergeDecision.MANUAL_REVIEW
        if decision == MergeDecision.IGNORE:
            return None
        edge = str(uuid5(NAMESPACE_URL, json.dumps(sorted([transition(ref), transition(target)]))))
        payload = {"left": left.model_dump(mode="json"), "right": right.model_dump(mode="json"),
                   "evidence": evidence, "confidence": str(score.confidence), "reasons": reasons}
        with self.store._write() as db:
            inserted = db.execute("INSERT INTO g1_cases VALUES (?,1,'MANUAL_REVIEW',?) "
                                  "ON CONFLICT DO NOTHING", (edge, json.dumps(payload))).rowcount
            if inserted and decision == MergeDecision.MANUAL_REVIEW:
                self.store._record_outcome(db, datetime.now(UTC), {
                    "module": "G1", "decision": decision, "edge_id": edge,
                    "confidence": str(score.confidence), "reasons": reasons,
                })
        if inserted and decision == MergeDecision.AUTO_MERGE:
            self.review(edge, 1, approve=True, automatic=True)
        return edge

    def cases(self) -> list[dict[str, Any]]:
        """Read pending cases with their current revisions."""
        with self.store.connect() as db:
            return [{"edge_id": edge, "revision": rev, **json.loads(payload)}
                    for edge, rev, payload in db.execute(
                        "SELECT edge_id,revision,payload FROM g1_cases "
                        "WHERE status='MANUAL_REVIEW' ORDER BY rowid DESC")]

    def journal(self) -> list[dict[str, Any]]:
        """Read operation statuses without returning raw snapshots."""
        with self.store.connect() as db:
            return [{"merge_id": key, "created_at": date, "status": status, "revision": revision,
                     "batch_run_id": run_id, "restored_b24_id": restored, "old_slave_id": old}
                    for key, date, status, revision, run_id, restored, old in db.execute(
                        "SELECT operation_id,created_at,status,revision,batch_run_id,restored_b24_id,"
                        "json_extract(snapshot_json,'$.right_before.entity_id') FROM merge_undo_journal "
                        "WHERE details_json IS NOT NULL ORDER BY created_at DESC")]

    def review(self, edge: str, revision: int, *, approve: bool,
               automatic: bool = False) -> dict[str, Any]:
        """Claim an exact case revision and perform a single review decision."""
        with self.lock, self.store._write() as db:
            row = db.execute("""UPDATE g1_cases SET revision=revision+1,status=?
                 WHERE edge_id=? AND revision=? AND status='MANUAL_REVIEW' RETURNING payload""",
                             ("EXECUTING" if approve else "REJECTED", edge, revision)).fetchone()
            if row is None:
                raise RevisionConflict("stale or unavailable case revision")
            payload = json.loads(row[0])
            if not approve:
                self.store._record_outcome(db, datetime.now(UTC), {
                    "module": "G1", "decision": "REJECTED", "edge_id": edge,
                })
                return {"status": "REJECTED", "revision": revision + 1}
        with self.lock:
            return self._execute(edge, payload, revision + 1, automatic=automatic)

    def _execute(self, edge: str, payload: dict[str, Any], revision: int, *,
                 automatic: bool) -> dict[str, Any]:
        left = EntityCard.model_validate_json(json.dumps(payload["left"]))
        right = EntityCard.model_validate_json(json.dumps(payload["right"]))
        refs = [left.ref(), right.ref()]
        merge_id, now = str(uuid4()), datetime.now(UTC)
        prepared = False
        status = "MANUAL_REVIEW"
        operation_status = "PREPARED"
        response: dict[str, Any] = {"revision": revision}
        try:
            snapshots = [
                self.crm.snapshot(ref) if ref.entity_type == EntityType.DEAL
                else self.crm.merge_snapshot(ref) for ref in refs
            ]
            current_left, current_right = (project(ref, snapshot)
                                           for ref, snapshot in zip(refs, snapshots, strict=True))
            score = self.scorer.score(current_left, current_right)
            safety = self.guard.evaluate(current_left, current_right, score)
            if (current_left != left or current_right != right or
                    not score.confidence or safety.reasons or left.entity_type != right.entity_type):
                payload["reasons"] = list(safety.reasons) or ["STALE_OR_UNSAFE_CARD"]
                payload.update(left=current_left.model_dump(mode="json"),
                               right=current_right.model_dump(mode="json"),
                               evidence=[item.model_dump(mode="json") for item in score.evidence],
                               confidence=str(score.confidence))
                raise RevisionConflict("candidate changed or violates merge safety")
            record = MergeUndoRecord(operation_id=merge_id, left_before=current_left,
                                     right_before=current_right, created_at=now)
            with self.store._write() as db:
                if self.store.has_pending_merge(db, *refs):
                    payload["reasons"] = ["JOURNAL_OPERATION_PENDING"]
                    raise RevisionConflict("another merge or rollback is pending for these cards")
                db.execute("""INSERT INTO merge_undo_journal
                    (operation_id,created_at,snapshot_json,status,details_json) VALUES (?,?,?,?,?)""",
                           (merge_id, _timestamp(now), record.model_dump_json(), "PREPARED",
                            json.dumps({"edge_id": edge, "snapshots": snapshots})))
                self.store.suppress(db, refs, datetime.now(UTC))
            prepared = True
            result = self.crm.merge(*refs)
            if result == "CONFLICT":
                payload["reasons"] = ["B24_MERGE_CONFLICT"]
                operation_status = "CONFLICT"
            else:
                status = operation_status = "MERGED"
            response["merge_id"] = merge_id
        except RevisionConflict:
            raise
        except Exception:
            status = "RECONCILIATION_REQUIRED" if prepared else "MANUAL_REVIEW"
            operation_status = "UNKNOWN"
            payload["reasons"] = ["B24_MERGE_UNCERTAIN" if prepared else "B24_SNAPSHOT_FAILED"]
            raise BitrixError("merge execution failed") from None
        finally:
            at = datetime.now(UTC)
            with self.store._write() as db:
                db.execute("UPDATE g1_cases SET status=?,payload=? WHERE edge_id=?",
                           (status, json.dumps(payload), edge))
                if prepared:
                    db.execute("UPDATE merge_undo_journal SET status=? WHERE operation_id=?",
                               (operation_status, merge_id))
                    if status == "MERGED":
                        self.store.suppress(db, refs, at)
                    self._audit(db, merge_id, operation_status, at, decision=(
                        'AUTO_MERGE' if automatic and status == 'MERGED' else status
                    ))
        if operation_status == "CONFLICT":
            try:
                self.crm.notify_conflict(left)
            except BitrixError:
                response["notification_status"] = "FAILED"
        return {**response, "status": status, "reasons": payload["reasons"]}

    def rollback(self, merge_id: str, revision: int) -> dict[str, str]:
        """Restore a completed emulator operation with exclusive journal ownership."""
        if self.restore is None:
            raise RevisionConflict("cloud rollback requires operator reconciliation")
        with self.lock:
            with self.store._write() as db:
                row = db.execute("""UPDATE merge_undo_journal SET status='ROLLING_BACK',revision=revision+1
                    WHERE operation_id=? AND revision=? AND status='MERGED' RETURNING snapshot_json,details_json""",
                                 (merge_id, revision)).fetchone()
                if row is None:
                    raise RevisionConflict("merge is unavailable for rollback")
            record = MergeUndoRecord.model_validate_json(row[0])
            details = json.loads(row[1])
            status = "ROLLBACK_UNKNOWN"
            try:
                self.restore(record.left_before.entity_type.value.lower(), details["snapshots"])
                status = "ROLLED_BACK"
            except BitrixError:
                status = "ROLLBACK_CONFLICT"
                raise RevisionConflict("records changed or rollback delta is unavailable") from None
            finally:
                at = datetime.now(UTC)
                with self.store._write() as db:
                    db.execute("UPDATE merge_undo_journal SET status=? WHERE operation_id=?",
                               (status, merge_id))
                    if status == "ROLLED_BACK":
                        self.store.suppress(db, [record.left_before.ref(), record.right_before.ref()], at)
                        db.execute("UPDATE g1_cases SET status=?,revision=revision+1 WHERE edge_id=?",
                                   (status, details["edge_id"]))
                    self._audit(db, merge_id, status, at)
        return {"merge_id": merge_id, "status": status}

    def _audit(
        self, db: Connection, merge_id: str, status: str, at: datetime, *, decision: str | None = None,
    ) -> None:
        self.store._record_outcome(db, at, {
            "module": "G1", "merge_id": merge_id, "status": status, "decision": decision or status,
        })





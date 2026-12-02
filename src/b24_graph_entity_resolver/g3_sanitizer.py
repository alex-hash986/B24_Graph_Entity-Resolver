"""G3 cursor scan, duplicate planning and journaled batch execution."""

import json
from collections import defaultdict
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from itertools import combinations
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from .b24_client import TYPE_IDS, BitrixClient, CardNotFound, project
from .contracts import (
    Contract,
    EntityCard,
    EntityRef,
    EntityType,
    EvidenceQuote,
    HygienePolicy,
    MergeDecision,
    MergeUndoRecord,
    ResolverPolicy,
    Signal,
)
from .g2_cartographer import HoldingGraph
from .scorer import DeterministicScorer, MergeSafetyGuard
from .storage import SQLiteStore, _timestamp, transition

KINDS = (EntityType.CONTACT, EntityType.COMPANY, EntityType.LEAD)
CENT = Decimal("0.01")
Decision = Literal["AUTO_MERGE", "MANUAL_REVIEW", "B24_MERGE_CONFLICT"]


class DuplicateEvidence(Contract):
    left_id: str
    right_id: str
    quotes: tuple[EvidenceQuote, ...]


class DuplicateCluster(Contract):
    cluster_id: str
    entity_type: EntityType
    master_id: str
    slave_ids: tuple[str, ...]
    confidence: Decimal
    decision: Decision
    merged_slaves: int = 0
    reasons: tuple[str, ...] = ()
    evidence: tuple[DuplicateEvidence, ...] = ()


class HygieneMetrics(Contract):
    total_entities: int
    duplicate_slaves: int
    hygiene_index_pct: Decimal


class HygieneROI(Contract):
    manager_hours_month: Decimal
    supervisor_hours_month: Decimal
    labor_savings_rub_month: Decimal
    potential_seats: int
    license_savings_rub_month: Decimal


def hygiene_metrics(total: int, duplicates: int) -> HygieneMetrics:
    """Measure the share of unique records in the current population."""
    if not 0 <= duplicates <= total:
        raise ValueError("duplicate count must be between zero and total")
    index = Decimal(total - duplicates) * 100 / Decimal(total) if total else Decimal(100)
    return HygieneMetrics(total_entities=total, duplicate_slaves=duplicates,
                          hygiene_index_pct=index.quantize(CENT, ROUND_HALF_UP))


def forecast_roi(duplicates: int, policy: HygienePolicy) -> HygieneROI:
    """Estimate capacity and monthly savings using exact policy rates."""
    if duplicates < 0:
        raise ValueError("duplicate count must be nonnegative")
    manager_minutes = duplicates * policy.manager_minutes_per_duplicate
    supervisor_minutes = duplicates * policy.supervisor_minutes_per_duplicate
    labor_minutes = (manager_minutes * policy.manager_hourly_rub
                     + supervisor_minutes * policy.supervisor_hourly_rub)
    seats = int(manager_minutes // (policy.monthly_hours_per_seat * 60))
    return HygieneROI(
        manager_hours_month=(manager_minutes / 60).quantize(CENT, ROUND_HALF_UP),
        supervisor_hours_month=(supervisor_minutes / 60).quantize(CENT, ROUND_HALF_UP),
        labor_savings_rub_month=(labor_minutes / 60).quantize(CENT, ROUND_HALF_UP), potential_seats=seats,
        license_savings_rub_month=(seats * policy.monthly_license_rub).quantize(CENT, ROUND_HALF_UP),
    )


def _completeness(card: EntityCard) -> int:
    return sum(bool(item) for item in (
        card.full_name, card.company_name, card.responsible_id, card.requisites.inn,
        card.requisites.kpp, card.inquiry_text,
    )) + len(set(card.contacts.phones)) + len(set(card.contacts.emails)) + len(
        set(card.contacts.messengers))


def cluster_cards(
    cards: list[EntityCard], policy: ResolverPolicy, holdings: tuple[HoldingGraph, ...] = (),
    *, completeness: dict[tuple[EntityType, str], int] | None = None,
    g1_blocks: set[frozenset[str]] | None = None,
) -> tuple[DuplicateCluster, ...]:
    """Group the evidence graph and gate automatic merges across the whole component."""
    scorer, guard = DeterministicScorer(policy), MergeSafetyGuard(policy)
    ordered = sorted(cards, key=lambda card: (card.entity_type, int(card.entity_id)))
    company_groups = {company.company_id: graph.group_id for graph in holdings
                      for company in graph.companies}
    buckets: dict[tuple[EntityType, Signal, str], list[int]] = defaultdict(list)
    adjacency: dict[int, set[int]] = defaultdict(set)
    edges: dict[tuple[int, int], tuple[Decimal, tuple[EvidenceQuote, ...], bool]] = {}
    for right, card in enumerate(ordered):
        candidates: set[int] = set()
        for signal, value in scorer.candidate_keys(card):
            bucket = buckets[card.entity_type, signal, value]
            candidates.update(bucket)
            bucket.append(right)
        for left in sorted(candidates):
            score = scorer.score(ordered[left], card)
            if score.confidence >= policy.manual_review_threshold:
                verdict = guard.evaluate(ordered[left], card, score)
                edges[left, right] = (score.confidence, score.evidence,
                                      verdict.decision == MergeDecision.AUTO_MERGE)
                adjacency[left].add(right)
                adjacency[right].add(left)

    clusters = []
    visited: set[int] = set()
    for start in sorted(adjacency):
        if start in visited:
            continue
        component = {start}
        pending = [start]
        while pending:
            node = pending.pop()
            neighbors = adjacency[node] - component
            component.update(neighbors)
            pending.extend(neighbors)
        visited.update(component)
        members = sorted(component)
        master = min(members, key=lambda index: (
            -(completeness or {}).get((ordered[index].entity_type, ordered[index].entity_id),
                                      _completeness(ordered[index])), index))
        kind = ordered[master].entity_type
        groups = [company_groups[ordered[i].entity_id] for i in members
                  if kind == EntityType.COMPANY and ordered[i].entity_id in company_groups]
        reasons = {reason for left, right in combinations(members, 2)
                   for reason in guard.blocking_conflicts(ordered[left], ordered[right])}
        if g1_blocks and any(
            frozenset((transition(ordered[left]), transition(ordered[right]))) in g1_blocks
            for left, right in combinations(members, 2)
        ):
            reasons.add("G1_REVIEW_REQUIRED")
        if len(groups) != len(set(groups)):
            reasons.add("G2_HOLDING_RELATION")
        # A connected tree of eligible edges can justify a transitive automatic merge.
        reachable = {master}
        traversal = [master]
        for node in traversal:
            for neighbor in sorted(adjacency[node] - reachable):
                if edges[min(node, neighbor), max(node, neighbor)][2]:
                    reachable.add(neighbor)
                    traversal.append(neighbor)
        if reachable != component:
            reasons.add("INSUFFICIENT_AUTO_MERGE_EVIDENCE")
        pairs = sorted((left, right) for left in members for right in adjacency[left] if left < right)
        tree_confidence = max(edges[pair][0] for pair in pairs)
        # The strongest bottleneck across all members is the cluster confidence.
        for threshold in sorted({edges[pair][0] for pair in pairs}, reverse=True):
            seen = {master}
            queue = [master]
            for node in queue:
                for neighbor in sorted(adjacency[node] - seen):
                    if edges[min(node, neighbor), max(node, neighbor)][0] >= threshold:
                        seen.add(neighbor)
                        queue.append(neighbor)
            if seen == component:
                tree_confidence = threshold
                break
        clusters.append(DuplicateCluster(
            cluster_id=f"{kind}:{ordered[start].entity_id}", entity_type=kind,
            master_id=ordered[master].entity_id,
            slave_ids=tuple(ordered[i].entity_id for i in (members if reasons else traversal)
                            if i != master),
            confidence=tree_confidence, decision="MANUAL_REVIEW" if reasons else "AUTO_MERGE",
            reasons=tuple(sorted(reasons)),
            evidence=tuple(DuplicateEvidence(left_id=ordered[left].entity_id,
                                             right_id=ordered[right].entity_id,
                                             quotes=edges[left, right][1])
                           for left, right in pairs),
        ))
    return tuple(clusters)


class G3Sanitizer:
    """Run a read-only audit or apply its eligible merges with durable snapshots."""

    def __init__(self, store: SQLiteStore, crm: BitrixClient, policy: ResolverPolicy) -> None:
        self.store, self.crm, self.policy = store, crm, policy

    def scan(self) -> tuple[list[EntityCard], dict[tuple[EntityType, str], int]]:
        """Read all legacy CRM types and their associated tax data."""
        requests: dict[str, tuple[str, dict[str, Any]]] = {
            kind.value: (f"crm.{kind.value.lower()}.list", {
                f"select[{index}]": field for index, field in enumerate(
                    ("*", "UF_*", "PHONE", "EMAIL", "IM", "WEB"))
            }) for kind in KINDS
        }
        requests.update({f"req_{kind.value}": ("crm.requisite.list", {
            "filter[ENTITY_TYPE_ID]": TYPE_IDS[kind],
        }) for kind in (EntityType.CONTACT, EntityType.COMPANY)})
        streams = self.crm.cursor_scan(requests)
        cards = []
        counts = {}
        for kind in KINDS:
            requisites: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for row in streams.get(f"req_{kind.value}", []):
                requisites[str(row["ENTITY_ID"])].append(row)
            for row in streams[kind.value]:
                ref = EntityRef(entity_type=kind, entity_id=str(row["ID"]))
                cards.append(project(ref, {"card": row, "requisites": requisites[ref.entity_id]}))
                counts[kind, ref.entity_id] = sum(
                    value not in (None, "", [], {}, "N", "0", 0)
                    for key, value in row.items()
                    if key != "ID" and not key.startswith(("DATE_", "HAS_"))
                )
        return cards, counts

    def run(self, report_out: Path, *, apply: bool = False) -> dict[str, Any]:
        """Persist progress and publish the workbook atomically on completion."""
        if report_out.suffix.lower() != ".xlsx":
            raise ValueError("report path must end in .xlsx")
        report_out.parent.mkdir(parents=True, exist_ok=True)
        with self.store.exclusive_compensation():
            return self._run(report_out, apply)

    def _run(self, report_out: Path, apply: bool) -> dict[str, Any]:
        from .g3_report import write_report

        run_id, now = str(uuid4()), datetime.now(UTC)
        summary: dict[str, Any] = {"batch_run_id": run_id, "created_at": _timestamp(now),
                                   "dry_run": not apply, "status": "RUNNING", "merged": 0,
                                   "manual_review": 0, "conflicts": 0, "conflict_clusters": []}
        self.store.save_hygiene_run(run_id, now, json.dumps(summary))
        try:
            cards, counts = self.scan()
            baseline = {(card.entity_type, card.entity_id): card for card in cards}
            holdings = tuple(HoldingGraph.model_validate_json(payload)
                             for payload in self.store.holding_payloads())
            clusters = list(cluster_cards(
                cards, self.policy, holdings, completeness=counts,
                g1_blocks=self.store.blocked_g1_pairs(),
            ))
            duplicate_count = sum(len(cluster.slave_ids) for cluster in clusters)
            eligible = sum(len(cluster.slave_ids) for cluster in clusters
                           if cluster.decision == "AUTO_MERGE")
            if apply:
                for index, cluster in enumerate(clusters):
                    if cluster.decision == "AUTO_MERGE":
                        merged_before = summary["merged"]
                        try:
                            outcome = self._apply(run_id, cluster, baseline, summary)
                        except CardNotFound:
                            outcome = cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                                 "reasons": ("STALE_CARD",)})
                        clusters[index] = outcome.model_copy(update={
                            "merged_slaves": summary["merged"] - merged_before,
                        })
                        self.store.save_hygiene_run(run_id, now, json.dumps(summary))
            removed = summary["merged"] if apply else eligible
            before = hygiene_metrics(len(cards), duplicate_count)
            after = hygiene_metrics(len(cards) - removed, duplicate_count - removed)
            roi = forecast_roi(removed, self.policy.hygiene)
            summary.update(
                clusters=len(clusters), holdings=len(holdings),
                remaining_clusters=sum(
                    cluster.merged_slaves < len(cluster.slave_ids) if apply
                    else cluster.decision != "AUTO_MERGE" for cluster in clusters
                ),
                manual_review=sum(cluster.decision != "AUTO_MERGE" for cluster in clusters),
                before=before.model_dump(mode="json"), after=after.model_dump(mode="json"),
                roi=roi.model_dump(mode="json"),
            )
            write_report(report_out, summary, clusters, holdings, before, after, roi)
            summary.update(status="COMPLETED", report_out=str(report_out.resolve()))
        except Exception:
            summary["status"] = "FAILED"
            raise
        finally:
            self.store.save_hygiene_run(run_id, now, json.dumps(summary), outcome={
                "module": "G3", "decision": summary["status"], "batch_run_id": run_id,
                "dry_run": not apply, "merged": summary["merged"], "conflicts": summary["conflicts"],
                "manual_review": summary["manual_review"],
            })
        return summary

    def _apply(
        self, run_id: str, cluster: DuplicateCluster,
        baseline: dict[tuple[EntityType, str], EntityCard], summary: dict[str, Any],
    ) -> DuplicateCluster:
        kind = cluster.entity_type
        refs = [EntityRef(entity_type=kind, entity_id=key)
                for key in (cluster.master_id, *cluster.slave_ids)]
        guard = MergeSafetyGuard(self.policy)
        master = refs[0]
        # Verify all cluster members before the first mutation, including transitive bridges.
        for ref in refs:
            snapshot = self.crm.merge_snapshot(ref)
            if not self._unchanged(ref, snapshot, baseline):
                return cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                  "reasons": ("STALE_CARD",)})
            if (ref != master and kind == EntityType.LEAD and snapshot["deals"]
                    and self.crm.lead_deal_readonly()):
                return cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                  "reasons": ("B24_LEAD_DEAL_READ_ONLY",)})
        for slave in refs[1:]:
            snapshots = [self.crm.merge_snapshot(ref) for ref in (master, slave)]
            if kind == EntityType.LEAD and snapshots[1]["deals"] and self.crm.lead_deal_readonly():
                return cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                  "reasons": ("B24_LEAD_DEAL_READ_ONLY",)})
            left, right = (project(ref, snapshot) for ref, snapshot in
                           zip((master, slave), snapshots, strict=True))
            reasons = guard.blocking_conflicts(left, right)
            if (not self._unchanged(slave, snapshots[1], baseline) or reasons
                    or slave == refs[1] and not self._unchanged(master, snapshots[0], baseline)):
                return cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                  "reasons": reasons or ("STALE_CARD",)})
            now, merge_id = datetime.now(UTC), str(uuid4())
            record = MergeUndoRecord(operation_id=merge_id, left_before=left, right_before=right,
                                     created_at=now)
            with self.store._write() as db:
                if self.store.has_pending_merge(db, master, slave):
                    return cluster.model_copy(update={"decision": "MANUAL_REVIEW",
                                                      "reasons": ("JOURNAL_OPERATION_PENDING",)})
                db.execute("""INSERT INTO merge_undo_journal
                    (operation_id,created_at,snapshot_json,status,details_json,batch_run_id)
                    VALUES (?,?,?,'PREPARED',?,?)""",
                           (merge_id, _timestamp(now), record.model_dump_json(),
                            json.dumps({"cluster_id": cluster.cluster_id, "snapshots": snapshots}),
                            run_id))
                self.store.suppress(db, [master, slave], now)
            status = "UNKNOWN"
            try:
                status = "MERGED" if self.crm.merge(master, slave) == "SUCCESS" else "CONFLICT"
            finally:
                with self.store._write() as db:
                    db.execute("UPDATE merge_undo_journal SET status=? WHERE operation_id=?",
                               (status, merge_id))
                    at = datetime.now(UTC)
                    if status == "MERGED":
                        self.store.suppress(db, [master, slave], at)
                    self.store._record_outcome(db, at, {
                        "module": "G3", "decision": {
                            "MERGED": "AUTO_MERGE", "CONFLICT": "MANUAL_REVIEW",
                        }.get(status, status), "status": status, "merge_id": merge_id,
                        "batch_run_id": run_id, "cluster_id": cluster.cluster_id,
                    })
            if status == "CONFLICT":
                summary["conflicts"] += 1
                summary["conflict_clusters"].append({
                    "cluster_id": cluster.cluster_id, "status": "MANUAL_REVIEW",
                    "reason": "B24_MERGE_CONFLICT", "merge_id": merge_id,
                })
                return cluster.model_copy(update={"decision": "B24_MERGE_CONFLICT",
                                                  "reasons": ("B24_MERGE_CONFLICT",)})
            summary["merged"] += 1
        return cluster

    @staticmethod
    def _unchanged(ref: EntityRef, snapshot: dict[str, Any],
                   baseline: dict[tuple[EntityType, str], EntityCard]) -> bool:
        scanned = baseline[ref.entity_type, ref.entity_id]
        return project(ref, {"card": snapshot["card"], "requisites": snapshot["requisites"]}) == scanned


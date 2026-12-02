"""Local SQLite WAL schema and atomic write operations."""

import json
import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypedDict
from uuid import uuid4

from .contracts import AuditRecord, EntityCard, EntityRef, FinOpsTelemetryRecord, MergeUndoRecord


def transition(ref: EntityRef) -> str:
    """Identify a CRM card in the suppression table."""
    return f"{ref.entity_type.value}:{ref.entity_id}"

_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS idempotency_keys (
        key TEXT PRIMARY KEY, claimed_at TEXT NOT NULL
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS suppressed_transitions (
        transition_key TEXT PRIMARY KEY, expires_at TEXT NOT NULL
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS entity_nodes (
        entity_type TEXT NOT NULL CHECK (entity_type IN ('LEAD','CONTACT','COMPANY','DEAL')),
        entity_id TEXT NOT NULL, card_json TEXT NOT NULL CHECK (json_valid(card_json)),
        PRIMARY KEY (entity_type, entity_id)
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS entity_edges (
        left_type TEXT NOT NULL, left_id TEXT NOT NULL,
        right_type TEXT NOT NULL, right_id TEXT NOT NULL, relation TEXT NOT NULL,
        PRIMARY KEY (left_type, left_id, right_type, right_id, relation),
        FOREIGN KEY (left_type, left_id) REFERENCES entity_nodes (entity_type, entity_id),
        FOREIGN KEY (right_type, right_id) REFERENCES entity_nodes (entity_type, entity_id)
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS merge_undo_journal (
        operation_id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
        snapshot_json TEXT NOT NULL CHECK (json_valid(snapshot_json))
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS transaction_telemetry (
        transaction_id TEXT PRIMARY KEY, occurred_at TEXT NOT NULL,
        duration_ms INTEGER NOT NULL CHECK (duration_ms >= 0),
        tokens_in INTEGER NOT NULL CHECK (tokens_in >= 0),
        tokens_out INTEGER NOT NULL CHECK (tokens_out >= 0), cost_rub TEXT
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS audit_log (
        transaction_id TEXT PRIMARY KEY, occurred_at TEXT NOT NULL,
        outcome_json TEXT NOT NULL CHECK (json_valid(outcome_json)),
        FOREIGN KEY (transaction_id) REFERENCES transaction_telemetry (transaction_id)
    ) STRICT""",
)


def _timestamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


class AuditInspection(TypedDict):
    """Rows exposed by the local audit reader."""

    audit_log: list[dict[str, Any]]
    entity_edges: list[dict[str, Any]]
    merge_undo_journal: list[dict[str, Any]]
    suppressed_transitions: list[dict[str, Any]]
    transaction_telemetry: list[dict[str, Any]]


class SQLiteStore:
    """Access a file database dedicated to one Bitrix24 portal."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Open a configured connection and close it on exit."""
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            connection.execute("PRAGMA busy_timeout=5000")
            connection.execute("PRAGMA foreign_keys=ON")
            row = connection.execute("PRAGMA journal_mode=WAL").fetchone()
            if row is None or row[0] != "wal":
                raise sqlite3.OperationalError("database requires SQLite WAL mode")
            yield connection

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with self.connect() as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            yield connection

    def initialize(self) -> None:
        """Create all Stage 01 tables in one transaction."""
        with self._write() as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            connection.execute("""CREATE TABLE IF NOT EXISTS g3_runs (
                batch_run_id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
                payload TEXT NOT NULL CHECK(json_valid(payload))) STRICT""")
            for table, column, definition in (
                ("merge_undo_journal", "status", "TEXT NOT NULL DEFAULT 'PREPARED'"),
                ("merge_undo_journal", "details_json", "TEXT"),
                ("merge_undo_journal", "revision", "INTEGER NOT NULL DEFAULT 1"),
                ("merge_undo_journal", "batch_run_id", "TEXT REFERENCES g3_runs(batch_run_id)"),
                ("merge_undo_journal", "restored_b24_id", "TEXT"),
                ("merge_undo_journal", "rolled_back_at", "TEXT"),
                ("merge_undo_journal", "restore_requested", "INTEGER NOT NULL DEFAULT 0"),
                ("transaction_telemetry", "prompt_sha256", "TEXT"),
                ("transaction_telemetry", "model", "TEXT"),
                ("transaction_telemetry", "outcome", "TEXT"),
            ):
                if not any(row[1] == column for row in connection.execute(f"PRAGMA table_info({table})")):
                    connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
            connection.execute("""CREATE TABLE IF NOT EXISTS g1_cases (
                edge_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, status TEXT NOT NULL,
                payload TEXT NOT NULL CHECK(json_valid(payload))) STRICT""")

            connection.execute("""CREATE TABLE IF NOT EXISTS g2_holdings (
                group_id TEXT PRIMARY KEY, payload TEXT NOT NULL CHECK(json_valid(payload))
            ) STRICT""")
            connection.execute("""CREATE TABLE IF NOT EXISTS g2_company_snapshots (
                operation_id TEXT PRIMARY KEY, company_id TEXT NOT NULL, created_at TEXT NOT NULL,
                payload TEXT NOT NULL CHECK(json_valid(payload))
            ) STRICT""")

    @contextmanager
    def exclusive_compensation(self) -> Iterator[None]:
        """Serialize batch writes and compensations across processes for this portal."""
        lock_path = self.path.resolve().with_suffix(self.path.suffix + ".g3-lock.sqlite3")
        with closing(sqlite3.connect(lock_path, timeout=0, isolation_level=None)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            try:
                yield
            finally:
                lock.rollback()

    def save_hygiene_run(
        self, run_id: str, at: datetime, payload: str, *, outcome: dict[str, object] | None = None,
    ) -> None:
        """Persist a run summary without source quotes or card snapshots."""
        with self._write() as db:
            db.execute("""INSERT INTO g3_runs VALUES (?,?,?)
                ON CONFLICT(batch_run_id) DO UPDATE SET payload=excluded.payload""",
                       (run_id, _timestamp(at), payload))
            if outcome is not None:
                self._record_outcome(db, datetime.now(UTC), outcome)

    def latest_hygiene_run(self) -> dict[str, Any] | None:
        """Read the latest started batch and its recorded progress."""
        with self.connect() as db:
            row = db.execute("SELECT payload FROM g3_runs ORDER BY created_at DESC LIMIT 1").fetchone()
        if row is None:
            return None
        result: dict[str, Any] = json.loads(row[0])
        return result

    def save_graph_node(self, card: EntityCard) -> None:
        """Upsert a card accepted into the cleaned node set."""
        with self._write() as db:
            db.execute("""INSERT INTO entity_nodes VALUES (?,?,?)
                ON CONFLICT(entity_type,entity_id) DO UPDATE SET card_json=excluded.card_json""",
                       (card.entity_type, card.entity_id, card.model_dump_json()))

    def graph_nodes(self) -> tuple[EntityCard, ...]:
        """Read the ordered company and contact inputs for G2."""
        with self.connect() as db:
            return tuple(EntityCard.model_validate_json(payload) for (payload,) in db.execute(
                "SELECT card_json FROM entity_nodes WHERE entity_type IN ('COMPANY','CONTACT') "
                "ORDER BY entity_type,entity_id",
            ))

    def save_holdings(
        self, records: list[tuple[str, str]], edges: tuple[tuple[str, str, str], ...] = (),
    ) -> None:
        """Replace the published G2 read model atomically."""
        with self._write() as db:
            db.execute("DELETE FROM g2_holdings")
            db.executemany("INSERT INTO g2_holdings VALUES (?,?)", records)
            db.execute("DELETE FROM entity_edges WHERE left_type='COMPANY' AND right_type='COMPANY' "
                       "AND relation LIKE 'G2:%'")
            db.executemany("INSERT OR IGNORE INTO entity_edges VALUES ('COMPANY',?,'COMPANY',?,?)",
                           [(source, target, f"G2:{relation}") for source, target, relation in edges])
            self._record_outcome(db, datetime.now(UTC), {
                "module": "G2", "decision": "PUBLISHED", "holdings": len(records),
                "edges": len(edges),
            })

    def inspect_audit(
        self, *, limit: int = 20, module: str | None = None, decision: str | None = None,
        at: datetime | None = None,
    ) -> AuditInspection:
        """Read bounded audit and context from one consistent, read-only SQLite snapshot."""
        if limit < 1:
            raise ValueError("audit limit must be positive")
        filters: list[str] = []
        params: list[str | int] = []
        if module is not None:
            filters.append("""coalesce(json_extract(outcome_json,'$.module'),
                CASE WHEN json_type(outcome_json,'$.merge_id') IS NOT NULL
                  OR json_type(outcome_json,'$.verdict') IS NOT NULL THEN 'G1' END)=?""")
            params.append(module)
        if decision is not None:
            filters.append("""? IN (
                upper(json_extract(outcome_json,'$.decision')),
                upper(json_extract(outcome_json,'$.verdict.decision')),
                upper(json_extract(outcome_json,'$.status')))""")
            params.append(decision.upper())
        where = " WHERE " + " AND ".join(filters) if filters else ""
        now = _timestamp(at or datetime.now(UTC))
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro",
                                     uri=True, isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=5000")
            db.execute("BEGIN")
            audit = []
            for row in db.execute("SELECT * FROM audit_log" + where
                                  + " ORDER BY occurred_at DESC,rowid DESC LIMIT ?", (*params, limit)):
                item = dict(row)
                item["outcome"] = json.loads(item.pop("outcome_json"))
                audit.append(item)
            return {
                "audit_log": audit,
                "entity_edges": [dict(row) for row in db.execute(
                    "SELECT * FROM entity_edges ORDER BY left_type,left_id,right_type,right_id,relation LIMIT ?",
                    (limit,),
                )],
                "merge_undo_journal": [dict(row) for row in db.execute(
                    """SELECT operation_id,created_at,status,revision,batch_run_id,restored_b24_id,
                       rolled_back_at,restore_requested FROM merge_undo_journal
                       ORDER BY created_at DESC,rowid DESC LIMIT ?""", (limit,),
                )],
                "suppressed_transitions": [dict(row) for row in db.execute(
                    """SELECT * FROM suppressed_transitions WHERE expires_at>?
                       ORDER BY expires_at DESC,transition_key LIMIT ?""", (now, limit),
                )],
                "transaction_telemetry": [dict(row) for row in db.execute(
                    "SELECT * FROM transaction_telemetry ORDER BY occurred_at DESC,rowid DESC LIMIT ?",
                    (limit,),
                )],
            }

    def _record_outcome(
        self, db: sqlite3.Connection, at: datetime, outcome: dict[str, object],
    ) -> None:
        txn = str(uuid4())
        self._insert_telemetry(db, FinOpsTelemetryRecord(
            transaction_id=txn, occurred_at=at, duration_ms=0,
        ))
        db.execute("INSERT INTO audit_log VALUES (?,?,?)",
                   (txn, _timestamp(at), json.dumps(outcome)))

    def blocked_g1_pairs(self) -> set[frozenset[str]]:
        """Read unresolved and rejected G1 pairs without loading their quoted evidence."""
        with self.connect() as db:
            return {frozenset((left, right)) for left, right in db.execute("""
                SELECT json_extract(payload,'$.left.entity_type') || ':' ||
                       json_extract(payload,'$.left.entity_id'),
                       json_extract(payload,'$.right.entity_type') || ':' ||
                       json_extract(payload,'$.right.entity_id')
                FROM g1_cases WHERE status IN
                    ('MANUAL_REVIEW','REJECTED','EXECUTING','RECONCILIATION_REQUIRED')
            """)}

    def holding_payloads(self) -> tuple[str, ...]:
        """Read published graph payloads in stable order."""
        with self.connect() as db:
            return tuple(row[0] for row in db.execute(
                "SELECT payload FROM g2_holdings ORDER BY group_id",
            ))

    @staticmethod
    def suppress(db: sqlite3.Connection, refs: list[EntityRef], now: datetime) -> None:
        """Refresh suppression windows inside the caller's transaction."""
        expiry = _timestamp(now + timedelta(seconds=30))
        db.executemany("""INSERT INTO suppressed_transitions VALUES (?,?)
            ON CONFLICT(transition_key) DO UPDATE SET expires_at=max(expires_at,excluded.expires_at)""",
                       [(transition(ref), expiry) for ref in refs])

    @staticmethod
    def has_pending_merge(db: sqlite3.Connection, master: EntityRef, slave: EntityRef) -> bool:
        """Check for overlapping uncertain or in-flight REST work in a write transaction."""
        ids = (master.entity_id, slave.entity_id)
        return db.execute("""SELECT 1 FROM merge_undo_journal WHERE details_json IS NOT NULL
            AND status IN ('PREPARED','UNKNOWN','ROLLING_BACK','ROLLBACK_UNKNOWN','COMPENSATING')
            AND json_extract(snapshot_json,'$.left_before.entity_type')=?
            AND (json_extract(snapshot_json,'$.left_before.entity_id') IN (?,?)
                OR json_extract(snapshot_json,'$.right_before.entity_id') IN (?,?)
                OR restored_b24_id IN (?,?)) LIMIT 1""", (master.entity_type, *ids, *ids, *ids)
        ).fetchone() is not None

    def is_compensating_card(self, ref: EntityRef, comments: str) -> bool:
        """Recognize an add webhook received before the replacement ID is recorded."""
        markers = re.findall(r"\[RESTORED_FROM_UNDO_([0-9a-f-]{36})\]", comments)
        if not markers:
            return False
        with self.connect() as db:
            return any(db.execute("""SELECT 1 FROM merge_undo_journal
                WHERE operation_id=? AND restore_requested=1
                AND status IN ('COMPENSATING','ROLLBACK_UNKNOWN')
                AND (restored_b24_id IS NULL OR restored_b24_id=?)
                AND json_extract(snapshot_json,'$.right_before.entity_type')=?""",
                (merge_id, ref.entity_id, ref.entity_type)).fetchone() for merge_id in markers)

    def prepare_group_update(self, ref: EntityRef, before: dict[str, Any]) -> None:
        """Atomically record the original group fields and suppress CRM events."""
        now = datetime.now(UTC)
        with self._write() as db:
            db.execute("INSERT INTO g2_company_snapshots VALUES (?,?,?,?)",
                       (str(uuid4()), ref.entity_id, _timestamp(now), json.dumps(before)))
            self.suppress(db, [ref], now)

    def claim_group_publication(self, key: str, head: EntityRef) -> bool:
        """Claim a timeline publication and suppress events before the REST call."""
        now = datetime.now(UTC)
        with self._write() as db:
            claimed = self._claim_idempotency(db, key, now)
            if claimed:
                self.suppress(db, [head], now)
            return claimed

    def claim_idempotency(self, key: str, at: datetime) -> bool:
        """Atomically claim a key once."""
        with self._write() as db:
            return self._claim_idempotency(db, key, at)

    @staticmethod
    def _claim_idempotency(db: sqlite3.Connection, key: str, at: datetime) -> bool:
        return db.execute(
            "INSERT INTO idempotency_keys VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
            (key, _timestamp(at)),
        ).rowcount == 1

    def try_suppress_transition(self, key: str, now: datetime, expires_at: datetime) -> bool:
        """Acquire a suppression window if no active window exists."""
        start, end = _timestamp(now), _timestamp(expires_at)
        if end <= start:
            raise ValueError("suppression expiry must be after now")
        with self._write() as connection:
            return connection.execute(
                """INSERT INTO suppressed_transitions VALUES (?, ?)
                   ON CONFLICT(transition_key) DO UPDATE SET expires_at = excluded.expires_at
                   WHERE suppressed_transitions.expires_at <= ?""",
                (key, end, start),
            ).rowcount == 1

    def is_suppressed(self, key: str, at: datetime) -> bool:
        """Return whether the suppression window remains active."""
        with self.connect() as connection:
            return connection.execute(
                """SELECT 1 FROM suppressed_transitions
                   WHERE transition_key = ? AND expires_at > ?""",
                (key, _timestamp(at)),
            ).fetchone() is not None

    def save_merge_snapshot(self, record: MergeUndoRecord) -> None:
        """Save an immutable snapshot of both cards before a merge."""
        with self._write() as connection:
            connection.execute(
                "INSERT INTO merge_undo_journal(operation_id,created_at,snapshot_json) VALUES (?, ?, ?)",
                (record.operation_id, _timestamp(record.created_at), record.model_dump_json()),
            )

    def get_merge_snapshot(self, operation_id: str) -> MergeUndoRecord | None:
        """Read and validate a previously stored snapshot."""
        with self.connect() as connection:
            row = connection.execute(
                "SELECT snapshot_json FROM merge_undo_journal WHERE operation_id = ?",
                (operation_id,),
            ).fetchone()
        return None if row is None else MergeUndoRecord.model_validate_json(row[0])

    @staticmethod
    def _insert_telemetry(connection: sqlite3.Connection, record: FinOpsTelemetryRecord) -> None:
        connection.execute(
            "INSERT INTO transaction_telemetry "
            "(transaction_id,occurred_at,duration_ms,tokens_in,tokens_out,cost_rub) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                record.transaction_id, _timestamp(record.occurred_at), record.duration_ms,
                record.tokens_in, record.tokens_out,
                None if record.cost_rub is None else str(record.cost_rub),
            ),
        )

    def record_telemetry(self, record: FinOpsTelemetryRecord) -> None:
        """Persist standalone transaction telemetry."""
        with self._write() as connection:
            self._insert_telemetry(connection, record)

    def record_evaluation(self, audit: AuditRecord, telemetry: FinOpsTelemetryRecord) -> None:
        """Commit the audit and telemetry together or roll back both."""
        if audit.transaction_id != telemetry.transaction_id:
            raise ValueError("audit and telemetry must reference the same transaction")
        with self._write() as connection:
            self._insert_telemetry(connection, telemetry)
            connection.execute(
                "INSERT INTO audit_log VALUES (?, ?, ?)",
                (audit.transaction_id, _timestamp(audit.occurred_at), audit.model_dump_json()),
            )




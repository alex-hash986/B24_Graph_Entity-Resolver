"""Integration tests for SQLite storage and the installed command's dispatch."""

import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from b24_graph_entity_resolver.contracts import EntityCard, EntityType, MergeUndoRecord
from b24_graph_entity_resolver.storage import SQLiteStore

POLICIES = Path(__file__).resolve().parents[1] / "policies"


def test_sqlite_windows_and_snapshot(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "resolver.sqlite")
    store.initialize()
    store.initialize()
    with store.connect() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert conn.execute("PRAGMA foreign_keys").fetchone() == (1,)
        assert conn.execute("PRAGMA busy_timeout").fetchone() == (5000,)
        assert conn.execute(
            "SELECT count(*) FROM pragma_table_list WHERE strict = 1"
        ).fetchone() == (11,)
    now = datetime(2026, 12, 2, tzinfo=UTC)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(lambda _: store.claim_idempotency("event", now), range(8))) == 1
    end = now + timedelta(seconds=1)
    assert store.try_suppress_transition("event", now, end)
    assert not store.try_suppress_transition("event", now, end + timedelta(seconds=1))
    assert store.is_suppressed("event", now)
    assert not store.is_suppressed("event", end)
    assert store.try_suppress_transition("event", end, end + timedelta(seconds=1))
    record = MergeUndoRecord(
        operation_id="merge-1", created_at=now,
        left_before=EntityCard(entity_type=EntityType.CONTACT, entity_id="1"),
        right_before=EntityCard(entity_type=EntityType.CONTACT, entity_id="2"),
    )
    assert store.get_merge_snapshot(record.operation_id) is None
    store.save_merge_snapshot(record)
    with pytest.raises(sqlite3.IntegrityError):
        store.save_merge_snapshot(record)
    assert store.get_merge_snapshot(record.operation_id) == record


def _cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "b24_graph_entity_resolver.cli", *args],
        capture_output=True, text=True, check=False, timeout=15,
    )


def test_cli(tmp_path: Path) -> None:
    db = tmp_path / "resolver.sqlite"
    init = _cli("init-db", "--db", str(db))
    assert init.returncode == 0, init.stderr
    assert json.loads(init.stdout)["status"] == "initialized"
    valid = _cli("validate-policies", "--policies", str(POLICIES))
    assert valid.returncode == 0, valid.stderr
    assert json.loads(valid.stdout)["policies"] == ["default_resolver.yaml"]
    invalid = _cli("validate-policies", "--policies", str(tmp_path))
    assert invalid.returncode == 1
    assert "error" in json.loads(invalid.stderr)
    usage = _cli("init-db")
    assert usage.returncode == 2 and "error" in json.loads(usage.stderr)
    left, right = tmp_path / "left.json", tmp_path / "right.json"
    for path in (left, right):
        path.write_text(json.dumps({
            "entity_type": "CONTACT", "entity_id": path.stem,
            "contacts": {"phones": ["+79130000000"], "emails": ["team@example.org"]},
        }), encoding="utf-8")
    result = _cli(
        "evaluate-pair", "--left", str(left), "--right", str(right),
        "--policy", str(POLICIES / "default_resolver.yaml"), "--db", str(db),
    )
    assert result.returncode == 0, result.stderr
    output = json.loads(result.stdout)
    assert output["verdict"]["decision"] == "AUTO_MERGE"
    assert output["score"]["confidence"] == "0.9500"
    with SQLiteStore(db).connect() as conn:
        row = conn.execute(
            "SELECT outcome_json, cost_rub FROM audit_log JOIN transaction_telemetry "
            "USING (transaction_id) WHERE transaction_id = ?", (output["transaction_id"],),
        ).fetchone()
    assert row is not None
    assert json.loads(row[0])["verdict"] == output["verdict"]
    assert "team@example.org" not in row[0]
    assert row[1] == "0"



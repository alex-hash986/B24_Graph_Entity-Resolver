"""JSON command-line interface for the local resolver."""

import argparse
import json
import logging
import sqlite3
import sys
from datetime import UTC, datetime
from decimal import DecimalException
from pathlib import Path
from time import monotonic_ns
from typing import Never
from uuid import uuid4

import yaml

from .b24_client import BitrixClient, BitrixError, BitrixHTTP
from .b24_probe import ProbeError, capture_fixtures, load_webhook
from .contracts import AuditRecord, EntityCard, FinOpsTelemetryRecord
from .emulator import Emulator
from .g2_cartographer import G2Cartographer
from .g3_rollback import MergeCompensator
from .g3_sanitizer import G3Sanitizer
from .policy import load_policy, validate_policies
from .replay import ReplayOverrides, replay_fixtures
from .scorer import DeterministicScorer, MergeSafetyGuard
from .storage import SQLiteStore


def _evaluate(left_path: Path, right_path: Path, policy_path: Path, db: Path) -> dict[str, object]:
    started = monotonic_ns()
    left = EntityCard.model_validate_json(left_path.read_bytes())
    right = EntityCard.model_validate_json(right_path.read_bytes())
    policy = load_policy(policy_path)
    score = DeterministicScorer(policy).score(left, right)
    verdict = MergeSafetyGuard(policy).evaluate(left, right, score)
    transaction_id = str(uuid4())
    occurred_at = datetime.now(UTC)
    audit = AuditRecord(
        transaction_id=transaction_id, occurred_at=occurred_at, left=left.ref(), right=right.ref(),
        confidence=score.confidence, verdict=verdict,
    )
    telemetry = FinOpsTelemetryRecord(
        transaction_id=transaction_id, occurred_at=occurred_at,
        duration_ms=(monotonic_ns() - started) // 1_000_000,
    )
    store = SQLiteStore(db)
    store.initialize()
    store.record_evaluation(audit, telemetry)
    return {
        "transaction_id": transaction_id,
        "score": score.model_dump(mode="json"),
        "verdict": verdict.model_dump(mode="json"),
    }


class JsonArgumentParser(argparse.ArgumentParser):
    """Use the CLI JSON error envelope for argument errors."""

    def error(self, message: str) -> Never:
        self.exit(2, json.dumps({"error": message}) + "\n")


def main(argv: list[str] | None = None) -> int:
    """Dispatch a command and emit JSON on success or failure."""
    parser = JsonArgumentParser(prog="b24-entity-resolver")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init-db")
    init.add_argument("--db", required=True, type=Path)
    validate = commands.add_parser("validate-policies")
    validate.add_argument("--policies", required=True, type=Path)
    evaluate = commands.add_parser("evaluate-pair")
    for flag in ("left", "right", "policy", "db"):
        evaluate.add_argument(f"--{flag}", required=True, type=Path)
    commands.add_parser("capture-fixtures", help="capture sanitized test-portal REST snapshots")

    replay = commands.add_parser("replay-fixtures")
    for flag in ("fixtures", "policy", "db"):
        replay.add_argument(f"--{flag}", required=True, type=Path)
    replay.add_argument("--judge", choices=("mock",), required=True)
    replay.add_argument("--overrides", help="inline JSON object or path to JSON file")
    inspect = commands.add_parser("inspect-audit")
    inspect.add_argument("--db", required=True, type=Path)
    inspect.add_argument("--limit", type=int, default=20)
    inspect.add_argument("--module", choices=("G1", "G2", "G3"))
    inspect.add_argument("--decision")

    serve = commands.add_parser("serve", help="run the G1 webhook and local review UI")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8051)
    serve.add_argument("--db", type=Path, default=Path("var/resolver.sqlite3"))
    serve.add_argument("--policy", type=Path, default=Path("policies/default_resolver.yaml"))
    serve.add_argument("--mode", choices=("emulator", "cloud"))
    serve.add_argument("--judge", choices=("mock", "llm"), default="mock")

    holdings = commands.add_parser("map-holdings")
    holdings.add_argument("--db", required=True, type=Path)
    holdings.add_argument("--mode", choices=("emulator", "cloud"), required=True)
    holdings.add_argument("--emulator-db", type=Path, default=Path("var/emulator.sqlite3"))
    holdings.add_argument("--invoice-stage", action="append", help="invoice-issued deal stage ID")
    holdings.add_argument("--dry-run", action="store_true")

    sanitize = commands.add_parser("sanitize-db")
    rollback = commands.add_parser("rollback-merge")
    reconcile = commands.add_parser("reconcile-merge")
    for command in (sanitize, rollback, reconcile):
        command.add_argument("--db", type=Path, required=True)
        command.add_argument("--mode", choices=("emulator", "cloud"), required=True)
        command.add_argument("--emulator-db", type=Path, default=Path("var/emulator.sqlite3"))
    sanitize.add_argument("--policy", type=Path, required=True)
    sanitize.add_argument("--report-out", type=Path, default=Path("var/entity_hygiene_report.xlsx"))
    execution = sanitize.add_mutually_exclusive_group()
    execution.add_argument("--dry-run", action="store_true")
    execution.add_argument("--apply", action="store_true")
    for command in (rollback, reconcile):
        command.add_argument("--merge-id", required=True)
    reconcile.add_argument("--outcome", choices=("merged", "not-merged", "restore-not-created", "resume-rollback"),
                           required=True)

    args = parser.parse_args(argv)
    if args.command == "capture-fixtures":
        logging_threshold = logging.root.manager.disable
        logging.disable(sys.maxsize)
        try:
            capture_fixtures(load_webhook())
        except ProbeError as exc:
            print(json.dumps({"error": str(exc)}), file=sys.stderr)
            return 1
        except (Exception, KeyboardInterrupt):
            print(json.dumps({"error": "Capture interrupted or failed"}), file=sys.stderr)
            return 1
        finally:
            logging.disable(logging_threshold)
        print(json.dumps({"status": "captured", "count": 4}))
        return 0
    result: dict[str, object]
    try:
        if args.command == "serve":
            import uvicorn

            from .web import build_app

            uvicorn.run(build_app(args.db, args.policy, args.mode, args.judge),
                        host=args.host, port=args.port, proxy_headers=False)
            return 0
        if args.command == "init-db":
            SQLiteStore(args.db).initialize()
            result = {"status": "initialized", "db": str(args.db)}
        elif args.command in {"map-holdings", "sanitize-db", "rollback-merge", "reconcile-merge"}:
            args.db.parent.mkdir(parents=True, exist_ok=True)
            store = SQLiteStore(args.db)
            store.initialize()
            if args.mode == "emulator":
                args.emulator_db.parent.mkdir(parents=True, exist_ok=True)
                crm = BitrixClient(Emulator(args.emulator_db))
            else:
                crm = BitrixClient(BitrixHTTP(load_webhook()))
            if args.command == "map-holdings":
                stages = frozenset(args.invoice_stage or ("INVOICE", "INVOICE_ISSUED"))
                graphs = G2Cartographer(store, crm, invoice_stages=stages).run(dry_run=args.dry_run)
                result = {"dry_run": args.dry_run, "holdings": [graph.cli_result() for graph in graphs]}
            elif args.command == "sanitize-db":
                result = G3Sanitizer(store, crm, load_policy(args.policy)).run(
                    args.report_out, apply=args.apply,
                )
            elif args.command == "rollback-merge":
                result = dict(MergeCompensator(store, crm).rollback(args.merge_id))
            else:
                compensator = MergeCompensator(store, crm)
                if args.outcome == "restore-not-created":
                    result = dict(compensator.reconcile_missing_restore(args.merge_id))
                elif args.outcome == "resume-rollback":
                    result = dict(compensator.rollback(args.merge_id))
                else:
                    result = dict(compensator.reconcile(args.merge_id, merged=args.outcome == "merged"))
        elif args.command == "replay-fixtures":
            raw = args.overrides
            if raw is not None and not raw.lstrip().startswith("{"):
                raw = Path(raw).read_text(encoding="utf-8")
            result = replay_fixtures(args.fixtures, args.policy, args.db,
                                     overrides=ReplayOverrides.model_validate_json(raw or "{}"))
        elif args.command == "inspect-audit":
            result = dict(SQLiteStore(args.db).inspect_audit(
                limit=args.limit, module=args.module, decision=args.decision,
            ))
        elif args.command == "validate-policies":
            result = {"status": "valid", "policies": validate_policies(args.policies)}
        else:
            result = _evaluate(args.left, args.right, args.policy, args.db)
    except (OSError, ValueError, KeyError, ProbeError, BitrixError, DecimalException, sqlite3.Error, yaml.YAMLError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())



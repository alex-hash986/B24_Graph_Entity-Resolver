"""Offline execution of sanitized Bitrix24 snapshots through the resolver modules."""

import json
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal

import httpx

from .b24_client import BitrixClient, project
from .contracts import Contract, EntityRef, EntityType
from .emulator import Emulator
from .g1_resolver import G1Resolver, WebhookEvent
from .g2_cartographer import G2Cartographer
from .g3_rollback import MergeCompensator
from .g3_sanitizer import G3Sanitizer
from .llm_gateway import Citation, Judgment, LLMGateway
from .policy import load_policy
from .storage import SQLiteStore

OFFLINE_KEY = b"offline-fixture-key"


class ReplayOverrides(Contract):
    """Pick a synthetic overlay on the sanitized snapshot."""

    scenario: Literal[
        "auto_merge", "inn_conflict", "b24_conflict", "hallucination", "budget_exceeded",
        "responsible_conflict", "timeout",
    ] = "auto_merge"


def _snapshot(directory: Path, name: str) -> dict[str, Any]:
    return dict(json.loads((directory / name).read_text(encoding="utf-8")))


def _clean(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _clean(item) for key, item in value.items()
                if not key.startswith("[REDACTED") and item != "[REDACTED]"}
    if isinstance(value, list):
        return [_clean(item) for item in value
                if not isinstance(item, dict) or item.get("VALUE") != "[REDACTED]"]
    return value


def _fixture_rows(fixtures: Path) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    lookup = _snapshot(fixtures, "01_batch_lookup.json")["response"]["result"]["result"]
    legal = _snapshot(fixtures, "03_requisites_and_addresses.json")["response"]["result"]["result"]
    event = _snapshot(fixtures, "04_event_subscriptions.json")["incoming_examples"]["payloads"][0]
    return lookup, legal, event


def _seed(emulator: Emulator, lookup: dict[str, Any], legal: dict[str, Any]) -> None:
    with emulator._write() as db:
        for key, resource, rows in (
            ("contacts", "crm.contact", lookup), ("companies", "crm.company", lookup),
            ("deals", "crm.deal", lookup), ("presets", "crm.requisite.preset", legal),
            ("requisites", "crm.requisite", legal), ("bankdetails", "crm.requisite.bankdetail", legal),
            ("addresses", "crm.address", legal),
        ):
            db.executemany("INSERT INTO records VALUES (?,?,?)", [
                (resource, int(row["ID"]), json.dumps(_clean(row))) for row in rows[key]
            ])


def replay_fixtures(
    fixtures: Path, policy_path: Path, db_path: Path, *,
    overrides: ReplayOverrides | None = None,
) -> dict[str, object]:
    """Run G1, G2, G3 and compensation using a fresh resolver database and local CRM."""
    scenario = (overrides or ReplayOverrides()).scenario
    policy = load_policy(policy_path)
    lookup, legal, event = _fixture_rows(fixtures)
    conflict = _snapshot(fixtures, "02_entity_merge_batch_probe.json")["steps"]["merge"]["response"]
    source = str(event["data"]["FIELDS"]["ID"])
    contacts = sorted((str(row["ID"]) for row in lookup["contacts"]), key=int)
    target = next((key for key in contacts if key != source), None)
    if source not in contacts or target is None or not lookup["companies"]:
        raise ValueError("replay fixtures require the event contact, a second contact and a company")
    if conflict["result"]["STATUS"] != "CONFLICT":
        raise ValueError("merge probe fixture must contain the recorded CONFLICT response")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    # Reserve the path exclusively so concurrent replays cannot share an audit database.
    db_path.touch(exist_ok=False)
    store = SQLiteStore(db_path)
    store.initialize()
    report = db_path.with_name(f"{db_path.stem}-artifacts") / "entity_hygiene_report.xlsx"
    with TemporaryDirectory(prefix="replay-", dir=db_path.parent) as work:
        emulator = Emulator(Path(work) / "crm.sqlite3")
        _seed(emulator, lookup, legal)
        for key in (source, target):
            fields: dict[str, Any] = {
                "NAME": "Replay", "LAST_NAME": "Contact",
                "PHONE": [{"VALUE": "0000000000"}],
                "EMAIL": [{"VALUE": "replay@example.invalid"}],
                "ASSIGNED_BY_ID": "2" if scenario == "responsible_conflict" and key == target else "1",
            }
            if scenario in {"hallucination", "budget_exceeded", "timeout"}:
                fields["COMMENTS"] = "Synthetic evidence"
            emulator("crm.contact.update", {"id": key, "fields": fields})
            if scenario == "inn_conflict":
                emulator("crm.requisite.add", {"fields": {
                    "ENTITY_TYPE_ID": "3", "ENTITY_ID": key,
                    "RQ_INN": "0000000001" if key == source else "0000000002",
                }})
        first_company = str(lookup["companies"][0]["ID"])
        second_company = str(emulator("crm.company.add", {"fields": {"TITLE": "Replay affiliate"}}))
        emulator("crm.contact.company.items.set", {"id": source, "items": [
            {"COMPANY_ID": first_company}, {"COMPANY_ID": second_company},
        ]})
        won = emulator("crm.deal.add", {"fields": {
            "COMPANY_ID": first_company, "CONTACT_ID": target, "STAGE_SEMANTIC_ID": "S",
            "OPPORTUNITY": "10.125", "CURRENCY_ID": "RUB",
        }})
        emulator("crm.deal.contact.items.set", {"id": won, "items": [
            {"CONTACT_ID": target, "IS_PRIMARY": "Y", "SORT": 10},
        ]})
        emulator("crm.deal.add", {"fields": {
            "COMPANY_ID": second_company, "CONTACT_ID": source, "STAGE_ID": "INVOICE",
            "OPEN_RECEIVABLES": "2.335", "CURRENCY_ID": "RUB",
        }})

        def rest(method: str, params: dict[str, Any]) -> Any:
            if method == "crm.entity.mergeBatch" and scenario == "b24_conflict":
                return conflict["result"]
            return emulator(method, params)

        def judge(_: dict[str, Any]) -> tuple[str, int, int]:
            if scenario == "budget_exceeded":
                raise AssertionError("budget guard must prevent the judge call")
            if scenario == "timeout":
                raise httpx.ReadTimeout("offline judge timeout")
            return Judgment(verdict="match", evidence=[Citation(
                source_field="full_name", source_quote="invented evidence",
                target_field="full_name", target_quote="Replay",
            )]).model_dump_json(), 20, 30

        crm = BitrixClient(rest)
        use_transport = scenario in {"hallucination", "budget_exceeded", "timeout"}
        gateway = LLMGateway(store, OFFLINE_KEY, Decimal("0.01" if scenario == "budget_exceeded" else "100"),
                             transport=judge if use_transport else None,
                             input_rate=Decimal("0.001"), output_rate=Decimal("0.001"))
        g1 = G1Resolver(store, crm, policy, gateway, OFFLINE_KEY)
        g1.handle(WebhookEvent(event=event["event"], entity_id=source, ts=str(event["ts"])))
        cases = [dict(status="MANUAL_REVIEW", confidence=case["confidence"], reasons=case["reasons"])
                 for case in g1.cases()]
        journal = g1.journal()
        for kind, rows in ((EntityType.COMPANY, emulator("crm.company.list", {})),
                           (EntityType.CONTACT, emulator("crm.contact.list", {}))):
            for row in rows:
                ref = EntityRef(entity_type=kind, entity_id=str(row["ID"]))
                store.save_graph_node(project(ref, crm.snapshot(ref)))
        graphs = G2Cartographer(store, crm).run()
        hygiene = G3Sanitizer(store, crm, policy).run(report)
        rollback: dict[str, str] | None = None
        for operation in journal:
            if operation["status"] == "MERGED":
                rollback = MergeCompensator(store, crm).rollback(operation["merge_id"])
                rollback.pop("merge_id")
                rollback["deal_contact_id"] = str(emulator("crm.deal.get", {"id": won})["CONTACT_ID"])
                rollback["deal_primary_contact_id"] = str(
                    emulator("crm.deal.contact.items.get", {"id": won})[0]["CONTACT_ID"]
                )
        return {
            "scenario": scenario, "g1": {"cases": cases, "operations": [x["status"] for x in journal]},
            "g2": [graph.cli_result() for graph in graphs],
            "g3": {key: value for key, value in hygiene.items()
                   if key not in {"batch_run_id", "created_at", "report_out"}},
            "rollback": rollback,
        }

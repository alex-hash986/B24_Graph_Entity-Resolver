"""Stage 06 offline regression matrix, from webhook ingress to compensation."""

import hmac
import json
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from fastapi.testclient import TestClient
from openpyxl import load_workbook

from b24_graph_entity_resolver.b24_client import (
    LIMITER,
    BitrixClient,
    BitrixError,
    BitrixHTTP,
    project,
)
from b24_graph_entity_resolver.cli import main
from b24_graph_entity_resolver.contracts import EntityRef, EntityType
from b24_graph_entity_resolver.emulator import Emulator
from b24_graph_entity_resolver.g1_resolver import G1Resolver
from b24_graph_entity_resolver.g2_cartographer import G2Cartographer
from b24_graph_entity_resolver.llm_gateway import Citation, Judgment, LLMGateway
from b24_graph_entity_resolver.policy import load_policy
from b24_graph_entity_resolver.storage import SQLiteStore
from b24_graph_entity_resolver.web import create_app

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "policies/default_resolver.yaml"
FIXTURES = ROOT / "fixtures/live_snapshots"
TOKEN = "synthetic-application-token"
KEY = b"synthetic-hmac-key"
HOOK = "/webhooks/bitrix24"
PORTAL = "https://offline.example.invalid"
SHEETS = ["Индекс чистоты базы", "Кластеры дублей", "B2B-группы", "Прогноз ROI и лицензий"]


class Portal:
    def __init__(self, tmp_path: Path) -> None:
        self.store = SQLiteStore(tmp_path / "resolver.sqlite3")
        self.store.initialize()
        self.emulator = Emulator(tmp_path / "crm.sqlite3")
        self.calls: list[str] = []
        self.faults: dict[str, list[tuple[int, dict[str, str]]]] = {}
        self.lost_responses: set[str] = set()

    def respond(self, req: httpx.Request) -> httpx.Response:
        method = req.url.path.rsplit("/", 1)[1].removesuffix(".json")
        self.calls.append(method)
        if self.faults.get(method):
            status, body = self.faults[method].pop(0)
            return httpx.Response(status, json=body)
        try:
            result = self.emulator(method, json.loads(req.content))
        except BitrixError:
            return httpx.Response(400, json={"error": "NOT_FOUND"})
        if method in self.lost_responses:
            self.lost_responses.remove(method)
            raise httpx.ReadTimeout("response lost after commit", request=req)
        return httpx.Response(200, json={"result": result})

    def pair(self, tag: str, *, strong: bool = True, conflict: bool = False,
             semantic: bool = False, distinct: bool = False) -> tuple[str, str]:
        ids = []
        for index in (0, 1):
            fields: dict[str, Any] = {
                "NAME": f"Synthetic {tag}",
                "ASSIGNED_BY_ID": "1",
                "PHONE": [{"VALUE": f"000000{tag}{index if distinct else 0}"}],
                "MERGE_CONFLICT": conflict,
            }
            if strong:
                suffix = index if distinct else 0
                fields["EMAIL"] = [{"VALUE": f"qa-{tag}-{suffix}@example.invalid"}]
            if semantic:
                fields["COMMENTS"] = "Real synthetic CRM note"
            ids.append(str(self.emulator("crm.contact.add", {"fields": fields})))
        return ids[0], ids[1]


@pytest.fixture
def portal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Portal:
    monkeypatch.setattr(LIMITER, "wait", lambda: None)
    return Portal(tmp_path)


def app(portal: Portal, http: httpx.Client, gateway: LLMGateway | None = None) -> TestClient:
    resolver = G1Resolver(
        portal.store, BitrixClient(BitrixHTTP(PORTAL, http)), load_policy(POLICY),
        gateway or LLMGateway(portal.store, KEY, Decimal(0)), KEY,
    )
    return TestClient(create_app(resolver, TOKEN))


def event(key: str, token: str = TOKEN, *, event_id: str = "") -> dict[str, Any]:
    return {"event": "ONCRMCONTACTADD", "ts": "123", "event_id": event_id,
            "data": {"FIELDS": {"ID": key}}, "auth": {"application_token": token}}


def test_webhook_ingress_idempotency_and_ttl(portal: Portal) -> None:
    _, weak = portal.pair("101", strong=False)
    slave, master = portal.pair("102")
    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http, app(portal, http) as client:
        assert client.post(HOOK, json=event(weak, "wrong")).status_code == 401
        assert client.post(HOOK, content="event=x&event=y", headers={
            "Content-Type": "application/x-www-form-urlencoded",
        }).status_code == 422
        assert client.post(HOOK, data={"event": "ONCRMCONTACTADD", "data[FIELDS][ID]": "broken",
                                       "auth[application_token]": TOKEN}).status_code == 422
        assert not portal.calls
        assert client.get("/health").json()["sqlite_journal_mode"] == "wal"
        assert client.post(HOOK, json=event(weak)).json()["status"] == "processed"
        count = len(portal.calls)
        assert client.post(HOOK, data={"event": "ONCRMCONTACTADD", "ts": "123",
                                       "data[FIELDS][ID]": weak,
                                       "auth[application_token]": TOKEN}).json()["status"] == "duplicate"
        assert len(portal.calls) == count
        assert client.post(HOOK, json=event(weak, event_id="explicit")).json()["status"] == "processed"
        count = len(portal.calls)
        assert client.post(HOOK, json={**event(weak, event_id="explicit"),
                                       "ts": "456"}).json()["status"] == "duplicate"
        assert len(portal.calls) == count
        assert client.post(HOOK, json=event(master)).json()["status"] == "processed"
        count = len(portal.calls)
        assert client.post(HOOK, json=event(slave, event_id="reverse")).json() == {
            "status": "ignored_self_action",
        }
        assert len(portal.calls) == count
        with portal.store.connect() as db:
            stored = {row[0] for row in db.execute("SELECT key FROM idempotency_keys")}
        assert stored == {
            hmac.digest(KEY, json.dumps(identity).encode(), "sha256").hex()
            for identity in (["derived", "ONCRMCONTACTADD", weak, "123"], ["id", "explicit"],
                             ["derived", "ONCRMCONTACTADD", master, "123"])
        }
        data = portal.store.inspect_audit()
        assert {row["transition_key"] for row in data["suppressed_transitions"]} == {
            f"CONTACT:{master}", f"CONTACT:{slave}",
        }
        assert not portal.store.inspect_audit(
            at=datetime.now(UTC) + timedelta(seconds=31),
        )["suppressed_transitions"]


@pytest.mark.parametrize(("mode", "reason"), [
    ("hallucination", "HALLUCINATION_BLOCKED"), ("budget", "BUDGET_EXCEEDED"),
    ("timeout", "LLM_ERROR"), ("inn", "inn_conflict"), ("responsible", "responsible_conflict"),
])
def test_webhook_guardrails(portal: Portal, mode: str, reason: str) -> None:
    semantic = mode in {"hallucination", "budget", "timeout"}
    left, right = portal.pair("103", semantic=semantic)
    if mode == "inn":
        for index, key in enumerate((left, right), 1):
            portal.emulator("crm.requisite.add", {"fields": {
                "ENTITY_ID": key, "ENTITY_TYPE_ID": "3", "RQ_INN": f"000000000{index}",
            }})
    if mode == "responsible":
        portal.emulator("crm.contact.update", {"id": left, "fields": {"ASSIGNED_BY_ID": "2"}})

    judge_calls = 0

    def request_judge(req: httpx.Request) -> httpx.Response:
        nonlocal judge_calls
        judge_calls += 1
        if mode == "timeout":
            raise httpx.ReadTimeout("judge timed out", request=req)
        return httpx.Response(200, json={"judgment": Judgment(verdict="match", evidence=[Citation(
            source_field="full_name", source_quote="invention",
            target_field="full_name", target_quote="Synthetic",
        )]).model_dump_json()})

    with (httpx.Client(transport=httpx.MockTransport(portal.respond)) as http,
          httpx.Client(transport=httpx.MockTransport(request_judge)) as judge_http):
        def judge(payload: dict[str, Any]) -> tuple[str, int, int]:
            return str(judge_http.post(f"{PORTAL}/judge", json=payload).json()["judgment"]), 20, 30

        gateway = LLMGateway(portal.store, KEY, Decimal("0.01" if mode == "budget" else "100"),
                             transport=judge, input_rate=Decimal("0.001"))
        with app(portal, http, gateway) as client:
            assert client.post(HOOK, json=event(right)).json()["status"] == "processed"
    data = portal.store.inspect_audit(module="G1", decision="manual_review")
    case, = data["audit_log"]
    assert case["outcome"]["reasons"] == [reason]
    assert Decimal(case["outcome"]["confidence"]) >= load_policy(POLICY).auto_merge_threshold
    assert not data["merge_undo_journal"] and "crm.entity.mergeBatch" not in portal.calls
    assert judge_calls == int(mode in {"hallucination", "timeout"})
    if semantic:
        telemetry, = [row for row in data["transaction_telemetry"] if row["outcome"] == reason]
        assert Decimal(telemetry["cost_rub"]) >= 0
        assert telemetry["tokens_in"] == (20 if mode == "hallucination" else 0)
        if mode == "budget":
            assert Decimal(telemetry["cost_rub"]) == 0


def test_webhook_retries_after_throttling_and_503(
    portal: Portal, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, key = portal.pair("104")
    portal.faults["crm.contact.get"] = [(429, {}), (200, {"error": "QUERY_LIMIT_EXCEEDED"}), (503, {})]
    delays: list[float] = []
    monkeypatch.setattr("b24_graph_entity_resolver.b24_client.sleep", delays.append)
    monkeypatch.setattr("b24_graph_entity_resolver.b24_client.uniform", lambda *_: 0.0)
    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http, app(portal, http) as client:
        assert client.post(HOOK, json=event(key)).json()["status"] == "processed"
    assert portal.calls[:4] == ["crm.contact.get"] * 4
    assert delays == [0.5, 1, 2]
    assert portal.calls.count("crm.entity.mergeBatch") == 1


def test_g1_conflict_preserves_cards_and_next_event_completes(portal: Portal) -> None:
    left, right = portal.pair("105", conflict=True)
    _, following = portal.pair("106")
    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http, app(portal, http) as client:
        for key in (right, following):
            assert client.post(HOOK, json=event(key)).json()["status"] == "processed"
    data = portal.store.inspect_audit(module="G1", decision="MANUAL_REVIEW")
    audit, = data["audit_log"]
    assert audit["outcome"]["status"] == "CONFLICT"
    assert [row["status"] for row in data["merge_undo_journal"]] == ["MERGED", "CONFLICT"]
    assert portal.emulator("crm.contact.get", {"id": left})["ID"] == left
    assert portal.emulator("crm.contact.get", {"id": right})["ID"] == right


def test_g3_continues_conflict_and_reconciles_lost_restore_response(
    portal: Portal, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    _, conflicting = portal.pair("107", conflict=True)
    _, slave = portal.pair("108")
    deal = portal.emulator("crm.deal.add", {"fields": {"CONTACT_ID": slave}})
    portal.emulator("crm.deal.contact.items.set", {"id": deal, "items": [
        {"CONTACT_ID": slave, "IS_PRIMARY": "Y", "SORT": 10},
    ]})
    opts = ["--db", str(portal.store.path), "--mode", "cloud"]
    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http:
        monkeypatch.setattr("b24_graph_entity_resolver.cli.BitrixHTTP", lambda _: BitrixHTTP(PORTAL, http))
        monkeypatch.setattr("b24_graph_entity_resolver.cli.load_webhook", lambda: PORTAL)
        assert main(["sanitize-db", *opts, "--apply", "--policy", str(POLICY),
                     "--report-out", str(tmp_path / "entity_hygiene_report.xlsx")]) == 0
        summary = json.loads(capsys.readouterr().out)
        assert (summary["conflicts"], summary["merged"]) == (1, 1)
        assert portal.emulator("crm.contact.get", {"id": conflicting})["ID"] == conflicting
        data = portal.store.inspect_audit(module="G3", decision="AUTO_MERGE")
        merge_id = data["audit_log"][0]["outcome"]["merge_id"]
        portal.lost_responses.add("crm.contact.add")
        assert main(["rollback-merge", *opts, "--merge-id", merge_id]) == 1
        assert "transport failure" in json.loads(capsys.readouterr().err)["error"]
        pending = portal.store.inspect_audit()["merge_undo_journal"][0]
        assert (pending["status"], pending["restore_requested"], pending["restored_b24_id"]) == (
            "ROLLBACK_UNKNOWN", 1, None,
        )
        cmd = ["reconcile-merge", *opts, "--merge-id", merge_id, "--outcome"]
        assert main([*cmd, "restore-not-created"]) == 1
        assert "restored card exists" in capsys.readouterr().err
        assert main([*cmd, "resume-rollback"]) == 0
        restored = json.loads(capsys.readouterr().out)["restored_b24_id"]
        assert main([*cmd, "resume-rollback"]) == 0
        assert json.loads(capsys.readouterr().out)["restored_b24_id"] == restored
    assert restored != slave and portal.calls.count("crm.contact.add") == 1
    assert portal.emulator("crm.deal.get", {"id": deal})["CONTACT_ID"] == restored
    assert portal.emulator("crm.deal.contact.items.get", {"id": deal})[0]["CONTACT_ID"] == restored


def replay_cli(path: Path, *flags: str) -> int:
    return main(["replay-fixtures", "--fixtures", str(FIXTURES), "--policy", str(POLICY),
                 "--db", str(path), "--judge", "mock", *flags])


def test_webhook_holding_hygiene_and_compensating_rollback(portal: Portal, tmp_path: Path) -> None:
    slave, master = portal.pair("109")
    companies = [str(portal.emulator("crm.company.add", {"fields": {"TITLE": name}}))
                 for name in ("Synthetic parent", "Synthetic affiliate")]
    portal.emulator("crm.contact.company.items.set", {"id": master, "items": [
        {"COMPANY_ID": key} for key in companies
    ]})
    won = portal.emulator("crm.deal.add", {"fields": {
        "CONTACT_ID": slave, "COMPANY_ID": companies[0], "STAGE_SEMANTIC_ID": "S",
        "OPPORTUNITY": "10.125", "CURRENCY_ID": "RUB",
    }})
    invoice = portal.emulator("crm.deal.add", {"fields": {
        "CONTACT_ID": master, "COMPANY_ID": companies[1], "STAGE_ID": "INVOICE",
        "OPEN_RECEIVABLES": "2.335", "CURRENCY_ID": "RUB",
    }})
    portal.emulator("crm.deal.contact.items.set", {"id": invoice, "items": [
        {"CONTACT_ID": master, "IS_PRIMARY": "Y", "SORT": 10},
        {"CONTACT_ID": slave, "IS_PRIMARY": "N", "SORT": 20},
    ]})

    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http:
        crm = BitrixClient(BitrixHTTP(PORTAL, http))
        resolver = G1Resolver(portal.store, crm, load_policy(POLICY),
                              LLMGateway(portal.store, KEY, Decimal(0)), KEY)
        with TestClient(create_app(resolver, TOKEN, hygiene_report=tmp_path / "entity_hygiene_report.xlsx"),
                        base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
            assert client.post(HOOK, json=event(master)).json()["status"] == "processed"
            entry, = resolver.journal()
            assert entry["status"] == "MERGED"
            for kind, keys in ((EntityType.COMPANY, companies), (EntityType.CONTACT, [master])):
                for key in keys:
                    ref = EntityRef(entity_type=kind, entity_id=key)
                    portal.store.save_graph_node(project(ref, crm.snapshot(ref)))
            graph, = G2Cartographer(portal.store, crm).run()
            assert (graph.total_ltv_rub, graph.open_receivables_rub) == (
                Decimal("10.13"), Decimal("2.34"),
            )
            assert client.post("/ui/hygiene").json()["status"] == "COMPLETED"
            download = client.get("/ui/hygiene/report")
            assert download.status_code == 200
            workbook = load_workbook(BytesIO(download.content), read_only=True)
            try:
                assert workbook.sheetnames == SHEETS
            finally:
                workbook.close()
            rollback = client.post(f"/api/v1/merges/{entry['merge_id']}/rollback",
                                   json={"revision": entry["revision"]})
            assert rollback.status_code == 200
            restored = rollback.json()["restored_b24_id"]
            assert restored != slave
            assert crm.rest("crm.deal.get", {"id": won})["CONTACT_ID"] == restored
            assert crm.rest("crm.deal.get", {"id": invoice})["CONTACT_ID"] == master
            assert crm.rest("crm.deal.contact.items.get", {"id": invoice}) == [
                {"CONTACT_ID": master, "IS_PRIMARY": "Y", "SORT": 10},
                {"CONTACT_ID": restored, "IS_PRIMARY": "N", "SORT": 20},
            ]


def test_offline_full_cycle_and_audit_filters(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    first = tmp_path / "first.sqlite3"
    second = tmp_path / "second.sqlite3"
    assert replay_cli(first) == 0
    output = capsys.readouterr().out
    assert replay_cli(second, "--overrides", '{"scenario":"auto_merge"}') == 0
    assert capsys.readouterr().out == output
    data = json.loads(output)
    assert data["g1"]["operations"] == ["MERGED"]
    graph, = data["g2"]
    assert Decimal(graph["total_ltv_rub"]) == Decimal("10.13")
    assert Decimal(graph["open_receivables_rub"]) == Decimal("2.34")
    assert graph["edges"][0]["relation"] == "SHARED_CONTACT"
    assert data["g3"]["status"] == "COMPLETED"
    workbook = load_workbook(tmp_path / "first-artifacts/entity_hygiene_report.xlsx", read_only=True)
    try:
        assert workbook.sheetnames == SHEETS
        assert workbook["B2B-группы"].max_row == 2
    finally:
        workbook.close()
    rollback = data["rollback"]
    assert rollback["status"] == "ROLLED_BACK"
    assert rollback["restored_b24_id"] != rollback["old_slave_id"]
    assert rollback["restored_b24_id"] == rollback["deal_contact_id"] == rollback["deal_primary_contact_id"]
    inspect = ["inspect-audit", "--db", str(first), "--limit", "1"]
    for module, decision in (("G1", "AUTO_MERGE"), ("G1", "ROLLED_BACK"),
                             ("G2", "PUBLISHED"), ("G3", "COMPLETED")):
        assert main([*inspect, "--module", module, "--decision", decision]) == 0
        audit = json.loads(capsys.readouterr().out)
        row, = audit["audit_log"]
        assert row["outcome"]["module"] == module and row["outcome"]["decision"] == decision
        assert audit["entity_edges"][0]["relation"] == "G2:SHARED_CONTACT"
        assert audit["merge_undo_journal"][0]["restored_b24_id"] == rollback["restored_b24_id"]
        assert len(audit["suppressed_transitions"]) == len(audit["transaction_telemetry"]) == 1
    assert replay_cli(first) == 1
    assert json.loads(capsys.readouterr().err)["error"]
    nonexistent = tmp_path / "missing.sqlite3"
    assert main(["inspect-audit", "--db", str(nonexistent)]) == 1
    assert not nonexistent.exists()


@pytest.mark.parametrize(("scenario", "reason"), [
    ("inn_conflict", "inn_conflict"), ("b24_conflict", "B24_MERGE_CONFLICT"),
    ("hallucination", "HALLUCINATION_BLOCKED"), ("budget_exceeded", "BUDGET_EXCEEDED"),
])
def test_replay_overrides(tmp_path: Path, capsys: pytest.CaptureFixture[str],
                          scenario: str, reason: str) -> None:
    overrides = json.dumps({"scenario": scenario})
    if scenario == "inn_conflict":
        path = tmp_path / "overrides.json"
        path.write_text(overrides, encoding="utf-8")
        overrides = str(path)
    assert replay_cli(tmp_path / "replay.sqlite3", "--overrides", overrides) == 0
    summary = json.loads(capsys.readouterr().out)
    case, = summary["g1"]["cases"]
    assert case["status"] == "MANUAL_REVIEW" and reason in case["reasons"]
    assert summary["g1"]["operations"] == (["CONFLICT"] if scenario == "b24_conflict" else [])
    assert summary["rollback"] is None
    assert summary["g3"]["manual_review"] == 1


def test_g1_synthetic_precision_recall_and_false_auto_merge_rate(
    portal: Portal, record_property: Callable[[str, str], None],
) -> None:
    # Positive labels describe duplicates eligible for automatic merging.
    # Negative labels include different people and ambiguous shared contact details.
    all_pairs: list[tuple[str, str, bool]] = []
    for index in range(12):
        positive = index < 6
        left, right = portal.pair(str(200 + index), strong=positive or index < 9, distinct=index >= 9)
        if 6 <= index < 9:
            portal.emulator("crm.contact.update", {"id": left, "fields": {"ASSIGNED_BY_ID": "2"}})
        all_pairs.append((left, right, positive))
    tp = fp = fn = tn = 0
    with httpx.Client(transport=httpx.MockTransport(portal.respond)) as http, app(portal, http) as client:
        for left, right, label in all_pairs:
            start = portal.calls.count("crm.entity.mergeBatch")
            assert client.post(HOOK, json=event(right)).json()["status"] == "processed"
            predicted = portal.calls.count("crm.entity.mergeBatch") == start + 1
            assert (portal.emulator("crm.contact.list", {"filter[ID]": left}) == []) == predicted
            tp += int(label and predicted)
            fp += int(not label and predicted)
            fn += int(label and not predicted)
            tn += int(not label and not predicted)
    assert (tp, fp, fn, tn) == (6, 0, 0, 6)
    metrics = {
        "precision": Decimal(tp) / (tp + fp), "recall": Decimal(tp) / (tp + fn),
        "false_auto_merge_rate": Decimal(fp) / (fp + tn),
    }
    for name, value in metrics.items():
        record_property(name, str(value))
    assert metrics == {"precision": Decimal(1), "recall": Decimal(1),
                       "false_auto_merge_rate": Decimal(0)}


LEAKS = {
    "webhook": re.compile(r"/rest/[0-9]+/[^/\s`'\"<>]+", re.I),
    "email": re.compile(r"[\w.+-]+@[\w.-]+\.[a-z]{2,}", re.I),
    "phone or legal identifier": re.compile(r"(?<![\w.])[0-9]{9,15}(?![\w.])|"
                                             r"(?:\+[1-9]|\b[78]\s*\()[\d ()-]{7,}\d"),
    "credential": re.compile(
        r"(?im)(?:\b(?:[\w-]*(?:secret|token|api[_-]?key|password)|authorization)\b"
        r"[\"']?[ \t]*[:=][ \t]*[\"']?(?!\[REDACTED\])[A-Za-z0-9_./+-]{4,})"
        r"|\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9_]{16,}|AKIA[A-Z0-9]{16})\b"
    ),
}


def test_repository_data_hygiene() -> None:
    paths = [ROOT / ".env.example"]
    for directory in (FIXTURES, ROOT / "policies", ROOT / "docs"):
        paths.extend(path for path in directory.rglob("*") if path.is_file())
    for path in paths:
        text = unquote(path.read_text(encoding="utf-8"))
        # This synthetic UNIX timestamp is mandated by the captured example schema.
        text = re.sub(r'("ts"\s*:\s*")1724695689(")', r"\1MASKED\2", text)
        for kind, regex in LEAKS.items():
            assert not regex.search(text), f"{path.relative_to(ROOT)} contains {kind}"
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            name, equals, value = line.partition("=")
            assert name and equals and not value, "environment template must contain empty values"
    assert not [path.name for path in ROOT.iterdir() if path.is_file()
                and (".sqlite" in path.name.lower() or path.suffix.lower() == ".xlsx")]

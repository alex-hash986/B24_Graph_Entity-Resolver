"""Stage 05 batch audit, XLSX, CLI and compensating rollback."""

import json
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
from fastapi.testclient import TestClient
from openpyxl import load_workbook

from b24_graph_entity_resolver.b24_client import LIMITER, BitrixClient, BitrixError, BitrixHTTP
from b24_graph_entity_resolver.cli import main
from b24_graph_entity_resolver.contracts import (
    ContactChannels,
    EntityCard,
    EntityType,
    HygienePolicy,
)
from b24_graph_entity_resolver.emulator import Emulator
from b24_graph_entity_resolver.g1_resolver import G1Resolver
from b24_graph_entity_resolver.g2_cartographer import HoldingCompany, HoldingGraph
from b24_graph_entity_resolver.g3_rollback import MergeCompensator
from b24_graph_entity_resolver.g3_sanitizer import (
    G3Sanitizer,
    cluster_cards,
    forecast_roi,
    hygiene_metrics,
)
from b24_graph_entity_resolver.llm_gateway import LLMGateway
from b24_graph_entity_resolver.policy import load_policy
from b24_graph_entity_resolver.storage import SQLiteStore
from b24_graph_entity_resolver.web import create_app

POLICY = Path("policies/default_resolver.yaml")
SHEETS = ["Индекс чистоты базы", "Кластеры дублей", "B2B-группы", "Прогноз ROI и лицензий"]


def contact(key: str, phone: str, emails: tuple[str, ...], owner: str | None) -> EntityCard:
    return EntityCard(entity_type=EntityType.CONTACT, entity_id=key, responsible_id=owner,
                      contacts=ContactChannels(phones=(phone,), emails=emails))


def seed_pair(emulator: Emulator, n: int, kind: str = "contact",
              *, conflict: bool = False) -> tuple[str, str]:
    phone = f"+7913000{n:04}"
    primary = {"PHONE": [{"VALUE": phone}], "EMAIL": [{"VALUE": f"{n}@example.test"}]}
    master = emulator(f"crm.{kind}.add", {"fields": {
        **primary, "TITLE" if kind != "contact" else "NAME": f"Master {n}",
        "ASSIGNED_BY_ID": "7", "OPENED": "Y", "SOURCE_ID": "WEB", "ADDRESS_CITY": "Moscow",
        "MERGE_CONFLICT": conflict,
    }})
    slave = emulator(f"crm.{kind}.add", {"fields": {
        **primary, "TITLE" if kind != "contact" else "NAME": f"Slave {n}",
        "EMAIL": [*primary["EMAIL"], {"VALUE": f"slave{n}@example.test", "VALUE_TYPE": "HOME"}],
        "UF_CRM_ORIGINAL": "retained",
    }})
    return str(master), str(slave)


def context(tmp_path: Path) -> tuple[SQLiteStore, Emulator]:
    store = SQLiteStore(tmp_path / "resolver.sqlite3")
    store.initialize()
    return store, Emulator(tmp_path / "crm.sqlite3")


def test_transitive_cluster_and_endpoint_veto() -> None:
    policy = load_policy(POLICY)
    first = contact("2", "+79131111111", ("a@example.test",), "1")
    last = contact("3", "+79132222222", ("b@example.test",), "1")
    bridge = contact("10", "+79131111111", ("a@example.test", "b@example.test"), None)
    bridge = bridge.model_copy(update={"contacts": bridge.contacts.model_copy(
        update={"phones": first.contacts.phones + last.contacts.phones},
    )})
    assert cluster_cards([first, last], policy) == ()
    (cluster,) = cluster_cards([last, first, bridge], policy)
    assert cluster.decision == "AUTO_MERGE"
    assert cluster.master_id == "10" and cluster.slave_ids == ("2", "3")
    assert cluster.confidence == Decimal("0.9500")
    (manual,) = cluster_cards([first, bridge, last.model_copy(update={"responsible_id": "2"})], policy)
    assert manual.decision == "MANUAL_REVIEW" and "responsible_conflict" in manual.reasons
    (tied,) = cluster_cards([first, first.model_copy(update={"entity_id": "11"})], policy)
    assert tied.master_id == "2"


def test_decimal_hygiene_and_forecast(tmp_path: Path) -> None:
    yaml = tmp_path / "policy.yaml"
    yaml.write_text(POLICY.read_text(encoding="utf-8") + """
hygiene:
  manager_minutes_per_duplicate: 60.30
  supervisor_minutes_per_duplicate: 0.30
  manager_hourly_rub: 1
  supervisor_hourly_rub: 2
  monthly_hours_per_seat: 2
  monthly_license_rub: 10.125
""", encoding="utf-8")
    model = load_policy(yaml).hygiene
    assert isinstance(model.manager_hourly_rub, Decimal)
    assert hygiene_metrics(32, 11).hygiene_index_pct == Decimal("65.63")
    assert hygiene_metrics(0, 0).hygiene_index_pct == Decimal("100.00")
    roi = forecast_roi(2, model)
    assert roi.manager_hours_month == Decimal("2.01")
    assert roi.supervisor_hours_month == Decimal("0.01")
    assert roi.labor_savings_rub_month == Decimal("2.03")
    assert roi.potential_seats == 1 and roi.license_savings_rub_month == Decimal("10.13")
    assert forecast_roi(1, HygienePolicy(manager_minutes_per_duplicate=Decimal("0.30"))
                        ).manager_hours_month == Decimal("0.01")


def test_dry_run_cursor_workbook_and_g2(tmp_path: Path) -> None:
    store, emulator = context(tmp_path)
    seed_pair(emulator, 1)
    for i in range(51):
        emulator("crm.lead.add", {"fields": {"TITLE": f"Lead {i}"}})
    group = HoldingGraph(group_id="g2", head_company_id="1", head_evidence=(),
                         companies=(HoldingCompany(company_id="1", name="=1+1", role="HEAD"),),
                         contacts=(), edges=(), total_ltv_rub=Decimal("99.50"),
                         active_deals_count=2, open_receivables_rub=Decimal("1.10"),
                         structure_hash="hash")
    store.save_holdings([(group.group_id, group.model_dump_json())])
    cursors = []

    def read_only(method: str, params: dict[str, Any]) -> Any:
        assert method == "batch"
        if "LEAD" in params["cmd"]:
            query = parse_qs(params["cmd"]["LEAD"].partition("?")[2])
            assert "start" not in query and query["order[ID]"] == ["ASC"]
            cursors.append(int(query["filter[>ID]"][0]))
        return emulator(method, params)

    path = tmp_path / "entity_hygiene_report.xlsx"
    result = G3Sanitizer(store, BitrixClient(read_only), load_policy(POLICY)).run(path)
    assert cursors == [0, 50, 51]
    assert result["before"] == {
        "total_entities": 53, "duplicate_slaves": 1, "hygiene_index_pct": "98.11",
    }
    assert result["after"]["total_entities"] == 52 and result["holdings"] == 1
    assert result == store.latest_hygiene_run()
    with store.connect() as db:
        assert db.execute("SELECT count(*) FROM merge_undo_journal").fetchone() == (0,)
    with path.open("rb") as stream:
        wb = load_workbook(stream)
        try:
            assert wb.sheetnames == SHEETS
            assert all(sheet["A1"].font.bold and sheet.column_dimensions["A"].width > 16
                       for sheet in wb.worksheets)
            assert wb[SHEETS[0]]["B2"].value == 53
            assert wb[SHEETS[1]]["E2"].value == 0.95
            assert "@example.test" in str(wb[SHEETS[1]]["H2"].value)
            assert wb[SHEETS[2]]["B2"].data_type == "s"
            assert wb[SHEETS[2]]["E2"].value == 99.5
            assert wb[SHEETS[3]]["B2"].value == 0
        finally:
            wb.close()


def test_apply_conflict_continues_and_cli_rollback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    store, emulator = context(tmp_path)
    seed_pair(emulator, 1, conflict=True)
    master, slave = seed_pair(emulator, 2)
    deal = emulator("crm.deal.add", {"fields": {"TITLE": "Deal", "CONTACT_ID": slave}})
    emulator("crm.deal.contact.items.set", {"id": deal, "items": [
        {"CONTACT_ID": slave, "IS_PRIMARY": "Y", "SORT": 10},
        {"CONTACT_ID": master, "IS_PRIMARY": "N", "SORT": 20},
    ]})
    flags = ["--db", str(store.path), "--mode", "emulator", "--emulator-db", str(emulator.path)]
    out = tmp_path / "report.xlsx"
    sanitation = ["sanitize-db", *flags, "--policy", str(POLICY), "--report-out", str(out)]
    assert main([*sanitation, "--dry-run"]) == 0
    assert json.loads(capsys.readouterr().out)["dry_run"] is True
    assert main([*sanitation, "--apply"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert (result["clusters"], result["conflicts"], result["merged"]) == (2, 1, 1)
    assert result["conflict_clusters"][0]["status"] == "MANUAL_REVIEW"
    assert result["after"] == {"total_entities": 3, "duplicate_slaves": 1, "hygiene_index_pct": "66.67"}
    with store.connect() as db:
        rows = db.execute("SELECT operation_id,status,batch_run_id,details_json FROM merge_undo_journal "
                          "ORDER BY rowid").fetchall()
        assert [row[1] for row in rows] == ["CONFLICT", "MERGED"]
        assert all(row[2] == result["batch_run_id"] for row in rows)
        merge_id = rows[1][0]
        assert json.loads(rows[1][3])["snapshots"][1]["card"]["ID"] == slave
        assert db.execute("SELECT count(*) FROM suppressed_transitions").fetchone() == (4,)
    command = ["rollback-merge", *flags, "--merge-id", merge_id]
    assert main(command) == 0
    restored_body = json.loads(capsys.readouterr().out)
    restored = restored_body["restored_b24_id"]
    assert restored != slave and restored_body["old_slave_id"] == slave
    assert main(command) == 0
    assert json.loads(capsys.readouterr().out) == restored_body
    recovered = emulator("crm.contact.get", {"id": restored})
    assert recovered["NAME"] == "Slave 2" and recovered["UF_CRM_ORIGINAL"] == "retained"
    assert f"[RESTORED_FROM_UNDO_{merge_id}]" in recovered["COMMENTS"]
    assert emulator("crm.deal.get", {"id": deal})["CONTACT_ID"] == restored
    assert emulator("crm.deal.contact.items.get", {"id": deal}) == [
        {"CONTACT_ID": restored, "IS_PRIMARY": "Y", "SORT": 10},
        {"CONTACT_ID": master, "IS_PRIMARY": "N", "SORT": 20},
    ]
    assert [field["VALUE"] for field in emulator("crm.contact.get", {"id": master})["EMAIL"]] == [
        "2@example.test",
    ]
    with store.connect() as db:
        row = db.execute("SELECT status,restored_b24_id,rolled_back_at FROM merge_undo_journal "
                         "WHERE operation_id=?", (merge_id,)).fetchone()
        assert row is not None and row[:2] == ("ROLLED_BACK", restored) and row[2]
    assert {item["ENTITY_ID"] for item in emulator("crm.timeline.comment.list", {})} == {
        master, restored,
    }


def _merge_id(store: SQLiteStore) -> str:
    with store.connect() as db:
        key: str = db.execute("SELECT operation_id FROM merge_undo_journal").fetchone()[0]
        return key


@pytest.mark.parametrize("kind", ["company", "lead"])
def test_restore_single_value_deal_link(tmp_path: Path, kind: str) -> None:
    store, emulator = context(tmp_path)
    _, slave = seed_pair(emulator, 1, kind)
    field = f"{kind.upper()}_ID"
    deal = emulator("crm.deal.add", {"fields": {field: slave, "TITLE": "Deal"}})
    crm = BitrixClient(emulator)
    assert G3Sanitizer(store, crm, load_policy(POLICY)).run(tmp_path / "a.xlsx", apply=True)["merged"] == 1
    restored = MergeCompensator(store, crm).rollback(_merge_id(store))["restored_b24_id"]
    assert restored != slave and emulator("crm.deal.get", {"id": deal})[field] == restored


def test_readonly_lead_reference_requires_manual_review(tmp_path: Path) -> None:
    store, emulator = context(tmp_path)
    _, slave = seed_pair(emulator, 1, "lead")
    emulator("crm.deal.add", {"fields": {"LEAD_ID": slave}})

    def rest(method: str, params: dict[str, Any]) -> Any:
        if method == "crm.deal.fields":
            return {"LEAD_ID": {"isReadOnly": True}}
        assert method != "crm.entity.mergeBatch"
        return emulator(method, params)

    outcome = G3Sanitizer(store, BitrixClient(rest), load_policy(POLICY)).run(
        tmp_path / "readonly.xlsx", apply=True,
    )
    assert outcome["merged"] == 0 and outcome["manual_review"] == 1
    assert emulator("crm.lead.get", {"id": slave})["ID"] == slave


def test_cloud_transport_resumes_lost_responses_and_secondary_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, emulator = context(tmp_path)
    _, slave = seed_pair(emulator, 1)
    other = str(emulator("crm.contact.add", {"fields": {"NAME": "Other"}}))
    deal = emulator("crm.deal.add", {"fields": {"TITLE": "Deal"}})
    emulator("crm.deal.contact.items.set", {"id": deal, "items": [
        {"CONTACT_ID": other, "IS_PRIMARY": "Y", "SORT": 10},
        {"CONTACT_ID": slave, "IS_PRIMARY": "N", "SORT": 20},
    ]})
    monkeypatch.setattr(LIMITER, "wait", lambda: None)
    lose: set[str] = {"crm.entity.mergeBatch", "crm.contact.add"}
    calls: list[str] = []

    def request(req: httpx.Request) -> httpx.Response:
        method = req.url.path.rsplit("/", 1)[1].removesuffix(".json")
        params = json.loads(req.content)
        calls.append(method)
        if method == "crm.contact.add":
            assert "ID" not in params["fields"]
            assert all("ID" not in item for item in params["fields"]["EMAIL"])
        try:
            reply = emulator(method, params)
        except BitrixError:
            return httpx.Response(400, json={"error": "NOT_FOUND"})
        if method in lose:
            lose.remove(method)
            raise httpx.ReadTimeout("simulated lost response", request=req)
        return httpx.Response(200, json={"result": reply})

    with httpx.Client(transport=httpx.MockTransport(request)) as http:
        crm = BitrixClient(BitrixHTTP("https://portal.example/rest/1/test", http))
        service = G3Sanitizer(store, crm, load_policy(POLICY))
        compensator = MergeCompensator(store, crm)
        with pytest.raises(BitrixError, match="transport failure"):
            service.run(tmp_path / "audit.xlsx", apply=True)
        merge_id = _merge_id(store)
        assert compensator.reconcile(merge_id, merged=True)["status"] == "MERGED"
        with pytest.raises(BitrixError, match="transport failure"):
            compensator.rollback(merge_id)
        restored = compensator.rollback(merge_id)["restored_b24_id"]
        assert calls.count("crm.contact.add") == 1
        assert emulator("crm.deal.get", {"id": deal})["CONTACT_ID"] == other
        assert emulator("crm.deal.contact.items.get", {"id": deal})[1]["CONTACT_ID"] == restored


def test_htmx_audit_and_rollback(tmp_path: Path) -> None:
    store, emulator = context(tmp_path)
    seed_pair(emulator, 1)
    crm, policy = BitrixClient(emulator), load_policy(POLICY)
    resolver = G1Resolver(store, crm, policy, LLMGateway(store, b"test", Decimal("0")), b"test")
    path = tmp_path / "entity_hygiene_report.xlsx"
    with TestClient(create_app(resolver, "test", hygiene_report=path),
                    base_url="http://localhost", client=("127.0.0.1", 50000)) as client:
        headers = {"HX-Request": "true"}
        assert "Пакетный аудит G3" in client.get("/ui").text
        response = client.post("/ui/hygiene", headers=headers)
        assert response.status_code == 200 and "COMPLETED" in response.text and path.is_file()
        assert client.get("/ui/hygiene/report").content == path.read_bytes()
        assert G3Sanitizer(store, crm, policy).run(path, apply=True)["merged"] == 1
        response = client.post(f"/api/v1/merges/{_merge_id(store)}/rollback", headers=headers,
                               data={"revision": "1"})
        assert response.status_code == 200
        assert "восстановленный ID 3" in response.text and "ROLLED_BACK" in response.text

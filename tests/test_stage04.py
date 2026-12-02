"""Stage 04 holding graph, CRM writeback, CLI, and HTMX integration."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from b24_graph_entity_resolver.b24_client import BitrixClient, BitrixError
from b24_graph_entity_resolver.cli import main
from b24_graph_entity_resolver.contracts import EntityCard, EntityType, GraphSignal
from b24_graph_entity_resolver.emulator import Emulator
from b24_graph_entity_resolver.g1_resolver import G1Resolver
from b24_graph_entity_resolver.g2_cartographer import ContactRole, G2Cartographer, Relation
from b24_graph_entity_resolver.llm_gateway import LLMGateway
from b24_graph_entity_resolver.policy import load_policy
from b24_graph_entity_resolver.storage import SQLiteStore
from b24_graph_entity_resolver.web import create_app


@pytest.fixture
def portal(tmp_path: Path) -> tuple[SQLiteStore, Emulator]:
    store = SQLiteStore(tmp_path / "resolver.sqlite3")
    store.initialize()
    emu = Emulator(tmp_path / "emulator.sqlite3")
    for name in ("ООО Север", "ООО Юг"):
        key = emu("crm.company.add", {"fields": {"TITLE": name}})
        store.save_graph_node(EntityCard(
            entity_type=EntityType.COMPANY, entity_id=str(key), company_name=name,
        ))
    return store, emu


def requisites(emu: Emulator) -> tuple[str, str]:
    return add_requisite(emu, "1"), add_requisite(emu, "2")


def add_requisite(emu: Emulator, key: str) -> str:
    return str(emu("crm.requisite.add", {"fields": {
        "ENTITY_TYPE_ID": "4", "ENTITY_ID": key, "RQ_INN": f"540000000{key}",
    }}))


def delivery(emu: Emulator) -> None:
    first, second = requisites(emu)
    for req_id, address in ((first, "ул. Ленина, 7"), (second, "УЛ ЛЕНИНА  7")):
        emu("crm.address.add", {"fields": {
            "ENTITY_TYPE_ID": "8", "ENTITY_ID": req_id, "TYPE_ID": "11",
            "CITY": "Томск", "ADDRESS_1": address,
        }})


def shared_buyer(store: SQLiteStore, emu: Emulator) -> str:
    key = str(emu("crm.contact.add", {"fields": {"NAME": "Ирина"}}))
    store.save_graph_node(EntityCard(
        entity_type=EntityType.CONTACT, entity_id=key, full_name="Ирина Петрова",
    ))
    emu("crm.company.contact.items.set", {"id": 1, "items": [{"CONTACT_ID": key}]})
    emu("crm.contact.company.items.set", {"id": key, "items": [
        {"COMPANY_ID": "1"}, {"COMPANY_ID": "2"},
    ]})
    BitrixClient(emu).add_company_comment("2", "Ирина Петрова — закупщик")
    return key


def test_two_legal_entities_share_a_delivery_address(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    delivery(emu)
    graph, = G2Cartographer(store, BitrixClient(emu)).build()
    assert graph.head_company_id == "1"
    assert {edge.relation for edge in graph.edges} == {Relation.BRANCH, Relation.PARENT_COMPANY}
    branch = next(edge for edge in graph.edges if edge.relation == Relation.BRANCH)
    assert (branch.source_company_id, branch.target_company_id) == ("2", "1")
    assert branch.evidence.signal == GraphSignal.ADDRESS
    assert branch.evidence.left_quote == "Томск, УЛ ЛЕНИНА  7"
    assert branch.evidence.right_quote == "Томск, ул. Ленина, 7"


def test_shared_contact_connects_companies_and_retains_role(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    key = shared_buyer(store, emu)
    crm = BitrixClient(emu)
    assert crm.company_contacts("1") == [{"CONTACT_ID": key}]
    assert crm.contact_companies(key) == [{"COMPANY_ID": "1"}, {"COMPANY_ID": "2"}]
    graph, = G2Cartographer(store, crm).build()
    contact, = graph.contacts
    assert contact.contact_id == key and contact.company_ids == ("1", "2")
    assert contact.roles[ContactRole.BUYER][0].left_quote == "закупщик"
    edge, = graph.edges
    assert edge.relation == Relation.SHARED_CONTACT and edge.evidence.left_quote == key


def test_decimal_group_totals_and_unpaid_invoices(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    delivery(emu)
    deals = [
        {"COMPANY_ID": "1", "STAGE_SEMANTIC_ID": "S", "OPPORTUNITY": "10.002"},
        {"COMPANY_ID": "2", "STAGE_ID": "WON", "OPPORTUNITY": "20.003"},
        {"COMPANY_ID": "2", "STAGE_SEMANTIC_ID": "P", "STAGE_ID": "C2:INVOICE",
         "OPPORTUNITY": "999"},
        {"COMPANY_ID": "1", "STAGE_SEMANTIC_ID": "P", "STAGE_ID": "INVOICE",
         "OPEN_RECEIVABLES": "0.003"},
        {"COMPANY_ID": "2", "STAGE_SEMANTIC_ID": "P", "STAGE_ID": "INVOICE",
         "OPPORTUNITY": "400", "INVOICE_PAID": "Y"},
        {"COMPANY_ID": "1", "STAGE_SEMANTIC_ID": "P", "STAGE_ID": "NEW", "OPPORTUNITY": "80"},
    ]
    deal_ids = [emu("crm.deal.add", {"fields": {**fields, "CURRENCY_ID": "RUB"}}) for fields in deals]
    for semantic, amount in (("P", "45.002"), ("S", "600"), ("F", "800")):
        invoice_id = emu("crm.item.31.add", {"fields": {
            "parentId2": deal_ids[2], "stageSemanticId": semantic,
            "opportunity": amount, "currencyId": "RUB",
        }})
        if semantic == "P":
            for paid in ("Y", "N"):
                emu("crm.item.payment.add", {"fields": {
                    "ENTITY_ID": invoice_id, "ENTITY_TYPE_ID": 31,
                    "paid": paid, "sum": "1.00", "currency": "RUB",
                }})
    graph, = G2Cartographer(store, BitrixClient(emu)).build()
    assert graph.head_company_id == "2" and graph.active_deals_count == 4
    assert graph.total_ltv_rub == Decimal("30.01")
    assert graph.open_receivables_rub == Decimal("44.01")
    assert graph.cli_result()["company_fields"]["2"]["UF_CRM_GROUP_RECEIVABLES"] == "44.01"


def test_requisite_links_and_timeline_head_override(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    first, second = requisites(emu)
    for key in (first, second):
        emu("crm.requisite.bankdetail.add", {"fields": {
            "ENTITY_ID": key, "RQ_ACC_NUM": "40702810000000000001",
        }})
    deal = emu("crm.deal.add", {"fields": {
        "COMPANY_ID": "2", "STAGE_ID": "WON", "OPPORTUNITY": "100",
    }})
    emu("crm.requisite.link.add", {"fields": {
        "ENTITY_TYPE_ID": "2", "ENTITY_ID": deal, "REQUISITE_ID": first,
    }})
    crm = BitrixClient(emu)
    crm.add_company_comment("2", "Головной офис — ООО Север. Оплата пойдёт от ООО «Север».")
    graph, = G2Cartographer(store, crm).build()
    assert graph.head_company_id == "1"
    assert graph.head_evidence[0].left_quote == "Головной офис — ООО Север"
    payer_signals = {edge.evidence.signal for edge in graph.edges if edge.relation == Relation.PAYER_FOR}
    assert payer_signals == {GraphSignal.BANK_ACCOUNT, GraphSignal.REQUISITE_LINK, GraphSignal.TIMELINE}


def test_publish_once_even_when_metrics_change(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    delivery(emu)

    def rest(method: str, params: dict[str, Any]) -> Any:
        if method == "crm.company.update":
            assert store.is_suppressed(f"COMPANY:{params['id']}", datetime.now(UTC))
            with store.connect() as db:
                assert db.execute("SELECT count(*) FROM g2_company_snapshots").fetchone()[0] >= 1
        return emu(method, params)

    crm = BitrixClient(rest)
    mapper = G2Cartographer(store, crm)
    first, = mapper.run()
    emu("crm.deal.add", {"fields": {"COMPANY_ID": "1", "STAGE_ID": "WON", "OPPORTUNITY": "1.25"}})
    second, = mapper.run()
    assert first.structure_hash == second.structure_hash
    assert crm.get_company("2")["UF_CRM_GROUP_LTV"] == "1.25"
    companies = store.graph_nodes()
    comment, = crm.comments(companies[0].ref())
    assert comment["COMMENT"].startswith(f"[G2:{first.structure_hash}]")
    assert not crm.comments(companies[1].ref())


def test_reconcile_timeline_after_response_is_lost(portal: tuple[SQLiteStore, Emulator]) -> None:
    store, emu = portal
    delivery(emu)

    def rest(method: str, params: dict[str, Any]) -> Any:
        result = emu(method, params)
        if method == "crm.timeline.comment.add":
            raise BitrixError("response lost")
        return result

    with pytest.raises(BitrixError, match="response lost"):
        G2Cartographer(store, BitrixClient(rest)).run()
    crm = BitrixClient(emu)
    G2Cartographer(store, crm).run()
    assert len(crm.comments(store.graph_nodes()[0].ref())) == 1


def test_map_holdings_cli_and_ui(portal: tuple[SQLiteStore, Emulator],
                                 capsys: pytest.CaptureFixture[str]) -> None:
    store, emu = portal
    delivery(emu)
    shared_buyer(store, emu)
    argv = ["map-holdings", "--db", str(store.path), "--mode", "emulator", "--emulator-db", str(emu.path)]
    assert main([*argv, "--dry-run"]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["dry_run"] and output["holdings"][0]["company_fields"]["1"]["UF_CRM_GROUP_LTV"] == "0.00"
    assert "UF_CRM_GROUP_ID" not in BitrixClient(emu).get_company("1")
    assert not store.holding_payloads()
    assert main(argv) == 0
    gateway = LLMGateway(store, b"secret", Decimal("0"))
    resolver = G1Resolver(store, BitrixClient(emu), load_policy(Path("policies/default_resolver.yaml")),
                          gateway, b"secret")
    with TestClient(create_app(resolver, "local"), base_url="http://localhost",
                    client=("127.0.0.1", 50000)) as client:
        response = client.get("/ui")
        assert response.status_code == 200
        fragment = client.get("/ui/holdings", headers={"HX-Request": "true"})
        assert fragment.status_code == 200 and '<section id="holdings">' in fragment.text
        assert "<!doctype html>" not in fragment.text
        assert all(label in response.text for label in (
            "Граф B2B-холдингов (G2)", "Головная компания №1", "Филиал", "BUYER",
            "<mark>закупщик</mark>", "Томск, ул. Ленина, 7",
        ))

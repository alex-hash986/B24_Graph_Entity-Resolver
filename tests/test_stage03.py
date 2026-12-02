"""Stage 03 webhook, review, REST, and FinOps integration."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from fastapi.testclient import TestClient

from b24_graph_entity_resolver.b24_client import LIMITER, BitrixClient, BitrixHTTP
from b24_graph_entity_resolver.contracts import EntityCard, EntityType
from b24_graph_entity_resolver.emulator import Emulator
from b24_graph_entity_resolver.g1_resolver import G1Resolver
from b24_graph_entity_resolver.llm_gateway import Citation, EvidenceQuoteGuard, Judgment, LLMGateway
from b24_graph_entity_resolver.policy import load_policy
from b24_graph_entity_resolver.storage import SQLiteStore
from b24_graph_entity_resolver.web import create_app

POLICY = Path("policies/default_resolver.yaml")
TOKEN = "test-token"


def setup(tmp_path: Path, *, conflict: bool = False) -> tuple[TestClient, G1Resolver, Emulator]:
    store = SQLiteStore(tmp_path / "resolver.sqlite3")
    emulator = Emulator(tmp_path / "emulator.sqlite3")
    for idx in (1, 2):
        emulator("crm.contact.add", {"fields": {
            "NAME": "Иван", "LAST_NAME": "Иванов", "ASSIGNED_BY_ID": "7",
            "PHONE": [{"VALUE": "+79991112233", "VALUE_TYPE": "WORK"}],
            "MERGE_CONFLICT": idx == 1 and conflict,
        }})
    gateway = LLMGateway(store, b"secret", Decimal("5"))
    resolver = G1Resolver(store, BitrixClient(emulator), load_policy(POLICY),
                          gateway, b"secret", emulator.restore)
    return TestClient(create_app(resolver, TOKEN, emulator=emulator),
                      base_url="http://localhost", client=("127.0.0.1", 50000)), resolver, emulator


def event(token: str = TOKEN) -> dict[str, Any]:
    return {"event": "ONCRMCONTACTADD", "ts": "123",
            "data": {"FIELDS": {"ID": 2}}, "auth": {"application_token": token}}


def test_webhook_token_forms_idempotency_and_suppression(tmp_path: Path) -> None:
    client, resolver, _ = setup(tmp_path)
    with client:
        url = "/webhooks/bitrix24"
        assert client.post(url, json=event("bad")).status_code == 401
        assert client.post(url, json=event()).json()["status"] == "processed"
        form = {"event": "ONCRMCONTACTADD", "ts": "123", "data[FIELDS][ID]": "2",
                "auth[application_token]": TOKEN}
        assert client.post(url, data=form).json()["status"] == "duplicate"
        explicit = dict(form, event_id="unique")
        assert client.post(url, data=explicit).json()["status"] == "processed"
        assert client.post(url, json={**event(), "event_id": "unique"}).json()["status"] == "duplicate"
        now = datetime.now(UTC)
        assert resolver.store.try_suppress_transition("CONTACT:2", now, now + timedelta(seconds=30))
        assert client.post(url, data=dict(form, ts="124")).json() == {
            "status": "ignored_self_action"}
        assert client.get("/health").json() == {
            "status": "ok", "sqlite_journal_mode": "wal", "limiter_rps": "2",
            "remaining_daily_budget_rub": "5",
        }


def test_review_cas_preview_and_emulator_rollback(tmp_path: Path) -> None:
    client, resolver, emulator = setup(tmp_path)
    deal = emulator("crm.deal.add", {"fields": {"TITLE": "Контракт", "CONTACT_ID": "1"}})
    emulator("crm.deal.contact.items.set", {"id": deal, "items": [{"CONTACT_ID": "1"}]})
    emulator("crm.requisite.add", {"fields": {"ENTITY_ID": "1", "ENTITY_TYPE_ID": 3}})
    emulator("crm.timeline.comment.add", {"fields": {
        "ENTITY_TYPE": "contact", "ENTITY_ID": "1", "COMMENT": "<script>unsafe</script>"}})
    with client:
        result = client.post("/webhooks/bitrix24", json=event())
        edge = resolver.cases()[0]["edge_id"]
        assert edge in result.json()["edges"]
        ui = client.get("/ui")
        assert ui.status_code == 200
        assert "<mark>+79991112233</mark>" in ui.text
        assert "hx-post" in ui.text and "Подтвердить слияние" in ui.text
        path = f"/api/v1/merges/{edge}/approve"
        assert client.post(path, json={"revision": 2}).status_code == 409
        merged = client.post(path, data={"revision": "1"}, headers={"HX-Request": "true"})
        assert merged.status_code == 200 and "Откатить" in merged.text
        assert client.post(path, json={"revision": 1}).status_code == 409
        journal = resolver.journal()[0]
        assert journal["status"] == "MERGED"
        assert emulator("crm.deal.contact.items.get", {"id": deal}) == [{"CONTACT_ID": "2"}]
        url = f"/api/v1/merges/{journal['merge_id']}/rollback"
        assert client.post(url, json={"revision": 2}).status_code == 409
        assert client.post(url, json={"revision": 1}).json()["status"] == "ROLLED_BACK"
        assert client.post(url, json={"revision": 1}).status_code == 409
        assert emulator("crm.contact.get", {"id": 1})["ID"] == "1"
        assert emulator("crm.deal.contact.items.get", {"id": deal}) == [{"CONTACT_ID": "1"}]
        assert emulator("crm.deal.get", {"id": deal})["CONTACT_ID"] == "1"
        assert emulator("crm.requisite.get", {"id": 1})["ENTITY_ID"] == "1"
        assert emulator("crm.timeline.comment.get", {"id": 1})["ENTITY_ID"] == "1"


def test_live_conflict_contract_creates_review_comment_and_task(tmp_path: Path) -> None:
    client, resolver, emulator = setup(tmp_path)
    fixture = json.loads(Path("fixtures/live_snapshots/02_entity_merge_batch_probe.json")
                         .read_text(encoding="utf-8"))

    def live_status(value: Any) -> dict[str, Any] | None:
        if isinstance(value, dict):
            if value.get("STATUS") == "CONFLICT":
                return value
            for item in value.values():
                found = live_status(item)
                if found:
                    return found
        if isinstance(value, list):
            for item in value:
                found = live_status(item)
                if found:
                    return found
        return None

    def rest(method: str, params: dict[str, Any]) -> Any:
        if method == "crm.entity.mergeBatch":
            with resolver.store.connect() as db:
                assert db.execute("SELECT status FROM merge_undo_journal").fetchone() == ("PREPARED",)
            return live_status(fixture)
        return emulator(method, params)

    resolver.crm = BitrixClient(rest)
    with client:
        client.post("/webhooks/bitrix24", json=event())
        edge = resolver.cases()[0]["edge_id"]
        result = client.post(f"/api/v1/merges/{edge}/approve", json={"revision": 1})
        assert result.status_code == 200
        assert result.json()["status"] == "MANUAL_REVIEW"
        case = resolver.cases()[0]
        assert case["reasons"] == ["B24_MERGE_CONFLICT"] and case["revision"] == 2
        assert resolver.journal()[0]["status"] == "CONFLICT"
        assert emulator("crm.timeline.comment.get", {"id": 1})["ENTITY_ID"] == "2"
        assert emulator("tasks.task.get", {"id": 1})["RESPONSIBLE_ID"] == "7"


def test_llm_hallucination_budget_and_usage(tmp_path: Path) -> None:
    store = SQLiteStore(tmp_path / "resolver.sqlite3")
    store.initialize()
    source = EntityCard(entity_type=EntityType.CONTACT, entity_id="1", full_name="Alice")
    target = EntityCard(entity_type=EntityType.CONTACT, entity_id="2", full_name="Alice Doe")
    judgment = Judgment(verdict="match", evidence=[Citation(
        source_field="full_name", source_quote="Alice",
        target_field="full_name", target_quote="Doe")])
    assert EvidenceQuoteGuard().validate(judgment, source, target)
    fake = judgment.model_copy(update={"evidence": [judgment.evidence[0].model_copy(
        update={"source_quote": "alice"})]})
    calls: list[dict[str, Any]] = []

    def transport(payload: dict[str, Any]) -> tuple[str, int, int]:
        calls.append(payload)
        return fake.model_dump_json(), 20, 30

    budget = LLMGateway(store, b"test", Decimal("0.01"), transport=transport,
                        input_rate=Decimal("0.001"), output_rate=Decimal("0.001"))
    assert budget.judge(source, target, "same")[1] == "BUDGET_EXCEEDED"
    assert not calls
    gateway = LLMGateway(store, b"test", Decimal(100), transport=transport,
                         input_rate=Decimal("0.001"), output_rate=Decimal("0.001"))
    for _ in range(2):
        verdict, status = gateway.judge(source, target, "same")
        assert status == "HALLUCINATION_BLOCKED" and verdict.verdict == "manual_review"
    assert calls[0] == calls[1]
    assert gateway.remaining() == Decimal("99.90")
    with store.connect() as db:
        rows = db.execute("SELECT tokens_in,tokens_out,cost_rub,prompt_sha256,outcome "
                          "FROM transaction_telemetry ORDER BY rowid").fetchall()
    assert rows[1][:3] == (20, 30, "0.050")
    assert len(rows[1][3]) == 64 and rows[1][3] == rows[2][3]


def test_http_retries_rate_and_server_errors() -> None:
    attempts: list[int] = []
    statuses = [429, 503, 200, 200]

    def respond(_: httpx.Request) -> httpx.Response:
        index = len(attempts)
        attempts.append(index)
        return httpx.Response(statuses[index], json=(
            {"error": "QUERY_LIMIT_EXCEEDED"} if index == 2 else {"result": {"ID": "1"}}))

    from unittest.mock import patch

    with (httpx.Client(transport=httpx.MockTransport(respond)) as client,
          patch.object(LIMITER, "wait") as slots,
          patch("b24_graph_entity_resolver.b24_client.sleep") as backoff):
        http = BitrixHTTP("https://example.test/rest/1/token", client)
        assert http("crm.contact.get", {"id": 1}) == {"ID": "1"}
        assert slots.call_count == 4 and backoff.call_count == 3



def test_strong_pair_auto_merges_and_suppresses_followup(tmp_path: Path) -> None:
    client, resolver, emulator = setup(tmp_path)
    for key in (3, 4):
        assert emulator("crm.contact.add", {"fields": {
            "NAME": "Alex", "ASSIGNED_BY_ID": "7",
            "PHONE": [{"VALUE": "+79131112233"}],
            "EMAIL": [{"VALUE": "alex@example.test"}],
        }}) == key
    strong_event = {**event(), "data": {"FIELDS": {"ID": 4}}}
    with client:
        response = client.post("/webhooks/bitrix24", json=strong_event)
        assert response.status_code == 200 and response.json()["status"] == "processed"
        assert not resolver.cases() and resolver.journal()[0]["status"] == "MERGED"
        response = client.post("/webhooks/bitrix24", json={**strong_event, "ts": "124"})
        assert response.json()["status"] == "ignored_self_action"
        with resolver.store.connect() as db:
            audit = db.execute("SELECT outcome_json FROM audit_log").fetchone()
        assert json.loads(audit[0])["status"] == "MERGED"


def test_timeline_snapshot_paginates_and_preserves_multifields(tmp_path: Path) -> None:
    _, resolver, emulator = setup(tmp_path)
    for index in range(51):
        emulator("crm.timeline.comment.add", {"fields": {
            "ENTITY_ID": 1, "ENTITY_TYPE": "contact", "COMMENT": str(index)}})
    ref = EntityCard(entity_type=EntityType.CONTACT, entity_id="1").ref()
    snapshot = resolver.crm.snapshot(ref)
    assert [item["COMMENT"] for item in snapshot["comments"]] == [str(i) for i in range(51)]
    assert set(("PHONE", "EMAIL", "IM", "WEB")) <= snapshot["card"].keys()

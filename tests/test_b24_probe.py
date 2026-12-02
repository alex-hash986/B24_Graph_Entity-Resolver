import json
import re
from pathlib import Path
from urllib.parse import parse_qs, unquote

import httpx
import pytest

from b24_graph_entity_resolver import b24_probe as probe
from b24_graph_entity_resolver.cli import main

TOKEN = "example_SecretWebhookToken"
WEBHOOK = f"https://{probe.PORTAL}/rest/7/{TOKEN}/"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "live_snapshots"


def test_rate_limit_including_retries() -> None:
    now = 0.0
    starts: list[float] = []
    backoffs: list[float] = []

    def clock() -> float:
        return now

    def advance(seconds: float) -> None:
        nonlocal now
        now += seconds

    def handler(request: httpx.Request) -> httpx.Response:
        starts.append(now)
        if len(starts) == 1:
            return httpx.Response(429, json={"error": "QUERY_LIMIT_EXCEEDED"})
        if len(starts) == 2:
            return httpx.Response(503, json={"error": "QUERY_LIMIT_EXCEEDED"})
        return httpx.Response(200, json={"result": True})

    def backoff(seconds: float) -> None:
        backoffs.append(seconds)
        advance(seconds)

    with httpx.Client(base_url=WEBHOOK, transport=httpx.MockTransport(handler)) as client:
        api = probe.B24Probe(client, TOKEN, probe.StartLimiter(clock, advance), backoff)
        _, trace = api.call("event.get", {})
        for _ in range(4):
            api.call("event.get", {})

    assert trace["attempt_http_statuses"] == [429, 503, 200]
    assert 1 < backoffs[0] < 2 < backoffs[1] < 3
    assert min(b - a for a, b in zip(starts, starts[1:])) >= 0.55 - 1e-12
    assert all(c - a > 1 for a, c in zip(starts, starts[2:]))


def test_scrub_response_closes_unknown_fields_and_free_text() -> None:
    private = {
        "NAME": "Ivan",
        "LAST_NAME": "Ivanov",
        "PHONE": [{"VALUE": "+7 (912) 345-67-89", "VALUE_TYPE": "WORK"}],
        "EMAIL": [{"VALUE": "person@example.com"}],
        "RQ_INN": 7701234567,
        "RQ_KPP": 770101001,
        "RQ_OGRN": "1027700123456",
        "error": "ACCESS_DENIED",
        "error_description": f"user has requested {WEBHOOK}",
        "ID": "12",
        TOKEN: {"NAME": TOKEN},
    }
    public = probe.scrub_response(private, TOKEN)
    assert public == {
        "NAME": probe.REDACTED,
        "LAST_NAME": probe.REDACTED,
        "PHONE": [{"VALUE": probe.REDACTED, "VALUE_TYPE": "WORK"}],
        "EMAIL": [{"VALUE": probe.REDACTED}],
        "RQ_INN": probe.REDACTED,
        "RQ_KPP": probe.REDACTED,
        "RQ_OGRN": probe.REDACTED,
        "error": "ACCESS_DENIED",
        "error_description": probe.REDACTED,
        "ID": "12",
        "[REDACTED_KEY_11]": {"NAME": probe.REDACTED},
    }


def test_cleanup_runs_after_merge_denial_and_failed_delete(tmp_path: Path,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, object]]] = []

    class ImmediateLimiter(probe.StartLimiter):
        def post(self, client: httpx.Client, method: str,
                 payload: dict[str, object]) -> httpx.Response:
            return client.post(f"{method}.json", json=payload)

    def handler(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[1].removesuffix(".json")
        params = json.loads(request.content)
        calls.append((method, params))
        if method == "crm.contact.add":
            return httpx.Response(200, json={"result": len(calls)})
        if method == "crm.entity.mergeBatch":
            return httpx.Response(403, json={"error": "ACCESS_DENIED", "error_description": WEBHOOK})
        if method == "crm.contact.delete" and params["id"] == 2:
            return httpx.Response(403, json={"error": "ACCESS_DENIED"})
        if method == "crm.contact.get":
            return httpx.Response(200, json={"result": {"ID": params["id"]}})
        if method == "crm.timeline.comment.add":
            return httpx.Response(200, json={"result": 3})
        return httpx.Response(200, json={"result": True})

    base_class = probe.B24Probe

    def immediate_client(client: httpx.Client, secret: str) -> probe.B24Probe:
        return base_class(client, secret, ImmediateLimiter())

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(probe, "B24Probe", immediate_client)
    with pytest.raises(probe.ProbeError, match="cleanup unconfirmed"):
        probe.capture_fixtures(WEBHOOK, transport=httpx.MockTransport(handler))

    assert [params["id"] for method, params in calls if method == "crm.contact.delete"] == [2, 3]
    assert [params for method, params in calls if method == "crm.entity.mergeBatch"] == [
        {"params": {"entityTypeId": 3, "entityIds": [2, 3]}},
    ]
    assert {path.name for path in probe.OUTPUT.iterdir()} == set(probe.FILENAMES)
    merge_text = (probe.OUTPUT / probe.FILENAMES[1]).read_text(encoding="utf-8")
    merge = json.loads(merge_text)
    assert merge["steps"]["merge"]["response"]["error"] == "ACCESS_DENIED"
    assert merge["cleanup_confirmed"] is False
    assert TOKEN not in merge_text
    assert not Path(".env.live_snapshots").exists()


def test_cli_does_not_print_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                       capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("B24_WEBHOOK_URL", WEBHOOK.replace(probe.PORTAL, "example.invalid"))
    assert main(["capture-fixtures"]) == 1
    captured = capsys.readouterr()
    assert TOKEN not in captured.err + captured.out
    assert "designated test portal" in captured.err


def test_live_snapshots_preserve_contracts() -> None:
    assert {path.name for path in FIXTURES.glob("*.json")} == set(probe.FILENAMES)
    lookup, merge, requisites, events = [
        json.loads((FIXTURES / name).read_text(encoding="utf-8")) for name in probe.FILENAMES
    ]
    for snapshot in (lookup, merge, requisites, events):
        assert snapshot["source"] == "live_rest"
    for snapshot, aliases in (
        (lookup, {"duplicate", "contacts", "companies", "deals"}),
        (requisites, {"presets", "requisites", "bankdetails", "addresses"}),
    ):
        assert snapshot["request"]["method"] == "batch"
        assert snapshot["request"]["params"]["halt"] == 0
        assert set(snapshot["request"]["params"]["cmd"]) == aliases
        assert set(snapshot["response"]["result"]["result"]) == aliases
        assert snapshot["http_status"] == 200
    cmd = lookup["request"]["params"]["cmd"]
    assert parse_qs(cmd["duplicate"].split("?")[1])["values[0]"] == [probe.REDACTED]
    assert parse_qs(cmd["deals"].split("?")[1])["order[ID]"] == ["ASC"]
    steps = merge["steps"]
    assert steps["merge"]["request"]["params"]["params"]["entityTypeId"] == 3
    assert steps["merge"]["response"]["result"]["STATUS"] == "CONFLICT"
    assert steps["read_master_comments"]["response"]["result"] == []
    assert merge["cleanup_confirmed"]
    assert steps["delete_master"]["response"]["result"] is True
    assert steps["delete_slave"]["response"]["result"] is True
    assert events["request"]["method"] == "event.get"
    assert events["http_status"] == 403
    assert events["response"]["error"] == "WRONG_AUTH_TYPE"
    assert events["incoming_examples"]["source"] == "documented_example"
    assert {item["event"] for item in events["incoming_examples"]["payloads"]} == set(probe.EVENTS)
    for item in events["incoming_examples"]["payloads"]:
        assert item["data"]["FIELDS"]["ID"]
        assert item["auth"]["application_token"] == probe.REDACTED


def test_live_snapshots_contain_no_credentials_or_contact_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(FIXTURES.parents[1])
    try:
        real_token = probe.load_webhook().strip().rstrip("/").rsplit("/", 1)[-1]
    except probe.ProbeError:
        real_token = ""
    for path in FIXTURES.glob("*.json"):
        content = unquote(path.read_text(encoding="utf-8"))
        if real_token and real_token in content:
            pytest.fail(f"{path.name} contains the configured webhook secret", pytrace=False)
        # Synthetic event delivery timestamp has the same length as a tax number.
        content = content.replace('"ts": "1724695689"', '')
        if re.search(r"/rest/\d+/|[\w.+-]+@[\w.-]+\.[a-z]{2,}|(?<![\w.])\d{9,15}(?![\w.])", content, re.I):
            pytest.fail(f"{path.name} contains a credential URL, email or numeric identifier")
        if re.search(r"\+\d[\d ()-]{7,}\d|\b8\s*\(\d{3}\)", content):
            pytest.fail(f"{path.name} contains a formatted phone number")

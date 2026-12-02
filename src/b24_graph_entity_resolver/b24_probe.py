"""Capture sanitized REST snapshots from the designated Bitrix24 test portal."""

import json
import os
import re
from collections.abc import Callable
from pathlib import Path
from random import uniform
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic, sleep
from urllib.parse import urlencode
from uuid import uuid4

import httpx

PORTAL = "b24-c53p0d.bitrix24.ru"
OUTPUT = Path("fixtures/live_snapshots")
REDACTED = "[REDACTED]"
FILENAMES = (
    "01_batch_lookup.json",
    "02_entity_merge_batch_probe.json",
    "03_requisites_and_addresses.json",
    "04_event_subscriptions.json",
)
MASTER = "PROBE_G1_MASTER"
SLAVE = "PROBE_G1_SLAVE"
COMMENT = "PROBE_G1_TIMELINE"
EVENTS = ("ONCRMCONTACTADD", "ONCRMDEALUPDATE")
EMAIL = "probe@example.invalid"
PHONE = "+12025550101"  # NANP fictional number
ERROR_CODES = frozenset("""
    ACCESS_DENIED access_denied insufficient_scope NO_AUTH_FOUND INVALID_CREDENTIALS
    QUERY_LIMIT_EXCEEDED OPERATION_TIME_LIMIT ERROR_NOT_FOUND NOT_FOUND
    ERROR_METHOD_NOT_FOUND ERROR_CORE ERROR_ARGUMENT ERROR_INTERNAL_SERVER_ERROR
    ERROR_ENTITY_NOT_FOUND ERROR_ENTITY_TYPE_NOT_SUPPORTED ERROR_ENTITY_MERGE
    HTTP_ERROR TRANSPORT_ERROR INVALID_JSON INVALID_RESPONSE 0 OWNER_NOT_FOUND
    FEATURE_NOT_AVAILABLE_ON_CURRENT_PLAN OVERLOAD_LIMIT expired_token user_access_error
    INVALID_REQUEST WRONG_AUTH_TYPE PORTAL_DELETED INTERNAL_SERVER_ERROR
""".split())
SAFE_TEXT = frozenset({
    MASTER, SLAVE, COMMENT, *EVENTS, "SUCCESS", "CONFLICT", "ERROR", "NOT_FOUND", "contact",
    "WORK", "HOME", "MOBILE", "OTHER", "PHONE", "EMAIL", "Y", "N", "0", "1",
})
SAFE_KEYS = frozenset("""
    result result_error result_total result_next result_time time start finish duration
    processing operating operating_reset_at date_start date_finish total next error
    error_description STATUS ENTITY_IDS ENTITY_ID ENTITY_TYPE ENTITY_TYPE_ID
    PRESET_ID ID id COMPANY_ID CONTACT_ID LEAD_ID AUTHOR_ID ASSIGNED_BY_ID
    CONTACT COMPANY LEAD NAME SECOND_NAME LAST_NAME TITLE HONORIFIC POST COMMENTS
    PHONE EMAIL VALUE VALUE_TYPE TYPE_ID CREATED COMMENT FILES SORT ACTIVE COUNTRY_ID
    RQ_COMPANY_NAME RQ_INN RQ_KPP RQ_OGRN RQ_OGRNIP RQ_ACC_NUM RQ_BIK RQ_BANK_NAME
    ADDRESS_1 ADDRESS_2 CITY POSTAL_CODE REGION PROVINCE COUNTRY LOC_ADDR_ID ANCHOR_ID
    ANCHOR_TYPE_ID CATEGORY_ID STAGE_ID event handler auth_type connector_id offline
    auth access_token refresh_token application_token token member_id domain
    client_endpoint server_endpoint expires_in scope status entityIds entityTypeId
    errorCode errorMessage ids mergedEntityId
    duplicate contacts companies deals presets requisites bankdetails addresses
""".split())
NUMERIC_KEYS = frozenset("""
    result result_total result_next total next ID id ENTITY_ID ENTITY_IDS ENTITY_TYPE_ID
    PRESET_ID COMPANY_ID CONTACT_ID LEAD_ID AUTHOR_ID ASSIGNED_BY_ID CONTACT COMPANY LEAD
    TYPE_ID SORT COUNTRY_ID LOC_ADDR_ID ANCHOR_ID ANCHOR_TYPE_ID CATEGORY_ID
    auth_type offline entityIds entityTypeId ids mergedEntityId
""".split())


class ProbeError(ValueError):
    """An operator-facing error whose message contains no remote data."""


def load_webhook() -> str:
    """Read the webhook from the process environment or local dotenv file."""
    value = os.environ.get("B24_WEBHOOK_URL")
    if not value and Path(".env").is_file():
        settings: dict[str, str] = {}
        for line in Path(".env").read_text(encoding="utf-8-sig").splitlines():
            key, separator, setting = line.strip().removeprefix("export ").partition("=")
            if separator and key.strip() in {"B24_WEBHOOK_URL", "BITRIX24_WEBHOOK_URL"}:
                settings[key.strip()] = setting.strip().strip("\"'")
        value = settings.get("B24_WEBHOOK_URL") or settings.get("BITRIX24_WEBHOOK_URL")
    if not value:
        raise ProbeError("B24_WEBHOOK_URL is missing")
    return value


def scrub_response(value: object, secret: str, field: str = "") -> object:
    """Preserve response shape and allowlisted values, masking unknown remote text."""
    if isinstance(value, dict):
        result: dict[str, object] = {}
        for index, (key, item) in enumerate(value.items(), 1):
            safe_key = key in SAFE_KEYS and (not secret or secret not in key)
            label = key if safe_key else f"[REDACTED_KEY_{index}]"
            result[label] = scrub_response(item, secret, key if safe_key else "")
        return result
    if isinstance(value, list):
        return [scrub_response(item, secret, field) for item in value]
    if value is None or isinstance(value, bool):
        return value
    if secret and secret in str(value):
        return REDACTED
    if field in NUMERIC_KEYS and re.fullmatch(r"[0-9]{1,8}", str(value)):
        return value
    if field in {"duration", "processing", "operating"} and type(value) in {float, int}:
        if 0 <= float(str(value)) < 100000000:
            return value
    text_fields = {"NAME", "COMMENT", "event", "ENTITY_TYPE", "VALUE_TYPE", "STATUS", "status"}
    if isinstance(value, str) and (
        value == ""
        or (field in {"error", "errorCode"} and value in ERROR_CODES)
        or (field == "error_description" and value in {
            "Access denied.", "Access denied", "Not found", "REST is available only by subscription",
            "Current authorization type is denied for this method",
        })
        or (field in text_fields and value in SAFE_TEXT)
    ):
        return value
    return REDACTED


class StartLimiter:
    """Space request starts by at least 550 ms across clients in this process."""

    def __init__(
        self,
        clock: Callable[[], float] = monotonic,
        pause: Callable[[float], None] = sleep,
    ) -> None:
        self._clock = clock
        self._pause = pause
        self._next_start = 0.0
        self._lock = Lock()

    def post(
        self, client: httpx.Client, method: str, payload: dict[str, object]
    ) -> httpx.Response:
        """Serialize requests and wait until the next permitted start."""
        with self._lock:
            remaining = self._next_start - self._clock()
            while remaining > 0:
                self._pause(remaining)
                remaining = self._next_start - self._clock()
            self._next_start = self._clock() + 0.55
            return client.post(f"{method}.json", json=payload)


_LIMITER = StartLimiter()


class B24Probe:
    """Bounded API client with a trace suitable for publishing after sanitization."""

    def __init__(
        self,
        client: httpx.Client,
        secret: str,
        limiter: StartLimiter = _LIMITER,
        pause: Callable[[float], None] = sleep,
    ) -> None:
        self._client = client
        self._secret = secret
        self._limiter = limiter
        self._pause = pause

    def call(
        self,
        method: str,
        payload: dict[str, object],
        *,
        safe_payload: dict[str, object] | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        """Retry explicit throttle rejections and record the final status and body."""
        attempts: list[int | None] = []
        for attempt in range(4):
            try:
                response = self._limiter.post(self._client, method, payload)
            except httpx.HTTPError:
                attempts.append(None)
                body: dict[str, object] = {"error": "TRANSPORT_ERROR"}
                break
            attempts.append(response.status_code)
            try:
                parsed = response.json()
            except (ValueError, RecursionError):
                parsed = {"error": "INVALID_JSON"}
            body = parsed if isinstance(parsed, dict) else {"error": "INVALID_RESPONSE"}
            batch = body.get("result")
            errors = batch.get("result_error") if method == "batch" and isinstance(batch, dict) else None
            throttled = (
                response.status_code == 429
                or body.get("error") == "QUERY_LIMIT_EXCEEDED"
                or isinstance(errors, dict) and any(
                    isinstance(item, dict) and item.get("error") == "QUERY_LIMIT_EXCEEDED"
                    for item in errors.values()
                )
            )
            if not throttled or attempt == 3:
                if not response.is_success and "error" not in body:
                    body["error"] = "HTTP_ERROR"
                break
            retry_after = response.headers.get("Retry-After", "")
            delay = int(retry_after) if re.fullmatch(r"[0-9]{1,4}", retry_after) else 0
            if delay > 120:
                break
            self._pause(max(2**attempt, delay) + uniform(0.1, 0.5))
        return body, {
            "request": {"method": method, "params": safe_payload if safe_payload is not None else
                        _scrub_request(payload, self._secret)},
            "response": scrub_response(body, self._secret),
            "http_status": attempts[-1],
            "attempt_http_statuses": attempts,
        }


def _scrub_request(payload: dict[str, object], secret: str) -> dict[str, object]:
    # These requests are constructed locally, with only IDs and probe data.
    return {key: scrub_response(value, secret, key) for key, value in payload.items()}


def _batch(
    api: B24Probe, commands: dict[str, tuple[str, dict[str, str]]],
) -> dict[str, object]:
    encoded: dict[str, str] = {}
    public: dict[str, str] = {}
    for alias, (method, params) in commands.items():
        encoded[alias] = f"{method}?{urlencode(params)}" if params else method
        masked = {k: REDACTED if k == "values[0]" else v for k, v in params.items()}
        public[alias] = f"{method}?{urlencode(masked)}" if masked else method
    _, trace = api.call("batch", {"halt": 0, "cmd": encoded},
                        safe_payload={"halt": 0, "cmd": public})
    return trace


def _cursor(*fields: str) -> dict[str, str]:
    return {"order[ID]": "ASC", "filter[>ID]": "0", "start": "-1", **{
        f"select[{index}]": field for index, field in enumerate(fields)
    }}


def _positive_id(value: object) -> int | None:
    if type(value) is int and value > 0:
        return value
    return None


def _merge(api: B24Probe) -> tuple[dict[str, object], bool]:
    steps: dict[str, object] = {}
    contacts: dict[str, int] = {}
    uncertain: list[str] = []
    marker = uuid4().hex
    cleanup_ok = True
    try:
        for role, name, field, value in (
            ("master", MASTER, "PHONE", PHONE), ("slave", SLAVE, "EMAIL", EMAIL),
        ):
            uncertain.append(name)
            body, steps[f"create_{role}"] = api.call("crm.contact.add", {
                "fields": {"NAME": name, "LAST_NAME": marker,
                           field: [{"VALUE": value, "VALUE_TYPE": "WORK"}]},
            }, safe_payload={"fields": {"NAME": name, "LAST_NAME": REDACTED,
                                        field: [{"VALUE": REDACTED, "VALUE_TYPE": "WORK"}]}})
            contact_id = _positive_id(body.get("result"))
            if contact_id is not None:
                contacts[role] = contact_id
                uncertain.remove(name)
            else:
                break
        if len(contacts) == 2 and contacts["master"] != contacts["slave"]:
            master, slave = contacts["master"], contacts["slave"]
            fields = {"ENTITY_ID": slave, "ENTITY_TYPE": "contact", "COMMENT": COMMENT}
            comment, steps["add_slave_comment"] = api.call(
                "crm.timeline.comment.add", {"fields": fields}, safe_payload={"fields": fields},
            )
            if _positive_id(comment.get("result")) is not None:
                params: dict[str, object] = {"params": {"entityTypeId": 3, "entityIds": [master, slave]}}
                _, steps["merge"] = api.call("crm.entity.mergeBatch", params, safe_payload=params)
                _, steps["read_master"] = api.call("crm.contact.get", {"id": master})
                filters = {"ENTITY_ID": master, "ENTITY_TYPE": "contact"}
                _, steps["read_master_comments"] = api.call(
                    "crm.timeline.comment.list", {"filter": filters},
                    safe_payload={"filter": filters},
                )
    finally:
        if uncertain:
            body, steps["recover_contact_ids"] = api.call("crm.contact.list", {
                "filter": {"=LAST_NAME": marker}, "select": ["ID", "NAME", "LAST_NAME"],
            }, safe_payload={"filter": {"=LAST_NAME": REDACTED},
                             "select": ["ID", "NAME", "LAST_NAME"]})
            rows = body.get("result")
            cleanup_ok = isinstance(rows, list) and not body.get("next") and "error" not in body
            if isinstance(rows, list):
                for row in rows:
                    if (isinstance(row, dict) and row.get("LAST_NAME") == marker
                            and row.get("NAME") in uncertain):
                        raw_id = row.get("ID")
                        if isinstance(raw_id, str) and re.fullmatch(r"[1-9][0-9]{0,17}", raw_id):
                            raw_id = int(raw_id)
                        recovered = _positive_id(raw_id)
                        if recovered is not None:
                            contacts[f"recovered_{len(contacts)}"] = recovered
                        else:
                            cleanup_ok = False
        absence = {"NOT_FOUND", "ERROR_NOT_FOUND", "ERROR_ENTITY_NOT_FOUND", "Not found"}
        for role, contact_id in contacts.items():
            deleted, steps[f"delete_{role}"] = api.call("crm.contact.delete", {"id": contact_id})
            if deleted.get("result") is not True:
                check, steps[f"verify_absent_{role}"] = api.call("crm.contact.get", {"id": contact_id})
                code, description = check.get("error"), check.get("error_description")
                missing = (
                    isinstance(code, str) and code in absence
                    or code == "" and isinstance(description, str) and description in absence
                )
                cleanup_ok = cleanup_ok and missing
    return {"steps": steps, "cleanup_confirmed": cleanup_ok}, "merge" in steps and cleanup_ok


def _event_examples() -> list[dict[str, object]]:
    return [{
        "event": event, "event_handler_id": "1", "data": {"FIELDS": {"ID": str(index)}},
        "ts": "1724695689",
        "auth": {"domain": "portal.example.invalid", "member_id": REDACTED,
                 "application_token": REDACTED},
    } for index, event in enumerate(EVENTS, 1)]


def _write_snapshot(path: Path, body: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, encoding="utf-8", mode="w", delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(body, file, indent=2, ensure_ascii=False, allow_nan=False)
            file.write("\n")
            file.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def capture_fixtures(webhook: str, *, transport: httpx.BaseTransport | None = None) -> None:
    """Capture four test-portal snapshots and persist only the sanitized traces."""
    match = re.fullmatch(rf"https://{re.escape(PORTAL)}/rest/[1-9][0-9]*/([a-zA-Z0-9_-]+)/?",
                         webhook.strip())
    if match is None:
        raise ProbeError("B24_WEBHOOK_URL must be a base webhook for the designated test portal")
    with httpx.Client(base_url=webhook.strip().rstrip("/") + "/", transport=transport,
                      timeout=20, trust_env=False, follow_redirects=False) as client:
        api = B24Probe(client, match[1])
        lookup = _batch(api, {
            "duplicate": ("crm.duplicate.findbycomm", {"type": "PHONE", "values[0]": PHONE}),
            "contacts": ("crm.contact.list", _cursor("ID", "NAME", "LAST_NAME", "PHONE", "EMAIL")),
            "companies": ("crm.company.list", _cursor("ID", "TITLE")),
            "deals": ("crm.deal.list", _cursor("ID", "TITLE", "CONTACT_ID", "COMPANY_ID")),
        })
        merge, merge_ok = _merge(api)
        requisites = _batch(api, {
            "presets": ("crm.requisite.preset.list", _cursor("ID", "NAME", "COUNTRY_ID")),
            "requisites": ("crm.requisite.list", _cursor(
                "ID", "ENTITY_TYPE_ID", "ENTITY_ID", "PRESET_ID", "RQ_COMPANY_NAME",
                "RQ_INN", "RQ_KPP", "RQ_OGRN",
            )),
            "bankdetails": ("crm.requisite.bankdetail.list", _cursor("ID", "ENTITY_ID", "RQ_BIK")),
            "addresses": ("crm.address.list", {}),
        })
        _, events = api.call("event.get", {})
        events["incoming_examples"] = {"source": "documented_example", "payloads": _event_examples()}
    for filename, snapshot in zip(FILENAMES, (lookup, merge, requisites, events), strict=True):
        _write_snapshot(OUTPUT / filename, {"source": "live_rest", **snapshot})
    if not merge_ok:
        raise ProbeError("Merge probe incomplete or cleanup unconfirmed; inspect the sanitized trace")

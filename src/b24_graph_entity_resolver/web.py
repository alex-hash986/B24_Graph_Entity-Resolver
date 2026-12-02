"""FastAPI webhook and loopback-only review panel."""

import hmac
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from os import environ
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates
from pydantic import Field, ValidationError
from starlette.concurrency import run_in_threadpool

from .b24_client import LIMITER, BitrixClient, BitrixError, BitrixHTTP
from .b24_probe import load_webhook
from .contracts import Contract
from .emulator import Emulator
from .g1_resolver import EVENTS, G1Resolver, RevisionConflict, WebhookEvent
from .g2_cartographer import HoldingGraph
from .g3_rollback import MergeCompensator
from .g3_sanitizer import G3Sanitizer
from .llm_gateway import LLMGateway, OpenAICompatible
from .policy import load_policy
from .storage import SQLiteStore

TEMPLATES = Jinja2Templates(directory=str(Path(__file__).with_name("templates")))
LOOPBACK = {"127.0.0.1", "::1", "localhost"}


class ReviewInput(Contract):
    revision: int = Field(ge=1, le=2**63 - 1)


async def _payload(request: Request) -> dict[str, Any]:
    content = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if content not in {"application/json", "application/x-www-form-urlencoded"}:
        raise HTTPException(415, "unsupported content type")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 65536:
            raise HTTPException(413, "request too large")
    try:
        if content == "application/json":
            data = json.loads(body)
            if isinstance(data, dict):
                return data
        else:
            fields = parse_qs(body.decode(), max_num_fields=256, keep_blank_values=True)
            if all(len(values) == 1 for values in fields.values()):
                return {key: values[0] for key, values in fields.items()}
    except ValueError:
        pass
    raise HTTPException(422, "invalid request body")


def _local(request: Request) -> None:
    if (request.client is None or request.client.host not in LOOPBACK
            or request.url.hostname not in LOOPBACK):
        raise HTTPException(403, "local review only")
    origin = request.headers.get("origin")
    if origin and urlsplit(origin).netloc != request.url.netloc:
        raise HTTPException(403, "invalid review origin")


def create_app(resolver: G1Resolver, application_token: str, *,
               emulator: Emulator | None = None,
               hygiene_report: Path = Path("var/entity_hygiene_report.xlsx")) -> FastAPI:
    """Create the webhook service using injected CRM and judge adapters."""
    if not application_token:
        raise ValueError("B24_OUTBOUND_TOKEN is required")

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        resolver.store.initialize()
        yield

    app = FastAPI(lifespan=lifespan)
    sanitizer = G3Sanitizer(resolver.store, resolver.crm, resolver.scorer.policy)
    compensator = MergeCompensator(resolver.store, resolver.crm)

    @app.exception_handler(RevisionConflict)
    async def revision_error(_: Request, exc: RevisionConflict) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(BitrixError)
    async def bitrix_error(_: Request, exc: BitrixError) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status_code=502)

    @app.post("/webhooks/bitrix24")
    async def webhook(request: Request) -> dict[str, Any]:
        payload = await _payload(request)
        auth = payload.get("auth")
        token = auth.get("application_token") if isinstance(auth, dict) else (
            payload.get("auth[application_token]"))
        if not isinstance(token, str) or not hmac.compare_digest(
            token.encode(), application_token.encode()
        ):
            raise HTTPException(401, "invalid application token")
        event = payload.get("event")
        if not isinstance(event, str):
            raise HTTPException(422, "event is required")
        if event not in EVENTS:
            return {"status": "ignored_event"}
        data = payload.get("data")
        fields = data.get("FIELDS") if isinstance(data, dict) else None
        entity_id = fields.get("ID") if isinstance(fields, dict) else payload.get("data[FIELDS][ID]")
        try:
            item = WebhookEvent(event=event, entity_id=str(entity_id), ts=str(payload.get("ts", "")),
                                event_id=str(payload.get("event_id") or ""))
        except ValidationError:
            raise HTTPException(422, "invalid event fields") from None
        return await run_in_threadpool(resolver.handle, item)

    @app.get("/health")
    def health() -> dict[str, Any]:
        with resolver.store.connect() as db:
            wal = db.execute("PRAGMA journal_mode").fetchone()[0]
        return {"status": "ok", "sqlite_journal_mode": wal,
                "limiter_rps": str(Decimal(1) / Decimal(str(LIMITER.interval))),
                "remaining_daily_budget_rub": str(resolver.gateway.remaining())}

    def panel(request: Request, template: str) -> Response:
        return TEMPLATES.TemplateResponse(request=request, name=template, context={
            "cases": resolver.cases(), "journal": resolver.journal(),
            "hygiene": resolver.store.latest_hygiene_run(),
            "holdings": [HoldingGraph.model_validate_json(value)
                         for value in resolver.store.holding_payloads()]
            if template in {"index.html", "holdings.html"} else (),
        }, headers={"Cache-Control": "no-store", "X-Frame-Options": "DENY"})

    @app.get("/ui", response_class=HTMLResponse)
    def ui(request: Request) -> Response:
        _local(request)
        return panel(request, "index.html")

    @app.get("/ui/holdings", response_class=HTMLResponse)
    def holdings(request: Request) -> Response:
        _local(request)
        return panel(request, "holdings.html")

    def action_response(request: Request, result: dict[str, Any]) -> Response:
        if request.headers.get("hx-request") == "true":
            return panel(request, "panel.html")
        if request.headers.get("content-type", "").startswith("application/x-www-form-urlencoded"):
            return RedirectResponse("/ui", status_code=303)
        return JSONResponse(result)

    async def review_revision(request: Request) -> int:
        data = await _payload(request)
        if (request.headers.get("content-type", "").startswith("application/x-www-form-urlencoded")
            and isinstance(data.get("revision"), str) and data["revision"].isascii()
            and data["revision"].isdigit() and len(data["revision"]) <= 19):
            data["revision"] = int(data["revision"])
        try:
            return ReviewInput.model_validate(data).revision
        except ValidationError:
            raise HTTPException(422, "valid revision required") from None

    async def review(request: Request, edge_id: str, approve: bool) -> Response:
        _local(request)
        revision = await review_revision(request)
        result = await run_in_threadpool(resolver.review, edge_id, revision, approve=approve)
        return await run_in_threadpool(action_response, request, result)

    @app.post("/api/v1/merges/{edge_id}/approve")
    async def approve(request: Request, edge_id: str) -> Response:
        return await review(request, edge_id, True)

    @app.post("/api/v1/merges/{edge_id}/reject")
    async def reject(request: Request, edge_id: str) -> Response:
        return await review(request, edge_id, False)

    @app.post("/ui/hygiene")
    async def hygiene(request: Request) -> Response:
        _local(request)
        result = await run_in_threadpool(sanitizer.run, hygiene_report)
        return await run_in_threadpool(action_response, request, result)

    @app.get("/ui/hygiene/report")
    def download_hygiene_report(request: Request) -> Response:
        _local(request)
        latest = resolver.store.latest_hygiene_run()
        if latest is None or latest["status"] != "COMPLETED":
            raise HTTPException(404, "no completed audit")
        path = Path(latest["report_out"])
        if path.suffix.lower() != ".xlsx" or not path.is_file():
            raise HTTPException(404, "audit workbook is unavailable")
        return FileResponse(path, filename="entity_hygiene_report.xlsx",
                            headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"})

    @app.post("/api/v1/merges/{merge_id}/rollback")
    async def rollback(request: Request, merge_id: str) -> Response:
        _local(request)
        revision = await review_revision(request)
        entry = await run_in_threadpool(lambda: next(
            (item for item in resolver.journal() if item["merge_id"] == merge_id), None,
        ))
        if resolver.restore is not None and entry and not entry["batch_run_id"] and (
            entry["status"] == "MERGED"
        ):
            result = await run_in_threadpool(resolver.rollback, merge_id, revision)
        else:
            try:
                result = await run_in_threadpool(compensator.rollback, merge_id, revision=revision)
            except ValueError as exc:
                raise RevisionConflict(str(exc)) from None
        return await run_in_threadpool(action_response, request, result)

    if emulator is not None:
        @app.post("/emulator/rest/{method}.json")
        async def emulator_rest(request: Request, method: str) -> dict[str, Any]:
            _local(request)
            params = await _payload(request)
            return {"result": await run_in_threadpool(emulator, method, params)}

    return app


def build_app(db: Path, policy: Path, mode: str | None, judge: str) -> FastAPI:
    """Assemble a single-portal application from CLI options and environment."""
    config = {}
    dotenv = Path(".env")
    if dotenv.is_file():
        for line in dotenv.read_text(encoding="utf-8-sig").splitlines():
            key, sep, value = line.strip().removeprefix("export ").partition("=")
            if sep and not key.startswith("#"):
                config[key.strip()] = value.strip().strip("\"'")
    config.update(environ)
    mode = mode or config.get("APP_MODE") or "emulator"
    if mode not in {"emulator", "cloud"}:
        raise ValueError("APP_MODE must be emulator or cloud")
    app_token = config.get("B24_OUTBOUND_TOKEN") or ("local-emulator" if mode == "emulator" else "")
    secret = (config.get("G1_HMAC_SECRET") or app_token).encode()
    db.parent.mkdir(parents=True, exist_ok=True)
    store = SQLiteStore(db)
    emulator = None
    if mode == "emulator":
        path = Path("var/emulator.sqlite3")
        path.parent.mkdir(exist_ok=True)
        emulator = Emulator(path)
        crm = BitrixClient(emulator)
    else:
        crm = BitrixClient(BitrixHTTP(config.get("B24_WEBHOOK_URL") or load_webhook()))
    transport = None
    if judge == "llm":
        transport = OpenAICompatible(
            config.get("OPENAI_BASE_URL") or "https://api.openai.com/v1", config.get("OPENAI_API_KEY", ""))
    gateway = LLMGateway(
        store, secret, Decimal(config.get("MAX_CYCLE_COST_RUB") or "0"),
        fast_model=config.get("FAST_LLM_MODEL") or ("mock-fast" if not transport else ""),
        smart_model=config.get("SMART_LLM_MODEL") or ("mock-smart" if not transport else ""),
        embedding_model=config.get("EMBEDDING_MODEL") or "mock-embedding", transport=transport,
        input_rate=Decimal(config.get("LLM_INPUT_RUB_PER_TOKEN") or "0"),
        output_rate=Decimal(config.get("LLM_OUTPUT_RUB_PER_TOKEN") or "0"),
    )
    if transport and (not transport.api_key or not gateway.fast_model or not gateway.smart_model
                      or gateway.input_rate <= 0 or gateway.output_rate <= 0):
        raise ValueError("LLM mode requires credentials, both chat model IDs and both token rates")
    resolver = G1Resolver(store, crm, load_policy(policy), gateway, secret,
                          restore=emulator.restore if emulator else None)
    return create_app(resolver, app_token, emulator=emulator)




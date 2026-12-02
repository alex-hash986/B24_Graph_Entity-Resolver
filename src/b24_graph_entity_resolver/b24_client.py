"""Bitrix24 REST adapter and typed card projection."""

from collections.abc import Callable
from datetime import datetime
from random import uniform
from threading import Lock
from time import monotonic, sleep
from typing import Any
from urllib.parse import urlencode

import httpx

from .contracts import ContactChannels, EntityCard, EntityRef, EntityType, Requisites, TimelineEntry

TYPE_IDS = {EntityType.LEAD: 1, EntityType.DEAL: 2, EntityType.CONTACT: 3,
            EntityType.COMPANY: 4}
MULTIFIELDS = ("PHONE", "EMAIL", "IM", "WEB")
REST = Callable[[str, dict[str, Any]], Any]


class BitrixError(RuntimeError):
    """A REST operation failed or returned an unexpected contract."""


class CardNotFound(BitrixError):
    """The portal explicitly reported that the requested record is missing."""


class RestRejected(BitrixError):
    """The portal explicitly rejected the request."""


class RateLimiter:
    """Space REST requests across every HTTP client in this process."""

    interval = 0.5

    def __init__(self) -> None:
        self.lock = Lock()
        self.last = float("-inf")

    def wait(self) -> None:
        """Acquire the next request slot."""
        with self.lock:
            sleep(max(0, self.last + self.interval - monotonic()))
            self.last = monotonic()


LIMITER = RateLimiter()


class BitrixHTTP:
    """Call a Bitrix24 webhook without logging its URL or response bodies."""

    def __init__(self, url: str, client: httpx.Client | None = None) -> None:
        if httpx.URL(url).scheme != "https" or not httpx.URL(url).host:
            raise ValueError("B24_WEBHOOK_URL must be HTTPS")
        self.url = url.rstrip("/")
        self.client = client

    def __call__(self, method: str, params: dict[str, Any]) -> Any:
        read = method == "batch" or method.endswith((".get", ".list", ".fields", ".findbycomm"))
        for attempt in range(4):
            LIMITER.wait()
            try:
                if self.client is None:
                    response = httpx.post(f"{self.url}/{method}.json", json=params, timeout=15)
                else:
                    response = self.client.post(f"{self.url}/{method}.json", json=params)
            except httpx.HTTPError:
                raise BitrixError(f"{method}: transport failure") from None
            try:
                body = response.json(parse_float=str)
            except ValueError:
                body = {}
            if not isinstance(body, dict):
                body = {}
            nested = body.get("result")
            errors = nested.get("result_error") if isinstance(nested, dict) else None
            limited = (response.status_code == 429 or body.get("error") == "QUERY_LIMIT_EXCEEDED"
                       or isinstance(errors, dict) and any(
                           isinstance(error, dict) and error.get("error") == "QUERY_LIMIT_EXCEEDED"
                           for error in errors.values()))
            transient = response.status_code in (502, 503, 504)
            if attempt < 3 and (limited or transient and read):
                sleep(0.5 * 2**attempt + uniform(0, 0.25))
                continue
            if (method in {"crm.contact.get", "crm.lead.get", "crm.company.get"} and
                    (body.get("error") in ("NOT_FOUND", "ERROR_NOT_FOUND", "CRM_ENTITY_NOT_FOUND")
                     or body.get("error_description") in ("Not found", "Not Found"))):
                raise CardNotFound(f"{method}: record not found")
            if limited or response.status_code in (400, 401, 403, 404, 422):
                raise RestRejected(f"{method}: REST rejected ({response.status_code})")
            if not response.is_success or body.get("error") or "result" not in body:
                raise BitrixError(f"{method}: REST failure ({response.status_code})")
            return body["result"]
        raise AssertionError("REST retry loop exhausted")


def command(method: str, params: dict[str, Any]) -> str:
    """Encode flat bracketed parameters for the batch API."""
    return f"{method}?{urlencode(params, doseq=True)}"


def values(row: dict[str, Any], field: str) -> tuple[str, ...]:
    """Extract verbatim multifield values."""
    return tuple(item["VALUE"] for item in row.get(field) or []
                 if isinstance(item, dict) and isinstance(item.get("VALUE"), str)
                 and item["VALUE"])


def project(ref: EntityRef, snapshot: dict[str, Any]) -> EntityCard:
    """Convert CRM fields to the shared scoring contract."""
    row = snapshot["card"]
    req: dict[str, Any] = next(iter(snapshot.get("requisites", [])), {})
    timeline = []
    for item in snapshot.get("comments", []):
        date = datetime.fromisoformat(item["CREATED"])
        if date.utcoffset() is not None:
            timeline.append(TimelineEntry(occurred_at=date, channel="bitrix24",
                                          text=item.get("COMMENT")))
    return EntityCard(
        **ref.model_dump(),
        responsible_id=str(row["ASSIGNED_BY_ID"]) if row.get("ASSIGNED_BY_ID") else None,
        full_name=" ".join(str(row[f]) for f in ("NAME", "SECOND_NAME", "LAST_NAME")
                           if row.get(f)) or None,
        company_name=row.get("COMPANY_TITLE") or (
            row.get("TITLE") if ref.entity_type == EntityType.COMPANY else None),
        contacts=ContactChannels(phones=values(row, "PHONE"), emails=values(row, "EMAIL"),
                                 messengers=values(row, "IM")),
        requisites=Requisites(inn=req.get("RQ_INN"), kpp=req.get("RQ_KPP")),
        timeline=tuple(timeline),
        inquiry_text=row.get("COMMENTS") or None,
    )


class BitrixClient:
    """Read candidate cards and execute CRM operations through a REST transport."""

    def __init__(self, rest: REST) -> None:
        self.rest = rest

    def batch(self, commands: dict[str, str]) -> dict[str, Any]:
        """Read a batch, requiring an outcome for each command."""
        reply = self.rest("batch", {"halt": 0, "cmd": commands})
        results = reply["result"]
        if reply.get("result_error") or set(commands) - set(results):
            raise BitrixError("batch: incomplete result")
        return dict(results)

    def rows(self, method: str, filters: dict[str, Any],
             select: tuple[str, ...] = ()) -> list[dict[str, Any]]:
        """Scan matching records using advancing ID cursors."""
        result: list[dict[str, Any]] = []
        cursor = 0
        while True:
            params = {"order[ID]": "ASC", "start": -1, **filters, "filter[>ID]": cursor,
                      **{f"select[{i}]": field for i, field in enumerate(select)}}
            page = self.batch({"page": command(method, params)})["page"]
            if not page:
                return result
            ids = [int(row["ID"]) for row in page]
            if ids != sorted(set(ids)) or ids[0] <= cursor:
                raise BitrixError(f"{method}: nonadvancing ID cursor")
            result.extend(page)
            cursor = ids[-1]

    def cursor_scan(
        self, requests: dict[str, tuple[str, dict[str, Any]]],
    ) -> dict[str, list[dict[str, Any]]]:
        """Read independent ID streams in parallel within each read-only batch."""
        streams = {name: 0 for name in requests}
        rows: dict[str, list[dict[str, Any]]] = {name: [] for name in requests}
        while streams:
            pages = self.batch({
                name: command(requests[name][0], {
                    **requests[name][1], "order[ID]": "ASC", "filter[>ID]": cursor,
                }) for name, cursor in streams.items()
            })
            for name, page in pages.items():
                if not page:
                    del streams[name]
                    continue
                ids = [int(row["ID"]) for row in page]
                if ids != sorted(set(ids)) or ids[0] <= streams[name]:
                    raise BitrixError(f"{name}: nonadvancing ID cursor")
                rows[name].extend(page)
                streams[name] = ids[-1]
        return rows

    def deal_ids_for_contact(self, contact_id: str) -> set[str]:
        """Read primary and secondary deal associations through the universal filter."""
        cursor = 0
        ids: set[str] = set()
        while True:
            result = self.rest("crm.item.list", {
                "entityTypeId": 2, "filter": {"contactIds": int(contact_id), ">id": cursor},
                "order": {"id": "ASC"}, "select": ["id"],
            })
            page = [int(row["id"]) for row in result["items"]]
            if not page:
                return ids
            if page != sorted(set(page)) or page[0] <= cursor:
                raise BitrixError("crm.item.list: nonadvancing deal cursor")
            cursor = page[-1]
            ids.update(map(str, page))

    def merge_snapshot(self, ref: EntityRef) -> dict[str, Any]:
        """Capture full card fields and deal relationships for compensation."""
        kind = ref.entity_type.value.lower()
        card = self.rest(f"crm.{kind}.get", {"id": ref.entity_id})
        requisites = self.requisites(ref) if kind in {"contact", "company"} else []
        requisite_details = {str(row["ID"]): {
            "bank_details": self.bank_details(str(row["ID"])),
            "addresses": self.addresses(str(row["ID"])),
        } for row in requisites}
        deals = self.cursor_scan({"deals": ("crm.deal.list", {
            f"filter[{kind.upper()}_ID]": ref.entity_id,
        })})["deals"]
        bindings: dict[str, Any] = {}
        if kind == "contact":
            by_id = {str(row["ID"]): row for row in deals}
            for deal_id in sorted(self.deal_ids_for_contact(ref.entity_id) | by_id.keys(), key=int):
                if deal_id not in by_id:
                    by_id[deal_id] = self.rest("crm.deal.get", {"id": deal_id})
                bindings[deal_id] = self.rest("crm.deal.contact.items.get", {"id": deal_id})
            deals = list(by_id.values())
        related = (self.contact_companies(ref.entity_id) if kind == "contact" else
                   self.company_contacts(ref.entity_id) if kind == "company" else [])
        return {"card": card, "requisites": requisites, "requisite_details": requisite_details,
                "comments": self.comments(ref), "deal_contacts": bindings, "deals": deals,
                "contact_company_links": related}

    def lead_deal_readonly(self) -> bool:
        """Check whether this portal can restore a deal's lead reference."""
        info = self.rest("crm.deal.fields", {}).get("LEAD_ID", {})
        return not info or info.get("isReadOnly") in (True, "Y", "1")

    def update_fields(self, resource: str, entity_id: str, fields: dict[str, Any]) -> None:
        """Require explicit acceptance of a CRM update."""
        if self.rest(f"{resource}.update", {"id": entity_id, "fields": fields}) is not True:
            raise BitrixError(f"{resource}.update: negative result")

    def candidates(self, source: EntityRef, row: dict[str, Any]) -> list[EntityRef]:
        """Find exact communication matches and include existing deal relationships."""
        commands = {
            f"{field}{i}": command("crm.duplicate.findbycomm",
                                  {"type": field, "values[0]": value})
            for field in ("PHONE", "EMAIL") for i, value in enumerate(values(row, field))
        }
        ids: dict[EntityType, set[str]] = {kind: set() for kind in EntityType}
        pairs = list(commands.items())
        for offset in range(0, len(pairs), 50):
            for matches in self.batch(dict(pairs[offset:offset + 50])).values():
                if isinstance(matches, dict):
                    for kind in EntityType:
                        ids[kind].update(map(str, matches.get(kind.value, [])))
        for kind in (EntityType.CONTACT, EntityType.COMPANY, EntityType.LEAD):
            linked = row.get(f"{kind.value}_ID")
            if linked and str(linked) != "0":
                ids[kind].add(str(linked))
        relationships = {EntityType.CONTACT: "CONTACT_ID", EntityType.COMPANY: "COMPANY_ID",
                         EntityType.LEAD: "LEAD_ID"}
        field = relationships.get(source.entity_type)
        if field:
            deals = self.rows("crm.deal.list", {f"filter[{field}]": source.entity_id}, ("ID",))
            ids[EntityType.DEAL].update(str(deal["ID"]) for deal in deals)
        found: list[EntityRef] = []
        for kind, matches in ids.items():
            # Same-name lookup also admits candidates with nickname or text evidence.
            names = {f"filter[{field}]": row[field] for field in ("NAME", "LAST_NAME")
                     if row.get(field)}
            if kind in (EntityType.CONTACT, EntityType.LEAD) and names:
                named = self.rows(f"crm.{kind.value.lower()}.list", names, ("ID",))
                matches.update(str(item["ID"]) for item in named)
            if source.entity_type == kind:
                matches.discard(source.entity_id)
            if matches:
                records = self.rows(f"crm.{kind.value.lower()}.list",
                                    {"filter[ID][]": sorted(matches, key=int)}, ("ID",))
                found.extend(EntityRef(entity_type=kind, entity_id=str(item["ID"]))
                             for item in records)
        return found

    def requisites(self, ref: EntityRef) -> list[dict[str, Any]]:
        """Read all requisites owned by the given company or contact."""
        return self.rows("crm.requisite.list", {
            "filter[ENTITY_TYPE_ID]": TYPE_IDS[ref.entity_type],
            "filter[ENTITY_ID]": ref.entity_id,
        })

    def bank_details(self, requisite_id: str) -> list[dict[str, Any]]:
        """Read bank details of a requisite."""
        return self.rows("crm.requisite.bankdetail.list", {"filter[ENTITY_ID]": requisite_id})

    def offset_rows(self, method: str, filters: dict[str, Any],
                    order: tuple[str, ...]) -> list[dict[str, Any]]:
        """Read an endpoint whose rows have a composite key or use offset paging."""
        rows: list[dict[str, Any]] = []
        previous = None
        while True:
            page = self.batch({"page": command(method, {
                **filters, **{f"order[{key}]": "ASC" for key in order}, "start": len(rows),
            })})["page"]
            if page and previous and (page == previous or (
                order == ("ID",) and int(page[0]["ID"]) <= int(previous[-1]["ID"])
            )):
                raise BitrixError(f"{method}: nonadvancing offset")
            rows.extend(page)
            if len(page) < 50:
                return rows
            previous = page

    def addresses(self, requisite_id: str) -> list[dict[str, Any]]:
        """Read addresses using the requisite owner and address type as the key."""
        return self.offset_rows("crm.address.list", {
            "filter[ENTITY_TYPE_ID]": 8, "filter[ENTITY_ID]": requisite_id,
        }, ("TYPE_ID",))

    def deal_requisite_links(self) -> list[dict[str, Any]]:
        """Read explicit customer requisite assignments on deals."""
        return self.offset_rows("crm.requisite.link.list", {
            "filter[ENTITY_TYPE_ID]": 2,
        }, ("ENTITY_ID",))

    def deal_invoices(self, deal_id: str) -> list[dict[str, Any]]:
        """Read smart invoices attached to an issued deal."""
        invoices: list[dict[str, Any]] = []
        cursor = 0
        while True:
            result = self.rest("crm.item.list", {
                "entityTypeId": 31, "order": {"id": "ASC"},
                "filter": {"parentId2": deal_id, ">id": cursor}, "start": -1,
                "select": ["id", "stageId", "stageSemanticId", "opportunity", "currencyId"],
            })
            page = result["items"]
            if not page:
                return invoices
            ids = [int(row["id"]) for row in page]
            if ids != sorted(set(ids)) or ids[0] <= cursor:
                raise BitrixError("crm.item.list: nonadvancing ID cursor")
            invoices.extend(page)
            cursor = ids[-1]

    def invoice_payments(self, invoice_id: str) -> list[dict[str, Any]]:
        """Read all settled payment documents on a smart invoice."""
        return self.offset_rows("crm.item.payment.list", {
            "entityTypeId": 31, "entityId": invoice_id, "filter[paid]": "Y",
        }, ("id",))

    def company_contacts(self, company_id: str) -> list[dict[str, Any]]:
        """Read contact bindings for a company."""
        result: list[dict[str, Any]] = self.rest("crm.company.contact.items.get", {"id": company_id})
        return result

    def contact_companies(self, contact_id: str) -> list[dict[str, Any]]:
        """Read company bindings for a contact."""
        result: list[dict[str, Any]] = self.rest("crm.contact.company.items.get", {"id": contact_id})
        return result

    def comments(self, ref: EntityRef) -> list[dict[str, Any]]:
        """Read all timeline comments for a card."""
        return self.offset_rows("crm.timeline.comment.list", {
            "filter[ENTITY_TYPE]": ref.entity_type.value.lower(), "filter[ENTITY_ID]": ref.entity_id,
        }, ("ID",))

    def get_company(self, company_id: str) -> dict[str, Any]:
        """Read the current company fields before a G2 update."""
        result: dict[str, Any] = self.rest("crm.company.get", {"id": company_id})
        return result

    def update_company(self, company_id: str, fields: dict[str, Any]) -> None:
        """Write company fields, requiring an affirmative business result."""
        if self.rest("crm.company.update", {"id": company_id, "fields": fields}) is not True:
            raise BitrixError("crm.company.update: negative result")

    def add_company_comment(self, company_id: str, text: str) -> None:
        """Append a comment to the company timeline."""
        result = self.rest("crm.timeline.comment.add", {"fields": {
            "ENTITY_TYPE": "company", "ENTITY_ID": company_id, "COMMENT": text,
        }})
        if isinstance(result, bool) or not str(result).isdigit() or int(result) <= 0:
            raise BitrixError("crm.timeline.comment.add: invalid comment ID")

    def snapshot(self, ref: EntityRef) -> dict[str, Any]:
        """Capture the card and all pages of its dependent CRM records."""
        kind = ref.entity_type.value.lower()
        card = self.rest(f"crm.{kind}.get", {"id": ref.entity_id})
        for field in MULTIFIELDS:
            card.setdefault(field, [])
        req = self.requisites(ref) if ref.entity_type != EntityType.DEAL else []
        comments = self.comments(ref)
        deals = [card] if kind == "deal" else (
            self.rows("crm.deal.list", {"filter[CONTACT_ID]": ref.entity_id})
            if kind == "contact" else []
        )
        bindings = {str(deal["ID"]): self.rest("crm.deal.contact.items.get", {"id": deal["ID"]})
                    for deal in deals}
        return {"card": card, "requisites": req, "comments": comments, "deal_contacts": bindings, "deals": deals}

    def merge(self, master: EntityRef, slave: EntityRef) -> str:
        """Read the business status independently of the HTTP status."""
        if master.entity_type != slave.entity_type:
            raise BitrixError("merge: different entity types")
        result = self.rest("crm.entity.mergeBatch", {"params": {
            "entityTypeId": TYPE_IDS[master.entity_type],
            "entityIds": [int(master.entity_id), int(slave.entity_id)],
        }})
        status = result.get("STATUS") if isinstance(result, dict) else None
        if status not in ("SUCCESS", "CONFLICT"):
            raise BitrixError("merge: unrecognized business status")
        return str(status)

    def notify_conflict(self, master: EntityCard) -> None:
        """Publish a timeline comment and assign a task to the card owner."""
        description = "Merge conflict (B24_MERGE_CONFLICT)"
        self.rest("crm.timeline.comment.add", {"fields": {
            "ENTITY_TYPE": master.entity_type.value.lower(), "ENTITY_ID": master.entity_id,
            "COMMENT": description,
        }})
        if master.responsible_id:
            self.rest("tasks.task.add", {"fields": {
                "TITLE": description, "RESPONSIBLE_ID": master.responsible_id,
                "DESCRIPTION": f"{master.entity_type.value} #{master.entity_id}",
            }})



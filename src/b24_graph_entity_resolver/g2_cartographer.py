"""Build and publish evidence-backed B2B holding maps from cleaned CRM nodes."""

import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from hashlib import sha256
from itertools import combinations
from typing import Any

from .b24_client import BitrixClient, BitrixError
from .contracts import (
    Contract,
    EntityCard,
    EntityRef,
    EntityType,
    EvidenceQuote,
    GraphSignal,
    Signal,
)
from .scorer import EvidenceQuoteGuard, _normalize
from .storage import SQLiteStore

_MARKER = "[G2:"
_CENTS = Decimal("0.01")
_HEAD = re.compile(r"\bголовн(?:ой|ого|ому) офис(?:а|у)?\b", re.IGNORECASE)
_PAYER = re.compile(r"\bоплата\s+(?:пойд[её]т|будет)\s+от\b|\bплательщик\s*:", re.IGNORECASE)


class Relation(StrEnum):
    BRANCH = "BRANCH"
    PARENT_COMPANY = "PARENT_COMPANY"
    PAYER_FOR = "PAYER_FOR"
    SHARED_CONTACT = "SHARED_CONTACT"


class ContactRole(StrEnum):
    DECISION_MAKER = "DECISION_MAKER"
    BUYER = "BUYER"
    ACCOUNTANT = "ACCOUNTANT"


_ROLES = {
    ContactRole.DECISION_MAKER: re.compile(r"\bлпр\b|\bпринимает решение\b", re.IGNORECASE),
    ContactRole.BUYER: re.compile(r"\bзакупщик\w*\b|\bменеджер по закупкам\b", re.IGNORECASE),
    ContactRole.ACCOUNTANT: re.compile(r"\bглавбух\w*\b|\bбухгалтер\w*\b", re.IGNORECASE),
}


class HoldingEdge(Contract):
    source_company_id: str
    target_company_id: str
    relation: Relation
    evidence: EvidenceQuote
    context: EvidenceQuote | None = None


class HoldingContact(Contract):
    contact_id: str
    name: str
    company_ids: tuple[str, ...]
    roles: dict[ContactRole, tuple[EvidenceQuote, ...]]


class HoldingCompany(Contract):
    company_id: str
    name: str
    role: str


class HoldingGraph(Contract):
    group_id: str
    head_company_id: str
    head_evidence: tuple[EvidenceQuote, ...]
    companies: tuple[HoldingCompany, ...]
    contacts: tuple[HoldingContact, ...]
    edges: tuple[HoldingEdge, ...]
    total_ltv_rub: Decimal
    active_deals_count: int
    open_receivables_rub: Decimal
    structure_hash: str

    def company_fields(self, company: HoldingCompany) -> dict[str, str | int]:
        """Project the group metrics and membership onto a CRM company."""
        return {
            "UF_CRM_GROUP_ID": self.group_id,
            "UF_CRM_GROUP_ROLE": company.role,
            "UF_CRM_GROUP_LTV": str(self.total_ltv_rub),
            "UF_CRM_GROUP_ACTIVE_DEALS": self.active_deals_count,
            "UF_CRM_GROUP_RECEIVABLES": str(self.open_receivables_rub),
        }

    def cli_result(self) -> dict[str, Any]:
        """Serialize the graph together with the exact CRM field projection."""
        return {**self.model_dump(mode="json"), "company_fields": {
            company.company_id: self.company_fields(company) for company in self.companies
        }}


def _hash(value: object) -> str:
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def _ref(kind: EntityType, key: str) -> EntityRef:
    return EntityRef(entity_type=kind, entity_id=key)


def _field(row: dict[str, Any], name: str) -> str:
    value = row.get(name)
    return "" if value is None else str(value)


def _comments(crm: BitrixClient, ref: EntityRef) -> dict[str, str]:
    return {
        f"{ref.entity_type.value}[{ref.entity_id}].comments[{row['ID']}].COMMENT": text
        for row in crm.comments(ref)
        if (text := _field(row, "COMMENT")) and not text.startswith(_MARKER)
    }


def _find(signal: GraphSignal, sources: dict[str, str], pattern: re.Pattern[str],
          ) -> tuple[EvidenceQuote, ...]:
    result = []
    for path, text in sources.items():
        if match := pattern.search(text):
            quote = _quote(signal, path, match[0], path, match[0])
            if EvidenceQuoteGuard.validate_fields(quote, sources, sources, fragments=True):
                result.append(quote)
    return tuple(result)


def _quote(signal: GraphSignal, left_path: str, left: str,
           right_path: str, right: str) -> EvidenceQuote:
    return EvidenceQuote(signal=signal, left_field=left_path, left_quote=left,
                         right_field=right_path, right_quote=right)


def _amount(value: Any) -> Decimal:
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise ValueError("CRM amounts must be decimal values")
    amount = Decimal(value)
    if not amount.is_finite():
        raise ValueError("CRM amounts must be finite")
    return amount


def _rub(deal: dict[str, Any], field_name: str) -> Decimal:
    if (_field(deal, "CURRENCY_ID") or "RUB") != "RUB":
        raise ValueError(f"Deal {deal['ID']} requires a RUB amount")
    return _amount(deal.get(field_name) or "0")


def _unpaid_invoice(item: dict[str, Any]) -> bool:
    semantic = _field(item, "stageSemanticId")
    stage = _field(item, "stageId").rsplit(":", 1)[-1]
    if stage in {"N", "S", "F", "PAID", "CANCELED"}:
        return False
    if semantic:
        return semantic == "P"
    return bool(stage)


def _invoice_balance(item: dict[str, Any], crm: BitrixClient) -> Decimal:
    invoice_id = str(item["id"])
    billed = _rub({"ID": invoice_id, "CURRENCY_ID": item.get("currencyId"),
                   "amount": item.get("opportunity")}, "amount")
    paid = sum((_rub({
        "ID": invoice_id, "CURRENCY_ID": payment.get("currency"), "amount": payment.get("sum"),
    }, "amount") for payment in crm.invoice_payments(invoice_id) if payment.get("paid") == "Y"), Decimal(0))
    return max(Decimal(0), billed - paid)


@dataclass
class _Metrics:
    ltv: Decimal = Decimal(0)
    active: int = 0
    receivables: Decimal = Decimal(0)
    deals: int = 0

    def add(self, deal: dict[str, Any], invoice_stages: frozenset[str], crm: BitrixClient) -> None:
        semantic = deal.get("STAGE_SEMANTIC_ID")
        stage = _field(deal, "STAGE_ID")
        self.deals += 1
        self.active += int(semantic == "P")
        if semantic == "S" or stage == "WON":
            self.ltv += _rub(deal, "OPPORTUNITY")
        elif (stage in invoice_stages or stage.rsplit(":", 1)[-1] in invoice_stages) and (
            semantic != "F" and str(deal.get("INVOICE_PAID", "")).upper() not in {"Y", "TRUE", "1"}
        ):
            if deal.get("OPEN_RECEIVABLES") not in (None, ""):
                outstanding = _rub(deal, "OPEN_RECEIVABLES")
            elif invoices := crm.deal_invoices(str(deal["ID"])):
                outstanding = sum((_invoice_balance(item, crm)
                                   for item in invoices if _unpaid_invoice(item)), Decimal(0))
            else:
                base = "INVOICE_AMOUNT" if deal.get("INVOICE_AMOUNT") not in (None, "") else "OPPORTUNITY"
                outstanding = _rub(deal, base) - _rub(deal, "INVOICE_PAID_AMOUNT")
            self.receivables += max(Decimal(0), outstanding)


@dataclass
class _Company:
    card: EntityCard
    names: dict[str, str] = field(default_factory=dict)
    inns: set[str] = field(default_factory=set)
    addresses: dict[str, str] = field(default_factory=dict)
    accounts: dict[str, str] = field(default_factory=dict)
    comments: dict[str, str] = field(default_factory=dict)
    deals: list[dict[str, Any]] = field(default_factory=list)

    @property
    def name(self) -> str:
        return next(iter(self.names.values()), self.card.entity_id)


def _match_fields(signal: GraphSignal, left: dict[str, str],
                  right: dict[str, str]) -> EvidenceQuote | None:
    right_values = {
        EvidenceQuoteGuard.normalize_graph(signal, value): path for path, value in sorted(right.items())
    }
    for path, value in sorted(left.items()):
        candidate = right_values.get(EvidenceQuoteGuard.normalize_graph(signal, value))
        if candidate:
            quote = _quote(signal, path, value, candidate, right[candidate])
            if EvidenceQuoteGuard.validate_fields(quote, left, right):
                return quote
    return None


def _mentions(text: str, name: str) -> str | None:
    parts = re.findall(r"[^\W_]+", name)
    if not parts:
        return None
    pattern = r"(?<!\w)" + r"[\W_]+".join(re.escape(part) for part in parts) + r"(?!\w)"
    match = re.search(pattern, text, re.IGNORECASE)
    return match[0] if match else None


def _company_mentions(text: str, companies: dict[str, _Company]) -> dict[str, tuple[str, str, str]]:
    found = {}
    for key, company in companies.items():
        for path, name in company.names.items():
            if fragment := _mentions(text, name):
                found[key] = (path, name, fragment)
                break
    return found


def _components(ids: list[str], edges: list[HoldingEdge]) -> list[tuple[str, ...]]:
    neighbors: dict[str, set[str]] = defaultdict(set)
    for edge in edges:
        neighbors[edge.source_company_id].add(edge.target_company_id)
        neighbors[edge.target_company_id].add(edge.source_company_id)
    seen: set[str] = set()
    groups = []
    for key in ids:
        if key in seen or key not in neighbors:
            continue
        pending, members = [key], {key}
        while pending:
            for other in sorted(neighbors[pending.pop()] - members):
                members.add(other)
                pending.append(other)
        seen.update(members)
        groups.append(tuple(sorted(members)))
    return groups


class G2Cartographer:
    """Join cleaned nodes to CRM evidence and synchronize the resulting holdings."""

    def __init__(self, store: SQLiteStore, crm: BitrixClient, *,
                 invoice_stages: frozenset[str] = frozenset({"INVOICE", "INVOICE_ISSUED"})) -> None:
        self.store, self.crm, self.invoice_stages = store, crm, invoice_stages

    def _company(self, card: EntityCard) -> tuple[_Company, set[str]]:
        company = _Company(card)
        key = card.entity_id
        if card.company_name:
            company.names[f"COMPANY[{key}].company_name"] = card.company_name
        if inn := _normalize(Signal.INN, card.requisites.inn or ""):
            company.inns.add(inn)
        requisites = self.crm.requisites(card.ref())
        for row in requisites:
            req_id = str(row["ID"])
            path = f"requisites[{req_id}]"
            if name := _field(row, "RQ_COMPANY_NAME"):
                company.names[f"{path}.RQ_COMPANY_NAME"] = name
            if inn := _normalize(Signal.INN, _field(row, "RQ_INN")):
                company.inns.add(inn)
            for address in self.crm.addresses(req_id):
                kind = str(address["TYPE_ID"])
                if kind in {"1", "11"} and _field(address, "ADDRESS_1").strip():
                    address_fields = ("COUNTRY", "PROVINCE", "REGION", "CITY", "ADDRESS_1", "ADDRESS_2")
                    company.addresses[f"{path}.addresses[{kind}].formatted"] = ", ".join(
                        _field(address, fld) for fld in address_fields if _field(address, fld).strip()
                    )
            for bank in self.crm.bank_details(req_id):
                if account := _field(bank, "RQ_ACC_NUM"):
                    company.accounts[f"bankdetails[{bank['ID']}].RQ_ACC_NUM"] = account
        company.comments = _comments(self.crm, card.ref())
        return company, {str(row["ID"]) for row in requisites}

    def _bindings(self, companies: dict[str, _Company],
                  contacts: dict[str, EntityCard]) -> dict[str, dict[str, str]]:
        bindings: dict[str, dict[str, str]] = defaultdict(dict)
        for company_id in companies:
            for item in self.crm.company_contacts(company_id):
                key = str(item["CONTACT_ID"])
                if key in contacts:
                    bindings[key][company_id] = f"company[{company_id}].contacts[{key}].CONTACT_ID"
        for key in contacts:
            for item in self.crm.contact_companies(key):
                company_id = str(item["COMPANY_ID"])
                if company_id in companies:
                    bindings[key].setdefault(company_id, f"contact[{key}].companies[{company_id}].contact_id")
        return bindings

    def _contacts(self, contacts: dict[str, EntityCard], bindings: dict[str, dict[str, str]],
                  companies: dict[str, _Company]) -> dict[str, HoldingContact]:
        result = {}
        for key, linked in sorted(bindings.items()):
            card = contacts[key]
            sources = _comments(self.crm, card.ref())
            row = self.crm.rest("crm.contact.get", {"id": key})
            if post := _field(row, "POST"):
                sources[f"CONTACT[{key}].POST"] = post
            for company_id in sorted(linked):
                for path, text in companies[company_id].comments.items():
                    named = [other for other, links in bindings.items() if company_id in links
                             and _mentions(text, contacts[other].full_name or "")]
                    if named == [key]:
                        sources[path] = text
            roles = {}
            for role, pattern in _ROLES.items():
                if quotes := _find(GraphSignal.CONTACT_ROLE, sources, pattern):
                    roles[role] = quotes
            result[key] = HoldingContact(contact_id=key, name=card.full_name or key,
                                         company_ids=tuple(sorted(linked)), roles=roles)
        return result

    @staticmethod
    def _add(edges: list[HoldingEdge], source: str, target: str, relation: Relation,
             quote: EvidenceQuote, *, context: EvidenceQuote | None = None) -> None:
        edges.append(HoldingEdge(source_company_id=source, target_company_id=target,
                                 relation=relation, evidence=quote, context=context))

    def _deal_evidence(self, companies: dict[str, _Company],
                       owners: dict[str, str], edges: list[HoldingEdge]) -> None:
        deals: dict[str, str] = {}
        for key, company in companies.items():
            for deal in self.crm.rows("crm.deal.list", {"filter[COMPANY_ID]": key}):
                deal_id = str(deal["ID"])
                deals[deal_id] = key
                company.deals.append(deal)
                company.comments.update(_comments(self.crm, _ref(EntityType.DEAL, deal_id)))
        if not deals or not owners:
            return
        for row in self.crm.deal_requisite_links():
            deal_id, req_id = str(row["ENTITY_ID"]), str(row["REQUISITE_ID"])
            customer, payer = deals.get(deal_id), owners.get(req_id)
            if customer and payer and customer != payer:
                left = f"deal_requisites[{deal_id}].REQUISITE_ID"
                right = f"requisites[{req_id}].ID"
                quote = _quote(GraphSignal.REQUISITE_LINK, left, req_id, right, req_id)
                if EvidenceQuoteGuard.validate_fields(quote, {left: req_id}, {right: req_id}):
                    self._add(edges, payer, customer, Relation.PAYER_FOR, quote)

    def build(self) -> tuple[HoldingGraph, ...]:
        """Read the cleaned node set and construct deterministic connected components."""
        companies: dict[str, _Company] = {}
        contacts: dict[str, EntityCard] = {}
        owners: dict[str, str] = {}
        for card in self.store.graph_nodes():
            key = card.entity_id
            if card.entity_type == EntityType.COMPANY:
                companies[key], req_ids = self._company(card)
                owners.update(dict.fromkeys(req_ids, key))
            else:
                contacts[key] = card
        if len(companies) < 2:
            return ()
        edges: list[HoldingEdge] = []
        self._deal_evidence(companies, owners, edges)
        bindings = self._bindings(companies, contacts)
        for key, linked in sorted(bindings.items()):
            for left, right in combinations(sorted(linked), 2):
                sources = dict.fromkeys(linked.values(), key)
                quote = _quote(GraphSignal.CONTACT_BINDING, linked[left], key, linked[right], key)
                if EvidenceQuoteGuard.validate_fields(quote, sources, sources):
                    self._add(edges, left, right, Relation.SHARED_CONTACT, quote)
        addresses = []
        for (left, a), (right, b) in combinations(companies.items(), 2):
            if a.inns and b.inns and a.inns.isdisjoint(b.inns):
                if address_match := _match_fields(GraphSignal.ADDRESS, a.addresses, b.addresses):
                    addresses.append((left, right, address_match))
                    self._add(edges, left, right, Relation.BRANCH, address_match)
            if account_match := _match_fields(GraphSignal.BANK_ACCOUNT, a.accounts, b.accounts):
                # A shared account gives no direction. Record both directions.
                self._add(edges, left, right, Relation.PAYER_FOR, account_match)
                self._add(edges, right, left, Relation.PAYER_FOR, _reverse(account_match))

        head_evidence: dict[str, list[EvidenceQuote]] = defaultdict(list)
        for key, company in companies.items():
            for path, comment in company.comments.items():
                for pattern, relation in ((_HEAD, Relation.PARENT_COMPANY), (_PAYER, Relation.PAYER_FOR)):
                    match = pattern.search(comment)
                    if not match:
                        continue
                    clause = re.split(r"[.!?;\n]", comment[match.end():], maxsplit=1)[0]
                    mentions = _company_mentions(clause, companies)
                    if not mentions and relation == Relation.PARENT_COMPANY and re.fullmatch(
                        r"(?:мы\s*[—–-]?\s*)?головной офис[.\s]*", comment.strip(), re.IGNORECASE
                    ):
                        head_evidence[key].extend(_find(GraphSignal.TIMELINE, {path: comment}, _HEAD))
                    if len(mentions) != 1:
                        continue
                    target, (name_path, name, fragment) = next(iter(mentions.items()))
                    quote = _quote(GraphSignal.TIMELINE, path, fragment, name_path, name)
                    if EvidenceQuoteGuard.validate_fields(
                        quote, {path: comment}, companies[target].names, fragments=True,
                    ):
                        context_text = comment[match.start():match.end() + len(clause)].strip()
                        context = _quote(GraphSignal.TIMELINE, path, context_text, path, context_text)
                        if not EvidenceQuoteGuard.validate_fields(
                            context, {path: comment}, {path: comment}, fragments=True,
                        ):
                            continue
                        if relation == Relation.PARENT_COMPANY:
                            head_evidence[target].append(context)
                        if target != key:
                            self._add(edges, target, key, relation, _reverse(quote), context=context)
        mapped_contacts = self._contacts(contacts, bindings, companies)
        groups = _components(list(companies), edges)
        totals = {key: _Metrics() for members in groups for key in members}
        for key, company_totals in totals.items():
            for deal in companies[key].deals:
                company_totals.add(deal, self.invoice_stages, self.crm)

        def rank(key: str) -> tuple[bool, Decimal, int, str]:
            metrics = totals[key]
            return not head_evidence[key], -metrics.ltv, -metrics.deals, key

        result = []
        for members in groups:
            head = min(members, key=rank)
            member_set = set(members)
            group_edges = [edge for edge in edges if edge.source_company_id in member_set
                           and edge.evidence.signal != GraphSignal.ADDRESS]
            branches = set()
            for left, right, quote in addresses:
                if left not in member_set:
                    continue
                parent, branch = sorted((left, right), key=rank)
                if parent != left:
                    quote = _reverse(quote)
                self._add(group_edges, parent, branch, Relation.PARENT_COMPANY, quote)
                self._add(group_edges, branch, parent, Relation.BRANCH, _reverse(quote))
                branches.add(branch)
            branches.update(edge.target_company_id for edge in group_edges
                            if edge.relation == Relation.PARENT_COMPANY)
            group_companies = tuple(HoldingCompany(
                company_id=key, name=companies[key].name,
                role="HEAD" if key == head else "BRANCH" if key in branches else "MEMBER",
            ) for key in members)
            group_contacts = tuple(c for c in mapped_contacts.values() if member_set.intersection(c.company_ids))
            metrics = [totals[key] for key in members]
            links = sorted({(e.source_company_id, e.target_company_id, e.relation) for e in group_edges})
            structure = _hash((head, [(c.company_id, c.role) for c in group_companies], links,
                               [(c.contact_id, c.company_ids, sorted(c.roles)) for c in group_contacts]))
            result.append(HoldingGraph(
                group_id=f"g2-{_hash(members)[:20]}", head_company_id=head,
                head_evidence=tuple(head_evidence[head]), companies=group_companies,
                contacts=group_contacts, edges=tuple(group_edges), structure_hash=structure,
                total_ltv_rub=sum((m.ltv for m in metrics), Decimal(0)).quantize(_CENTS, ROUND_HALF_UP),
                active_deals_count=sum(m.active for m in metrics),
                open_receivables_rub=sum((m.receivables for m in metrics), Decimal(0)).quantize(
                    _CENTS, ROUND_HALF_UP,
                ),
            ))
        return tuple(result)

    def run(self, *, dry_run: bool = False) -> tuple[HoldingGraph, ...]:
        """Build the map and optionally synchronize company fields and timelines."""
        graphs = self.build()
        if dry_run:
            return graphs
        for graph in graphs:
            for company in graph.companies:
                key = company.company_id
                fields = graph.company_fields(company)
                before = self.crm.get_company(key)
                if any(str(before.get(name)) != str(value) for name, value in fields.items()):
                    self.store.prepare_group_update(
                        _ref(EntityType.COMPANY, key), {name: before.get(name) for name in fields},
                    )
                    self.crm.update_company(key, fields)
            self._publish(graph)
        self._clear_departed(graphs)
        self.store.save_holdings(
            [(graph.group_id, graph.model_dump_json()) for graph in graphs],
            tuple((edge.source_company_id, edge.target_company_id, edge.relation.value)
                  for graph in graphs for edge in graph.edges),
        )
        return graphs

    def _clear_departed(self, graphs: tuple[HoldingGraph, ...]) -> None:
        current = {company.company_id for group in graphs for company in group.companies}
        eligible = {card.entity_id for card in self.store.graph_nodes()
                    if card.entity_type == EntityType.COMPANY}
        for value in self.store.holding_payloads():
            previous = HoldingGraph.model_validate_json(value)
            for company in previous.companies:
                key = company.company_id
                if key in current or key not in eligible:
                    continue
                before = self.crm.get_company(key)
                if before.get("UF_CRM_GROUP_ID") == previous.group_id:
                    names = previous.company_fields(company)
                    self.store.prepare_group_update(
                        _ref(EntityType.COMPANY, key), {name: before.get(name) for name in names},
                    )
                    self.crm.update_company(key, dict.fromkeys(names, ""))

    def _publish(self, graph: HoldingGraph) -> None:
        head = graph.head_company_id
        marker = f"{_MARKER}{graph.structure_hash}]"
        ref = _ref(EntityType.COMPANY, head)
        key = f"g2:timeline:{head}:{graph.structure_hash}"
        if any(_field(row, "COMMENT").startswith(marker) for row in self.crm.comments(ref)):
            return
        if not self.store.claim_group_publication(key, ref):
            if any(_field(row, "COMMENT").startswith(marker) for row in self.crm.comments(ref)):
                return
            raise BitrixError(f"G2: timeline publication requires reconciliation for company {head}")
        lines = [f"{marker} Холдинг {graph.group_id}, головная компания #{head}"]
        lines.extend(f"#{c.company_id} {c.name} ({c.role})" for c in graph.companies)
        lines.extend(f"#{left} → #{right}: {relation}" for left, right, relation in sorted({
            (e.source_company_id, e.target_company_id, e.relation) for e in graph.edges
        }))
        lines.extend(f"Контакт #{c.contact_id} {c.name}: {', '.join(sorted(c.roles)) or 'роль не определена'}"
                     f" · компании {', '.join(c.company_ids)}" for c in graph.contacts)
        self.crm.add_company_comment(head, "\n".join(lines))


def _reverse(quote: EvidenceQuote) -> EvidenceQuote:
    return EvidenceQuote(signal=quote.signal, left_field=quote.right_field, left_quote=quote.right_quote,
                         right_field=quote.left_field, right_quote=quote.left_quote)

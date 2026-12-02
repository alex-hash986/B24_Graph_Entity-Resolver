"""SQLite-backed Bitrix24 REST and batch emulator."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

from .b24_client import MULTIFIELDS, TYPE_IDS, BitrixError, CardNotFound, values
from .storage import SQLiteStore


class Emulator(SQLiteStore):
    """Persist emulator records independently of the resolver journal."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        with self._write() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS records (
                resource TEXT, id INTEGER, payload TEXT NOT NULL CHECK(json_valid(payload)),
                PRIMARY KEY(resource, id)) STRICT""")
            db.execute("""CREATE TABLE IF NOT EXISTS merge_deltas (
                resource TEXT NOT NULL, master INTEGER NOT NULL, slave INTEGER NOT NULL,
                changes TEXT NOT NULL CHECK(json_valid(changes)),
                PRIMARY KEY(resource, master, slave)) STRICT""")
            db.execute("""CREATE TABLE IF NOT EXISTS company_contacts (
                company_id INTEGER NOT NULL, contact_id INTEGER NOT NULL,
                PRIMARY KEY(company_id, contact_id)) STRICT""")
            db.execute("""CREATE TABLE IF NOT EXISTS resource_sequences (
                resource TEXT PRIMARY KEY, last_id INTEGER NOT NULL) STRICT""")

    def __call__(self, method: str, params: dict[str, Any]) -> Any:
        if method == "batch":
            results, errors = {}, {}
            for name, command in params["cmd"].items():
                verb, _, query = command.partition("?")
                args = {key: items if key.endswith("[]") else items[0]
                        for key, items in parse_qs(query).items()}
                try:
                    results[name] = self(verb, args)
                except BitrixError as exc:
                    errors[name] = {"error": str(exc)}
            return {"result": results, "result_error": errors}
        with self._write() as db:
            if method == "crm.entity.mergeBatch":
                request = params["params"]
                kind = next(k.value.lower() for k, v in TYPE_IDS.items()
                            if v == request["entityTypeId"])
                master, slave = request["entityIds"]
                cards = [db.execute("SELECT payload FROM records WHERE resource=? AND id=?",
                                    (f"crm.{kind}", key)).fetchone() for key in (master, slave)]
                if any(card is None for card in cards):
                    raise BitrixError("missing merge card")
                left, right = (json.loads(card[0]) for card in cards)
                if left.get("MERGE_CONFLICT") or right.get("MERGE_CONFLICT"):
                    return {"STATUS": "CONFLICT", "ENTITY_IDS": [master, slave]}
                for field in MULTIFIELDS:
                    merged_values: dict[tuple[str, str], dict[str, Any]] = {}
                    for item in (left.get(field) or []) + (right.get(field) or []):
                        merged_values.setdefault((item["VALUE"], item.get("VALUE_TYPE") or "WORK"),
                                                 item)
                    left[field] = [{**item, "ID": str(index)}
                                   for index, item in enumerate(merged_values.values(), 1)]
                resource = f"crm.{kind}"
                changes = [(resource, master, cards[0][0], json.dumps(left)),
                           (resource, slave, cards[1][0], None)]
                db.execute("UPDATE records SET payload=? WHERE resource=? AND id=?",
                           (changes[0][3], resource, master))
                db.execute("DELETE FROM records WHERE resource=? AND id=?", (f"crm.{kind}", slave))
                for resource, key, payload in db.execute(
                    "SELECT resource,id,payload FROM records WHERE resource IN "
                    "('crm.timeline.comment','crm.requisite','crm.deal.contact.items','crm.deal')"
                ).fetchall():
                    record = json.loads(payload)
                    if resource == "crm.deal.contact.items" and kind == "contact":
                        if any(str(item["CONTACT_ID"]) == str(slave) for item in record):
                            linked: dict[str, dict[str, Any]] = {}
                            for item in record:
                                if str(item["CONTACT_ID"]) == str(slave):
                                    item["CONTACT_ID"] = str(master)
                                contact_id = str(item["CONTACT_ID"])
                                if contact_id not in linked or item.get("IS_PRIMARY") == "Y":
                                    linked[contact_id] = item
                            record = list(linked.values())
                    elif resource == "crm.deal":
                        field = f"{kind.upper()}_ID"
                        if str(record.get(field)) == str(slave):
                            record[field] = str(master)
                    elif isinstance(record, dict) and str(record.get("ENTITY_ID")) == str(slave):
                        if (record.get("ENTITY_TYPE") == kind or
                                str(record.get("ENTITY_TYPE_ID")) == str(request["entityTypeId"])):
                            record["ENTITY_ID"] = str(master)
                    updated = json.dumps(record)
                    if updated != payload:
                        changes.append((resource, key, payload, updated))
                        db.execute("UPDATE records SET payload=? WHERE resource=? AND id=?",
                                   (updated, resource, key))
                db.execute("INSERT OR REPLACE INTO merge_deltas VALUES (?,?,?,?)",
                           (f"crm.{kind}", master, slave, json.dumps(changes)))
                return {"STATUS": "SUCCESS", "ENTITY_IDS": [master, slave]}
            if method == "crm.duplicate.findbycomm":
                needle = params["values[0]"]
                hits: dict[str, list[str]] = {}
                for resource, key, payload in db.execute("SELECT * FROM records ORDER BY id"):
                    kind = resource.removeprefix("crm.").upper()
                    if kind in TYPE_IDS and needle in values(json.loads(payload), params["type"]):
                        hits.setdefault(kind, []).append(str(key))
                return hits
            if method == "crm.item.list" and str(params["entityTypeId"]) == "2":
                filters = params["filter"]
                contact = str(filters["contactIds"])
                associations = db.execute("""SELECT d.id,d.payload,b.payload FROM records d
                    LEFT JOIN records b ON b.resource='crm.deal.contact.items' AND b.id=d.id
                    WHERE d.resource='crm.deal' AND d.id>? ORDER BY d.id""", (filters[">id"],))
                return {"items": [{"id": key} for key, deal, bindings in associations
                                  if str(json.loads(deal).get("CONTACT_ID")) == contact or any(
                                      str(item["CONTACT_ID"]) == contact
                                      for item in json.loads(bindings or "[]"))][:50]}
            if method == "crm.item.list" and str(params["entityTypeId"]) == "31":
                filters = params["filter"]
                rows = [json.loads(payload) for (payload,) in db.execute(
                    "SELECT payload FROM records WHERE resource='crm.item.31' AND id>? ORDER BY id",
                    (filters[">id"],),
                )]
                return {"items": [row for row in rows
                                  if str(row.get("parentId2")) == str(filters["parentId2"])][:50]}
            resource, _, action = method.rpartition(".")
            if action == "add":
                fields = dict(params["fields"])
                key = db.execute("""INSERT INTO resource_sequences
                    SELECT ?,coalesce(max(id),0)+1 FROM records WHERE resource=?
                    ON CONFLICT(resource) DO UPDATE SET last_id=max(last_id+1,excluded.last_id)
                    RETURNING last_id""", (resource, resource)).fetchone()[0]
                fields["id" if resource in {"crm.item.31", "crm.item.payment"} else "ID"] = str(key)
                if resource == "crm.timeline.comment":
                    fields.setdefault("CREATED", datetime.now(UTC).isoformat())
                db.execute("INSERT INTO records VALUES (?, ?, ?)",
                           (resource, key, json.dumps(fields)))
                return key
            if resource in {"crm.company.contact.items", "crm.contact.company.items"}:
                # Store a single relationship and expose both REST directions.
                company_side = resource == "crm.company.contact.items"
                owner = "company_id" if company_side else "contact_id"
                other = "contact_id" if company_side else "company_id"
                if action == "set":
                    db.execute(f"DELETE FROM company_contacts WHERE {owner}=?", (params["id"],))
                    db.executemany(f"INSERT INTO company_contacts ({owner},{other}) VALUES (?,?)",
                                   [(params["id"], item[other.upper()]) for item in params["items"]])
                    return True
                if action == "get":
                    return [{other.upper(): str(key)} for (key,) in db.execute(
                        f"SELECT {other} FROM company_contacts WHERE {owner}=? ORDER BY {other}",
                        (params["id"],),
                    )]
            if action == "fields":
                payloads = [payload for (payload,) in db.execute(
                    "SELECT payload FROM records WHERE resource=?", (resource,))]
                for (delta,) in db.execute("SELECT changes FROM merge_deltas WHERE resource=?",
                                           (resource,)):
                    payloads.extend(before for changed, _, before, _ in json.loads(delta)
                                    if changed == resource and before is not None)
                return {field: {"isReadOnly": field in {"ID", "DATE_CREATE", "DATE_MODIFY"}}
                        for payload in payloads for field in json.loads(payload)}
            if action == "update":
                row = db.execute("SELECT payload FROM records WHERE resource=? AND id=?",
                                 (resource, params["id"])).fetchone()
                if row is None:
                    raise BitrixError("record not found")
                fields = json.loads(row[0])
                for field, value in params["fields"].items():
                    if field in MULTIFIELDS and all(item.get("DELETE") == "Y" for item in value):
                        removed = {str(item["ID"]) for item in value}
                        fields[field] = [item for item in fields.get(field, [])
                                         if str(item.get("ID")) not in removed]
                    else:
                        fields[field] = value
                db.execute("UPDATE records SET payload=? WHERE resource=? AND id=?",
                           (json.dumps(fields), resource, params["id"]))
                return True
            if method == "crm.deal.contact.items.set":
                db.execute("INSERT OR REPLACE INTO records VALUES (?, ?, ?)",
                           (resource, params["id"], json.dumps(params["items"])))
                if params["items"]:
                    primary = next((item for item in params["items"] if item.get("IS_PRIMARY") == "Y"),
                                   params["items"][0])
                    db.execute("""UPDATE records SET payload=json_set(payload,'$.CONTACT_ID',?)
                        WHERE resource='crm.deal' AND id=?""",
                               (str(primary["CONTACT_ID"]), params["id"]))
                return True
            if action == "get":
                row = db.execute("SELECT payload FROM records WHERE resource=? AND id=?",
                                 (resource, params["id"])).fetchone()
                if row is not None:
                    return json.loads(row[0])
                if resource == "crm.deal.contact.items":
                    return []
                raise CardNotFound("record not found")
            if method == "crm.item.payment.list":
                params = {**params, "filter[ENTITY_ID]": params["entityId"],
                          "filter[ENTITY_TYPE_ID]": params["entityTypeId"]}
            if action == "list":
                records = []
                offset = max(0, int(params.get("start", 0)))
                for (payload,) in db.execute("SELECT payload FROM records WHERE resource=? "
                                              "AND id>? ORDER BY id",
                                              (resource, params.get("filter[>ID]", 0))):
                    row = json.loads(payload)
                    if all((str(value).strip("%") in str(row.get(key[9:-1])) if key.startswith("filter[=%")
                            else str(row.get(key[7:-1])) == str(value))
                           for key, value in params.items()
                           if key.startswith("filter[") and key not in
                           ("filter[>ID]", "filter[ID][]")) and (
                        "filter[ID][]" not in params or str(row["ID"]) in params["filter[ID][]"]
                    ):
                        records.append(row)
                        if len(records) == offset + 50:
                            break
                select = [value for key, value in params.items() if key.startswith("select[")]
                return [{field: value for field, value in row.items()
                         if not select or "*" in select or field in select}
                        for row in records[offset:]]
        raise BitrixError(f"unsupported emulator method: {method}")

    def restore(self, kind: str, snapshots: list[dict[str, Any]]) -> None:
        """Atomically restore rows if they still match the completed merge."""
        master, slave = (snap["card"]["ID"] for snap in snapshots)
        with self._write() as db:
            row = db.execute("SELECT changes FROM merge_deltas WHERE resource=? AND master=? "
                             "AND slave=?", (f"crm.{kind}", master, slave)).fetchone()
            if row is None:
                raise BitrixError("emulator merge delta is unavailable")
            changes = json.loads(row[0])
            for resource, key, _, after in changes:
                current = db.execute("SELECT payload FROM records WHERE resource=? AND id=?",
                                     (resource, key)).fetchone()
                if (current[0] if current else None) != after:
                    raise BitrixError("emulator records changed after merge")
            for resource, key, before, _ in changes:
                db.execute("INSERT OR REPLACE INTO records VALUES (?,?,?)",
                           (resource, key, before))
            db.execute("DELETE FROM merge_deltas WHERE resource=? AND master=? AND slave=?",
                       (f"crm.{kind}", master, slave))

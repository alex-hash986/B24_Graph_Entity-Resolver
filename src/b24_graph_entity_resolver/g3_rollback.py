"""Resume CRM merge compensation and reconcile uncertain merge outcomes."""

import json
from datetime import UTC, datetime
from typing import Any

from .b24_client import MULTIFIELDS, BitrixClient, BitrixError, CardNotFound, RestRejected
from .contracts import EntityRef, EntityType, MergeUndoRecord
from .storage import SQLiteStore, _timestamp


def _multifield_key(item: dict[str, Any]) -> tuple[str, str]:
    return str(item["VALUE"]), str(item.get("VALUE_TYPE") or "WORK")


def _id(value: object, method: str) -> str:
    key = str(value)
    if not key.isascii() or not key.isdecimal() or int(key) <= 0:
        raise BitrixError(f"{method}: invalid record ID")
    return key


def _deal_items(items: list[dict[str, Any]], primary: object) -> list[dict[str, Any]]:
    if not items and primary and str(primary) != "0":
        items = [{"CONTACT_ID": primary, "IS_PRIMARY": "Y", "SORT": 10}]
    return [{"CONTACT_ID": str(item["CONTACT_ID"]),
             "IS_PRIMARY": item.get("IS_PRIMARY") or ("Y" if str(item["CONTACT_ID"]) == str(primary) else "N"),
             "SORT": int(item.get("SORT") or index * 10)}
            for index, item in enumerate(items, 1)]


def _resolve_id(key: str, mapping: dict[str, str]) -> str:
    while key in mapping:
        key = mapping[key]
    return key


class MergeCompensator:
    """Restore a deleted slave exactly once and repair supported business references."""

    def __init__(self, store: SQLiteStore, crm: BitrixClient) -> None:
        self.store, self.crm = store, crm

    def reconcile(self, merge_id: str, *, merged: bool) -> dict[str, str]:
        """Record an operator-confirmed outcome after verifying CRM card existence."""
        with self.store.exclusive_compensation():
            with self.store.connect() as db:
                row = db.execute("""SELECT snapshot_json FROM merge_undo_journal
                    WHERE operation_id=? AND batch_run_id IS NOT NULL
                    AND status IN ('PREPARED','UNKNOWN')""", (merge_id,)).fetchone()
            if row is None:
                raise ValueError("merge is unavailable for reconciliation")
            record = MergeUndoRecord.model_validate_json(row[0])
            resource = f"crm.{record.left_before.entity_type.value.lower()}"
            self.crm.rest(f"{resource}.get", {"id": record.left_before.entity_id})
            try:
                self.crm.rest(f"{resource}.get", {"id": record.right_before.entity_id})
                slave_exists = True
            except CardNotFound:
                slave_exists = False
            if slave_exists == merged:
                raise BitrixError("CRM card existence conflicts with the reconciled outcome")
            status = "MERGED" if merged else "NOT_MERGED"
            with self.store._write() as db:
                db.execute("UPDATE merge_undo_journal SET status=?,revision=revision+1 WHERE operation_id=?",
                           (status, merge_id))
        return {"merge_id": merge_id, "status": status}

    def rollback(self, merge_id: str, *, revision: int | None = None) -> dict[str, str]:
        """Compensate a merged pair, resuming an interrupted operation from its checkpoint."""
        with self.store.exclusive_compensation():
            return self._rollback(merge_id, revision)

    def reconcile_missing_restore(self, merge_id: str) -> dict[str, str]:
        """Permit another add after the operator confirms that the first add never happened."""
        with self.store.exclusive_compensation():
            with self.store.connect() as db:
                row = db.execute("""SELECT snapshot_json FROM merge_undo_journal
                    WHERE operation_id=? AND status IN ('COMPENSATING','ROLLBACK_UNKNOWN')
                    AND restore_requested=1 AND restored_b24_id IS NULL""", (merge_id,)).fetchone()
            if row is None:
                raise ValueError("restore is unavailable for reconciliation")
            record = MergeUndoRecord.model_validate_json(row[0])
            resource = f"crm.{record.right_before.entity_type.value.lower()}"
            if self._find_restored(resource, f"[RESTORED_FROM_UNDO_{merge_id}]"):
                raise ValueError("a restored card exists; resume rollback")
            with self.store._write() as db:
                db.execute("""UPDATE merge_undo_journal SET restore_requested=0,
                    status='ROLLBACK_UNKNOWN',revision=revision+1 WHERE operation_id=?""", (merge_id,))
        return {"merge_id": merge_id, "status": "ROLLBACK_UNKNOWN"}

    def _rollback(self, merge_id: str, revision: int | None) -> dict[str, str]:
        with self.store._write() as db:
            row = db.execute("""SELECT rowid,snapshot_json,details_json,status,revision,
                restored_b24_id,restore_requested FROM merge_undo_journal
                WHERE operation_id=? AND details_json IS NOT NULL""", (merge_id,)).fetchone()
            if row is None or (revision is not None and revision != row[4]):
                raise ValueError("merge is unavailable or the journal revision changed")
            order, payload, details_json, state, _, restored, requested = row
            record = MergeUndoRecord.model_validate_json(payload)
            master, slave = record.left_before.ref(), record.right_before.ref()
            if state == "ROLLED_BACK" and restored is not None:
                return self._result(merge_id, slave.entity_id, restored)
            if state not in {"MERGED", "ROLLBACK_UNKNOWN", "COMPENSATING"}:
                raise ValueError("merge is unavailable for rollback")
            if db.execute("""SELECT 1 FROM merge_undo_journal WHERE rowid>?
                AND status IN ('PREPARED','MERGED','UNKNOWN','ROLLING_BACK','ROLLBACK_UNKNOWN','COMPENSATING')
                AND json_extract(snapshot_json,'$.left_before.entity_type')=?
                AND (json_extract(snapshot_json,'$.left_before.entity_id') IN (?,?)
                    OR json_extract(snapshot_json,'$.right_before.entity_id') IN (?,?))""",
                (order, master.entity_type, master.entity_id, slave.entity_id,
                 master.entity_id, slave.entity_id)).fetchone():
                raise ValueError("resolve the later merge involving these cards first")
            restored_ids: dict[str, str] = dict(db.execute("""SELECT
                json_extract(snapshot_json,'$.right_before.entity_id'),restored_b24_id
                FROM merge_undo_journal WHERE rowid>? AND status='ROLLED_BACK'
                AND restored_b24_id IS NOT NULL
                AND json_extract(snapshot_json,'$.right_before.entity_type')=? ORDER BY rowid""",
                (order, slave.entity_type)))
            master = EntityRef(entity_type=master.entity_type,
                               entity_id=_resolve_id(master.entity_id, restored_ids))
            db.execute("""UPDATE merge_undo_journal SET status='COMPENSATING',revision=revision+1
                WHERE operation_id=?""", (merge_id,))
            self.store.suppress(db, [master, slave], datetime.now(UTC))

        details = json.loads(details_json)
        original_master, original_slave = details["snapshots"]
        kind = slave.entity_type.value.lower()
        resource = f"crm.{kind}"
        marker = f"[RESTORED_FROM_UNDO_{merge_id}]"
        try:
            self.crm.rest(f"{resource}.get", {"id": master.entity_id})
            if kind == "lead" and original_slave["deals"] and self.crm.lead_deal_readonly():
                raise BitrixError("crm.deal.LEAD_ID is read-only on this portal")
            if restored is None:
                try:
                    self.crm.rest(f"{resource}.get", {"id": slave.entity_id})
                except CardNotFound:
                    pass
                else:
                    raise BitrixError("original slave still exists; reconcile the journal first")
                restored = self._restore_card(resource, merge_id, marker, original_slave["card"],
                                              slave.entity_id, bool(requested))
            else:
                card = self.crm.rest(f"{resource}.get", {"id": restored})
                if marker not in str(card.get("COMMENTS") or ""):
                    raise BitrixError("restored card no longer has its audit marker")
            restored_ref = EntityRef(entity_type=slave.entity_type, entity_id=restored)
            with self.store._write() as db:
                self.store.suppress(db, [master, slave, restored_ref], datetime.now(UTC))
            self._clean_master(resource, master.entity_id, original_master["card"],
                               original_slave["card"])
            self._restore_deals(slave, master.entity_id, restored, original_slave, restored_ids)
            note = f"{marker} CRM #{slave.entity_id} restored as #{restored}; master #{master.entity_id}."
            for ref in (master, restored_ref):
                self._comment_once(ref, note)
        except Exception:
            with self.store._write() as db:
                db.execute("UPDATE merge_undo_journal SET status='ROLLBACK_UNKNOWN' WHERE operation_id=?",
                           (merge_id,))
            raise
        now = datetime.now(UTC)
        with self.store._write() as db:
            db.execute("""UPDATE merge_undo_journal SET status='ROLLED_BACK',rolled_back_at=?
                WHERE operation_id=?""", (_timestamp(now), merge_id))
            if "edge_id" in details:
                db.execute("UPDATE g1_cases SET status='ROLLED_BACK',revision=revision+1 WHERE edge_id=?",
                           (details["edge_id"],))
            self.store.suppress(db, [master, slave, restored_ref], now)
            self.store._record_outcome(db, now, {
                "module": "G1" if "edge_id" in details else "G3", "decision": "ROLLED_BACK",
                "merge_id": merge_id, "restored_b24_id": restored,
            })
        return self._result(merge_id, slave.entity_id, restored)

    @staticmethod
    def _result(merge_id: str, old: str, restored: str) -> dict[str, str]:
        return {"merge_id": merge_id, "status": "ROLLED_BACK", "old_slave_id": old,
                "restored_b24_id": restored}

    def _find_restored(self, resource: str, marker: str) -> list[str]:
        rows = self.crm.cursor_scan({"restored": (f"{resource}.list", {
            "filter[=%COMMENTS]": f"%{marker}%", "select[0]": "ID", "select[1]": "COMMENTS",
        })})["restored"]
        return [str(row["ID"]) for row in rows if marker in str(row.get("COMMENTS") or "")]

    def _restore_card(
        self, resource: str, merge_id: str, marker: str, before: dict[str, Any],
        old_id: str, requested: bool,
    ) -> str:
        if requested:
            matches = self._find_restored(resource, marker)
            if len(matches) != 1:
                raise BitrixError("previous add outcome requires reconciliation by audit marker")
            result = matches[0]
        else:
            fields_info = self.crm.rest(f"{resource}.fields", {})
            fields = {key: value for key, value in before.items() if key in fields_info
                      and key not in {"ID", *MULTIFIELDS}
                      and fields_info[key].get("isReadOnly") not in (True, "Y", "1")}
            for key in MULTIFIELDS:
                if before.get(key):
                    fields[key] = [{name: item[name] for name in ("VALUE", "VALUE_TYPE") if name in item}
                                   for item in before[key]]
            fields["COMMENTS"] = f"{before.get('COMMENTS') or ''}\n{marker}".lstrip("\n")
            with self.store._write() as db:
                db.execute("UPDATE merge_undo_journal SET restore_requested=1 WHERE operation_id=?",
                           (merge_id,))
            try:
                result = self.crm.rest(f"{resource}.add", {"fields": fields})
            except RestRejected:
                with self.store._write() as db:
                    db.execute("UPDATE merge_undo_journal SET restore_requested=0 WHERE operation_id=?",
                               (merge_id,))
                raise
        restored = _id(result, f"{resource}.add")
        if restored == old_id:
            raise BitrixError("portal reused the deleted CRM ID")
        with self.store._write() as db:
            db.execute("UPDATE merge_undo_journal SET restored_b24_id=? WHERE operation_id=?",
                       (restored, merge_id))
        return restored

    def _clean_master(self, resource: str, key: str, before: dict[str, Any],
                      slave: dict[str, Any]) -> None:
        current = self.crm.rest(f"{resource}.get", {"id": key})
        fields = {}
        for field in MULTIFIELDS:
            copied = ({_multifield_key(item) for item in slave.get(field) or []}
                      - {_multifield_key(item) for item in before.get(field) or []})
            deletions = [{"ID": _id(item.get("ID"), f"{resource}.get"), "DELETE": "Y"}
                         for item in current.get(field) or [] if _multifield_key(item) in copied]
            if deletions:
                fields[field] = deletions
        if fields:
            self.crm.update_fields(resource, key, fields)
            saved = self.crm.rest(f"{resource}.get", {"id": key})
            for field, deletions in fields.items():
                existing = {str(item.get("ID")) for item in saved.get(field) or []}
                if existing & {item["ID"] for item in deletions}:
                    raise BitrixError(f"{resource}.update: copied {field} values remain")

    def _restore_deals(
        self, slave: EntityRef, master: str, restored: str, snapshot: dict[str, Any],
        restored_ids: dict[str, str],
    ) -> None:
        for deal in snapshot["deals"]:
            deal_id = str(deal["ID"])
            current = self.crm.rest("crm.deal.get", {"id": deal_id})
            field = f"{slave.entity_type.value}_ID"
            if slave.entity_type != EntityType.CONTACT:
                if str(current.get(field)) == restored:
                    continue
                if str(current.get(field)) not in (master, slave.entity_id, "0", "None"):
                    raise BitrixError(f"deal {deal_id}: linked {slave.entity_type.value} changed")
                self.crm.update_fields("crm.deal", deal_id, {field: restored})
                saved = self.crm.rest("crm.deal.get", {"id": deal_id})
                if str(saved.get(field)) != restored:
                    raise BitrixError(f"deal {deal_id}: CRM did not restore {field}")
                continue

            before = _deal_items(snapshot["deal_contacts"].get(deal_id, []), deal.get(field))
            for item in before:
                item["CONTACT_ID"] = _resolve_id(item["CONTACT_ID"], restored_ids)
            saved = self.crm.rest("crm.deal.contact.items.get", {"id": deal_id})
            current_items = _deal_items(saved, current.get(field))
            original = next((item for item in before if item["CONTACT_ID"] == slave.entity_id), None)
            if original is None:
                raise BitrixError(f"deal {deal_id}: snapshot has no original contact binding")
            ids_before = {item["CONTACT_ID"] for item in before}
            ids_current = {item["CONTACT_ID"] for item in current_items}
            expected = {restored if key == slave.entity_id else key for key in ids_before}
            if expected <= ids_current and slave.entity_id not in ids_current and (
                master in ids_before or master not in ids_current
            ) and (original["IS_PRIMARY"] != "Y" or str(current.get(field)) == restored):
                continue
            if not ids_before - {slave.entity_id} <= ids_current or not (
                {master, restored, slave.entity_id} & ids_current
            ):
                raise BitrixError(f"deal {deal_id}: contact associations changed after merge")
            remove = {slave.entity_id, restored}
            if master not in ids_before:
                remove.add(master)
            items = [item for item in current_items if item["CONTACT_ID"] not in remove]
            original_master = next((item for item in before if item["CONTACT_ID"] == master), None)
            if original_master is not None:
                for item in items:
                    if item["CONTACT_ID"] == master and item["SORT"] == original["SORT"]:
                        item["SORT"] = original_master["SORT"]
            if original["IS_PRIMARY"] == "Y":
                primary = next((item["CONTACT_ID"] for item in items if item["IS_PRIMARY"] == "Y"), None)
                if primary is not None and primary != master:
                    raise BitrixError(f"deal {deal_id}: primary contact changed after merge")
                for item in items:
                    item["IS_PRIMARY"] = "N"
            items.append({**original, "CONTACT_ID": restored})
            items.sort(key=lambda item: item["SORT"])
            if self.crm.rest("crm.deal.contact.items.set", {"id": deal_id, "items": items}) is not True:
                raise BitrixError("crm.deal.contact.items.set: negative result")
            verified = self.crm.rest("crm.deal.contact.items.get", {"id": deal_id})
            if {str(item["CONTACT_ID"]) for item in verified} != {item["CONTACT_ID"] for item in items}:
                raise BitrixError(f"deal {deal_id}: CRM did not restore contact bindings")
            if original["IS_PRIMARY"] == "Y":
                saved_deal = self.crm.rest("crm.deal.get", {"id": deal_id})
                if str(saved_deal.get("CONTACT_ID")) != restored:
                    raise BitrixError(f"deal {deal_id}: CRM did not restore the primary contact")

    def _comment_once(self, ref: EntityRef, text: str) -> None:
        if any(text in str(item.get("COMMENT") or "") for item in self.crm.comments(ref)):
            return
        result = self.crm.rest("crm.timeline.comment.add", {"fields": {
            "ENTITY_TYPE": ref.entity_type.value.lower(), "ENTITY_ID": ref.entity_id, "COMMENT": text,
        }})
        _id(result, "crm.timeline.comment.add")

import json

from ...core.errors import OperationConflictError
from ...infrastructure.database import DatabaseUnitOfWork
from ..daily.domain import encode
from .cooperative_domain import TERMINAL, integer, reject


class CooperativeRepository:
    def __init__(self, database):
        self.database = database

    def transaction(self, *, read_only=False, timeout=2):
        return DatabaseUnitOfWork(self.database, immediate=not read_only, read_only=read_only, timeout=timeout, require_exists=True)

    @staticmethod
    def checked(uow, sql, params, count=1):
        if uow.execute(sql, params).rowcount != count:
            reject("cooperative_write_rejected", "trial")

    @staticmethod
    def trial(uow, trial_id):
        row = uow.query_one("SELECT * FROM cooperative_trials WHERE trial_id=?", (trial_id,))
        if row is None:
            reject("trial_missing", trial_id)
        row["snapshot"] = json.loads(row.pop("snapshot_json"))
        return row

    @staticmethod
    def members(uow, trial_id):
        rows = uow.query_all("SELECT * FROM cooperative_members WHERE trial_id=? ORDER BY joined_order", (trial_id,))
        for row in rows:
            row["state"] = json.loads(row.pop("temporary_state_json"))
        return rows

    def save(self, uow, trial, members):
        terminal = trial["status"] in TERMINAL
        self.checked(uow, "UPDATE cooperative_trials SET host_user_id=?,version=version+1,status=?,stage=?,snapshot_json=?,deadline=?,lease_token=?,lease_until=?,last_error=? WHERE trial_id=? AND version=?",
                     (trial["host_user_id"], trial["status"], trial["stage"], encode(trial["snapshot"]), trial["deadline"], trial["lease_token"], trial["lease_until"], trial["last_error"], trial["trial_id"], trial["version"]))
        trial["version"] += 1
        for member in members:
            member["active"] = int(not terminal and member["status"] != "withdrawn")
            self.checked(uow, "UPDATE cooperative_members SET role=?,ready=?,status=?,active=?,pending_withdrawal=?,temporary_state_json=? WHERE trial_id=? AND user_id=?",
                         (member["role"], member["ready"], member["status"], member["active"], member["pending_withdrawal"], encode(member["state"]), trial["trial_id"], member["user_id"]))
        if self.trial(uow, trial["trial_id"]) != trial or self.members(uow, trial["trial_id"]) != members:
            reject("cooperative_projection_mismatch", trial["trial_id"])

    @staticmethod
    def replay(uow, operation, payload):
        row = uow.query_one("SELECT * FROM cooperative_operations WHERE operation_id=?", (operation,))
        if row is None:
            return None
        if row["payload"] != encode(payload):
            raise OperationConflictError(operation, payload["action"])
        return dict(json.loads(row["result_json"]), replayed=True)

    def receipt(self, uow, operation, payload, result):
        expected = {"operation_id": operation, "payload": encode(payload), "result_json": encode(result)}
        self.checked(uow, "INSERT INTO cooperative_operations VALUES(?,?,?)", tuple(expected.values()))
        if uow.query_one("SELECT * FROM cooperative_operations WHERE operation_id=?", (operation,)) != expected:
            reject("cooperative_receipt_mismatch", operation)
        return result

    def stones(self, uow, uid, delta):
        row = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (uid,))
        if row is None:
            reject("profile_missing", uid)
        before = integer(row["stone"], "stone", uid)
        after = before + delta
        if after < 0:
            reject("stone_insufficient", uid)
        cursor = uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?,'stone',?) WHERE user_id=? AND xiuxian_int_cmp(stone,?,1,'stone',?)=0", (after, uid, uid, before, uid))
        saved = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (uid,))
        if cursor.rowcount != 1 or saved is None or integer(saved["stone"], "stone", uid) != after:
            reject("stone_write_rejected", uid)
        return after

    def current(self, uow, uid):
        row = uow.query_one("SELECT t.trial_id FROM cooperative_members m JOIN cooperative_trials t USING(trial_id) WHERE m.user_id=? ORDER BY m.active DESC,t.created_at DESC,t.trial_id DESC LIMIT 1", (uid,))
        return row["trial_id"] if row else None

    def view(self, uow, trial_id):
        trial = self.trial(uow, trial_id)
        trial["members"] = self.members(uow, trial_id)
        trial["votes"] = {row["user_id"]: row["choice"] for row in uow.query_all("SELECT user_id,choice FROM cooperative_votes WHERE trial_id=? AND stage=?", (trial_id, trial["stage"]))}
        trial["settlement"] = uow.query_one("SELECT status,result_json FROM cooperative_settlements WHERE trial_id=?", (trial_id,))
        return trial

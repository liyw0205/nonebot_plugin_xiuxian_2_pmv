from __future__ import annotations

from ...core.errors import DomainError
from ...core.numeric import as_int_like, sqlite_int_compare, bind_sqlite_param, require_exact_integer

from dataclasses import asdict
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

import json
from datetime import date, datetime

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock
from .domain import TowerSettlementResult, combined_rewards


class TowerRepository(Protocol):
    def purchase(self, operation_id: str, user_id: str, item_id: int, item_name: str, item_type: str, quantity: int, unit_cost: int, weekly_limit: int, expected_score: int, expected_weekly_purchases: Mapping[str, Any], max_goods_num: int, bind_flag: int = 1, today: Any = None) -> Any: ...
    def settle(self, operation_id: str, user_id: str, expected_tower: Mapping[str, Any], floor: int, score: int, stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, expected_player: Mapping[str, Any] | None = None, final_hp: int | None = None, final_mp: int | None = None, stamina_cost: int = 0, challenge_succeeded: bool = True, failed_floor: int | None = None) -> Any: ...
    def settlement_result(self, operation_id: str) -> Any: ...


class LegacyTowerRepository:
    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    def _services(self):
        from .transaction_service import TowerPurchaseService, TowerSettlementService

        return TowerPurchaseService(self.game_database, self.player_database), TowerSettlementService(self.game_database, self.player_database)

    def purchase(self, *args, **kwargs):
        return self._services()[0].purchase(*args, **kwargs)

    def settle(self, *args, **kwargs):
        return self._services()[1].settle(*args, **kwargs)

    def settlement_result(self, operation_id: str) -> Any:
        return self._services()[1].get_result(operation_id)


class TowerPurchaseSqlRepository(LegacyTowerRepository):
    @staticmethod
    def _request_payload(payload):
        data = json.loads(str(payload))
        if isinstance(data, dict) and "request" in data:
            data = data["request"]
        return json.dumps(data, ensure_ascii=True, separators=(",", ":"))

    def __init__(self, game_database: str | Path, player_database: str | Path, *, clock=None) -> None:
        super().__init__(game_database, player_database)
        self.clock = clock or SystemClock()

    def settlement_result(self, operation_id: str) -> dict[str, Any] | None:
        with DatabaseUnitOfWork(self.game_database) as uow:
            row = uow.query_one("SELECT payload,result_json FROM tower_settlement_operations WHERE operation_id=?", (str(operation_id),))
        if row is None:
            return None
        return asdict(TowerSettlementResult.parse(row['result_json'], payload=row['payload'], replay=True))

    def settle(self, operation_id, user_id, expected_tower, floor, score, stone, exp, items, max_goods_num,
               *, expected_player=None, final_hp=None, final_mp=None, stamina_cost=0, challenge_succeeded=True,
               failed_floor=None):
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        floor, score, stone, exp, max_goods_num, stamina_cost = map(int, (floor, score, stone, exp, max_goods_num, stamina_cost))
        expected = {k: int(expected_tower[k]) for k in ('current_floor', 'max_floor', 'score')}
        player = None if expected_player is None else {k: int(expected_player[k]) for k in ('hp', 'mp', 'user_stamina')}
        rewards = combined_rewards(items)
        payload = json.dumps([user_id, floor, stamina_cost], ensure_ascii=True, separators=(',', ':'))
        if not operation_id or floor <= 0 or min(score, stone, exp, max_goods_num, stamina_cost, *expected.values()) < 0:
            raise ValueError('valid tower settlement required')
        if stamina_cost and player is None:
            raise ValueError('stamina cost requires expected player state')
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, 'player_data')
            old = uow.query_one('SELECT payload,result_json FROM tower_settlement_operations WHERE operation_id=?', (operation_id,))
            if old:
                try:
                    previous = self._request_payload(old['payload'])
                except (TypeError, ValueError):
                    return asdict(TowerSettlementResult.rejected('state_changed', 'receipt_corrupt', 'receipt'))
                if previous != payload:
                    return asdict(TowerSettlementResult.rejected('state_changed', 'operation_conflict', 'receipt'))
                return asdict(TowerSettlementResult.parse(old['result_json'], payload=old['payload'], replay=True))

            def reject(status, reason='', subject='actor'):
                rejection = TowerSettlementResult.rejected(status, reason, subject)
                return self._record_settlement(uow, operation_id, payload, asdict(rejection))

            user = uow.query_one('SELECT hp,mp,user_stamina FROM user_xiuxian WHERE user_id=?', (user_id,))
            if user is None:
                return reject('user_missing')
            if player is not None:
                for key, reason in (('hp', 'hp_changed'), ('mp', 'mp_changed')):
                    if sqlite_int_compare(user[key], player[key]) != 0:
                        return reject('state_changed', reason)
                if as_int_like(user['user_stamina']) < stamina_cost:
                    return reject('stamina_insufficient')
            tower = uow.query_one('SELECT current_floor,max_floor,score FROM player_data.tower WHERE user_id=?', (user_id,))
            if tower is None:
                return reject('state_changed', 'tower_missing')
            for key, reason in (('current_floor', 'tower_floor_changed'), ('max_floor', 'tower_max_changed'), ('score', 'tower_score_changed')):
                if sqlite_int_compare(tower[key], expected[key]) != 0:
                    return reject('state_changed', reason)
            for item_id, _, _, amount in rewards:
                row = uow.query_one('SELECT COALESCE(goods_num,0) AS n FROM back WHERE user_id=? AND goods_id=?', (user_id, item_id))
                if (int(row['n']) if row else 0) + amount > max_goods_num:
                    return reject('inventory_full', subject=f'item:{item_id}')

            if challenge_succeeded:
                self._write_one(uow, 'actor', 'UPDATE player_data.tower SET current_floor=?,max_floor=?, '
                                "score=xiuxian_int_store(?,'tower_score','actor') WHERE user_id=?",
                                (floor, max(expected['max_floor'], floor), bind_sqlite_param(expected['score'] + score, exact=True), user_id))
            sql = ("UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')),"
                   "exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp','actor'),'exp','actor')")
            args = [bind_sqlite_param(stone, exact=True), bind_sqlite_param(exp, exact=True)]
            if player is not None:
                sql += ',hp=?,mp=?,user_stamina=user_stamina-?'
                args.extend((max(1, int(final_hp)), max(1, int(final_mp)), stamina_cost))
            self._write_one(uow, 'actor', sql + ' WHERE user_id=?', (*args, user_id))
            stamp = self._date(self.clock.now()).isoformat()
            for item_id, name, item_type, amount in rewards:
                self._write_one(uow, f'item:{item_id}',
                                'INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) '
                                'VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET '
                                'goods_num=back.goods_num+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,'
                                'update_time=excluded.update_time', (user_id, item_id, name, item_type, amount, stamp, stamp, amount))
            result = TowerSettlementResult('applied', score, stone, exp, floor, bool(challenge_succeeded),
                                           rewards, stamina_cost, failed_floor=failed_floor)
            return self._record_settlement(uow, operation_id, payload, asdict(result))

    @staticmethod
    def _write_one(uow, subject, sql, args):
        if uow.execute(sql, args).rowcount != 1:
            reason = 'tower_settlement_write_rejected'
            raise DomainError(reason, 'tower settlement write count mismatch', {'reason': reason, 'subject': subject})

    def _record_settlement(self, uow, operation_id, payload, result):
        self._write_one(uow, 'receipt', 'INSERT INTO tower_settlement_operations(operation_id,payload,result_json) VALUES(?,?,?)',
                        (operation_id, payload, json.dumps(result, ensure_ascii=True, separators=(',', ':'))))
        return result
    @staticmethod
    def _date(value: Any) -> date:
        if isinstance(value, datetime): return value.date()
        if isinstance(value, date): return value
        return date.fromisoformat(str(value))

    @classmethod
    def _weekly(cls, value: Any, today: Any) -> dict[str, int | str]:
        today = cls._date(today)
        try: data = json.loads(value) if isinstance(value, str) else dict(value or {})
        except (TypeError, ValueError): data = {}
        try: reset = date.fromisoformat(str(data.get("_last_reset", "")))
        except (TypeError, ValueError): reset = None
        if reset is None or reset.isocalendar()[:2] != today.isocalendar()[:2]: return {"_last_reset": today.isoformat()}
        result: dict[str, int | str] = {"_last_reset": reset.isoformat()}
        for key, amount in data.items():
            if str(key) == "_last_reset": continue
            try: amount = int(amount)
            except (TypeError, ValueError): continue
            if amount >= 0: result[str(key)] = amount
        return result

    def purchase(self, operation_id, user_id, item_id, item_name, item_type, quantity, unit_cost, weekly_limit, expected_score, expected_weekly_purchases, max_goods_num, bind_flag=1, today=None):
        operation_id,user_id,item_name,item_type=str(operation_id).strip(),str(user_id),str(item_name),str(item_type);item_id,quantity,unit_cost,weekly_limit,expected_score,max_goods_num=map(int,(item_id,quantity,unit_cost,weekly_limit,expected_score,max_goods_num));bind_flag=1 if int(bind_flag)==1 else 0
        if today is None: today=dict(expected_weekly_purchases or {}).get("_last_reset",self.clock.now().date().isoformat())
        weekly=self._weekly(expected_weekly_purchases,today);payload=json.dumps([user_id,item_id,quantity,unit_cost,weekly_limit,max_goods_num,bind_flag],ensure_ascii=True,separators=(",",":"))
        if not operation_id or quantity<=0 or min(item_id,unit_cost,weekly_limit,expected_score,max_goods_num)<0:raise ValueError("valid tower purchase required")
        def result(status,score=expected_score,purchased=0,inventory=0,reason=""):
            ok=status in {"applied","duplicate"};return {"reason":reason,"status":status,"quantity":quantity if ok else 0,"cost":quantity*unit_cost if ok else 0,"score":int(score),"purchased":int(purchased),"inventory":int(inventory)}
        with DatabaseUnitOfWork(self.game_database,immediate=True) as uow:
            uow.attach_database(self.player_database,"player_data")
            old=uow.query_one("SELECT payload,quantity,cost,score,purchased,inventory FROM tower_purchase_operations WHERE operation_id=?",(operation_id,))
            if old:
                if self._request_payload(old["payload"])!=payload:return result("state_changed", reason="operation_conflict")
                saved = json.loads(str(old["payload"]))
                if isinstance(saved, dict) and "_rejection" in saved:
                    return saved["_rejection"]
                return {"status":"duplicate","quantity":int(old["quantity"]),"cost":as_int_like(old["cost"]),"score":as_int_like(old["score"]),"purchased":int(old["purchased"]),"inventory":int(old["inventory"])}
            if uow.query_one("SELECT 1 AS ok FROM user_xiuxian WHERE user_id=?",(user_id,)) is None:return self._record(uow,operation_id,payload,result("user_missing"))
            tower=uow.query_one("SELECT COALESCE(score,0) AS score,COALESCE(weekly_purchases,'{}') AS weekly FROM player_data.tower WHERE user_id=?",(user_id,))
            if tower is None:return self._record(uow,operation_id,payload,result("state_changed", reason="tower_missing"))
            current_weekly=self._weekly(tower["weekly"],today)
            current_score = require_exact_integer(tower["score"], field="tower_score", subject=user_id)
            if current_score!=expected_score or current_weekly!=weekly:return self._record(uow,operation_id,payload,result("state_changed", reason="tower_score_changed" if current_score!=expected_score else "weekly_purchase_changed"))
            purchased=int(weekly.get(str(item_id),0) or 0)
            if purchased+quantity>weekly_limit:return self._record(uow,operation_id,payload,result("limit_reached",purchased=purchased))
            cost=quantity*unit_cost
            if expected_score<cost:return self._record(uow,operation_id,payload,result("score_insufficient",purchased=purchased))
            item=uow.query_one("SELECT COALESCE(goods_num,0) AS goods_num FROM back WHERE user_id=? AND goods_id=?",(user_id,item_id));inventory=int(item["goods_num"]) if item else 0
            if inventory+quantity>max_goods_num:return self._record(uow,operation_id,payload,result("inventory_full",purchased=purchased,inventory=inventory))
            new_score,new_purchased,new_inventory=expected_score-cost,purchased+quantity,inventory+quantity;weekly[str(item_id)]=new_purchased
            updated=uow.execute("UPDATE player_data.tower SET score=xiuxian_int_store(?,'tower_score','actor'),weekly_purchases=? WHERE user_id=? AND xiuxian_int_cmp(COALESCE(score,0),?,1,'tower_score','actor')=0",(bind_sqlite_param(new_score,exact=True),json.dumps(weekly,ensure_ascii=True),user_id,bind_sqlite_param(expected_score,exact=True)))
            if updated.rowcount!=1:raise DomainError("tower_purchase_write_rejected", "tower purchase write count mismatch")
            saved = uow.query_one("SELECT score FROM player_data.tower WHERE user_id=?", (user_id,))
            if saved is None or require_exact_integer(saved["score"], field="tower_score", subject=user_id) != new_score:
                raise DomainError("tower_purchase_write_rejected", "tower score purchase did not persist exactly", {"reason": "tower_purchase_write_rejected", "subject": user_id})
            stamp=self._date(today).isoformat();uow.execute("INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET goods_name=excluded.goods_name,goods_type=excluded.goods_type,goods_num=back.goods_num+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,update_time=excluded.update_time",(user_id,item_id,item_name,item_type,quantity,stamp,stamp,quantity if bind_flag else 0));return self._record(uow,operation_id,payload,result("applied",new_score,new_purchased,new_inventory))

    @staticmethod
    def _record(uow, operation_id, payload, result):
        if result["status"] not in {"applied", "duplicate"}:
            payload = json.dumps({"request":json.loads(payload), "_rejection":result}, ensure_ascii=True, separators=(",",":"))
        uow.execute("INSERT INTO tower_purchase_operations(operation_id,payload,quantity,cost,score,purchased,inventory) VALUES(?,?,?,xiuxian_int_store(?,'stone','actor'),xiuxian_int_store(?,'tower_score','actor'),?,?)",(operation_id,payload,result["quantity"],bind_sqlite_param(result["cost"],exact=True),bind_sqlite_param(result["score"],exact=True),result["purchased"],result["inventory"]));return result


__all__ = ["LegacyTowerRepository", "TowerPurchaseSqlRepository", "TowerRepository"]

from __future__ import annotations
import json, tempfile, unittest
from pathlib import Path
import nonebot
nonebot.init()
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param
from nonebot_plugin_xiuxian_2.features.world_events.transaction_service import DemonClaimService
from nonebot_plugin_xiuxian_2.compatibility.legacy_demon_claim import (
    DemonClaimResult as CompatibilityDemonClaimResult,
    DemonClaimService as CompatibilityDemonClaimService,
)
from tests.test_db_backend import db_backend

class DemonClaimServiceTests(unittest.TestCase):
    def test_transaction_module_reexports_compatibility_objects_by_identity(self):
        from nonebot_plugin_xiuxian_2.features.world_events.transaction_service import DemonClaimResult

        self.assertIs(DemonClaimService, CompatibilityDemonClaimService)
        self.assertIs(DemonClaimResult, CompatibilityDemonClaimResult)

    def test_world_events_facade_has_no_default_legacy_claim_factory(self):
        import importlib

        world_events = importlib.import_module(
            "nonebot_plugin_xiuxian_2.features.world_events.presentation.world_events_commands"
        )
        self.assertFalse(hasattr(world_events, "_demon_claim_service_instance"))
        self.assertFalse(hasattr(world_events, "_demon_claim_service"))

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); root=Path(self.tmp.name); self.g=root/'g.db'; self.p=root/'p.db'; self.claimed={}
        with db_backend.transaction(self.g) as c:
            c.execute('CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER, exp INTEGER)'); c.execute('INSERT INTO user_xiuxian VALUES (%s,%s,%s)',('u',10,20)); c.execute('CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, create_time TEXT, update_time TEXT, bind_num INTEGER, UNIQUE(user_id,goods_id))')
        with db_backend.transaction(self.p) as c:
            c.execute('CREATE TABLE world_event_state (user_id TEXT PRIMARY KEY, event_id TEXT, claimed TEXT)'); c.execute('INSERT INTO world_event_state VALUES (%s,%s,%s)',('global','e1','{}'))
        self.s=DemonClaimService(self.g,self.p); self.items=[{'id':1,'name':'i','type':'t','amount':2}]
    def tearDown(self): self.tmp.cleanup()
    def claim(self,op='c',**kw): return self.s.claim(op,'global',kw.get('event','e1'),'u',kw.get('claimed',{}),kw.get('stone',5),kw.get('exp',6),kw.get('items',self.items),kw.get('max',99))
    def state(self):
        with db_backend.connection(self.g) as c: u=c.execute('SELECT stone,exp FROM user_xiuxian').fetchone(); i=c.execute('SELECT goods_num FROM back').fetchone()
        with db_backend.connection(self.p) as c: cl=json.loads(c.execute('SELECT claimed FROM world_event_state').fetchone()[0])
        return tuple(map(int,u)), int(i[0]) if i else 0, cl
    def test_success(self): self.assertEqual(self.claim().status,'applied'); self.assertEqual(self.state(),((15,26),2,{'u':True}))
    def test_rejections(self):
        self.assertEqual(self.claim('stale',event='e2').status,'state_changed'); self.assertEqual(self.state(),((10,20),0,{}))
        with db_backend.transaction(self.g) as c: c.execute('INSERT INTO back VALUES (%s,%s,%s,%s,%s,%s,%s,%s)',('u',1,'i','t',99,'','',99))
        self.assertEqual(self.claim('full').status,'inventory_full')
    def test_duplicate_and_conflict(self):
        self.assertEqual(self.claim('r').status,'applied'); self.assertEqual(self.claim('r').status,'duplicate'); self.assertEqual(self.claim('r',stone=9).status,'duplicate'); self.assertEqual(self.state(),((15,26),2,{'u':True}))
    def test_failure_rolls_back(self):
        with db_backend.transaction(self.g) as c: c.execute('CREATE TABLE demon_claim_operations (operation_id TEXT PRIMARY KEY,payload TEXT,created_at TIMESTAMP)'); c.execute("CREATE TRIGGER fail BEFORE INSERT ON demon_claim_operations BEGIN SELECT RAISE(ABORT,'x'); END")
        with self.assertRaises(db_backend.IntegrityError): self.claim('x')
        self.assertEqual(self.state(),((10,20),0,{}))

    def test_high_realm_exp_and_receipt_remain_exact(self):
        base = 56540415006551890001
        reward = 565404150065519040
        with db_backend.transaction(self.g) as c:
            c.execute("UPDATE user_xiuxian SET exp=%s, stone=%s WHERE user_id=%s", (bind_sqlite_param(base, exact=True), 10, "u"))
        r = self.claim("high", stone=1_000_000, exp=reward, items=[])
        self.assertEqual(r.status, "applied")
        with db_backend.connection(self.g) as c:
            exp, stone = c.execute("SELECT exp, stone FROM user_xiuxian WHERE user_id=%s", ("u",)).fetchone()
            receipt_exp = c.execute("SELECT exp FROM demon_claim_operations WHERE operation_id=%s", ("high",)).fetchone()[0]
        self.assertEqual(int(exp), base + reward)
        self.assertEqual(int(receipt_exp), reward)
        self.assertEqual(self.s.get_result("high").exp, reward)
        self.assertEqual(int(stone), 10 + 1_000_000)

    def test_unsafe_historical_real_exp_is_rejected_without_claim(self):
        with db_backend.transaction(self.g) as c:
            c.execute("UPDATE user_xiuxian SET exp=%s WHERE user_id=%s", (5.654041500655189e19, "u"))
        with self.assertRaises(DomainError) as error:
            self.claim("unsafe-real", stone=100, exp=200, items=[])
        self.assertEqual(error.exception.details["reason"], "exp_precision_lost_real")
        with db_backend.connection(self.g) as c:
            self.assertEqual(tuple(c.execute("SELECT stone,exp FROM user_xiuxian WHERE user_id=%s", ("u",)).fetchone()), (10, 5.654041500655189e19))
            if c.table_exists("demon_claim_operations"):
                self.assertIsNone(c.execute("SELECT 1 FROM demon_claim_operations WHERE operation_id=%s", ("unsafe-real",)).fetchone())
        with db_backend.connection(self.p) as c:
            self.assertEqual(c.execute("SELECT claimed FROM world_event_state WHERE user_id=%s", ("global",)).fetchone()[0], "{}")

    def test_zero_reward_does_not_update_assets(self):
        with db_backend.transaction(self.g) as c:
            c.execute("CREATE TRIGGER forbid_zero_asset_write BEFORE UPDATE ON user_xiuxian BEGIN SELECT RAISE(ABORT,'zero reward rewrote asset'); END")
        self.assertEqual(self.claim("zero", stone=0, exp=0, items=[]).status, "applied")

    def test_legacy_receipt_columns_upgrade_and_large_reward_replay(self):
        with db_backend.transaction(self.g) as c:
            c.execute("CREATE TABLE demon_claim_operations(operation_id TEXT PRIMARY KEY,payload TEXT,created_at TIMESTAMP)")
        reward = 10**30 + 1
        self.assertEqual(self.claim("large-receipt", exp=reward, items=[]).exp, reward)
        self.assertEqual(self.s.get_result("large-receipt").exp, reward)
        self.assertEqual(self.claim("large-receipt", exp=reward, items=[]).exp, reward)

    def test_high_realm_exp_cap_is_exact(self):
        base = 10**30 + 1
        with db_backend.transaction(self.g) as c:
            c.execute("UPDATE user_xiuxian SET exp=%s WHERE user_id=%s", (bind_sqlite_param(base, exact=True), "u"))
        result = self.s.claim("cap", "global", "e1", "u", {}, 0, 100, [], 99, max_exp=base + 7)
        self.assertEqual(result.exp, 7)
        with db_backend.connection(self.g) as c:
            exp = c.execute("SELECT exp FROM user_xiuxian WHERE user_id=%s", ("u",)).fetchone()[0]
        self.assertEqual(int(exp), base + 7)

    def test_cap_zero_preserves_exp_column(self):
        base = 10**30 + 1
        with db_backend.transaction(self.g) as c:
            c.execute("UPDATE user_xiuxian SET exp=%s WHERE user_id=%s", (bind_sqlite_param(base, exact=True), "u"))
            c.execute("CREATE TRIGGER forbid_capped_exp_write BEFORE UPDATE OF exp ON user_xiuxian BEGIN SELECT RAISE(ABORT,'zero reward rewrote exp'); END")
        result = self.s.claim("cap-zero", "global", "e1", "u", {}, 0, 100, [], 99, max_exp=base)
        self.assertEqual(result.status, "applied")
        self.assertEqual(result.exp, 0)

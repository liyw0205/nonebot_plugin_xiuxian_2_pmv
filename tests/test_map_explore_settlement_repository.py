import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.map.repository import MapExploreSettlementSqlRepository
from tests.test_db_backend import db_backend


class Clock:
    def now(self): return datetime(2026, 9, 15, 12, 30)


class MapExploreSettlementRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); root=Path(self.tmp.name); self.game=root/'g.db'; self.player=root/'p.db'
        with db_backend.transaction(self.game) as c:
            c.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)"); c.execute("INSERT INTO user_xiuxian VALUES('u',5)")
            c.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,UNIQUE(user_id,goods_id))")
            c.execute("CREATE TABLE map_explore_settlement_operations(operation_id TEXT PRIMARY KEY,payload TEXT,stone INTEGER,rewards TEXT)")
        with db_backend.transaction(self.player) as c:
            c.execute("CREATE TABLE map_daily_limit(user_id TEXT PRIMARY KEY,date TEXT,explore_count INTEGER,resource_total_count INTEGER)"); c.execute("INSERT INTO map_daily_limit VALUES('u','2026-09-15',1,3)")
            c.execute("CREATE TABLE map_explore_status(user_id TEXT PRIMARY KEY,running INTEGER,node_type TEXT,node_name TEXT,start_time TEXT,duration_min INTEGER,settlement TEXT,max_duration_min INTEGER,interval_min INTEGER)"); c.execute("INSERT INTO map_explore_status VALUES('u',1,'遗迹','古迹','2026-09-15 12:00:00',20,'snap',120,20)")
        self.repo=MapExploreSettlementSqlRepository(self.game,self.player,clock=Clock())
        self.state={'running':1,'node_type':'遗迹','node_name':'古迹','start_time':'2026-09-15 12:00:00','duration_min':20,'settlement':'snap','max_duration_min':120,'interval_min':20}
        self.daily={'date':'2026-09-15','explore_count':1,'resource_total_count':3}
    def tearDown(self): self.tmp.cleanup()
    def call(self,op='x',cap=99): return self.repo.settle(op,'u',self.state,self.daily,5,7,[{'id':1,'name':'material','type':'material','amount':2}],cap)
    def test_success_and_replay(self):
        self.assertEqual('applied',self.call()['status']); self.assertEqual('duplicate',self.call()['status'])
        with db_backend.connection(self.game) as c: self.assertEqual(12,c.execute('SELECT stone FROM user_xiuxian').fetchone()[0])
        with db_backend.connection(self.player) as c: self.assertEqual(0,c.execute('SELECT running FROM map_explore_status').fetchone()[0])
    def test_replay_payload_conflict_preserves_first_settlement(self):
        self.assertEqual("applied", self.call("same")["status"])
        before = self.call("same")
        conflict = self.repo.settle(
            "same", "u", self.state, self.daily, 5, 8,
            [{"id": 1, "name": "material", "type": "material", "amount": 2}], 99,
        )
        self.assertEqual(("state_changed", "operation_conflict", "receipt"),
                         (conflict["status"], conflict["reason"], conflict["subject"]))
        self.assertEqual("duplicate", before["status"])
        with db_backend.connection(self.game) as c:
            self.assertEqual(12, c.execute("SELECT stone FROM user_xiuxian").fetchone()[0])
            self.assertEqual(2, c.execute("SELECT goods_num FROM back WHERE user_id='u' AND goods_id=1").fetchone()[0])
    def test_inventory_rejection_preserves_state(self):
        result = self.call(cap=1)
        self.assertEqual(('inventory_full', 'inventory_full', 'item:1'), (result['status'], result['reason'], result['subject']))
        with db_backend.connection(self.game) as c: self.assertEqual(5,c.execute('SELECT stone FROM user_xiuxian').fetchone()[0])
    def test_stale_state_rejected(self):
        with db_backend.transaction(self.player) as c:
            c.execute("UPDATE map_explore_status SET running=0 WHERE user_id='u'")
        result = self.repo.settle('s', 'u', self.state, self.daily, 5, 7, [], 99)
        self.assertEqual(('state_changed', 'explore_changed'), (result['status'], result['reason']))


if __name__=='__main__': unittest.main()

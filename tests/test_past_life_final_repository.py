import tempfile
import unittest
import json
from pathlib import Path
from nonebot_plugin_xiuxian_2.features.past_life.final_repository import PastLifeFinalSettlementSqlRepository
from tests.past_life_fixtures import migrate_pair
from tests.test_db_backend import db_backend

class PastLifeFinalRepositoryTests(unittest.TestCase):
    def test_settle_replays_and_updates_wallet_and_history(self):
        with tempfile.TemporaryDirectory() as temp:
            game, player = Path(temp)/'game.db', Path(temp)/'player.db'
            migrate_pair(game, player)
            with db_backend.transaction(game) as c:
                c.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,exp INTEGER,stone INTEGER)')
                c.execute("INSERT INTO user_xiuxian VALUES('u',100,50)")
                c.execute('CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,UNIQUE(user_id,goods_id))')
                c.execute('CREATE TABLE economy_log(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id TEXT,source TEXT NOT NULL,action TEXT NOT NULL,stone_delta INTEGER NOT NULL DEFAULT 0,exp_delta INTEGER NOT NULL DEFAULT 0,item_delta TEXT NOT NULL DEFAULT "[]",detail TEXT NOT NULL DEFAULT "{}",trace_id TEXT,created_at TEXT NOT NULL)')
            with db_backend.transaction(player) as c:
                c.execute("INSERT INTO past_life(user_id,state,stage,revision,alloc,accumulated,talent,birth_scenario,total_score,score_breakdown,event_indices,event_snapshots,early_death_rolls,history,last_run_time,total_runs,best_ending,best_score,endings_log,achievement_points) VALUES('u',2,3,1,'{}','{}','','',0,'{}','[]','[]','{}','[]',NULL,0,'',0,'[]',0)")
            repo = PastLifeFinalSettlementSqlRepository(game, player, max_goods_num=99)
            expected = {'state':2,'stage':3,'revision':1,'alloc':{},'accumulated':{},'talent':'','birth_scenario':'','total_score':0,'score_breakdown':{},'event_indices':[],'event_snapshots':[],'early_death_rolls':{},'history':[],'last_run_time':None,'total_runs':0,'best_ending':'','best_score':0,'endings_log':[],'achievement_points':0}
            final = dict(expected)
            first = repo.settle('f','u',expected,final,'ending',88,10,20,3,{'id':7,'name':'item','type':'道具','num':2},None,{'message':'done'})
            duplicate = repo.settle('f','u',expected,final,'ending',88,10,20,3,{'id':7,'name':'item','type':'道具','num':2},None,{'message':'done'})
            self.assertEqual((first.status, duplicate.status), ('applied','duplicate'))
            with db_backend.transaction(player) as c:
                row = c.execute('SELECT last_run_time,total_runs,best_ending,best_score,endings_log FROM past_life WHERE user_id=?', ('u',)).fetchone()
            self.assertRegex(row[0], r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$')
            self.assertEqual(row[1:4], (1, 'ending', 88))
            history = json.loads(row[4])
            self.assertEqual(history[0]['run_number'], 1)
            self.assertEqual(history[0]['name'], 'ending')
            self.assertEqual(history[0]['score'], 88)
            self.assertEqual(history[0]['time'], row[0])

    def test_low_score_preserves_best_and_keeps_last_ten_endings(self):
        with tempfile.TemporaryDirectory() as temp:
            game, player = Path(temp)/'game.db', Path(temp)/'player.db'
            migrate_pair(game, player)
            with db_backend.transaction(game) as c:
                c.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,exp INTEGER,stone INTEGER)')
                c.execute("INSERT INTO user_xiuxian VALUES('u',100,50)")
                c.execute('CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,UNIQUE(user_id,goods_id))')
                c.execute('CREATE TABLE economy_log(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id TEXT,source TEXT NOT NULL,action TEXT NOT NULL,stone_delta INTEGER NOT NULL DEFAULT 0,exp_delta INTEGER NOT NULL DEFAULT 0,item_delta TEXT NOT NULL DEFAULT "[]",detail TEXT NOT NULL DEFAULT "{}",trace_id TEXT,created_at TEXT NOT NULL)')
            with db_backend.transaction(player) as c:
                old_log = [{'run_number': n, 'name': 'old', 'score': 100, 'time': 'old'} for n in range(1, 11)]
                c.execute("INSERT INTO past_life(user_id,state,stage,revision,alloc,accumulated,talent,birth_scenario,total_score,score_breakdown,event_indices,event_snapshots,early_death_rolls,history,last_run_time,total_runs,best_ending,best_score,endings_log,achievement_points) VALUES('u',2,3,1,'{}','{}','','',0,'{}','[]','[]','{}','[]',NULL,10,'best',100,?,0)", (json.dumps(old_log),))
            expected = {'state':2,'stage':3,'revision':1,'alloc':{},'accumulated':{},'talent':'','birth_scenario':'','total_score':0,'score_breakdown':{},'event_indices':[],'event_snapshots':[],'early_death_rolls':{},'history':[],'last_run_time':None,'total_runs':10,'best_ending':'best','best_score':100,'endings_log':old_log,'achievement_points':0}
            repo = PastLifeFinalSettlementSqlRepository(game, player)
            result = repo.settle('low','u',expected,dict(expected),'low',25,0,0,0,completed_at='2026-10-07 12:00:00')
            replay = repo.settle('low','u',expected,dict(expected),'changed',50,1,1,1,completed_at='2026-10-07 12:01:00')
            self.assertEqual((result.status, replay.status), ('applied', 'duplicate'))
            with db_backend.transaction(player) as c:
                row = c.execute('SELECT best_ending,best_score,total_runs,endings_log FROM past_life WHERE user_id=?', ('u',)).fetchone()
            self.assertEqual(row[:3], ('best',100,11))
            log = json.loads(row[3])
            self.assertEqual(len(log), 10)
            self.assertEqual(log[0]['run_number'], 2)
            self.assertEqual(log[-1], {'run_number':11,'name':'low','score':25,'time':'2026-10-07 12:00:00'})

import asyncio
import inspect
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.features.tower.application import TowerApplication
from nonebot_plugin_xiuxian_2.features.tower.repository import TowerPurchaseSqlRepository
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from tests.test_db_backend import db_backend

class TowerSettlementRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory();r=Path(self.t.name);self.g=r/'g';self.p=r/'p'
        with db_backend.transaction(self.g) as c:
            c.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,exp INTEGER,hp INTEGER,mp INTEGER,user_stamina INTEGER)");c.execute("INSERT INTO user_xiuxian VALUES('u',10,100,50,80,12)");c.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,UNIQUE(user_id,goods_id))");c.execute("CREATE TABLE tower_settlement_operations(operation_id TEXT PRIMARY KEY,payload TEXT,result_json TEXT)")
        with db_backend.transaction(self.p) as c:c.execute("CREATE TABLE tower(user_id TEXT PRIMARY KEY,current_floor INTEGER,max_floor INTEGER,score INTEGER,weekly_purchases TEXT)");c.execute("INSERT INTO tower VALUES('u',9,9,50,'{}')")
        self.rp=TowerPurchaseSqlRepository(self.g,self.p);self.expected={'current_floor':9,'max_floor':9,'score':50};self.player={'hp':50,'mp':80,'user_stamina':12}
    def tearDown(self):self.t.cleanup()
    def settle(self,op='x',**kw):
        v=dict(floor=10,score=8,stone=20,exp=30,items=({'id':1,'name':'item','type':'type','amount':1},),max_goods_num=99,expected_player=self.player,final_hp=17,final_mp=41,stamina_cost=3,challenge_succeeded=True);v.update(kw);return self.rp.settle(op,'u',self.expected,v['floor'],v['score'],v['stone'],v['exp'],v['items'],v['max_goods_num'],expected_player=v['expected_player'],final_hp=v['final_hp'],final_mp=v['final_mp'],stamina_cost=v['stamina_cost'],challenge_succeeded=v['challenge_succeeded'])
    def test_combined_item_capacity_rejection_preserves_all_assets(self):
        item = {'id': 1, 'name': '灵草', 'type': '药材', 'amount': 1}
        result = self.settle(items=(item, dict(item)), max_goods_num=1)
        self.assertEqual('inventory_full', result['status'])
        self.assertEqual(result, self.rp.settlement_result('x'))
        self.assertEqual((9, 9, 50), tuple(self._tower()))
        with db_backend.connection(self.g) as c:
            self.assertEqual((10, 100, 50, 80, 12), tuple(c.execute(
                'SELECT stone,exp,hp,mp,user_stamina FROM user_xiuxian').fetchone()))
            self.assertEqual(0, c.execute('SELECT COUNT(*) FROM back').fetchone()[0])

    def _replay_command(self, event, floors=None):
        from nonebot.exception import FinishedException
        from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as commands

        bot = SimpleNamespace(self_id='bot')
        matcher = commands.tower_challenge if floors is None else commands.tower_continuous
        args = () if floors is None else (SimpleNamespace(extract_plain_text=lambda: floors),)
        sender = AsyncMock()
        with (
            patch.object(commands, 'tower_application', TowerApplication(self.g, self.p)),
            patch.object(commands, 'check_user', return_value=(True, {'user_id': 'u'}, '')),
            patch.object(commands, 'check_user_type', side_effect=AssertionError('重复挑战')),
            patch.object(commands, 'assign_bot', AsyncMock(return_value=(bot, None))),
            patch.object(commands, 'handle_send', sender),
        ):
            try:
                asyncio.run(inspect.unwrap(matcher.handlers[0].call)(bot, event, *args))
            except FinishedException:
                pass
        sender.assert_awaited_once()
        return sender.await_args.args[2]

    def test_real_receipt_replays_in_command_before_player_checks(self):
        self.settle('tower-challenge:msg:u')
        text = self._replay_command(SimpleNamespace(id='msg'))
        self.assertIn('第10层', text)
        self.assertIn('积分：8', text)
        self.assertIn('已经处理', text)

    def test_legacy_corrupt_and_rejected_receipts_stop_before_combat(self):
        cases = [
            ('{"score":8,"stone":20,"exp":30}', '成功通关通天塔第10层'),
            ('{"status":"state_changed"}', '没有记录拒绝细项'),
            ('{"status":"state_changed","reason":"hp_changed","subject":"actor"}', '气血刚刚'),
            ('{}', '无法读取'), ('{', '无法读取'), ('[]', '无法读取'),
            ('{"score":"oops"}', '无法读取'),
        ]
        for i, (raw, expected) in enumerate(cases):
            with self.subTest(i=i), db_backend.transaction(self.g) as c:
                c.execute('INSERT INTO tower_settlement_operations VALUES(?,?,?)',
                          (f'tower-challenge:m{i}:u', '["u",10,3]', raw))
            text = self._replay_command(SimpleNamespace(message_id=f'm{i}'))
            self.assertIn(expected, text)

    def test_application_releases_rolled_back_reservation_for_retry(self):
        with DatabaseUnitOfWork(self.g) as uow:
            OperationLedger().ensure_schema(uow)
            uow.execute('CREATE TRIGGER ignored BEFORE INSERT ON tower_settlement_operations BEGIN SELECT RAISE(IGNORE); END')
        app = TowerApplication(self.g, self.p)
        kwargs = dict(operation_id='retry', user_id='u', expected_tower=self.expected, floor=10,
                      score=1, stone=5, exp=2, items=[], max_goods_num=10,
                      expected_player=self.player, final_hp=5, final_mp=6, stamina_cost=3)
        with self.assertRaises(DomainError) as failure:
            app.settle(**kwargs)
        self.assertEqual('tower_settlement_write_rejected', failure.exception.details['reason'])
        self.assertEqual('receipt', failure.exception.details['subject'])
        self.assertEqual((9, 9, 50), tuple(self._tower()))
        with db_backend.transaction(self.g) as c:
            self.assertEqual((10, 100, 50, 80, 12), tuple(c.execute(
                'SELECT stone,exp,hp,mp,user_stamina FROM user_xiuxian').fetchone()))
            c.execute('DROP TRIGGER ignored')
        self.assertTrue(app.settle(**kwargs).ok)
        self.assertTrue(app.settle(**kwargs).replayed)

    def test_real_continuous_receipts_replay_first_loss_and_partial_rewards(self):
        with DatabaseUnitOfWork(self.g) as uow:
            OperationLedger().ensure_schema(uow)
        app = TowerApplication(self.g, self.p)
        kwargs = dict(user_id='u', expected_tower=self.expected, floor=10, max_goods_num=10,
                      expected_player=self.player, final_hp=1, final_mp=6, stamina_cost=3)
        loss = app.settle(operation_id='tower-continuous:first:u:100', challenge_succeeded=False,
                          failed_floor=10, score=0, stone=0, exp=0, items=[], **kwargs)
        self.assertTrue(loss.ok)
        self.assertEqual((9, 9, 50), tuple(self._tower()))
        msg = self._replay_command(SimpleNamespace(message_id=' ', id='first'), '200')
        self.assertIn('第10层挑战失败', msg)
        self.assertNotIn('成功通关', msg)
        self.assertIn('积分：0', msg)
        kwargs['expected_player'] = {'hp': 1, 'mp': 6, 'user_stamina': 9}
        partial = app.settle(operation_id='tower-continuous:some:u:10', failed_floor=11,
                             score=8, stone=20, exp=30,
                             items=[dict(id=1, name='灵草', type='材料', amount=2)], **kwargs)
        self.assertTrue(partial.ok)
        msg = self._replay_command(SimpleNamespace(id='some'), 'invalid')
        for part in ('已通关至第10层', '第11层挑战失败', '积分：8', '修为：30', '灵草×2'):
            self.assertIn(part, msg)
        self.assertEqual((10, 10, 58), tuple(self._tower()))
        with db_backend.connection(self.g) as c:
            self.assertEqual((30, 130, 1, 6, 6), tuple(c.execute(
                'SELECT stone,exp,hp,mp,user_stamina FROM user_xiuxian').fetchone()))

    def test_recovered_stamina_is_preserved_and_live_shortage_rolls_back(self):
        with db_backend.transaction(self.g) as c:
            c.execute('UPDATE user_xiuxian SET user_stamina=2')
        result = self.settle('low')
        self.assertEqual(('stamina_insufficient', 'actor'), (result['reason'], result['subject']))
        with db_backend.transaction(self.g) as c:
            self.assertEqual((50, 80, 2), tuple(c.execute('SELECT hp,mp,user_stamina FROM user_xiuxian').fetchone()))
            c.execute('UPDATE user_xiuxian SET user_stamina=13')
        self.assertEqual('applied', self.settle('recovered')['status'])
        with db_backend.connection(self.g) as c:
            self.assertEqual(10, c.execute('SELECT user_stamina FROM user_xiuxian').fetchone()[0])

    def test_concurrent_same_message_returns_first_loss_and_debits_only_once(self):
        from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_battle as tb
        from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as commands
        from nonebot_plugin_xiuxian_2.features.combat_settlement import engine
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks

        with DatabaseUnitOfWork(self.g) as uow:
            OperationLedger().ensure_schema(uow)
        app = TowerApplication(self.g, self.p)
        battle = tb.TowerBattle()
        battle.config = {**battle.config, '体力消耗': {'连续爬塔': 3}}
        bot, event = SimpleNamespace(self_id='bot'), SimpleNamespace(id='same')
        user = dict(self.player, user_id='u', level='练气境初期', exp=100)
        attrs = {'属性': {'exp': 100, 'max_hp': 50, 'max_mp': 100, 'current_hp': 50, 'current_mp': 80}}
        waiting = asyncio.Event()
        release = asyncio.Event()

        async def fight(uid, boss, **kwargs):
            if not waiting.is_set():
                waiting.set()
                await release.wait()
                return ['victory'], '群友赢了', boss, [{uid: {'user_id': uid, 'hp': 40, 'mp': 45}}]
            return ['defeat'], 'Boss赢了', boss, [{uid: {'user_id': uid, 'hp': 1, 'mp': 5}}]

        async def challenge():
            result = await battle._continuous_challenge(bot, event, user, 10, 1)
            return await commands._send_challenge_result(bot, event, result, continuous=True)

        async def run():
            first = asyncio.create_task(challenge())
            await waiting.wait()
            try:
                second = await challenge()
            finally:
                release.set()
            return second, await first, await challenge()

        with (
            patch.object(tb, 'tower_application', app),
            patch.object(tb.tower_limit, 'get_user_tower_info', return_value=self.expected),
            patch.object(tb, 'UserBuffDate', return_value=SimpleNamespace(get_user_sub_buff_data=lambda: {})),
            patch.object(engine, 'get_players_attributes', return_value=attrs),
            patch.object(player_checks, 'get_user_profile', return_value=user),
            patch.object(tb, 'Boss_fight', side_effect=fight) as combat,
            patch.object(tb, 'update_statistics_value') as stats,
            patch.object(commands, 'handle_send', AsyncMock()) as summary,
            patch.object(commands, 'send_msg_handler', AsyncMock(side_effect=RuntimeError('报告发送失败'))) as send,
            patch.object(battle, '_select_random_item', return_value=(None, '无')),
        ):
            results = asyncio.run(asyncio.wait_for(run(), timeout=5))
        for ok, text in results:
            self.assertFalse(ok)
            self.assertIn('第10层挑战失败', text)
            self.assertIn('积分：0', text)
        self.assertEqual(2, combat.call_count)
        send.assert_awaited_once()
        self.assertEqual(['defeat'], send.await_args.args[2])
        self.assertEqual(3, summary.await_count)
        stats.assert_not_called()
        self.assertEqual((9, 9, 50), tuple(self._tower()))
        with db_backend.connection(self.g) as c:
            self.assertEqual((10, 100, 1, 5, 9), tuple(c.execute(
                'SELECT stone,exp,hp,mp,user_stamina FROM user_xiuxian').fetchone()))
            self.assertEqual(1, c.execute('SELECT COUNT(*) FROM tower_settlement_operations').fetchone()[0])

    def test_injured_continuous_command_neither_fights_nor_refunds(self):
        from nonebot.exception import FinishedException
        from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks

        bot, event = SimpleNamespace(self_id='bot'), SimpleNamespace(id='injured')
        profile = dict(self.player, user_id='u', hp=1, exp=100)
        with (
            patch.object(commands, 'tower_application', TowerApplication(self.g, self.p)),
            patch.object(commands, 'assign_bot', AsyncMock(return_value=(bot, None))),
            patch.object(commands, 'check_user', return_value=(True, profile, '')),
            patch.object(commands, 'check_user_type', return_value=(True, '')),
            patch.object(commands, 'leave_harm_time', return_value=3),
            patch.object(commands, 'challenge_floor', AsyncMock()) as combat,
            patch.object(commands, 'handle_send', AsyncMock()) as send,
            patch.object(player_checks, 'restore_player_stamina') as refund,
            patch.object(commands, 'restore_player_stamina', refund, create=True),
            self.assertRaises(FinishedException),
        ):
            handler = inspect.unwrap(commands.tower_continuous.handlers[0].call)
            asyncio.run(handler(bot, event, SimpleNamespace(extract_plain_text=lambda: '1')))
        combat.assert_not_called()
        refund.assert_not_called()
        self.assertIn('重伤未愈', send.await_args.args[2])

    def test_success_duplicate_and_failure_rollback(self):
        a=self.settle();b=self.settle();self.assertEqual(('applied','duplicate'),(a['status'],b['status']));self.assertEqual((10,10,58),tuple(self._tower()))
        with db_backend.transaction(self.g) as c:c.execute("CREATE TRIGGER fail_t BEFORE INSERT ON tower_settlement_operations BEGIN SELECT RAISE(ABORT,'failed'); END")
        with self.assertRaises(Exception):self.settle('fail',expected={'current_floor':10,'max_floor':10,'score':58},expected_player={'hp':17,'mp':41,'user_stamina':9},final_hp=20,final_mp=20)
    def _tower(self):
        with db_backend.connection(self.p) as c:return c.execute("SELECT current_floor,max_floor,score FROM tower").fetchone()
if __name__=='__main__':unittest.main()

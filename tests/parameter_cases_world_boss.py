"""Scheduled refresh through live player commands and durable battle settlement."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from tests.parameter_cases_auction import fire
from tests.parameter_cases_market import FixedClock
from tests.parameter_cases_guishi_return import integrity


def load_daily_reset(context):
    from nonebot_plugin_xiuxian_2.features.boss.migrations import apply_boss_player_schema, apply_boss_settlement
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        apply_boss_settlement(uow)
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        apply_boss_player_schema(uow)
    from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands  # noqa: F401
    from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands  # noqa: F401
    from nonebot_plugin_xiuxian_2.features.scheduler.presentation import scheduler_commands  # noqa: F401


@contextmanager
def setup(probe):
    from nonebot_plugin_xiuxian_2.features.boss.application import BossApplication
    from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands as module
    from nonebot_plugin_xiuxian_2.features.boss.presentation.old_boss_info import OLD_BOSS_INFO
    clock = FixedClock(datetime(2026, 11, 17, 10, tzinfo=timezone.utc))
    config = dict(module.get_boss_config(), Boss生成时间参数={'hours': '1', 'minutes': '0'})
    app = BossApplication(probe.context.paths.game_db, probe.context.paths.player_db,
                          activity_database=probe.context.paths.game_db, full_refresh_config_loader=lambda: config, clock=clock)
    store = OLD_BOSS_INFO(probe.context.paths.data / 'probe-boss-info.json')
    store.read_boss_info()
    with patch.object(module, 'boss_application', app), patch.object(module, 'config', config), \
            patch.object(module, 'get_boss_config', return_value=config), patch.object(module, 'runtime_clock', clock), \
            patch.object(module, '_world_boss_full_refresh_service_instance', None), \
            patch.object(module, 'old_boss_info', store), patch.object(module, 'group_boss', {}), \
            patch.object(module, 'battle_flag', {}), patch.object(module, 'groups', []):
        yield SimpleNamespace(module=module, app=app, clock=clock, config=config, store=store)


def assets(probe):
    game, player = probe.context.paths.game_db, probe.context.paths.player_db
    return (probe.rows(game, 'SELECT user_id,stone,exp,hp,mp,user_stamina FROM user_xiuxian ORDER BY user_id'),
            probe.rows(game, 'SELECT * FROM user_cd ORDER BY user_id'),
            probe.rows(game, 'SELECT * FROM back ORDER BY user_id,goods_id'),
            probe.rows(game, 'SELECT * FROM world_boss_battle_operations ORDER BY operation_id'),
            probe.rows(game, 'SELECT * FROM domain_outbox ORDER BY event_id'),
            probe.rows(player, 'SELECT * FROM world_boss_state'),
            probe.rows(player, 'SELECT * FROM world_boss_full_refresh_operations ORDER BY operation_id'),
            probe.rows(player, 'SELECT * FROM boss ORDER BY user_id'),
            probe.rows(player, 'SELECT * FROM boss_limit ORDER BY user_id'),
            probe.rows(player, 'SELECT * FROM xiuxian_tasks ORDER BY user_id'),
            probe.rows(player, 'SELECT * FROM statistics ORDER BY user_id'))


def manual_assets(probe):
    return assets(probe) + (
        probe.rows(probe.context.paths.player_db,
                   'SELECT * FROM world_boss_manual_spawn_operations ORDER BY operation_id'),
        probe.rows(probe.context.paths.trade_db, 'SELECT * FROM auction_player_upload ORDER BY user_id,item_id'),
    )


@contextmanager
def purchase_setup(probe):
    from nonebot_plugin_xiuxian_2.features.boss.purchase_command_application import BossPurchaseCommandApplication
    from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands as module

    game, player = probe.context.paths.game_db, probe.context.paths.player_db
    clock = FixedClock(datetime(2026, 11, 17, 10, tzinfo=timezone.utc))
    config = {"世界积分商品": {}}
    items = {}
    for item_id in range(1, 10):
        config["世界积分商品"][str(item_id)] = {"cost": 10, "weekly_limit": 3 if item_id == 1 else 10}
        items[item_id] = {"name": "灵草", "type": "药材"}
    config["世界积分商品"]["20"] = {"cost": 10, "weekly_limit": 3}
    items[20] = {"name": "限购灵草", "type": "药材"}
    config["世界积分商品"]["21"] = {"cost": 10, "weekly_limit": 10}
    items[21] = {"name": "满仓灵草", "type": "药材"}
    application = BossPurchaseCommandApplication(
        game, player, lambda: config, lambda: {str(item_id): item for item_id, item in items.items()},
        max_goods_num_provider=lambda: 3, clock=clock,
    )
    probe.seed(player,
               "INSERT INTO boss_limit(user_id,integral) VALUES('900001',100) "
               "ON CONFLICT(user_id) DO UPDATE SET integral=excluded.integral")
    boss_columns = {row[1] for row in probe.rows(player, 'PRAGMA table_info("boss")')}
    weekly_table = "boss" if "weekly_purchases" in boss_columns else "boss_weekly_purchases"
    if weekly_table == "boss":
        probe.seed(player,
                   "INSERT INTO boss(user_id,weekly_purchases) VALUES('900001',?) "
                   "ON CONFLICT(user_id) DO UPDATE SET weekly_purchases=excluded.weekly_purchases",
                   (json.dumps({"_last_reset": "2026-11-17"}),))
    else:
        probe.seed(player,
                   "INSERT INTO boss_weekly_purchases(user_id,weekly_purchases) VALUES('900001',?) "
                   "ON CONFLICT(user_id) DO UPDATE SET weekly_purchases=excluded.weekly_purchases",
                   (json.dumps({"_last_reset": "2026-11-17"}),))
    probe.seed(player, "CREATE TABLE IF NOT EXISTS isolated_effect(value TEXT)")
    probe.seed(game, "CREATE TABLE IF NOT EXISTS isolated_effect(value TEXT)")
    with patch.object(module, "boss_purchase_command_application", application):
        yield SimpleNamespace(module=module, application=application, clock=clock, config=config,
                              weekly_table=weekly_table)


def set_weekly(probe, state, purchases):
    table = state.weekly_table
    probe.seed(probe.context.paths.player_db,
               f"INSERT INTO {table}(user_id,weekly_purchases) VALUES('900001',?) "
               "ON CONFLICT(user_id) DO UPDATE SET weekly_purchases=excluded.weekly_purchases",
               (json.dumps({"_last_reset": "2026-11-17", **purchases}),))


def purchase_state(probe, state):
    player, game = probe.context.paths.player_db, probe.context.paths.game_db
    return (
        probe.rows(player, "SELECT integral FROM boss_limit WHERE user_id='900001'"),
        probe.rows(player, f"SELECT weekly_purchases FROM {state.weekly_table} WHERE user_id='900001'"),
        probe.rows(game, "SELECT goods_id,goods_name,goods_type,goods_num,bind_num FROM back WHERE user_id='900001' ORDER BY goods_id"),
        probe.rows(game, "SELECT operation_id,payload,quantity,cost,integral,purchased,inventory FROM boss_purchase_operations ORDER BY operation_id"),
        probe.rows(game, "SELECT operation_id,status FROM operation_ledger WHERE action='boss.purchase' ORDER BY operation_id"),
        probe.rows(game, "SELECT operation_id,status FROM operation_audit WHERE action='boss.purchase' ORDER BY audit_id"),
    )


def register(case):
    @case('world-boss-purchase-lifecycle', '世界BOSS兑换', '默认数量/别名/限购裁切/拒绝/重放/冲突',
          '真实玩家matcher/DI；管理员处理隔离三库；世界积分与商店配置可控',
          '回复与积分、周限购、背包、永久回执及ledger一致；拒绝零资产写',
          group='world-boss-purchase')
    async def purchase_lifecycle(probe):
        from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import strip_md_command_links
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands as module
        with purchase_setup(probe) as state:
            module.XiuConfig = lambda: type("Config", (), {"max_goods_num": 99})()
            player, game = probe.context.paths.player_db, probe.context.paths.game_db
            before = purchase_state(probe, state)
            reply = await probe.command('世界BOSS兑换', '世界BOSS兑换 1', number=984010)
            assert strip_md_command_links(reply).endswith("1个") and "灵草" in reply, reply
            after_default = purchase_state(probe, state)
            assert after_default[0] == [(90,)]
            assert len(after_default[2]) == 1 and after_default[2][0][3:] == (1, 1)
            assert len(after_default[3]) == 1 and after_default[4] == [('boss-purchase:984010:900001', 'applied')]
            assert purchase_state(probe, state) != before
            replay = await probe.command('世界BOSS兑换', '世界BOSS兑换 1', number=984010)
            assert '已完成' in replay and purchase_state(probe, state) == after_default, replay
            conflict = await probe.command('世界BOSS兑换', '世界BOSS兑换 1 2', number=984010)
            assert (reason_text('operation_conflict') in conflict or '另一笔兑换' in conflict) and purchase_state(probe, state) == after_default, conflict

            set_weekly(probe, state, {'1': 2})
            reply = await probe.command('世界BOSS兑换', '世界boss兑换 1 5', number=984011)
            assert strip_md_command_links(reply).endswith("1个") and "灵草" in reply, reply
            after_clip = purchase_state(probe, state)
            assert after_clip[0] == [(80,)] and after_clip[2][0][3:] == (2, 2)
            assert '1": 3' in after_clip[1][0][0]
            replay = await probe.command('世界BOSS兑换', '世界BOSS兑换 1 5', number=984011)
            assert '已完成' in replay and purchase_state(probe, state) == after_clip, replay

            probe.seed(player, "UPDATE boss_limit SET integral=0 WHERE user_id='900001'")
            before_insufficient = purchase_state(probe, state)
            insufficient = await probe.command('世界BOSS兑换', '世界BOSS兑换 2', number=984012)
            assert '世界积分不足' in insufficient, insufficient
            after_insufficient = purchase_state(probe, state)
            assert after_insufficient[:3] == before_insufficient[:3]
            assert after_insufficient[4][-1] == ('boss-purchase:984012:900001', 'rejected')

            probe.seed(player, "UPDATE boss_limit SET integral=100 WHERE user_id='900001'")
            probe.seed(game,
                       "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) "
                       "VALUES('900001',21,'满仓灵草','药材',3,'2026-11-17','2026-11-17',3)")
            before_full = purchase_state(probe, state)
            full = await probe.command('世界BOSS兑换', '世界BOSS兑换 21', number=984013)
            assert '持有数量已达上限' in full, full
            assert purchase_state(probe, state)[:3] == before_full[:3]

            set_weekly(probe, state, {'1': 3})
            before_limit = purchase_state(probe, state)
            limited = await probe.command('世界BOSS兑换', '世界BOSS兑换 1', number=984014)
            assert '限购数量' in limited, limited
            assert purchase_state(probe, state)[:3] == before_limit[:3]

            before_unknown = purchase_state(probe, state)
            unknown = await probe.command('世界BOSS兑换', '世界BOSS兑换 999', number=984015)
            assert '正确的商品编号' in unknown and purchase_state(probe, state) == before_unknown, unknown
            for raw in ('世界BOSS兑换 1 0', '世界BOSS兑换 1 -1', '世界BOSS兑换 1 100',
                        '世界BOSS兑换 1 2 extra'):
                before_invalid = purchase_state(probe, state)
                invalid = await probe.command('世界BOSS兑换', raw, number=984016 + len(probe.calls))
                assert '正确的商品编号' in invalid and purchase_state(probe, state) == before_invalid, invalid

            assert probe.rows(game, "SELECT COUNT(*) FROM boss_purchase_operations") == [(5,)]
            assert probe.rows(game, "SELECT operation_id,status FROM operation_ledger WHERE action='boss.purchase' ORDER BY operation_id") == [
                ('boss-purchase:984010:900001', 'applied'),
                ('boss-purchase:984011:900001', 'applied'),
                ('boss-purchase:984012:900001', 'rejected'),
                ('boss-purchase:984013:900001', 'rejected'),
                ('boss-purchase:984014:900001', 'rejected'),
            ]
            integrity(probe)
            probe.evidence.update(default_quantity=True, alias=True, weekly_clip=True, replay_zero_write=True,
                                  changed_payload_conflict=True,
                                  rejected=['invalid_parameter', 'insufficient_integral', 'inventory_full',
                                            'weekly_limit', 'unknown_item'],
                                  isolated_databases_integrity='ok')

    @case('world-boss-purchase-write-recovery', '世界BOSS兑换', '周限购/背包/回执 IGNORE、改写、ABORT 与同消息恢复',
          '真实matcher/DI/应用；隔离SQLite trigger逐步骤拒绝或篡改写入',
          '已知拒绝保留reason/subject、完整回滚与可重试；ABORT traceback可见且同请求恢复',
          group='world-boss-purchase')
    async def purchase_write_recovery(probe):
        from tests.command_probe import run_case
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

        with purchase_setup(probe) as state:
            game, player = probe.context.paths.game_db, probe.context.paths.player_db
            entry = next(row for row in probe.entries if row['command'] == '世界BOSS兑换')
            sequence = 0
            phrases = {
                'weekly': '世界BOSS周限购记录保存失败',
                'inventory': '世界BOSS兑换物品未能保存到背包',
                'receipt': '世界BOSS兑换记录保存失败',
            }
            for stage in ('weekly', 'inventory', 'receipt'):
                for failure in ('ignore', 'abort'):
                    sequence += 1
                    item_id = sequence
                    number = 984100 + sequence
                    table = state.weekly_table
                    if stage == 'weekly':
                        database = player
                        if failure == 'ignore':
                            trigger = (f"CREATE TRIGGER purchase_fault BEFORE UPDATE OF weekly_purchases ON {table} "
                                       "BEGIN INSERT INTO isolated_effect VALUES('weekly'); SELECT RAISE(IGNORE); END")
                        elif failure == 'rewrite':
                            trigger = (f"CREATE TRIGGER purchase_fault AFTER UPDATE OF weekly_purchases ON {table} "
                                       f"BEGIN INSERT INTO isolated_effect VALUES('weekly'); UPDATE {table} SET weekly_purchases='{{\"_last_reset\":\"2026-11-17\",\"{item_id}\":99}}' "
                                       "WHERE user_id='900001'; END")
                        else:
                            trigger = (f"CREATE TRIGGER purchase_fault BEFORE UPDATE OF weekly_purchases ON {table} "
                                       "BEGIN INSERT INTO isolated_effect VALUES('weekly'); SELECT RAISE(ABORT,'isolated weekly abort'); END")
                    elif stage == 'inventory':
                        database = game
                        if failure == 'ignore':
                            trigger = ("CREATE TRIGGER purchase_fault BEFORE INSERT ON back "
                                       "BEGIN INSERT INTO isolated_effect VALUES('inventory'); SELECT RAISE(IGNORE); END")
                        elif failure == 'rewrite':
                            trigger = ("CREATE TRIGGER purchase_fault AFTER INSERT ON back "
                                       "BEGIN INSERT INTO isolated_effect VALUES('inventory'); UPDATE back SET goods_num=goods_num+1 "
                                       "WHERE user_id=NEW.user_id AND goods_id=NEW.goods_id; END")
                        else:
                            trigger = ("CREATE TRIGGER purchase_fault BEFORE INSERT ON back "
                                       "BEGIN INSERT INTO isolated_effect VALUES('inventory'); SELECT RAISE(ABORT,'isolated inventory abort'); END")
                    else:
                        database = game
                        if failure == 'ignore':
                            trigger = ("CREATE TRIGGER purchase_fault BEFORE INSERT ON boss_purchase_operations "
                                       "BEGIN INSERT INTO isolated_effect VALUES('receipt'); SELECT RAISE(IGNORE); END")
                        elif failure == 'rewrite':
                            trigger = ("CREATE TRIGGER purchase_fault AFTER INSERT ON boss_purchase_operations "
                                       "BEGIN INSERT INTO isolated_effect VALUES('receipt'); UPDATE boss_purchase_operations SET quantity=quantity+1 "
                                       "WHERE operation_id=NEW.operation_id; END")
                        else:
                            trigger = ("CREATE TRIGGER purchase_fault BEFORE INSERT ON boss_purchase_operations "
                                       "BEGIN INSERT INTO isolated_effect VALUES('receipt'); SELECT RAISE(ABORT,'isolated receipt abort'); END")

                    with patch.object(state.application, 'config_provider', lambda: state.config):
                        if stage == 'weekly':
                            set_weekly(probe, state, {})
                        before = purchase_state(probe, state)
                        probe.seed(database, trigger)
                        command = f'世界BOSS兑换 {item_id}'
                        if failure == 'abort':
                            result = await run_case(entry, 'parameter', number, input_text=command)
                            assert result['status'] == 'exception' and result['replies'], result
                            assert any(f'isolated {stage} abort' in error for error in result['errors']), result
                            assert '暂时无法确认结果' in ''.join(result['replies']), result
                            probe.calls.append({'command': '世界BOSS兑换', 'expected_database_exception': failure, **result})
                            after = purchase_state(probe, state)
                            assert after[:4] == before[:4], (stage, failure, before, after)
                            assert after[4][-1] == (f'boss-purchase:{number}:900001', 'failed')
                            assert probe.rows(database, "SELECT value FROM isolated_effect") == []
                        else:
                            reply = await probe.command('世界BOSS兑换', command, number=number)
                            expected_reason = reason_text(f'boss_{stage}_write_rejected') or phrases[stage]
                            assert expected_reason in reply and '定位号' not in reply, (stage, failure, reply)
                            after = purchase_state(probe, state)
                            assert after == before, (stage, failure, before, after)
                            assert probe.rows(database, "SELECT value FROM isolated_effect") == []
                        probe.seed(database, 'DROP TRIGGER purchase_fault')
                        retry = await probe.command('世界BOSS兑换', command, number=number)
                        assert '成功兑换获得' in retry, (stage, failure, retry)
                        settled = purchase_state(probe, state)
                        replay = await probe.command('世界BOSS兑换', command, number=number)
                        assert '已完成' in replay and purchase_state(probe, state) == settled, replay
            integrity(probe)
            probe.evidence.update(rejected_stages=['weekly', 'inventory', 'receipt'],
                                  failure_modes=['IGNORE', 'rewrite', 'ABORT'], same_request_recovery=True,
                                  duplicate_zero_write=True, isolated_databases_integrity='ok')

    @case('world-boss-purchase-ledger-recovery', '世界BOSS兑换', '业务提交后ledger中断→待核查→同消息回执恢复',
          '真实matcher/DI；业务回执已提交、ledger收尾UPDATE注入IGNORE，再覆盖旧payload和started恢复',
          '不谎报回滚或成功；从已核验回执修复ledger且业务只写一次',
          group='world-boss-purchase')
    async def purchase_ledger_recovery(probe):
        from tests.command_probe import run_case
        from tests.parameter_exception_watch import watch_handler_catches
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

        with purchase_setup(probe) as state:
            game = probe.context.paths.game_db
            entry = next(row for row in probe.entries if row['command'] == '世界BOSS兑换')
            probe.seed(game,
                       "CREATE TRIGGER refuse_purchase_finish BEFORE UPDATE OF status ON operation_ledger "
                       "WHEN NEW.status='applied' BEGIN SELECT RAISE(IGNORE); END")
            with watch_handler_catches(entry) as caught:
                result = await run_case(entry, 'parameter', 984300,
                                        input_text='世界BOSS兑换 1 5', actor='900001')
            assert result['status'] == 'exception' and len(caught) == 1 and not result['blocked'], (result, caught)
            assert 'RuntimeError: operation ledger finish write rejected: boss.purchase/boss-purchase:984300:900001' \
                in caught[0]['traceback'], caught
            first = '\n'.join(result['replies'])
            assert '暂时无法确认结果' in first and '已撤销' not in first and '成功兑换' not in first, result
            assert any('world-boss purchase failed; operation_id=boss-purchase:984300:900001' in log['message']
                       and 'operation ledger finish write rejected' in log['exception']
                       for log in result['logs']), result
            probe.calls.append({'command': '世界BOSS兑换', 'expected_post_commit_ledger_failure': caught, **result})
            committed = purchase_state(probe, state)
            assert committed[0] == [(70,)] and len(committed[2]) == 1 and committed[2][0][3:] == (3, 3)
            assert len(committed[3]) == 1 and committed[4] == [('boss-purchase:984300:900001', 'failed')]
            assert committed[5][-1] == ('boss-purchase:984300:900001', 'failed')

            legacy_payload = json.dumps(
                ['900001', 1, '灵草', '药材', 3, 10, 3, 3], ensure_ascii=True, separators=(',', ':')
            )
            probe.seed(game, 'UPDATE boss_purchase_operations SET payload=? WHERE operation_id=?',
                       (legacy_payload, 'boss-purchase:984300:900001'))
            probe.seed(game, "UPDATE operation_ledger SET status='started',result_json=NULL "
                       "WHERE operation_id=? AND action='boss.purchase'",
                       ('boss-purchase:984300:900001',))
            assert probe.rows(game, 'SELECT payload FROM boss_purchase_operations') == [(legacy_payload,)]
            assert probe.rows(game, "SELECT status FROM operation_ledger WHERE action='boss.purchase'") == [('started',)]

            probe.seed(game, 'DROP TRIGGER refuse_purchase_finish')
            recovered = await probe.command('世界BOSS兑换', '世界BOSS兑换 1 5', number=984300)
            assert '已完成' in recovered or reason_text('operation_pending') in recovered, recovered
            settled = purchase_state(probe, state)
            assert settled[0] == [(70,)] and settled[2] == committed[2] and len(settled[3]) == 1
            assert settled[4] == [('boss-purchase:984300:900001', 'applied')]
            assert [row[1] for row in settled[5]] == ['failed', 'applied']
            integrity(probe)
            probe.evidence.update(business_commit_preserved=True, no_false_success_or_rollback_claim=True,
                                  same_operation_ledger_recovered=True, asset_writes_once=True,
                                  isolated_databases_integrity='ok')

    @case('world-boss-manual-session-lifecycle', '世界BOSS指定生成', '定时刷新→指定/随机替换→玩家查询→下一槽→旧消息回放',
          '真实迁移库/生成配置/业务时钟；管理员和玩家真实matcher',
          '只替换选定境界、其他资产不变，旧回放不恢复历史场次，缓存与当前状态一致',
          group='world-boss-manual-spawn')
    async def manual_lifecycle(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        with setup(probe) as state:
            module, app = state.module, state.app
            probe.player(level='练气境中期', exp=1000)
            probe.player('900003', level='永恒境中期', exp=10**12)
            assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            original, revision = app.snapshot()
            before = manual_assets(probe)
            realm, name = '练气境', state.config['Boss名字'][0]
            command = f'指定生成世界boss  {realm}  {name}  '
            reply = await probe.command('世界BOSS指定生成', command, actor='900003', number=983000)
            assert f'已生成{realm}Boss:{name}' in reply, reply
            changed, new_revision = app.snapshot()
            assert new_revision == revision + 1
            assert [row for row in original if row['jj'] != realm] == [row for row in changed if row['jj'] != realm]
            target = next(row for row in changed if row['jj'] == realm)
            assert target['name'] == name and len(changed) == len(original)
            after = manual_assets(probe)
            assert after[:5] == before[:5] and after[6:11] == before[6:11] and after[12:] == before[12:]
            with patch.object(module, 'get_msg_pic', new=AsyncMock(return_value='base64://aW1hZ2U=')) as render:
                await probe.command('查询世界BOSS', f'查询世界BOSS {len(changed)}')
                assert name in render.call_args.args[0]
            reply = await probe.command('世界BOSS列表', f'世界BOSS列表 {(len(changed)+4)//5}')
            assert name in reply, reply
            assert manual_assets(probe) == after
            reply = await probe.command('世界BOSS指定生成', f'世界BOSS指定生成 {realm}', actor='900003', number=983001)
            assert f'已生成{realm}Boss:' in reply, reply
            with patch.object(module, 'createboss', return_value=realm):
                reply = await probe.command('世界BOSS生成', '生成世界boss  ', actor='900003', number=983002)
            assert f'已生成{realm}Boss:' in reply, reply
            state.clock.moment += timedelta(hours=1)
            assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            current = app.snapshot()[0]
            saved = manual_assets(probe)
            with patch.object(module, 'createboss_jj') as generate:
                for entry, text, number in [('世界BOSS指定生成', command, 983000),
                                            ('世界BOSS指定生成', f'世界BOSS指定生成 {realm}', 983001),
                                            ('世界BOSS生成', '世界BOSS生成', 983002)]:
                    reply = await probe.command(entry, text, actor='900003', number=number)
                    assert '该请求此前已生成' in reply and manual_assets(probe) == saved, reply
                    assert module.group_boss['global'] == state.store.data['global'] == current
                generate.assert_not_called()
            assert probe.rows(probe.context.paths.player_db, 'SELECT COUNT(*) FROM world_boss_manual_spawn_operations') == [(3,)]
            integrity(probe)
            probe.evidence.update(single_realm_replaced=True, scheduled_handoff=True, historical_replay_zero_writes=True,
                                  unrelated_assets_unchanged=True, integrity='ok')

    @case('world-boss-manual-parameters', '世界BOSS指定生成', '权限/缺参/多参/非法境界名称/同消息参数冲突',
          '真实管理员/玩家dispatch，当前合法配置；非法参数不调用生成器',
          '拒绝保留原因且零写，随机无参数、指定1至2参数，消息内容改变不可回放',
          group='world-boss-manual-spawn')
    async def manual_parameters(probe):
        from tests.command_probe import run_case
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        with setup(probe) as state:
            before = manual_assets(probe)
            for command in ('世界BOSS生成', '世界BOSS指定生成'):
                entry = next(row for row in probe.entries if row['command'] == command)
                result = await run_case(entry, 'parameter', 983010, input_text=command, actor='900001')
                assert result['status'] == 'blocked' and result['reason'] == 'permission/rule rejected', result
                assert not result['replies'] and not result['errors'] and manual_assets(probe) == before
                probe.calls.append({'command': command, 'expected_permission_rejection': True, **result})
            with patch.object(state.module, 'createboss_jj') as generate:
                for command, text, expected in [
                    ('世界BOSS生成', '世界BOSS生成 extra', '无需参数'),
                    ('世界BOSS指定生成', '世界BOSS指定生成', '正确的指令'),
                    ('世界BOSS指定生成', '世界BOSS指定生成 练气境 name extra', '正确的指令'),
                    ('世界BOSS指定生成', '世界BOSS指定生成 invalid', '请输入正确的境界'),
                    ('世界BOSS指定生成', '世界BOSS指定生成 练气境 invalid', '首领名称不在生成配置中'),
                ]:
                    reply = await probe.command(command, text, actor='900003')
                    assert expected in reply and manual_assets(probe) == before, reply
                generate.assert_not_called()
            name = state.config['Boss名字'][0]
            reply = await probe.command('世界BOSS指定生成', '世界BOSS指定生成 练气境', actor='900003', number=983011)
            assert '已生成练气境Boss:' in reply, reply
            saved = manual_assets(probe)
            for text in (f'世界BOSS指定生成 练气境 {name}', '世界BOSS指定生成 筑基境'):
                reply = await probe.command('世界BOSS指定生成', text, actor='900003', number=983011)
                assert reason_text('operation_conflict') in reply and '定位号' not in reply and manual_assets(probe) == saved, reply
            integrity(probe)
            probe.evidence.update(permission_zero_write=True, invalid_parameter_zero_write=True,
                                  changed_request_conflict=True, integrity='ok')

    @case('world-boss-manual-write-recovery', '世界BOSS生成', '两步拒写/原ABORT→重建应用同消息恢复/重放',
          '实际任务先生成，SQLite trigger IGNORE/副作用与ABORT，真实两种管理员handler',
          '失败整笔回滚并保留具体原因或安全定位，解除故障恢复一次，其他资产不变',
          group='world-boss-manual-spawn')
    async def manual_recovery(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        from nonebot_plugin_xiuxian_2.features.boss.application import BossApplication
        from tests.command_probe import run_case
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        with setup(probe) as state:
            assert (await fire(state.module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            player = probe.context.paths.player_db
            before = manual_assets(probe)
            for command, text, number in [('世界BOSS生成', '世界BOSS生成', 983020),
                                          ('世界BOSS指定生成', '世界BOSS指定生成 练气境', 983021)]:
                entry = next(row for row in probe.entries if row['command'] == command)
                for target, table, event in [('state', 'world_boss_state', 'UPDATE'),
                                              ('receipt', 'world_boss_manual_spawn_operations', 'INSERT')]:
                    probe.seed(player, f'CREATE TRIGGER refuse_manual BEFORE {event} ON {table} BEGIN '
                               "INSERT INTO boss(user_id,boss_integral) VALUES('side-effect',7); SELECT RAISE(IGNORE); END")
                    reply = await probe.command(command, text, actor='900003', number=number)
                    expected_reason = reason_text(f'world_boss_spawn_{target}_write_rejected') or (
                        '世界BOSS场次未能保存' if target == 'state' else '生成记录未能保存'
                    )
                    assert expected_reason in reply and '定位号' not in reply, reply
                    assert '本次生成已撤销' in reply and '已生成' not in reply and manual_assets(probe) == before, reply
                    probe.seed(player, 'DROP TRIGGER refuse_manual')
                probe.seed(player, 'CREATE TRIGGER refuse_manual BEFORE INSERT ON world_boss_manual_spawn_operations '
                           "BEGIN SELECT RAISE(ABORT,'isolated manual abort'); END")
                result = await run_case(entry, 'parameter', number, input_text=text, actor='900003')
                assert result['status'] == 'exception' and result['replies'] and not result['blocked'], result
                assert result['errors'] and all('isolated manual abort' in error for error in result['errors']), result
                assert '定位号' in ''.join(result['replies']) and manual_assets(probe) == before, result
                probe.calls.append({'command': command, 'expected_failure': 'isolated manual abort', **result})
                probe.seed(player, 'DROP TRIGGER refuse_manual')
                restarted = BossApplication(probe.context.paths.game_db, player, clock=state.clock)
                with patch.object(state.module, 'boss_application', restarted):
                    reply = await probe.command(command, text, actor='900003', number=number)
                    assert '已生成' in reply, reply
                    saved = manual_assets(probe)
                    assert saved[:5] == before[:5] and saved[6:11] == before[6:11] and saved[12:] == before[12:]
                    reply = await probe.command(command, text, actor='900003', number=number)
                    assert '此前已生成' in reply and manual_assets(probe) == saved, reply
                    assert state.module.group_boss['global'] == state.store.data['global'] == restarted.spawn_snapshot(config_loader=lambda: state.config)[0]
                before = saved
            assert probe.rows(player, 'SELECT COUNT(*) FROM world_boss_manual_spawn_operations') == [(2,)]
            integrity(probe)
            probe.evidence.update(rejected_steps=['state', 'receipt'], rollback_including_trigger=True,
                                  restart_recovery=True, duplicate_zero_write=True, integrity='ok')

    @case('world-boss-refresh-player-lifecycle', '世界BOSS讨伐', '刷新→查询/分页/编号讨伐→重放→下一时间槽',
          '真实管理员处理库及随包生成配置；战斗伤害固定，发送mock',
          '任务刷新与玩家读取同一持久化状态，讨伐扣血/体力/奖励/统计一次，重复刷新不复活BOSS',
          group='world-boss-refresh')
    async def player_lifecycle(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        with setup(probe) as state:
            module, app = state.module, state.app
            probe.player(level='练气境中期', exp=1000, hp=1000, mp=1000, user_stamina=100)
            probe.player('900003', level='永恒境中期', exp=10**12)
            assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            bosses, revision = app.snapshot()
            assert bosses and revision == 1
            index = next(i for i, row in enumerate(bosses, 1) if row['jj'] == '练气境')
            target = bosses[index - 1]
            before = assets(probe)
            query = await probe.command('查询世界BOSS', '查询世界BOSS  ')
            assert target['name'] in query, query
            with patch.object(module, 'get_msg_pic', new=AsyncMock(return_value='base64://aW1hZ2U=')) as render:
                await probe.command('世界BOSS查询', f'世界BOSS查询 {index}')
                assert target['name'] in render.call_args.args[0]
            listing = await probe.command('世界BOSS列表', '世界BOSS列表 1')
            assert '第1' in listing and '编号1' in listing, listing
            pages = (len(bosses) + 4) // 5
            for text, expected in ((f'世界boss列表 {pages}', f'第{pages}'), ('世界BOSS列表 0', '页码错误'),
                                   (f'世界BOSS列表 {pages+1}', '页码错误')):
                reply = await probe.command('世界BOSS列表', text)
                assert expected in reply, reply
            assert assets(probe) == before
            async def fight(uid, boss, **kwargs):
                assert boss == app.snapshot()[0][index-1]
                nodes = [{'type': 'node', 'data': {'name': 'battle', 'uin': uid, 'content': 'isolated battle'}}]
                return nodes, 'Boss赢了', deepcopy(boss), [
                    {'player': {'team_id': 0, 'user_id': uid, 'total_dmg': 100,
                                'hp': 900, 'mp': 900}}]
            with patch.object(module, 'Boss_fight', side_effect=fight) as battle, \
                    patch.object(module, 'boss_drops', return_value=(None, None)):
                reply = await probe.command('世界BOSS讨伐', f'讨伐世界BOSS {index}', number=981000)
                assert '实际削减世界BOSS血量：100' in reply, reply
                battle.assert_awaited_once()
                damaged, after_revision = app.snapshot()
                assert damaged[index-1]['气血'] == target['气血'] - 100
                assert probe.rows(probe.context.paths.game_db, "SELECT user_stamina FROM user_xiuxian WHERE user_id='900001'") == [(100-int(state.config['讨伐世界Boss体力消耗']),)]
                assert probe.rows(probe.context.paths.player_db, 'SELECT "讨伐世界BOSS" FROM statistics WHERE user_id=\'900001\'') == [(1,)]
                assert probe.rows(probe.context.paths.game_db, 'SELECT COUNT(*) FROM world_boss_battle_operations') == [(1,)]
                saved = assets(probe)
                probe.clear_cooldowns()
                reply = await probe.command('世界BOSS讨伐', f'世界BOSS讨伐 {index}', number=981000)
                assert '已经处理' in reply and assets(probe) == saved, reply
                assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
                assert assets(probe) == saved
                assert module.group_boss['global'] == state.store.data['global'] == damaged
                battle.assert_awaited_once()
                for number, raw_time in ((981001, None), (981002, '2026-11-17 17:59:00'), (981003, '')):
                    if raw_time is not None:
                        probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET last_check_info_time=? WHERE user_id='900001'", (raw_time,))
                    state.clock.moment += timedelta(minutes=1)
                    probe.clear_cooldowns()
                    reply = await probe.command('世界BOSS讨伐', f'讨伐世界BOSS {index}', number=number)
                    assert '实际削减世界BOSS血量：100' in reply, reply
                assert app.snapshot()[0][index-1]['气血'] == target['气血'] - 400
                assert probe.rows(probe.context.paths.player_db, 'SELECT "讨伐世界BOSS" FROM statistics WHERE user_id=\'900001\'') == [(4,)]
            state.clock.moment += timedelta(hours=1)
            assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            refreshed, new_revision = app.snapshot()
            assert new_revision == after_revision + 1 and all(row['气血'] == row['总血量'] for row in refreshed)
            assert probe.rows(probe.context.paths.player_db, 'SELECT COUNT(*) FROM world_boss_full_refresh_operations') == [(2,)]
            integrity(probe)
            probe.evidence.update(boss_count=len(bosses), battle_index=index, damage_per_attack=100, attacks=4,
                                  cooldown_forms=['null', 'aware', 'legacy_local', 'empty'],
                                  replay_zero_writes=True, next_slot_refreshed=True, integrity='ok')

    @case('world-boss-battle-write-recovery', '世界BOSS讨伐', '拒写回滚→同消息重试；ledger中断→永久回执恢复',
          '真实matcher/DI/应用；隔离SQLite注入BOSS写入拒绝和ledger收尾IGNORE',
          '保留具体原因、事务回滚及回执恢复，奖励/体力/统计只提交一次',
          group='world-boss-battle-recovery')
    async def battle_write_recovery(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        from tests.command_probe import run_case
        from tests.parameter_exception_watch import watch_handler_catches

        with setup(probe) as state:
            game, player = probe.context.paths.game_db, probe.context.paths.player_db
            probe.player(level='练气境中期', exp=1000, hp=1000, mp=1000, user_stamina=100)
            probe.player('900003', level='永恒境中期', exp=10**12)
            probe.seed(player, "INSERT OR IGNORE INTO boss(user_id,boss_stone,boss_integral,boss_battle_count) "
                       "VALUES('900001',0,0,0)")
            state.app.daily_limit_snapshot('900001')
            state.module.boss_integral_application.get_integral('900001')
            probe.managers[0].get_user_cd('900001')
            assert (await fire(state.module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            bosses, _ = state.app.snapshot()
            assert bosses, 'world boss refresh produced no bosses'
            index = next((i for i, row in enumerate(bosses, 1) if row['jj'] == '练气境'), 1)
            entry = next(row for row in probe.entries if row['command'] == '世界BOSS讨伐')
            before = assets(probe)
            for database in (game, player):
                probe.seed(database, "CREATE TABLE isolated_effect(value TEXT)")
            probe.seed(player,
                       "CREATE TRIGGER refuse_battle_daily BEFORE UPDATE OF boss_stone ON boss "
                       "WHEN NEW.user_id='900001' BEGIN INSERT INTO isolated_effect VALUES('daily'); "
                       "SELECT RAISE(IGNORE); END")

            async def fight(uid, boss, **kwargs):
                nodes = [{'type': 'node', 'data': {'name': 'battle', 'uin': uid, 'content': 'isolated battle'}}]
                return nodes, 'Boss赢了', deepcopy(boss), [
                    {'player': {'team_id': 0, 'user_id': uid, 'total_dmg': 100,
                                'hp': 900, 'mp': 900}}]

            async def attack(number):
                return await probe.command(
                    '世界BOSS讨伐', f'讨伐世界BOSS {index}', number=number
                )

            with patch.object(state.module, 'Boss_fight', side_effect=fight) as battle, \
                    patch.object(state.module, 'boss_drops', return_value=(None, None)):
                rejected = await attack(986100)
                assert '今日次数或收益未保存' in rejected and '已撤销' in rejected, rejected
                assert assets(probe) == before
                assert probe.rows(player, 'SELECT value FROM isolated_effect') == []
                assert probe.rows(game, "SELECT status FROM operation_ledger "
                                   "WHERE operation_id='world-boss-battle:986100:900001'") == []

                probe.seed(player, 'DROP TRIGGER refuse_battle_daily')
                probe.clear_cooldowns()
                applied = await attack(986100)
                assert '实际削减世界BOSS血量：100' in applied, applied
                after_first = assets(probe)
                assert after_first != before
                assert probe.rows(player, 'SELECT "讨伐世界BOSS" FROM statistics WHERE user_id=\'900001\'') == [(1,)]
                assert probe.rows(game, 'SELECT user_stamina FROM user_xiuxian WHERE user_id=\'900001\'') == [
                    (100-int(state.config['讨伐世界Boss体力消耗']),)]
                probe.clear_cooldowns()
                replay = await attack(986100)
                assert '已经处理' in replay and assets(probe) == after_first, replay
                assert battle.await_count == 2

                probe.seed(game,
                           "CREATE TRIGGER refuse_battle_finish BEFORE UPDATE OF status ON operation_ledger "
                           "WHEN NEW.action='boss.settle' AND NEW.status='applied' "
                           "BEGIN SELECT RAISE(IGNORE); END")
                probe.clear_cooldowns()
                with watch_handler_catches(entry) as caught:
                    uncertain = await run_case(
                        entry, 'parameter', 986101, input_text=f'讨伐世界BOSS {index}', actor='900001'
                    )
                assert uncertain['status'] == 'exception' and len(caught) == 1, (uncertain, caught)
                assert any('operation ledger finish write rejected: boss.settle/'
                           'world-boss-battle:986101:900001' in record['traceback'] for record in caught), caught
                assert any('[command] 世界BOSS讨伐' in record['message']
                           and 'RuntimeError' in record['exception'] for record in uncertain['logs']), uncertain
                assert '暂时无法确认结果' in ''.join(uncertain['replies'])
                assert '定位号：' in ''.join(uncertain['replies'])
                assert '已撤销' not in ''.join(uncertain['replies']) and '实际削减世界BOSS血量' not in ''.join(uncertain['replies'])
                assert state.module.battle_flag[state.module.GLOBAL_BOSS_KEY] is False
                committed = assets(probe)
                assert probe.rows(game, "SELECT status FROM operation_ledger "
                                  "WHERE operation_id='world-boss-battle:986101:900001'") == [('failed',)]
                assert probe.rows(game, 'SELECT COUNT(*) FROM world_boss_battle_operations') == [(2,)]
                assert probe.rows(player, 'SELECT "讨伐世界BOSS" FROM statistics WHERE user_id=\'900001\'') == [(2,)]

                probe.clear_cooldowns()
                with watch_handler_catches(entry) as replay_caught:
                    retry_while_blocked = await run_case(
                        entry, 'parameter', 986101, input_text=f'讨伐世界BOSS {index}', actor='900001'
                    )
                assert retry_while_blocked['status'] == 'exception' and len(replay_caught) == 1, (
                    retry_while_blocked, replay_caught
                )
                assert any('operation ledger finish write rejected: boss.settle/'
                           'world-boss-battle:986101:900001' in record['traceback']
                           for record in replay_caught), replay_caught
                retry_reply = ''.join(retry_while_blocked['replies'])
                assert '暂时无法确认结果' in retry_reply and '定位号：' in retry_reply
                assert '已撤销' not in retry_reply and '实际削减世界BOSS血量' not in retry_reply
                assert state.module.battle_flag[state.module.GLOBAL_BOSS_KEY] is False
                assert assets(probe) == committed
                assert probe.rows(game, "SELECT status FROM operation_ledger "
                                  "WHERE operation_id='world-boss-battle:986101:900001'") == [('failed',)]

                probe.seed(game, 'DROP TRIGGER refuse_battle_finish')
                probe.clear_cooldowns()
                recovered = await attack(986101)
                assert '已经处理' in recovered and assets(probe) == committed, recovered
                assert probe.rows(game, "SELECT status FROM operation_ledger "
                                  "WHERE operation_id='world-boss-battle:986101:900001'") == [('applied',)]
                assert probe.rows(game, "SELECT status FROM operation_audit "
                                  "WHERE operation_id='world-boss-battle:986101:900001' ORDER BY rowid") == [
                                      ('failed',), ('applied',)]
                assert battle.await_count == 3
                assert state.module.group_boss['global'] == state.app.snapshot()[0]
            integrity(probe)
            probe.evidence.update(
                known_write_reason=True, write_rejection_rollback=True, same_message_retry=True,
                post_commit_ledger_recovery=True, no_duplicate_cost_or_reward=True,
                live_boss_cache_reconciled=True, isolated_databases_integrity='ok',
            )

    @case('world-boss-daily-reset-lifecycle', '重置世界BOSS', '上海零点重置→读取额度→同日重放→次日',
          '真实管理员处理三库与可控UTC时钟；管理员和普通玩家真实matcher',
          '日期跟随调度时区，三额度归零，永久积分与三库其他资产不变，同日不清零新额度',
          group='world-boss-daily-reset')
    async def daily_reset_lifecycle(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        from nonebot_plugin_xiuxian_2.features.scheduler.presentation import scheduler_commands as scheduled
        from tests.command_probe import run_case
        with setup(probe) as state:
            player = probe.context.paths.player_db
            probe.player(level='练气境中期', exp=1000, hp=1000)
            state.app.daily_limit_snapshot('900001')
            state.module.boss_integral_application.get_integral('900001')
            probe.seed(player, "INSERT OR REPLACE INTO boss VALUES('900001',12,30,2)")
            state.clock.moment = datetime(2026, 11, 17, 15, 59, 59, 999999, tzinfo=timezone.utc)
            entry = next(row for row in probe.entries if row['command'] == '重置世界BOSS')
            before = assets(probe)
            denied = await run_case(entry, 'parameter', 982000, input_text='重置世界BOSS', actor='900001')
            assert denied['status'] == 'blocked' and denied['reason'] == 'permission/rule rejected', denied
            assert not denied['replies'] and not denied['errors'] and assets(probe) == before
            probe.calls.append({'command': '重置世界BOSS', 'expected_permission_rejection': True, **denied})
            reply = await probe.command('世界BOSS信息')
            assert '今日已获积分：12/' in reply and '今日讨伐次数：2/' in reply, reply
            assert (await fire(scheduled.daily_reset_boss_limits)).code == EVENT_JOB_EXECUTED
            assert probe.rows(player, 'SELECT business_date FROM world_boss_daily_limit_reset_operations') == [('2026-11-17',)]
            probe.seed(player, "UPDATE boss SET boss_integral=7,boss_stone=9,boss_battle_count=1 WHERE user_id='900001'")
            state.clock.moment += timedelta(microseconds=1)
            assert (await fire(scheduled.daily_reset_boss_limits)).code == EVENT_JOB_EXECUTED
            assert probe.rows(player, 'SELECT business_date FROM world_boss_daily_limit_reset_operations ORDER BY business_date') == [('2026-11-17',), ('2026-11-18',)]
            probe.clear_cooldowns()
            reply = await probe.command('世界BOSS信息')
            assert '今日已获积分：0/' in reply and '今日讨伐次数：0/' in reply, reply
            assert state.app.daily_limit_snapshot('900001').stone == 0
            after = assets(probe)
            assert after[:7] == before[:7] and after[8:] == before[8:]
            probe.seed(player, "UPDATE boss SET boss_integral=3,boss_stone=5,boss_battle_count=1 WHERE user_id='900001'")
            saved = assets(probe)
            reply = await probe.command('重置世界BOSS', '重置世界BOSS  ', actor='900003', number=982001)
            assert '已重置' in reply and assets(probe) == saved, reply
            reply = await probe.command('重置世界BOSS', '重置世界BOSS extra', actor='900003')
            assert '无需参数' in reply and assets(probe) == saved, reply
            state.clock.moment += timedelta(days=1)
            reply = await probe.command('重置世界BOSS', actor='900003', number=982002)
            assert '重置完成' in reply and state.app.daily_limit_snapshot('900001').stone == 0, reply
            integrity(probe)
            probe.evidence.update(permission_zero_write=True, local_midnight=True, new_daily_usage_preserved=True,
                                  permanent_integral_and_assets_unchanged=True, integrity='ok')

    @case('world-boss-daily-reset-recovery', '重置世界BOSS', '五步拒写/原ABORT→重建应用同消息恢复→任务重放',
          '隔离SQLite IGNORE/副作用；保留已完成分块和新产生额度',
          '具体原因及主体回复，失败分块回滚，恢复不重复清零已完成玩家', group='world-boss-daily-reset')
    async def daily_reset_recovery(probe):
        from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
        from nonebot_plugin_xiuxian_2.features.boss.application import BossApplication
        from nonebot_plugin_xiuxian_2.features.scheduler.presentation import scheduler_commands as scheduled
        from tests.command_probe import run_case
        with setup(probe) as state:
            player = probe.context.paths.player_db
            probe.seed(player, "INSERT OR REPLACE INTO boss VALUES('900001',12,30,2)")
            probe.seed(player, "INSERT OR REPLACE INTO boss VALUES('900002',8,20,1)")
            state.clock.moment = datetime(2026, 11, 17, 16, 1, 40, tzinfo=timezone.utc)
            day = '2026-11-18'
            tables = ('world_boss_daily_limit_reset_operations', 'world_boss_daily_limit_reset_targets')
            entry = next(row for row in probe.entries if row['command'] == '重置世界BOSS')
            async def rejected_command(reason):
                result = await run_case(entry, 'parameter', 982010, input_text='重置世界BOSS', actor='900003')
                assert result['status'] == 'exception' and result['replies'] and not result['blocked'], result
                assert result['errors'] and all(reason in error for error in result['errors']), result
                probe.calls.append({'command': '重置世界BOSS', 'expected_failure': reason, **result})
                return '\n'.join(result['replies'])
            for step, table, event in [('operation', tables[0], 'INSERT'), ('freeze', tables[1], 'INSERT')]:
                before = assets(probe)
                probe.seed(player, f'CREATE TRIGGER refuse_reset BEFORE {event} ON {table} BEGIN '
                           "UPDATE boss SET boss_stone=99; SELECT RAISE(IGNORE); END")
                reply = await rejected_command(f'world_boss_reset_{step}_write_rejected')
                assert f'world_boss_reset_{step}_write_rejected' in reply and f'主体：{day}' in reply, reply
                assert '重置完成' not in reply and assets(probe) == before
                assert probe.rows(player, f'SELECT COUNT(*) FROM {tables[0]}') == [(0,)]
                probe.seed(player, 'DROP TRIGGER refuse_reset')
            first = state.app.reset_daily_limit(day, chunk_size=1)
            assert first.completed == 1
            probe.seed(player, "UPDATE boss SET boss_stone=5 WHERE user_id='900001'")
            def snapshot():
                return assets(probe), tuple(probe.rows(player, f'SELECT * FROM {table} ORDER BY rowid') for table in tables)
            before = snapshot()
            for step, table in [('limit', 'boss'), ('target', tables[1]), ('progress', tables[0])]:
                probe.seed(player, f'CREATE TRIGGER refuse_reset BEFORE UPDATE ON {table} BEGIN '
                           "INSERT INTO boss VALUES('side-effect',7,9,2); SELECT RAISE(IGNORE); END")
                outcome = await fire(scheduled.daily_reset_boss_limits)
                assert outcome.code == EVENT_JOB_ERROR and f'world_boss_reset_{step}_write_rejected' in str(outcome.exception)
                reply = await rejected_command(f'world_boss_reset_{step}_write_rejected')
                assert f'world_boss_reset_{step}_write_rejected' in reply and '主体：' in reply, reply
                assert snapshot() == before
                probe.seed(player, 'DROP TRIGGER refuse_reset')
            probe.seed(player, f"CREATE TRIGGER refuse_reset BEFORE UPDATE ON {tables[1]} "
                       "BEGIN SELECT RAISE(ABORT,'isolated reset abort'); END")
            reply = await rejected_command('isolated reset abort')
            assert '定位号' in reply and snapshot() == before, reply
            probe.seed(player, 'DROP TRIGGER refuse_reset')
            restarted = BossApplication(probe.context.paths.game_db, player, clock=state.clock)
            with patch.object(state.module, 'boss_application', restarted):
                reply = await probe.command('重置世界BOSS', actor='900003', number=982010)
                assert '重置完成' in reply, reply
                assert restarted.daily_limit_snapshot('900001').stone == 5
                assert restarted.daily_limit_snapshot('900002').stone == 0
                saved = snapshot()
                reply = await probe.command('重置世界BOSS', actor='900003', number=982010)
                assert '已重置' in reply and snapshot() == saved, reply
                assert (await fire(scheduled.daily_reset_boss_limits)).code == EVENT_JOB_EXECUTED
                assert snapshot() == saved
            integrity(probe)
            probe.evidence.update(reasons=['operation', 'freeze', 'limit', 'target', 'progress'], failed_chunk_zero_writes=True,
                                  committed_chunk_preserved=True, retry_same_message=True, integrity='ok')

    @case('world-boss-refresh-write-recovery', '世界BOSS全部生成', '管理员刷新/两步拒写/恢复/别名重放/多余参数',
          '真实SQLite状态/回执IGNORE及副作用；重建应用同消息恢复',
          '具体原因和主体回复、拒绝全回滚、成功和重复缓存一致', group='world-boss-refresh')
    async def write_recovery(probe):
        from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
        from nonebot_plugin_xiuxian_2.features.boss.application import BossApplication
        from tests.command_probe import run_case
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        with setup(probe) as state:
            module, database = state.module, probe.context.paths.player_db
            entry = next(row for row in probe.entries if row['command'] == '世界BOSS全部生成')
            before = assets(probe)
            denied = await run_case(entry, 'parameter', 981009, input_text='世界BOSS全部生成', actor='900001')
            assert denied['status'] == 'blocked' and denied['reason'] == 'permission/rule rejected', denied
            assert not denied['replies'] and not denied['errors'] and assets(probe) == before
            probe.calls.append({'command': '世界BOSS全部生成', 'expected_permission_rejection': True, **denied})
            for target, table, event in (('state', 'world_boss_state', 'UPDATE'),
                                         ('receipt', 'world_boss_full_refresh_operations', 'INSERT')):
                probe.seed(database, f'CREATE TRIGGER refuse_refresh BEFORE {event} ON {table} BEGIN '
                           "INSERT INTO boss(user_id,boss_integral) VALUES('side-effect',7); SELECT RAISE(IGNORE); END")
                before = assets(probe)
                outcome = await fire(module.generate_all_bosses_task)
                assert outcome.code == EVENT_JOB_ERROR
                reply = await probe.command('世界BOSS全部生成', '世界BOSS全部生成', actor='900003', number=981010)
                expected_reason = reason_text(f'world_boss_refresh_{target}_write_rejected') or (
                    '世界BOSS状态未能保存' if target == 'state' else '刷新记录未能保存'
                )
                assert expected_reason in reply and '定位号' not in reply, reply
                assert '已生成' not in reply and assets(probe) == before
                assert module.group_boss == {} and state.store.data['global'] == []
                probe.seed(database, 'DROP TRIGGER refuse_refresh')
            restarted = BossApplication(probe.context.paths.game_db, database, full_refresh_config_loader=lambda: state.config)
            with patch.object(module, 'boss_application', restarted):
                reply = await probe.command('世界BOSS全部生成', '生成全部世界BOSS', actor='900003', number=981010)
                assert '已生成全部' in reply, reply
                saved = assets(probe)
                await probe.command('世界BOSS全部生成', '世界BOSS全部生成', actor='900003', number=981010)
                assert assets(probe) == saved
                reply = await probe.command('世界BOSS全部生成', '世界BOSS全部生成 extra', actor='900003')
                assert '无需参数' in reply and assets(probe) == saved
                assert module.group_boss['global'] == state.store.data['global'] == restarted.snapshot()[0]
                assert (await fire(module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            integrity(probe)
            probe.evidence.update(reasons=['state_write_rejected', 'receipt_write_rejected'],
                                  permission_zero_write=True, retry_same_message=True, replay_zero_writes=True, integrity='ok')

    @case('world-boss-player-parameter-rejection', '世界BOSS查询', '非法/负数/多余参数/无编号',
          '已实际刷新BOSS及有效玩家，排除无BOSS遮挡',
          '明确拒绝参数，玩家资产/场次/战斗回执/统计不变',
          group='world-boss-refresh', outcome='rejection')
    async def parameters(probe):
        from apscheduler.events import EVENT_JOB_EXECUTED
        with setup(probe) as state:
            assert (await fire(state.module.generate_all_bosses_task)).code == EVENT_JOB_EXECUTED
            probe.player(level='练气境中期', exp=1000, hp=1000)
            # The legacy eligibility check initializes this projection for a new player.
            probe.managers[0].get_user_cd('900001')
            state.module.boss_application.daily_limit_snapshot('900001')
            state.module.boss_integral_application.get_integral('900001')
            before = assets(probe)
            for command in ('世界BOSS查询', '世界BOSS列表', '世界BOSS讨伐'):
                for value in ('-1', '1 extra', 'abc', '0', '9' * 5000):
                    probe.clear_cooldowns()
                    reply = await probe.command(command, f'{command} {value}')
                    assert '编号' in reply or '页码错误' in reply, reply
                    assert '请输入' in reply or '错误' in reply, reply
                    after = assets(probe)
                    assert after == before, [(i, previous, current) for i, (previous, current) in enumerate(zip(before, after)) if previous != current]
            probe.clear_cooldowns()
            reply = await probe.command('世界BOSS讨伐')
            assert '请输入正确' in reply and assets(probe) == before
            probe.evidence.update(invalid_parameter_forms=16, assets_unchanged=True, integrity='ok')
            integrity(probe)

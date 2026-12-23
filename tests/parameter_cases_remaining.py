"""Focused semantic coverage for ordinary parameterized commands not in core groups."""

import json

from tests.parameter_cases_assets import balances, backpack


def assert_dungeon_purchase_integrity(database):
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("PRAGMA integrity_check") == {"integrity_check": "ok"}


def seed_accessory_document(probe, item_ids, *, equipped_slots=()):
    from nonebot_plugin_xiuxian_2.infrastructure.config.item_catalog import Items

    catalog = Items()
    instances = []
    for index, item_id in enumerate(item_ids, start=1):
        item = catalog.get_data_by_item_id(item_id)
        assert item and item.get("type") == "饰品", (item_id, item)
        instances.append(
            {
                "uid": f"fixture-accessory-{index:02d}",
                "item_id": item_id,
                "name": item["name"],
                "part": item["part"],
                "set_type": item["set_type"],
                "quality": 1,
                "affixes": [],
                "locked_affixes": [],
                "wash_count": 0,
            }
        )
    equipped = {slot: None for slot in ("手镯", "戒指", "手环", "项链")}
    bag = instances[:]
    for slot, instance in zip(equipped_slots, instances):
        equipped[slot] = instance
        bag.remove(instance)
    probe.managers[1].save_doc(
        "900001",
        "player_accessory",
        {"equipped": equipped, "bag": bag},
        fields=["equipped", "bag"],
        dirty_check=False,
    )
    return instances


def accessory_projection(probe):
    return probe.rows(
        probe.context.paths.player_db,
        "SELECT equipped,bag FROM player_accessory WHERE user_id='900001'",
    )


async def check_accessory_equipment_writes(probe, *, equip):
    player = probe.context.paths.player_db
    command = "装备饰品" if equip else "卸下饰品"
    subject = "fixture-accessory-02" if equip else "手镯"
    request = f"{command} {subject}"
    success = "已装备：" if equip else "已卸下："
    unchanged_assets = balances(probe), backpack(probe)
    probe.seed(player, "CREATE TABLE isolated_accessory_effect (effect TEXT)")
    faults = (
        ("BEFORE", "SELECT RAISE(IGNORE)", "player_document_write_rejected"),
        ("AFTER", "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
         "player_document_projection_mismatch"),
        ("BEFORE", "SELECT RAISE(ABORT,'isolated accessory write abort')", None),
    )
    for index, (timing, fault, reason) in enumerate(faults, start=970300):
        instances = seed_accessory_document(
            probe, [19101, 19001, 19002], equipped_slots=("手镯",),
        )
        before = accessory_projection(probe)
        probe.seed(
            player,
            f"CREATE TRIGGER reject_accessory_write {timing} UPDATE OF equipped ON player_accessory "
            f"BEGIN INSERT INTO isolated_accessory_effect VALUES('trigger'); {fault}; END",
        )
        text = await probe.command(command, request, number=index, allow_exception=reason is None)
        assert accessory_projection(probe) == before, text
        assert not probe.rows(player, "SELECT effect FROM isolated_accessory_effect"), text
        assert success not in text, text
        if reason is None:
            errors = "\n".join(probe.calls[-1]["errors"])
            assert "sqlite3.IntegrityError: isolated accessory write abort" in errors, errors
        else:
            assert reason in text and subject in text, text

        probe.seed(player, "DROP TRIGGER reject_accessory_write")
        recovered = await probe.command(command, request, number=index)
        assert success in recovered, recovered
        equipped_value, bag_value = accessory_projection(probe)[0]
        expected_equipped = {"手镯": instances[1] if equip else None, "戒指": None, "手环": None, "项链": None}
        expected_bag = [instances[2], instances[0]] if equip else [instances[1], instances[2], instances[0]]
        assert json.loads(equipped_value) == expected_equipped
        assert json.loads(bag_value) == expected_bag
        after = accessory_projection(probe)
        replay = await probe.command(command, request, number=index)
        assert ("未找到该饰品UID" if equip else "手镯未装备饰品") in replay, replay
        assert accessory_projection(probe) == after

    assert (balances(probe), backpack(probe)) == unchanged_assets
    assert_dungeon_purchase_integrity(player)
    probe.evidence.update(ignore=True, rewrite=True, abort=True, recovered=True, replay_unchanged=True)


async def check_accessory_affix_writes(probe, *, unlock):
    player, game = probe.context.paths.player_db, probe.context.paths.game_db
    command, action = ("饰品解锁", "unlock") if unlock else ("饰品锁定", "lock")
    index_token = "1" if unlock else "2"
    request = f"{command} fixture-accessory-01 {index_token}"
    success = "已解锁：" if unlock else "已锁定："
    phrases = {
        "accessory_affix_state_write_rejected": "饰品词条状态保存失败",
        "accessory_affix_state_projection_mismatch": "饰品词条状态与操作不一致",
        "accessory_affix_receipt_write_rejected": "饰品词条操作记录保存失败",
        "accessory_affix_receipt_projection_mismatch": "饰品词条操作记录不一致",
    }
    faults = (
        (player, "BEFORE UPDATE OF equipped ON player_accessory",
         "SELECT RAISE(IGNORE)", "accessory_affix_state_write_rejected"),
        (player, "AFTER UPDATE OF equipped ON player_accessory",
         "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
         "accessory_affix_state_projection_mismatch"),
        (game, "BEFORE INSERT ON accessory_transaction_operations",
         "SELECT RAISE(IGNORE)", "accessory_affix_receipt_write_rejected"),
        (game, "AFTER INSERT ON accessory_transaction_operations",
         "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
         "accessory_affix_receipt_projection_mismatch"),
        (game, "BEFORE INSERT ON accessory_transaction_operations",
         "SELECT RAISE(ABORT,'isolated accessory affix abort')", None),
    )
    unchanged_assets = balances(probe), backpack(probe)
    for database in (game, player):
        probe.seed(database, "CREATE TABLE isolated_affix_effect (effect INTEGER)")
    receipt_sql = (
        "SELECT operation_id,action,payload,result_json "
        "FROM accessory_transaction_operations ORDER BY operation_id"
    )
    for number, (database, event, fault, reason) in enumerate(faults, start=970400):
        instances = seed_accessory_document(probe, [19001])
        accessory = instances[0]
        accessory["affixes"] = [
            {"type": "攻击", "value": 0.1},
            {"type": "速度", "value": 20},
        ]
        if unlock:
            accessory["locked_affixes"] = [0]
        bag = json.loads(accessory_projection(probe)[0][1])
        bag[0] = accessory
        probe.seed(player, "UPDATE player_accessory SET bag=? WHERE user_id='900001'",
                   (json.dumps(bag, ensure_ascii=False),))
        before = accessory_projection(probe)
        prior_receipts = probe.rows(game, receipt_sql)
        probe.seed(
            database,
            f"CREATE TRIGGER reject_affix {event} "
            f"BEGIN INSERT INTO isolated_affix_effect VALUES(1); {fault}; END",
        )
        text = await probe.command(command, request, number=number, allow_exception=reason is None)
        failed_state = accessory_projection(probe)
        failed_receipts = probe.rows(game, receipt_sql)
        probe.evidence["last_failure"] = {
            "fault": fault,
            "state_unchanged": failed_state == before,
            "receipt_delta": len(failed_receipts) - len(prior_receipts),
        }
        if reason is None:
            errors = "\n".join(probe.calls[-1]["errors"])
            assert "sqlite3.IntegrityError: isolated accessory affix abort" in errors, errors
        else:
            assert phrases[reason] in text and "fixture-accessory-01" in text, text
        assert success not in text and failed_state == before, (text, before, failed_state)
        assert failed_receipts == prior_receipts and not probe.rows(database, "SELECT effect FROM isolated_affix_effect")
        probe.seed(database, "DROP TRIGGER reject_affix")
        recovered = await probe.command(command, request, number=number)
        assert success in recovered, recovered
        stored = json.loads(accessory_projection(probe)[0][1])[0]
        assert stored.get("locked_affixes", []) == ([1] if not unlock else []), stored
        receipt = probe.rows(game, receipt_sql)
        [(operation_id, saved_action, payload, result)] = [row for row in receipt if row not in prior_receipts]
        assert operation_id == f"accessory:{number}:{action}:900001:fixture-accessory-01"
        assert saved_action == action and json.loads(payload)["locked_indexes"] == stored.get("locked_affixes", [])
        assert json.loads(result)["accessory"] == stored
        after = accessory_projection(probe)
        replay = await probe.command(command, request, number=number)
        assert success in replay and accessory_projection(probe) == after
        assert probe.rows(game, receipt_sql) == receipt
    assert (balances(probe), backpack(probe)) == unchanged_assets
    assert_dungeon_purchase_integrity(game)
    assert_dungeon_purchase_integrity(player)
    probe.evidence.update(state_ignore=True, state_rewrite=True, receipt_ignore=True, receipt_rewrite=True,
                          abort=True, recovered=True, replay_unchanged=True)


async def check_accessory_wash_writes(probe):
    player, game = probe.context.paths.player_db, probe.context.paths.game_db
    command = "饰品洗练"
    uid = "fixture-accessory-01"
    request = f"{command} {uid}"
    phrases = {
        "accessory_wash_stone_write_rejected": "洗练石扣除未能保存",
        "accessory_wash_stone_projection_mismatch": "洗练石数量与扣除请求不一致",
        "accessory_wash_state_write_rejected": "饰品洗练状态保存失败",
        "accessory_wash_state_projection_mismatch": "饰品洗练状态与操作不一致",
        "accessory_wash_receipt_write_rejected": "饰品洗练操作记录保存失败",
        "accessory_wash_receipt_projection_mismatch": "饰品洗练操作记录不一致",
    }
    faults = (
        (game, "BEFORE UPDATE OF goods_num ON back", "SELECT RAISE(IGNORE)",
         "accessory_wash_stone_write_rejected"),
        (game, "AFTER UPDATE OF goods_num ON back",
         "UPDATE back SET goods_num=0 WHERE user_id=NEW.user_id AND goods_id=NEW.goods_id",
         "accessory_wash_stone_projection_mismatch"),
        (player, "BEFORE UPDATE OF equipped ON player_accessory", "SELECT RAISE(IGNORE)",
         "accessory_wash_state_write_rejected"),
        (player, "AFTER UPDATE OF equipped ON player_accessory",
         "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
         "accessory_wash_state_projection_mismatch"),
        (game, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
         "accessory_wash_receipt_write_rejected"),
        (game, "AFTER INSERT ON accessory_transaction_operations",
         "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
         "accessory_wash_receipt_projection_mismatch"),
        (game, "BEFORE INSERT ON accessory_transaction_operations",
         "SELECT RAISE(ABORT,'isolated accessory wash abort')", None),
    )
    probe.grant_item(20023, 20)
    probe.seed(game, "CREATE TABLE isolated_wash_effect (effect INTEGER)")
    probe.seed(player, "CREATE TABLE isolated_wash_effect (effect INTEGER)")
    before_assets = balances(probe), backpack(probe)
    receipt_sql = "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations ORDER BY operation_id"
    baseline_stones = probe.rows(
        game,
        "SELECT goods_num,bind_num FROM back WHERE user_id='900001' AND goods_id=20023",
    )[0]

    for number, (database, event, fault, reason) in enumerate(faults, start=970500):
        accessory = seed_accessory_document(probe, [19001])[0]
        accessory["affixes"] = [
            {"type": "攻击", "value": 0.1},
            {"type": "速度", "value": 20},
        ]
        bag = [accessory]
        probe.seed(player, "UPDATE player_accessory SET bag=? WHERE user_id='900001'",
                   (json.dumps(bag, ensure_ascii=False),))
        before_state = accessory_projection(probe)
        stone_sql = "SELECT goods_num,bind_num FROM back WHERE user_id='900001' AND goods_id=20023"
        before_stones = probe.rows(game, stone_sql)
        before_receipts = probe.rows(game, receipt_sql)
        probe.seed(database, f"CREATE TRIGGER reject_wash {event} "
                   f"BEGIN INSERT INTO isolated_wash_effect VALUES(1); {fault}; END")
        text = await probe.command(command, request, number=number, allow_exception=reason is None)
        if reason is None:
            errors = "\n".join(probe.calls[-1]["errors"])
            assert "sqlite3.IntegrityError: isolated accessory wash abort" in errors, errors
        else:
            assert phrases[reason] in text and uid in text, text
        assert "洗练完成：" not in text, text
        assert accessory_projection(probe) == before_state
        assert probe.rows(game, stone_sql) == before_stones
        assert probe.rows(game, receipt_sql) == before_receipts
        assert not probe.rows(database, "SELECT effect FROM isolated_wash_effect")

        probe.seed(database, "DROP TRIGGER reject_wash")
        recovered = await probe.command(command, request, number=number)
        assert "洗练完成：" in recovered, recovered
        after_state = accessory_projection(probe)
        after_stones = probe.rows(game, stone_sql)
        after_receipts = probe.rows(game, receipt_sql)
        assert int(after_stones[0][0]) == int(before_stones[0][0]) - 1
        updated = json.loads(after_state[0][1])[0]
        assert updated["wash_count"] == 1 and len(updated["affixes"]) == 2
        receipt = next(row for row in after_receipts if row not in before_receipts)
        assert receipt[0] == f"accessory:{number}:wash:900001:{uid}"
        assert json.loads(receipt[2])["expected_stones"] == int(before_stones[0][0])
        assert json.loads(receipt[3])["accessory"] == updated
        replay = await probe.command(command, request, number=number)
        assert "洗练完成：" in replay
        assert accessory_projection(probe) == after_state
        assert probe.rows(game, stone_sql) == after_stones
        assert probe.rows(game, receipt_sql) == after_receipts
        probe.seed(
            game,
            "UPDATE back SET goods_num=?,bind_num=? WHERE user_id='900001' AND goods_id=20023",
            baseline_stones,
        )
    assert (balances(probe), backpack(probe)) == before_assets, (
        before_assets,
        (balances(probe), backpack(probe)),
    )
    assert_dungeon_purchase_integrity(game)
    assert_dungeon_purchase_integrity(player)
    probe.evidence.update(stone_write=True, stone_projection=True, state_write=True,
                          state_projection=True, receipt_write=True, receipt_projection=True,
                          abort=True, recovery=True, replay_unchanged=True)


async def check_accessory_decompose_writes(probe, *, batch=False):
    from nonebot_plugin_xiuxian_2.features.back.presentation.accessory import ACCESSORY_DECOMPOSE_GAIN

    player, game = probe.context.paths.player_db, probe.context.paths.game_db
    stone_sql = (
        "SELECT goods_name,goods_type,goods_num,bind_num FROM back "
        "WHERE user_id='900001' AND goods_id=20023"
    )
    receipt_sql = (
        "SELECT operation_id,action,payload,result_json "
        "FROM accessory_transaction_operations ORDER BY operation_id"
    )
    phrases = {
        "accessory_decompose_stone_write_rejected": "分解所得洗练石未能保存",
        "accessory_decompose_stone_projection_mismatch": "分解所得洗练石与应得数量不一致",
        "accessory_decompose_state_write_rejected": "饰品分解状态保存失败",
        "accessory_decompose_state_projection_mismatch": "饰品分解状态与操作不一致",
        "accessory_decompose_receipt_write_rejected": "饰品分解操作记录保存失败",
        "accessory_decompose_receipt_projection_mismatch": "饰品分解操作记录不一致",
    }
    faults = (
        (game, False, "BEFORE INSERT ON back", "SELECT RAISE(IGNORE)",
         "accessory_decompose_stone_write_rejected"),
        (game, False, "AFTER INSERT ON back",
         "UPDATE back SET bind_num=0 WHERE user_id=NEW.user_id AND goods_id=NEW.goods_id",
         "accessory_decompose_stone_projection_mismatch"),
        (game, True, "BEFORE UPDATE OF goods_num ON back", "SELECT RAISE(IGNORE)",
         "accessory_decompose_stone_write_rejected"),
        (game, True, "AFTER UPDATE OF goods_num ON back",
         "UPDATE back SET goods_num=0 WHERE user_id=NEW.user_id AND goods_id=NEW.goods_id",
         "accessory_decompose_stone_projection_mismatch"),
        (player, True, "BEFORE UPDATE OF equipped ON player_accessory", "SELECT RAISE(IGNORE)",
         "accessory_decompose_state_write_rejected"),
        (player, True, "AFTER UPDATE OF equipped ON player_accessory",
         "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
         "accessory_decompose_state_projection_mismatch"),
        (game, True, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
         "accessory_decompose_receipt_write_rejected"),
        (game, True, "AFTER INSERT ON accessory_transaction_operations",
         "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
         "accessory_decompose_receipt_projection_mismatch"),
        (game, True, "AFTER INSERT ON accessory_transaction_operations",
         "UPDATE back SET bind_num=0 WHERE user_id='900001' AND goods_id=20023",
         "accessory_decompose_stone_projection_mismatch"),
        (player, True, "AFTER UPDATE OF equipped ON player_accessory",
         "UPDATE player_accessory SET equipped='{}' WHERE user_id=NEW.user_id",
         "accessory_decompose_state_projection_mismatch"),
        (game, True, "BEFORE INSERT ON accessory_transaction_operations",
         "SELECT RAISE(ABORT,'isolated accessory decompose abort')", None),
    )
    for database in (game, player):
        probe.seed(database, "CREATE TABLE isolated_decompose_effect (effect INTEGER)")
    initial_balances = balances(probe)
    initial_backpack = [row for row in backpack(probe) if int(row[1]) != 20023]
    for number, (database, existing, event, fault, reason) in enumerate(faults, start=970600):
        if batch and reason:
            reason = reason.replace("accessory_decompose", "accessory_batch_decompose")
        instances = seed_accessory_document(
            probe, [19001, 19002, 19003, *([19101] if batch else [])], equipped_slots=("手镯",),
        )
        target = instances[1]
        target_uid = ",".join(item["uid"] for item in instances[1:3]) if batch else target["uid"]
        command = "快速分解饰品" if batch else "饰品分解"
        command_text = "快速分解饰品 烈阳 1" if batch else f"饰品分解 {target_uid}"
        probe.seed(game, "DELETE FROM back WHERE user_id='900001' AND goods_id=20023")
        if existing:
            probe.seed(game, "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) "
                       "VALUES('900001',20023,'洗练石','特殊道具',5,2)")
        before_state = accessory_projection(probe)
        before_stones = probe.rows(game, stone_sql)
        before_receipts = probe.rows(game, receipt_sql)
        probe.seed(database, f"CREATE TRIGGER reject_decompose {event} "
                   f"BEGIN INSERT INTO isolated_decompose_effect VALUES(1); {fault}; END")
        probe.clear_cooldowns()
        text = await probe.command(command, command_text, number=number, allow_exception=reason is None)
        failed_state = accessory_projection(probe)
        failed_stones = probe.rows(game, stone_sql)
        failed_receipts = probe.rows(game, receipt_sql)
        probe.evidence["last_failure"] = {
            "event": event, "reason": reason, "reply": text,
            "state_unchanged": failed_state == before_state,
            "stones_before": before_stones, "stones_after": failed_stones,
            "receipt_delta": len(failed_receipts) - len(before_receipts),
        }
        if reason is None:
            errors = "\n".join(probe.calls[-1]["errors"])
            assert "sqlite3.IntegrityError: isolated accessory decompose abort" in errors, errors
        else:
            phrase = phrases[reason.replace("accessory_batch_decompose", "accessory_decompose")]
            if batch:
                phrase = phrase.replace("饰品分解", "饰品快速分解")
            assert phrase in text and target_uid in text, text
        success_marker = "快速分解完成：" if batch else "已分解："
        assert success_marker not in text, text
        assert failed_state == before_state and failed_stones == before_stones
        assert failed_receipts == before_receipts
        assert not probe.rows(database, "SELECT effect FROM isolated_decompose_effect")

        probe.seed(database, "DROP TRIGGER reject_decompose")
        probe.clear_cooldowns()
        recovered = await probe.command(command, command_text, number=number)
        assert success_marker in recovered, recovered
        after_state = accessory_projection(probe)
        after_stones = probe.rows(game, stone_sql)
        after_receipts = probe.rows(game, receipt_sql)
        gain = ACCESSORY_DECOMPOSE_GAIN[target["quality"]] * (2 if batch else 1)
        assert json.loads(after_state[0][0]) == json.loads(before_state[0][0])
        assert json.loads(after_state[0][1]) == [instances[3] if batch else instances[2]]
        assert after_stones == [("洗练石", "特殊道具", (5 if existing else 0) + gain,
                                 (2 if existing else 0) + gain)]
        [receipt] = [row for row in after_receipts if row not in before_receipts]
        if batch:
            assert receipt[0] == f"accessory:{number}:batch-decompose:900001:烈阳:1"
            assert json.loads(receipt[2])["selected_uids"] == target_uid.split(",")
            assert json.loads(receipt[3])["affected"] == 2
        else:
            assert receipt[0] == f"accessory:{number}:decompose:900001:{target_uid}"
            assert json.loads(receipt[2])["expected_accessory"] == target
            assert json.loads(receipt[3])["accessory"] == target
        probe.clear_cooldowns()
        replay = await probe.command(command, command_text, number=number)
        assert success_marker in replay, replay
        assert accessory_projection(probe) == after_state
        assert probe.rows(game, stone_sql) == after_stones
        assert probe.rows(game, receipt_sql) == after_receipts
    assert balances(probe) == initial_balances
    assert [row for row in backpack(probe) if int(row[1]) != 20023] == initial_backpack
    assert_dungeon_purchase_integrity(game)
    assert_dungeon_purchase_integrity(player)
    probe.evidence.update(stone_insert=True, stone_update=True, state_write=True, receipt_write=True,
                          projection_rewrites=True, abort=True, recovered=True, replay_unchanged=True)


def register(case):
    @case(
        "title-equipment-receipt-recovery",
        "装备称号",
        "随包真实已解锁称号名称/ID与卸下称号",
        "隔离player SQLite已有称号、永久回执和应用账本",
        "合法装备/卸下遭状态/回执/末步改写时保留原因并整笔回滚，解除故障同消息恢复",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def title_equipment_receipt_recovery(probe):
        from nonebot_plugin_xiuxian_2.features.title.presentation import title_commands as title

        player = probe.context.paths.player_db
        title_ids = list(title.get_all_titles())[:2]
        assert len(title_ids) == 2
        first, second = map(str, title_ids)
        unlocked = json.dumps([first, second])
        receipts = "SELECT * FROM title_transaction_operations ORDER BY operation_id"
        state = "SELECT * FROM title ORDER BY user_id"
        assets = balances(probe), backpack(probe)
        faults = (
            ("BEFORE INSERT ON title_transaction_operations", "SELECT RAISE(IGNORE)", "称号装备操作记录保存失败"),
            ("BEFORE UPDATE OF equipped ON title", "SELECT RAISE(IGNORE)", "称号佩戴结果保存失败"),
            ("AFTER UPDATE OF equipped ON title", "UPDATE title SET unlocked='[]' WHERE user_id=NEW.user_id",
             "称号装备状态与操作不一致"),
            ("AFTER INSERT ON title_transaction_operations",
             "UPDATE title_transaction_operations SET payload='[]' WHERE operation_id=NEW.operation_id",
             "称号装备操作记录内容不一致"),
            ("AFTER INSERT ON title_transaction_operations", "UPDATE title SET equipped='wrong' WHERE user_id='900001'",
             "称号装备状态与操作不一致"),
            ("AFTER INSERT ON operation_audit", "UPDATE title SET equipped='wrong' WHERE user_id='900001'",
             "称号装备状态与操作不一致"),
            ("BEFORE INSERT ON title_transaction_operations", "SELECT RAISE(ABORT,'isolated title equipment abort')", None),
        )
        for action_index, (command, request, initial, target) in enumerate((
            ("装备称号", f"装备称号 {title.get_title_by_id(second)['name']}", first, second),
            ("卸下称号", "卸下称号", second, ""),
        )):
            for fault_index, (event, fault, phrase) in enumerate(faults):
                number = 970900 + action_index * 20 + fault_index
                probe.managers[1].save_doc(
                    "900001", "title", {"unlocked": unlocked, "equipped": initial},
                    fields=["unlocked", "equipped"], dirty_check=False,
                )
                before = probe.rows(player, state), probe.rows(player, receipts)
                metadata = tuple(probe.rows(player, f"SELECT * FROM {table} ORDER BY 1")
                                 for table in ("operation_ledger", "operation_audit"))
                probe.seed(player, f"CREATE TRIGGER reject_title_receipt {event} BEGIN {fault}; END")
                failed = await probe.command(command, request, number=number, allow_exception=phrase is None)
                after = probe.rows(player, state), probe.rows(player, receipts)
                probe.evidence[f"{command}:{fault_index}"] = {"reply": failed, "unchanged": after == before}
                if phrase is None:
                    errors = "\n".join(probe.calls[-1]["errors"])
                    assert "sqlite3.IntegrityError: isolated title equipment abort" in errors, errors
                    assert "定位号" in failed and "isolated title equipment abort" not in failed, failed
                else:
                    assert phrase in failed and second in failed, probe.evidence
                    assert tuple(probe.rows(player, f"SELECT * FROM {table} ORDER BY 1")
                                 for table in ("operation_ledger", "operation_audit")) == metadata
                assert "成功装备" not in failed and "成功卸下" not in failed and after == before
                probe.seed(player, "DROP TRIGGER reject_title_receipt")
                recovered = await probe.command(command, request, number=number)
                assert ("成功卸下" if command == "卸下称号" else "成功装备") in recovered, recovered
                assert probe.rows(player, "SELECT equipped FROM title WHERE user_id='900001'") == [(target,)]
                settled = probe.rows(player, state), probe.rows(player, receipts)
                replay = await probe.command(command, request, number=number)
                assert "已经处理" in replay and (probe.rows(player, state), probe.rows(player, receipts)) == settled
        assert (balances(probe), backpack(probe)) == assets
        assert_dungeon_purchase_integrity(player)
        probe.evidence.update(faults_per_action=len(faults), recovered=True, replay_unchanged=True)

    @case(
        "title-equipment-parameters",
        "装备称号",
        "合法名称/ID、同消息改参、已装备/锁定/空参数与卸下",
        "隔离player SQLite已有两个已解锁称号与真实目录",
        "合法装备和卸下，正常边界具体拒绝，同消息改参保留operation_conflict且不伪报成功",
        group="remaining-player-parameters",
    )
    async def title_equipment_parameters(probe):
        from nonebot_plugin_xiuxian_2.features.title.presentation import title_commands as title

        player = probe.context.paths.player_db
        first, second, locked = map(str, list(title.get_all_titles())[:3])
        probe.managers[1].save_doc(
            "900001", "title", {"unlocked": json.dumps([first, second]), "equipped": first},
            fields=["unlocked", "equipped"], dirty_check=False,
        )
        assets = balances(probe), backpack(probe)

        def snapshot():
            return (probe.rows(player, "SELECT * FROM title ORDER BY user_id"),
                    probe.rows(player, "SELECT * FROM title_transaction_operations ORDER BY operation_id"))

        request = f"装备称号 {title.get_title_by_id(second)['name']}"
        applied = await probe.command("装备称号", request, number=970940)
        assert "成功装备" in applied
        before = snapshot()
        conflict = await probe.command("装备称号", f"装备称号 {first}", number=970940)
        probe.evidence.update(conflict_reply=conflict, unchanged=snapshot() == before)
        assert "本次称号请求与已处理记录冲突" in conflict and "成功装备" not in conflict, probe.evidence
        assert snapshot() == before
        replay = await probe.command("装备称号", request, number=970940)
        assert "已经处理" in replay and snapshot() == before
        already = await probe.command("装备称号", f"装备称号 {second}", number=970941)
        assert "已在装备中" in already
        by_id = await probe.command("装备称号", f"装备称号 {first}", number=970942)
        assert "成功装备" in by_id
        assert probe.rows(player, "SELECT equipped FROM title WHERE user_id='900001'") == [(first,)]
        before = snapshot()
        for number, (argument, phrase) in enumerate((
            ("", "请输入要装备的称号名称或ID"), ("missing-title", "称号不存在"), (locked, "还未解锁"),
        ), start=970943):
            rejected = await probe.command("装备称号", f"装备称号 {argument}", number=number)
            assert phrase in rejected and snapshot() == before, rejected
        removed = await probe.command("卸下称号", "卸下称号", number=970946)
        assert "成功卸下" in removed
        before = snapshot()
        empty = await probe.command("卸下称号", "卸下称号", number=970947)
        assert "没有装备任何称号" in empty and snapshot() == before
        assert (balances(probe), backpack(probe)) == assets
        assert_dungeon_purchase_integrity(player)
        probe.evidence.update(name_and_id=True, conflict_rejected=True, locked_rejected=True, unequip=True)

    @case(
        "accessory-bag-page-real",
        "饰品背包",
        "页码1",
        "注册玩家和管理员处理",
        "按指定页读取饰品背包，不改变资产",
        group="remaining-player-parameters",
    )
    async def accessory_bag_page(probe):
        item_ids = [
            *range(19001, 19005),
            *range(19101, 19105),
            *range(19201, 19205),
            *range(19301, 19305),
            19401,
        ]
        instances = seed_accessory_document(probe, item_ids)
        before = accessory_projection(probe)
        page_one = await probe.command("饰品背包", "饰品背包 1", number=970200)
        page_two = await probe.command("饰品背包", "饰品背包 2", number=970201)
        filtered = await probe.command("饰品背包", "饰品背包 烈阳", number=970202)
        clamped = await probe.command("饰品背包", "饰品背包 99", number=970203)
        after = accessory_projection(probe)
        assert "第 1/2 页" in page_one, page_one
        assert "第 2/2 页" in page_two and "烈阳" not in page_two, page_two
        assert "第 1/1 页" in filtered and "烈阳手镯" in filtered and "玄渊" not in filtered, filtered
        assert "第 2/2 页" in clamped, clamped
        assert after == before and len(instances) == 17
        probe.evidence.update(
            actual_rows=len(instances),
            page_one=True,
            page_two=True,
            keyword_filter=True,
            page_clamp=True,
            read_only=after == before,
        )

    @case(
        "accessory-collection-real-set",
        "饰品图鉴",
        "真实套装名",
        "随包饰品套装配置",
        "按真实套装筛选图鉴，不改变资产",
        group="remaining-player-parameters",
    )
    async def accessory_collection(probe):
        instances = seed_accessory_document(
            probe,
            [19001, 19002, 19003, 19004],
            equipped_slots=("手镯",),
        )
        before = accessory_projection(probe)
        text = await probe.command("饰品图鉴", "饰品图鉴 烈阳")
        after = accessory_projection(probe)
        assert "【烈阳套装图鉴】" in text and "已装备1/4件" in text, text
        assert "一阶：已集齐" in text and "烈阳手镯" not in text, text
        assert after == before and len(instances) == 4
        probe.evidence.update(set_name="烈阳", actual_rows=len(instances), equipped=1, readonly=after == before)

    @case(
        "accessory-detail-owned-readonly",
        "查看饰品",
        "合法背包/已装备UID、空白/错误UID",
        "随包实际饰品、三阶词条和锁定与隔离game/player SQLite",
        "完整详情正确、重复和拒绝查询均不写完整文档/资产/回执",
        group="remaining-player-parameters",
    )
    async def accessory_detail_owned_readonly(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        equipped_item, bag_item, empty_item = seed_accessory_document(
            probe, [19001, 19002, 19101], equipped_slots=("手镯",),
        )
        for item in (equipped_item, bag_item):
            item.update(quality=3, wash_count=149, locked_affixes=[0], affixes=[
                {"type": "攻击", "value": 0.12}, {"type": "速度", "value": 20},
            ])
        equipped = {"手镯": equipped_item, "戒指": None, "手环": None, "项链": None}
        probe.seed(player, "UPDATE player_accessory SET equipped=?,bag=? WHERE user_id='900001'",
                   (json.dumps(equipped, ensure_ascii=False), json.dumps([bag_item, empty_item], ensure_ascii=False)))
        foreign_item = dict(bag_item, uid="another-player-accessory")
        probe.managers[1].save_doc(
            "900002", "player_accessory", {"equipped": {}, "bag": [foreign_item]},
            fields=["equipped", "bag"], dirty_check=False,
        )

        def snapshot():
            return (
                probe.rows(player, "SELECT * FROM player_accessory ORDER BY user_id"),
                probe.rows(game, "SELECT * FROM accessory_transaction_operations ORDER BY operation_id"),
                balances(probe), backpack(probe),
            )

        before = snapshot()
        for number, (item, location) in enumerate((
            (equipped_item, "已装备（手镯）"), (bag_item, "背包"),
        ), start=970860):
            probe.clear_cooldowns()
            request = f"查看饰品  {item['uid']}  "
            reply = await probe.command("查看饰品", request, number=number)
            for phrase in (
                "【饰品详情】", f"名称：{item['name']}", f"UID：{item['uid']}",
                "品阶：三阶", f"部位：{item['part']}", "套装：烈阳", f"状态：{location}",
                "当前洗练次数：149/150", "词条槽位：2/2", "锁定词条：1",
                "下次洗练消耗：洗练石x8", "1. 攻击：+12.0%（已锁定）", "2. 速度：+20点",
                "【套装效果】", "2件：", "4件：",
            ):
                assert phrase in reply, (phrase, reply)
            assert snapshot() == before
            probe.clear_cooldowns()
            replay = await probe.command("查看饰品", request, number=number)
            assert replay == reply and snapshot() == before

        probe.clear_cooldowns()
        empty = await probe.command("查看饰品", f"查看饰品 {empty_item['uid']}", number=970862)
        assert "- 无词条" in empty and "锁定词条：无" in empty
        assert "当前洗练次数：0/150" in empty and "下次洗练消耗：洗练石x1" in empty
        assert snapshot() == before
        for number, (arguments, phrase) in enumerate((
            ("", "用法：查看饰品"), ("missing-accessory", "未找到该饰品UID"),
            (foreign_item["uid"], "未找到该饰品UID"),
        ), start=970863):
            probe.clear_cooldowns()
            rejected = await probe.command("查看饰品", f"查看饰品 {arguments}", number=number)
            assert phrase in rejected and "【饰品详情】" not in rejected, rejected
            assert snapshot() == before
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(
            equipped_uid=equipped_item["uid"], bag_uid=bag_item["uid"],
            affixes_and_locks=True, foreign_uid_rejected=True, readonly=True, repeat_unchanged=True,
        )

    @case(
        "accessory-equip-write-rejection",
        "装备饰品",
        "有效背包UID",
        "隔离player_accessory已有装备、待替换饰品和写入故障",
        "拒写完整回滚并可重试替换装备，重放不改变状态",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_equip_write_rejection(probe):
        await check_accessory_equipment_writes(probe, equip=True)

    @case(
        "accessory-unequip-write-rejection",
        "卸下饰品",
        "有效已装备部位",
        "隔离player_accessory已有装备、背包数据和写入故障",
        "拒写完整回滚并可重试卸下装备，重放不改变状态",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_unequip_write_rejection(probe):
        await check_accessory_equipment_writes(probe, equip=False)

    @case(
        "accessory-affix-lock-write-recovery",
        "饰品锁定",
        "真实UID与可锁定词条序号",
        "合法饰品、实际词条、player SQLite和永久操作记录",
        "拒写/改写保留具体原因、整笔回滚，ABORT原异常并可恢复重放",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_affix_lock_write_recovery(probe):
        await check_accessory_affix_writes(probe, unlock=False)

    @case(
        "accessory-affix-unlock-write-recovery",
        "饰品解锁",
        "真实UID与当前锁定词条序号",
        "合法饰品、既有锁定词条、player SQLite和永久操作记录",
        "拒写/改写保留具体原因、整笔回滚，ABORT原异常并可恢复重放",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_affix_unlock_write_recovery(probe):
        await check_accessory_affix_writes(probe, unlock=True)

    @case(
        "accessory-wash-write-recovery",
        "饰品洗练",
        "真实饰品UID，使用洗练石",
        "合法饰品实际词条、洗练石库存、player/game隔离SQLite和永久回执",
        "石料、饰品状态、回执拒写/改写均保留原因且整笔回滚，ABORT原样并可恢复重放",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_wash_write_recovery(probe):
        await check_accessory_wash_writes(probe)

    @case(
        "accessory-decompose-write-recovery",
        "饰品分解",
        "真实背包饰品UID",
        "合法背包与已装备饰品，洗练石有/无库存，隔离game/player SQLite",
        "石料、饰品状态、回执拒写/改写均具体拒绝且整笔回滚，ABORT原样并可恢复重放",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_decompose_write_recovery(probe):
        await check_accessory_decompose_writes(probe)

    @case(
        "accessory-batch-decompose-write-recovery",
        "快速分解饰品",
        "烈阳 1",
        "两件匹配饰品、一件不匹配饰品、一件已装备饰品和隔离game/player SQLite",
        "批量返还/状态/回执拒写改写整笔回滚，具体原因、恢复、replay与ABORT",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_batch_decompose_write_recovery(probe):
        await check_accessory_decompose_writes(probe, batch=True)

    @case(
        "accessory-batch-decompose-stable-replay",
        "快速分解饰品",
        "烈阳 1，同消息重放时背包已新增匹配饰品",
        "合法匹配饰品，第一次成功后新增另一合法UID",
        "重放历史批量结果，不把新到饰品再次分解或新增第二笔回执",
        group="remaining-player-parameters",
    )
    async def accessory_batch_decompose_stable_replay(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        seed_accessory_document(probe, [19002])
        first = await probe.command("快速分解饰品", "快速分解饰品 烈阳 1", number=970630)
        assert "快速分解完成：1件" in first, first
        [new_item] = seed_accessory_document(probe, [19002])
        new_item["uid"] = "new-arrival-accessory"
        probe.seed(player, "UPDATE player_accessory SET bag=? WHERE user_id='900001'",
                   (json.dumps([new_item], ensure_ascii=False),))
        receipt_sql = "SELECT operation_id,payload,result_json FROM accessory_transaction_operations ORDER BY operation_id"
        before = accessory_projection(probe), backpack(probe), probe.rows(game, receipt_sql)
        probe.clear_cooldowns()
        replay = await probe.command("快速分解饰品", "快速分解饰品 烈阳 1", number=970630)
        after = accessory_projection(probe), backpack(probe), probe.rows(game, receipt_sql)
        probe.evidence.update(reply=replay, state_unchanged=after[0] == before[0],
                              stones_unchanged=after[1] == before[1], receipt_delta=len(after[2]) - len(before[2]))
        assert after == before and "快速分解完成：1件" in replay, probe.evidence

    @case(
        "accessory-preset-save-write-recovery",
        "饰品预设",
        "1 / 预设饰品 1",
        "一件实际已装备饰品、三个预设栏和 game/player 隔离 SQLite",
        "拒写整笔回滚并保留具体原因，恢复后同消息保存且 replay 不重复写",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_preset_save_write_recovery(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        assets = balances(probe), backpack(probe)
        instances = seed_accessory_document(probe, [19001], equipped_slots=("手镯",))
        empty_preset = {slot: None for slot in ("手镯", "戒指", "手环", "项链")}
        probe.seed(player, "UPDATE player_accessory SET preset_1=? WHERE user_id='900001'",
                   (json.dumps(empty_preset, ensure_ascii=False),))
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='save_preset' ORDER BY operation_id"
        )
        state_sql = "SELECT equipped,bag,preset_1 FROM player_accessory WHERE user_id='900001'"
        faults = (
            (player, "BEFORE UPDATE OF preset_1 ON player_accessory", "SELECT RAISE(IGNORE)",
             "accessory_preset_state_write_rejected", "保存失败", "饰品预设"),
            (player, "AFTER UPDATE OF preset_1 ON player_accessory",
             "UPDATE player_accessory SET preset_1='{}' WHERE user_id=NEW.user_id",
             "accessory_preset_state_projection_mismatch", "预设状态与保存操作不一致", "饰品预设"),
            (game, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
             "accessory_preset_receipt_write_rejected", "记录保存失败", "预设饰品"),
            (game, "AFTER INSERT ON accessory_transaction_operations",
             "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
             "accessory_preset_receipt_projection_mismatch", "预设操作记录内容不一致", "饰品预设"),
            (game, "BEFORE INSERT ON accessory_transaction_operations",
             "SELECT RAISE(ABORT,'isolated preset abort')", None, None, "饰品预设"),
        )
        for number, (database, event, fault, reason, phrase, command) in enumerate(faults, start=970640):
            before_state = probe.rows(player, state_sql)
            before_receipts = probe.rows(game, receipt_sql)
            probe.seed(database,
                       f"CREATE TRIGGER reject_accessory_preset {event} BEGIN {fault}; END")
            failed = await probe.command(command, f"{command} 1", number=number, allow_exception=reason is None)
            after_state = probe.rows(player, state_sql)
            after_receipts = probe.rows(game, receipt_sql)
            probe.evidence[reason] = {
                "reply": failed,
                "state_unchanged": after_state == before_state,
                "receipt_unchanged": after_receipts == before_receipts,
            }
            if reason is None:
                errors = "\n".join(probe.calls[-1]["errors"])
                assert "sqlite3.IntegrityError: isolated preset abort" in errors, errors
            else:
                assert phrase in failed and "饰品预设1" in failed, (reason, failed)
            assert "已保存当前装备" not in failed, failed
            assert after_state == before_state and after_receipts == before_receipts
            probe.seed(database, "DROP TRIGGER reject_accessory_preset")
            probe.clear_cooldowns()
            recovered = await probe.command(command, f"{command} 1", number=number)
            after_state = probe.rows(player, state_sql)
            after_receipts = probe.rows(game, receipt_sql)
            assert "已保存当前装备到饰品预设1" in recovered, recovered
            assert json.loads(after_state[0][0])["手镯"] == instances[0]
            assert json.loads(after_state[0][2]) == {
                "手镯": instances[0]["uid"], "戒指": None, "手环": None, "项链": None,
            }
            assert len(after_receipts) == len(before_receipts) + 1
            [receipt] = [row for row in after_receipts if row not in before_receipts]
            assert receipt[0] == f"accessory:{number}:save_preset:900001:1"
            assert json.loads(receipt[2])["preset_idx"] == 1
            assert json.loads(receipt[3])["details"]["preset"] == json.loads(after_state[0][2])
            replay_before = after_state, after_receipts
            probe.clear_cooldowns()
            replay = await probe.command(command, f"{command} 1", number=number)
            assert "已保存当前装备到饰品预设1" in replay, replay
            assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == replay_before
            probe.seed(player, "UPDATE player_accessory SET preset_1=? WHERE user_id='900001'",
                       (json.dumps(empty_preset, ensure_ascii=False),))
            assert probe.rows(player, state_sql) == before_state
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        assert (balances(probe), backpack(probe)) == assets
        probe.evidence.update(
            equipped_uid=instances[0]["uid"],
            state_rejected=True,
            receipt_rejected=True,
            recovered=True,
            replay_unchanged=True,
        )

    @case(
        "accessory-preset-parameters-readonly",
        "饰品预设",
        "查看、1/2/3、别名、非法参数",
        "两件实际已装备饰品和 game/player 隔离 SQLite",
        "查询只读，合法序号覆盖并持久化，非法参数明确拒绝且零写",
        group="remaining-player-parameters",
    )
    async def accessory_preset_parameters_readonly(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        instances = seed_accessory_document(probe, [19001, 19002], equipped_slots=("手镯", "戒指"))
        empty = {slot: None for slot in ("手镯", "戒指", "手环", "项链")}
        old = dict(empty, 手镯="old-accessory")
        valid = dict(empty, 手镯=instances[0]["uid"], 戒指=instances[1]["uid"])
        probe.seed(player, "UPDATE player_accessory SET preset_1=?,preset_2=? WHERE user_id='900001'",
                   (json.dumps(old, ensure_ascii=False), json.dumps(valid, ensure_ascii=False)))
        state_sql = (
            "SELECT equipped,bag,preset_1,preset_2,preset_3 FROM player_accessory "
            "WHERE user_id='900001'"
        )
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='save_preset' ORDER BY operation_id"
        )
        before_state, before_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
        view = await probe.command("饰品预设", "饰品预设")
        alias_view = await probe.command("预设饰品", "预设饰品")
        assert "【预设1】" in view and "【预设3】" in alias_view, (view, alias_view)
        assert all(instance["name"] in reply for instance in instances for reply in (view, alias_view)), (
            view, alias_view,
        )
        assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == (before_state, before_receipts)

        for index, command in ((1, "预设饰品"), (2, "饰品预设"), (3, "饰品预设")):
            probe.clear_cooldowns()
            reply = await probe.command(command, f"{command} {index}", number=970660 + index)
            assert f"已保存当前装备到饰品预设{index}" in reply, reply
            if index == 1:
                assert "本次已覆盖" in reply, reply
            saved = probe.rows(player, state_sql)[0]
            assert json.loads(saved[index + 1]) == {
                "手镯": instances[0]["uid"], "戒指": instances[1]["uid"],
                "手环": None, "项链": None,
            }
        saved_state, saved_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
        assert len(saved_receipts) == 3
        for index, invalid in enumerate(("0", "4", "abc", "1 2"), start=1):
            probe.clear_cooldowns()
            reply = await probe.command("饰品预设", f"饰品预设 {invalid}", number=970670 + index)
            assert "用法：饰品预设 1/2/3" in reply, reply
            assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == (
                saved_state, saved_receipts,
            )
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(
            equipped=[instance["uid"] for instance in instances],
            query_readonly=True,
            alias=True,
            saved_indices=[1, 2, 3],
            invalid_parameters=4,
            receipts=len(saved_receipts),
        )

    @case(
        "accessory-quick-equip-write-recovery",
        "快速装备饰品",
        "1，合法预设含新手镯、已装备戒指、失效项链 UID",
        "实际饰品实例、装备/背包/三预设与隔离 game/player SQLite",
        "状态和回执拒写整笔回滚，原因和预设编号可见，恢复/replay不重复换装",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_quick_equip_write_recovery(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        assets = balances(probe), backpack(probe)
        state_sql = (
            "SELECT equipped,bag,preset_1,preset_2,preset_3 FROM player_accessory "
            "WHERE user_id='900001'"
        )
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='quick_equip_preset' ORDER BY operation_id"
        )
        instances = seed_accessory_document(
            probe, [19101, 19002, 19001, 19003], equipped_slots=("手镯", "戒指"),
        )
        preset = {
            "手镯": instances[2]["uid"], "戒指": instances[1]["uid"],
            "手环": None, "项链": "missing-necklace",
        }
        probe.seed(player, "UPDATE player_accessory SET preset_1=? WHERE user_id='900001'",
                   (json.dumps(preset, ensure_ascii=False),))
        before_state = probe.rows(player, state_sql)
        faults = (
            (game, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
             "预设换装记录保存失败"),
            (player, "BEFORE UPDATE OF equipped ON player_accessory", "SELECT RAISE(IGNORE)",
             "预设换装状态保存失败"),
            (player, "AFTER UPDATE OF equipped ON player_accessory",
             "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id", "预设换装状态与操作不一致"),
            (game, "AFTER INSERT ON accessory_transaction_operations",
             "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
             "预设换装记录内容不一致"),
            (game, "BEFORE INSERT ON accessory_transaction_operations",
             "SELECT RAISE(ABORT,'isolated quick equip abort')", None),
        )
        for number, (database, event, fault, phrase) in enumerate(faults, start=970700):
            before_receipts = probe.rows(game, receipt_sql)
            probe.seed(database, f"CREATE TRIGGER reject_quick_equip {event} BEGIN {fault}; END")
            failed = await probe.command(
                "快速装备饰品", "快速装备饰品 1", number=number, allow_exception=phrase is None,
            )
            after_state, after_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
            probe.evidence[str(number)] = {
                "reply": failed, "state_unchanged": after_state == before_state,
                "receipts_unchanged": after_receipts == before_receipts,
            }
            if phrase is None:
                errors = "\n".join(probe.calls[-1]["errors"])
                assert "sqlite3.IntegrityError: isolated quick equip abort" in errors, errors
            else:
                assert phrase in failed and "饰品预设1" in failed, probe.evidence
            assert "【成功装备】" not in failed
            assert (after_state, after_receipts) == (before_state, before_receipts), probe.evidence
            probe.seed(database, "DROP TRIGGER reject_quick_equip")
            recovered = await probe.command("快速装备饰品", "快速装备饰品 1", number=number)
            assert "【成功装备】" in recovered and instances[2]["name"] in recovered, recovered
            assert "【跳过】" in recovered and "【失效记录已清理】" in recovered, recovered
            after_state, after_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
            assert json.loads(after_state[0][0])["手镯"] == instances[2]
            assert json.loads(after_state[0][1]) == [instances[3], instances[0]]
            assert json.loads(after_state[0][2])["项链"] is None
            assert after_state[0][3:] == before_state[0][3:]
            assert len(after_receipts) == len(before_receipts) + 1
            replay = await probe.command("快速装备饰品", "快速装备饰品 1", number=number)
            assert "【成功装备】" in replay, replay
            assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == (after_state, after_receipts)
            probe.seed(player, "UPDATE player_accessory SET equipped=?,bag=?,preset_1=? WHERE user_id='900001'",
                       before_state[0][:3])
        assert (balances(probe), backpack(probe)) == assets
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(recovered=True, replay_unchanged=True, missing_uid_cleaned=True)

    @case(
        "accessory-quick-equip-parameters",
        "快速装备饰品",
        "1/2/3、空预设和非法编号",
        "实际背包饰品和三个预设，game/player 隔离 SQLite",
        "合法换装与已装备跳过，空预设/非法参数零写，其他预设不变",
        group="remaining-player-parameters",
    )
    async def accessory_quick_equip_parameters(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        assets = balances(probe), backpack(probe)
        state_sql = "SELECT equipped,bag,preset_1,preset_2,preset_3 FROM player_accessory WHERE user_id='900001'"
        receipt_sql = (
            "SELECT operation_id,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='quick_equip_preset' ORDER BY operation_id"
        )
        empty = {slot: None for slot in ("手镯", "戒指", "手环", "项链")}
        probe.seed(player, "UPDATE player_accessory SET preset_3=? WHERE user_id='900001'",
                   (json.dumps(empty, ensure_ascii=False),))
        before = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
        reply = await probe.command("快速装备饰品", "快速装备饰品 3", number=970720)
        assert "饰品预设3为空" in reply, reply
        assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == before
        for index in (1, 2, 3):
            instances = seed_accessory_document(probe, [19101, 19001], equipped_slots=("手镯",))
            preset = dict(empty, 手镯=instances[1]["uid"])
            probe.seed(player, f"UPDATE player_accessory SET preset_{index}=? WHERE user_id='900001'",
                       (json.dumps(preset, ensure_ascii=False),))
            before = probe.rows(player, state_sql)[0]
            reply = await probe.command("快速装备饰品", f"快速装备饰品 {index}", number=970720 + index)
            assert "【成功装备】" in reply and instances[1]["name"] in reply, reply
            state = probe.rows(player, state_sql)[0]
            assert json.loads(state[0])["手镯"] == instances[1]
            assert json.loads(state[1]) == [instances[0]]
            assert state[2:] == before[2:]
            skipped = await probe.command("快速装备饰品", f"快速装备饰品 {index}", number=970730 + index)
            assert "【跳过】" in skipped and "【成功装备】" not in skipped, skipped
            assert probe.rows(player, state_sql)[0] == state
        before = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
        for number, invalid in enumerate(("", "0", "4", "-1", "abc", "1 2"), start=970740):
            reply = await probe.command("快速装备饰品", f"快速装备饰品 {invalid}", number=number)
            assert "用法：快速装备饰品 1/2/3" in reply, reply
            assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == before
        assert (balances(probe), backpack(probe)) == assets
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(saved_indices=[1, 2, 3], empty_preset_rejected=True,
                              skipped_equipped=True, invalid_parameters=6, other_presets_unchanged=True)

    @case(
        "accessory-upgrade-write-recovery",
        "饰品升阶",
        "戒指 <合法同款材料UID>",
        "实际已装备一阶戒指、同阶同款背包材料和隔离game/player SQLite",
        "装备/背包或永久回执拒写整笔回滚，原因可见，恢复/replay不重复消耗",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_upgrade_write_recovery(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        assets = balances(probe), backpack(probe)
        instances = seed_accessory_document(
            probe, [19002, 19002, 19102], equipped_slots=("戒指",),
        )
        main, material, other = instances
        state_sql = "SELECT equipped,bag FROM player_accessory WHERE user_id='900001'"
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='upgrade' ORDER BY operation_id"
        )
        initial = probe.rows(player, state_sql)
        faults = (
            (player, "BEFORE UPDATE OF equipped ON player_accessory", "SELECT RAISE(IGNORE)",
             "升阶状态保存失败"),
            (game, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
             "升阶操作记录保存失败"),
            (player, "AFTER UPDATE OF equipped ON player_accessory",
             "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
             "升阶状态与操作不一致"),
            (game, "AFTER INSERT ON accessory_transaction_operations",
             "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
             "升阶记录内容不一致"),
            (game, "BEFORE INSERT ON accessory_transaction_operations",
             "SELECT RAISE(ABORT,'isolated accessory upgrade abort')", None),
        )
        for number, (database, event, fault, phrase) in enumerate(faults, start=970780):
            before_state, before_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
            command_text = f"饰品升阶 戒指 {material['uid']}"
            probe.seed(database, f"CREATE TRIGGER reject_accessory_upgrade {event} BEGIN {fault}; END")
            failed = await probe.command(
                "饰品升阶", command_text, number=number, allow_exception=phrase is None,
            )
            after_state, after_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
            probe.evidence[str(number)] = {
                "reply": failed,
                "state_unchanged": after_state == before_state,
                "receipt_unchanged": after_receipts == before_receipts,
            }
            if phrase is None:
                errors = "\n".join(probe.calls[-1]["errors"])
                assert "sqlite3.IntegrityError: isolated accessory upgrade abort" in errors, errors
            else:
                assert phrase in failed and main["uid"] in failed, probe.evidence
            assert "升阶成功" not in failed and (after_state, after_receipts) == (
                before_state, before_receipts,
            ), probe.evidence
            probe.seed(database, "DROP TRIGGER reject_accessory_upgrade")
            recovered = await probe.command("饰品升阶", command_text, number=number)
            assert "升阶成功" in recovered, recovered
            upgraded_state, upgraded_receipts = probe.rows(player, state_sql), probe.rows(game, receipt_sql)
            equipped = json.loads(upgraded_state[0][0])
            bag = json.loads(upgraded_state[0][1])
            assert equipped["戒指"]["uid"] == main["uid"]
            assert equipped["戒指"]["quality"] == 2
            assert equipped["戒指"]["wash_count"] == 0
            assert bag == [other]
            assert len(upgraded_receipts) == len(before_receipts) + 1
            assert json.loads(upgraded_receipts[-1][2])["material_uids"] == [material["uid"]]
            assert json.loads(upgraded_receipts[-1][3])["accessory"] == equipped["戒指"]
            replay = await probe.command("饰品升阶", command_text, number=number)
            assert "升阶成功" in replay, replay
            assert (probe.rows(player, state_sql), probe.rows(game, receipt_sql)) == (
                upgraded_state, upgraded_receipts,
            )
            probe.seed(player, "UPDATE player_accessory SET equipped=?,bag=? WHERE user_id='900001'",
                       initial[0])
        assert (balances(probe), backpack(probe)) == assets
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(
            accessory_uid=main["uid"], material_uid=material["uid"],
            state_rejected=True, receipt_rejected=True, recovered=True, replay_unchanged=True,
        )

    @case(
        "accessory-upgrade-parameters",
        "饰品升阶",
        "部位 材料UID...，别名/品阶/材料边界",
        "一至五阶实际饰品、同款材料与隔离game/player SQLite",
        "按既有材料规则升阶、保留词条，非法/不足/不匹配零写",
        group="remaining-player-parameters",
    )
    async def accessory_upgrade_parameters(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        assets = balances(probe), backpack(probe)
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='upgrade' ORDER BY operation_id"
        )
        for quality in (1, 2, 3, 4):
            cost = 1 if quality <= 2 else quality - 1
            extra = 1 if quality == 2 else 0
            instances = seed_accessory_document(
                probe, [19002] * (cost + extra + 1) + [19102], equipped_slots=("戒指",),
            )
            for instance in instances[:-1]:
                instance.update(quality=quality, wash_count=8, locked_affixes=[0], affixes=[
                    {"type": "攻击", "value": 0.12}, {"type": "速度", "value": 20},
                ])
            main, materials = instances[0], instances[1:cost + extra + 1]
            equipped = {"手镯": None, "戒指": main, "手环": None, "项链": None}
            probe.seed(player, "UPDATE player_accessory SET equipped=?,bag=? WHERE user_id='900001'",
                       (json.dumps(equipped, ensure_ascii=False), json.dumps(instances[1:], ensure_ascii=False)))
            command = "升阶饰品" if quality == 2 else "饰品升阶"
            uids = [item["uid"] for item in materials]
            if quality == 1:
                uids.append(uids[0])
            request = f"{command} 戒指 {' '.join(uids)}"
            before_receipts = probe.rows(game, receipt_sql)
            reply = await probe.command(command, request, number=970790 + quality)
            assert "升阶成功" in reply, reply
            actual = accessory_projection(probe)
            upgraded = json.loads(actual[0][0])["戒指"]
            assert upgraded["uid"] == main["uid"] and upgraded["quality"] == quality + 1
            assert upgraded["wash_count"] == 0 and upgraded["locked_affixes"] == [0]
            assert upgraded["affixes"][:2] == main["affixes"]
            assert len(upgraded["affixes"]) == (3 if quality + 1 >= 4 else 2)
            assert json.loads(actual[0][1]) == instances[cost + 1:]
            receipts = probe.rows(game, receipt_sql)
            assert len(receipts) == len(before_receipts) + 1
            replay = await probe.command(command, request, number=970790 + quality)
            assert "升阶成功" in replay and accessory_projection(probe) == actual
            assert probe.rows(game, receipt_sql) == receipts

        instances = seed_accessory_document(probe, [19002, 19002, 19102], equipped_slots=("戒指",))
        main, material, other = instances
        before = accessory_projection(probe), probe.rows(game, receipt_sql)
        for number, (arguments, phrase) in enumerate((
            ("", "用法：饰品升阶"),
            ("戒指", "用法：饰品升阶"),
            (f"鞋子 {material['uid']}", "部位错误"),
            (f"项链 {material['uid']}", "当前未装备饰品"),
            ("戒指 missing-material", "材料UID无效或不在背包中"),
            (f"戒指 {main['uid']}", "材料UID无效或不在背包中"),
            (f"戒指 {other['uid']}", "材料不匹配"),
        ), start=970800):
            reply = await probe.command("饰品升阶", f"饰品升阶 {arguments}", number=number)
            assert phrase in reply, reply
            assert (accessory_projection(probe), probe.rows(game, receipt_sql)) == before

        for quality, arguments, phrase in (
            (3, f"戒指 {material['uid']} {material['uid']}", "材料数量不足"),
            (5, f"戒指 {material['uid']}", "已达最高五阶"),
        ):
            main["quality"] = quality
            equipped = {"手镯": None, "戒指": main, "手环": None, "项链": None}
            probe.seed(player, "UPDATE player_accessory SET equipped=? WHERE user_id='900001'",
                       (json.dumps(equipped, ensure_ascii=False),))
            before = accessory_projection(probe), probe.rows(game, receipt_sql)
            reply = await probe.command("饰品升阶", f"饰品升阶 {arguments}", number=970810 + quality)
            assert phrase in reply, reply
            assert (accessory_projection(probe), probe.rows(game, receipt_sql)) == before
        assert (balances(probe), backpack(probe)) == assets
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(qualities=[1, 2, 3, 4], max_quality_rejected=True, alias=True,
                              material_boundaries=True, extra_material_preserved=True,
                              duplicate_selection_deduplicated=True, replay_unchanged=True)

    @case(
        "accessory-upgrade-ambiguous-material",
        "饰品升阶",
        "戒指 <合法材料UID>，数据库中该UID对应两件",
        "实际同款饰品、重复历史UID和隔离game/player SQLite",
        "具体重复编号原因到玩家回复，零写并可在数据纠正后同消息恢复",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def accessory_upgrade_ambiguous_material(probe):
        player, game = probe.context.paths.player_db, probe.context.paths.game_db
        main, material = seed_accessory_document(
            probe, [19002, 19002], equipped_slots=("戒指",),
        )
        bag = [material, dict(material)]
        probe.seed(player, "UPDATE player_accessory SET bag=? WHERE user_id='900001'",
                   (json.dumps(bag, ensure_ascii=False),))
        receipt_sql = (
            "SELECT operation_id,action,payload,result_json FROM accessory_transaction_operations "
            "WHERE action='upgrade' ORDER BY operation_id"
        )
        before = accessory_projection(probe), probe.rows(game, receipt_sql), balances(probe), backpack(probe)
        request = f"饰品升阶 戒指 {material['uid']}"
        failed = await probe.command("饰品升阶", request, number=970825)
        after = accessory_projection(probe), probe.rows(game, receipt_sql), balances(probe), backpack(probe)
        probe.evidence.update(reply=failed, unchanged=after == before, main_uid=main["uid"],
                              material_uid=material["uid"])
        assert "所选升品材料编号对应多件饰品" in failed and main["uid"] in failed, probe.evidence
        assert after == before
        probe.seed(player, "UPDATE player_accessory SET bag=? WHERE user_id='900001'",
                   (json.dumps([material], ensure_ascii=False),))
        recovered = await probe.command("饰品升阶", request, number=970825)
        assert "升阶成功" in recovered, recovered
        assert json.loads(accessory_projection(probe)[0][0])["戒指"]["quality"] == 2
        assert json.loads(accessory_projection(probe)[0][1]) == []
        after_recovery = accessory_projection(probe), probe.rows(game, receipt_sql)
        replay = await probe.command("饰品升阶", request, number=970825)
        assert "升阶成功" in replay
        assert (accessory_projection(probe), probe.rows(game, receipt_sql)) == after_recovery
        for database in (game, player):
            assert_dungeon_purchase_integrity(database)
        probe.evidence.update(recovered=True, replay_unchanged=True)

    @case(
        "accessory-decompose-legal-boundaries",
        "饰品分解",
        "真实背包/已装备饰品UID",
        "合法饰品实例和达到/恰好未达上限的洗练石库存",
        "已装备与容量拒绝零写，恰好达到上限成功返还绑定石料",
        group="remaining-player-parameters",
    )
    async def accessory_decompose_boundaries(probe):
        from nonebot_plugin_xiuxian_2.infrastructure.config.main import XiuConfig

        game = probe.context.paths.game_db
        instances = seed_accessory_document(probe, [19001, 19002], equipped_slots=("手镯",))
        maximum = int(XiuConfig().max_goods_num)
        probe.seed(game, "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) "
                   "VALUES('900001',20023,'洗练石','特殊道具',?,0) ON CONFLICT(user_id,goods_id) "
                   "DO UPDATE SET goods_num=excluded.goods_num,bind_num=0", (maximum,))
        before = accessory_projection(probe), backpack(probe), balances(probe)
        receipt_sql = "SELECT * FROM accessory_transaction_operations ORDER BY operation_id"
        receipts = probe.rows(game, receipt_sql)
        probe.clear_cooldowns()
        equipped = await probe.command("饰品分解", f"饰品分解 {instances[0]['uid']}", number=970620)
        assert "已装备饰品请先卸下" in equipped, equipped
        probe.clear_cooldowns()
        full = await probe.command("饰品分解", f"饰品分解 {instances[1]['uid']}", number=970621)
        assert "洗练石已达背包上限" in full, full
        assert (accessory_projection(probe), backpack(probe), balances(probe)) == before
        assert probe.rows(game, receipt_sql) == receipts
        probe.seed(game, "UPDATE back SET goods_num=? WHERE user_id='900001' AND goods_id=20023", (maximum - 1,))
        probe.clear_cooldowns()
        success = await probe.command("饰品分解", f"饰品分解 {instances[1]['uid']}", number=970621)
        assert "已分解：" in success and "获得洗练石：1个" in success, success
        assert probe.rows(game, "SELECT goods_num,bind_num FROM back WHERE user_id='900001' AND goods_id=20023") == [(maximum, 1)]
        assert json.loads(accessory_projection(probe)[0][1]) == []
        assert json.loads(accessory_projection(probe)[0][0])["手镯"] == instances[0]
        assert len(probe.rows(game, receipt_sql)) == len(receipts) + 1
        assert_dungeon_purchase_integrity(game)
        assert_dungeon_purchase_integrity(probe.context.paths.player_db)
        probe.evidence.update(equipped_rejection=True, capacity_rejection=True, exact_capacity=True,
                              rejection_unchanged=True, recovered=True)

    for command, query, marker in (
        ("查看饰品", "acc_missing_parameter", "未找到"),
        ("装备饰品", "acc_missing_parameter", "未找到"),
        ("饰品锁定", "acc_missing_parameter 1", "未找到"),
        ("饰品解锁", "acc_missing_parameter 1", "未找到"),
        ("饰品洗练", "acc_missing_parameter", "未找到"),
        ("饰品分解", "acc_missing_parameter", "未在"),
    ):
        def build(command, query, marker):
            async def run(probe):
                before, stock = balances(probe), backpack(probe)
                text = await probe.command(command, command + " " + query)
                after_stock = backpack(probe)
                after = balances(probe)
                assert marker in text and after == before and after_stock == stock, text
                probe.evidence.update(
                    invalid_uid=query.split()[0],
                    assets_unchanged=True,
                )

            return run

        case(
            "accessory-invalid-" + command,
            command,
            "不存在饰品 UID",
            "真实饰品入口和隔离玩家",
            "具体 UID 拒绝且资产不变",
            group="remaining-player-parameters",
            outcome="rejection",
        )(build(command, query, marker))

    @case(
        "partner-protection-status",
        "双修保护",
        "状态",
        "注册玩家，关系服务已迁移",
        "读取并返回双修保护状态，不改变资产",
        group="remaining-player-parameters",
    )
    async def partner_protection_status(probe):
        before, stock = balances(probe), backpack(probe)
        text = await probe.command("双修保护", "双修保护 状态")
        assert "双修保护状态" in text and balances(probe) == before and backpack(probe) == stock, text
        probe.evidence.update(status_read=True, readonly=True)

    @case(
        "cultivation-half-card-count-boundary",
        "双修",
        "剩余上限为半次时拒绝执行",
        "双方真实角色与隔离数据；你有0.5传承次数加成且已用完整数上限",
        "不得把半次额度当成可执行次数或在range中抛出TypeError；无结算写入",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def cultivation_half_card_count_boundary(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import partner

        game, player = probe.context.paths.game_db, probe.context.paths.player_db
        probe.player(exp=500)
        probe.player("900002", exp=300)
        for uid in ("900001", "900002"):
            probe.impart(uid)
            partner.two_exp_cd.find_user(uid)
        probe.impart("900001", impart_two_exp=0.5)
        limit = int(partner.two_exp_limit)
        probe.seed(
            player,
            "UPDATE partner_two_exp_usage SET used_count=? WHERE user_id='900001'",
            (limit,),
        )
        probe.seed(
            player,
            "INSERT INTO status(user_id,two_exp_protect) VALUES('900002','off') "
            "ON CONFLICT(user_id) DO UPDATE SET two_exp_protect='off'",
        )
        exp_sql = "SELECT user_id,exp FROM user_xiuxian WHERE user_id IN ('900001','900002') ORDER BY user_id"
        usage_sql = "SELECT user_id,used_count FROM partner_two_exp_usage ORDER BY user_id"
        before_exp = probe.rows(game, exp_sql)
        before_usage = probe.rows(player, usage_sql)
        remaining = await probe.command("我的双修次数", "我的双修次数", number=969999)

        text = await probe.command(
            "双修", "双修 诊断对手", number=970000, allow_exception=True
        )

        assert "剩余双修次数0次" in remaining, remaining
        assert probe.calls[-1]["status"] == "pass", probe.calls[-1]
        assert "今日双修次数已用尽" in text, text
        assert probe.rows(game, exp_sql) == before_exp
        assert probe.rows(player, usage_sql) == before_usage
        assert probe.rows(game, "SELECT operation_id FROM partner_cultivation_operations") == []

        probe.seed(
            player,
            "UPDATE partner_two_exp_usage SET used_count=0 WHERE user_id='900001'",
        )
        probe.seed(
            player,
            "UPDATE partner_two_exp_usage SET used_count=? WHERE user_id='900002'",
            (limit,),
        )
        probe.impart("900002", impart_two_exp=0.5)
        probe.seed(
            player,
            "UPDATE status SET two_exp_protect='on' WHERE user_id='900002'",
        )
        target_exp = probe.rows(game, exp_sql)
        target_usage = probe.rows(player, usage_sql)
        probe.clear_cooldowns()
        invite_text = await probe.command(
            "双修", "双修 诊断对手", number=970001
        )
        assert "今日双修次数已用尽" in invite_text, invite_text
        assert probe.rows(game, exp_sql) == target_exp
        assert probe.rows(player, usage_sql) == target_usage
        assert probe.rows(player, "SELECT status FROM partner_cultivation_invites") == []
        assert probe.rows(game, "SELECT operation_id FROM partner_cultivation_operations") == []
        probe.evidence.update(
            actor_raw_remaining=0.5,
            target_raw_remaining=0.5,
            executable_remaining=0,
            exp_unchanged=True,
            usage_unchanged=True,
            no_receipt=True,
        )

    @case(
        "partner-protection-enable",
        "双修保护",
        "开启",
        "注册玩家，关系服务已迁移",
        "持久化开启双修保护并返回成功回执",
        group="remaining-player-parameters",
    )
    async def partner_protection_enable(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import partner

        text = await probe.command("双修保护", "双修保护 开启", number=970001)
        assert "开启" in text and partner.load_player_user("900001") == "on", text
        probe.evidence.update(status="on", persisted=True)

    @case(
        "partner-protection-recovery",
        "双修保护",
        "拒绝/关闭 + 写入拒绝恢复",
        "真实注册入口、保护状态已有行、隔离 player SQLite",
        "状态或永久回执拒写保留具体原因，整笔回滚后同消息恢复",
        group="partner-protection-recovery",
    )
    async def partner_protection_recovery(probe):
        player = probe.context.paths.player_db
        probe.seed(
            player,
            "CREATE TRIGGER reject_partner_protection_insert "
            "BEFORE INSERT ON status "
            "BEGIN SELECT RAISE(IGNORE); END",
        )
        initial_failed = await probe.command("双修保护", "双修保护 开启", number=970010)
        assert "双修保护状态保存失败" in initial_failed, initial_failed
        assert probe.rows(player, "SELECT user_id FROM status WHERE user_id='900001'") == []
        assert not probe.rows(
            player,
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name='partner_protection_operations'",
        )
        probe.seed(player, "DROP TRIGGER reject_partner_protection_insert")
        initial_recovered = await probe.command("双修保护", "双修保护 开启", number=970010)
        assert "已开启" in initial_recovered
        assert probe.rows(player, "SELECT two_exp_protect FROM status WHERE user_id='900001'") == [("on",)]
        probe.seed(
            player,
            "CREATE TRIGGER reject_partner_protection_update "
            "BEFORE UPDATE OF two_exp_protect ON status "
            "BEGIN SELECT RAISE(IGNORE); END",
        )
        failed = await probe.command("双修保护", "双修保护 拒绝", number=970011)
        assert "双修保护状态保存失败" in failed, failed
        assert probe.rows(player, "SELECT two_exp_protect FROM status WHERE user_id='900001'") == [("on",)]
        assert len(probe.rows(player, "SELECT operation_id FROM partner_protection_operations")) == 1
        probe.seed(player, "DROP TRIGGER reject_partner_protection_update")
        recovered = await probe.command("双修保护", "双修保护 拒绝", number=970011)
        assert "已设置为拒绝" in recovered
        assert probe.rows(player, "SELECT two_exp_protect FROM status WHERE user_id='900001'") == [("refusal",)]

        probe.seed(
            player,
            "CREATE TRIGGER reject_partner_protection_receipt "
            "BEFORE INSERT ON partner_protection_operations "
            "BEGIN SELECT RAISE(IGNORE); END",
        )
        receipt_failed = await probe.command("双修保护", "双修保护 关闭", number=970012)
        assert "双修保护操作记录保存失败" in receipt_failed, receipt_failed
        assert probe.rows(player, "SELECT two_exp_protect FROM status WHERE user_id='900001'") == [("refusal",)]
        probe.seed(player, "DROP TRIGGER reject_partner_protection_receipt")
        receipt_recovered = await probe.command("双修保护", "双修保护 关闭", number=970012)
        assert "已关闭" in receipt_recovered
        assert probe.rows(player, "SELECT two_exp_protect FROM status WHERE user_id='900001'") == [("off",)]
        receipts = probe.rows(player, "SELECT operation_id FROM partner_protection_operations ORDER BY rowid")
        assert [row[0] for row in receipts] == ["relation:cultivation-protection:970010:900001", "relation:cultivation-protection:970011:900001", "relation:cultivation-protection:970012:900001"], receipts
        probe.evidence.update(status_rejection="partner_protection_state_write_rejected", receipt_rejection="partner_protection_receipt_write_rejected", recovered=True)

    @case(
        "partner-invite-reject-state-recovery",
        "双修 / 拒绝双修",
        "真实道号 + 拒绝指令，拒写后同指令恢复",
        "双方隔离角色，受邀方双修保护开启，玩家 SQLite 注入拒写 trigger",
        "实际 matcher 创建邀请并执行拒绝；失败原因可见，状态不变，解除故障后同消息成功",
        group="partner-invite-parameters",
        outcome="rejection",
    )
    async def partner_invite_reject_recovery(probe):
        from unittest.mock import AsyncMock, patch
        from nonebot_plugin_xiuxian_2.features.buff.presentation import partner

        player = probe.context.paths.player_db
        probe.player("900002", exp=300)
        for uid in ("900001", "900002"):
            probe.impart(uid)
        probe.seed(
            player,
            "INSERT INTO status(user_id,two_exp_protect) VALUES('900002','on') "
            "ON CONFLICT(user_id) DO UPDATE SET two_exp_protect='on'",
        )
        with patch.object(partner, "expire_invite", new=AsyncMock()):
            created = await probe.command("双修", "双修 诊断对手 2", number=970020)
        assert "已向" in created, created
        invite = probe.rows(player, "SELECT invite_id,status FROM partner_cultivation_invites")
        assert len(invite) == 1 and invite[0][1] == "pending", invite
        probe.seed(
            player,
            "CREATE TRIGGER reject_partner_invite_reject "
            "BEFORE UPDATE OF status ON partner_cultivation_invites "
            "WHEN NEW.status='rejected' BEGIN SELECT RAISE(IGNORE); END",
        )
        failed = await probe.command("拒绝双修", actor="900002", number=970021, allow_exception=True)
        assert "双修邀请处理状态保存失败" in failed, failed
        assert "拒绝了" not in failed and probe.rows(
            player, "SELECT status FROM partner_cultivation_invites"
        ) == [("pending",)]
        probe.seed(player, "DROP TRIGGER reject_partner_invite_reject")
        recovered = await probe.command("拒绝双修", actor="900002", number=970021)
        assert "拒绝了" in recovered, recovered
        assert probe.rows(player, "SELECT status FROM partner_cultivation_invites") == [("rejected",)]
        probe.evidence.update(reason="partner_invite_resolve_write_rejected", state_rolled_back=True, recovered=True)

    @case(
        "partner-invite-accept-state-recovery",
        "双修 / 同意双修",
        "真实道号 + 同意指令，结算拒写后同指令恢复",
        "双方隔离角色，受邀方双修保护开启，玩家 SQLite 注入拒写 trigger",
        "邀请状态拒写时角色修为/次数/统计/永久回执整笔回滚，解除故障后同消息结算",
        group="partner-invite-parameters",
        outcome="rejection",
    )
    async def partner_invite_accept_recovery(probe):
        from unittest.mock import AsyncMock, patch
        from nonebot_plugin_xiuxian_2.features.buff.presentation import partner

        game, player = probe.context.paths.game_db, probe.context.paths.player_db
        probe.player(exp=500)
        probe.player("900002", exp=300)
        for uid in ("900001", "900002"):
            probe.impart(uid)
        probe.seed(
            player,
            "INSERT INTO status(user_id,two_exp_protect) VALUES('900002','on') "
            "ON CONFLICT(user_id) DO UPDATE SET two_exp_protect='on'",
        )
        with patch.object(partner, "expire_invite", new=AsyncMock()):
            created = await probe.command("双修", "双修 诊断对手 2", number=970030)
        assert "已向" in created, created
        probe.clear_cooldowns()
        exp_before = probe.rows(game, "SELECT user_id,exp FROM user_xiuxian WHERE user_id IN ('900001','900002') ORDER BY user_id")
        usage_before = probe.rows(player, "SELECT user_id,used_count FROM partner_two_exp_usage WHERE user_id IN ('900001','900002') ORDER BY user_id")
        stats_before = probe.rows(player, 'SELECT user_id,"双修次数" FROM statistics WHERE user_id IN (\'900001\',\'900002\') ORDER BY user_id')
        probe.seed(
            player,
            "CREATE TRIGGER reject_partner_invite_accept "
            "BEFORE UPDATE OF status ON partner_cultivation_invites "
            "WHEN NEW.status='accepted' BEGIN SELECT RAISE(IGNORE); END",
        )
        failed = await probe.command("同意双修", actor="900002", number=970031, allow_exception=True)
        assert "双修邀请状态保存失败" in failed, failed
        assert any("partner_cultivation_invite_write_rejected" in row["exception"] for row in probe.calls[-1]["logs"])
        assert probe.rows(game, "SELECT user_id,exp FROM user_xiuxian WHERE user_id IN ('900001','900002') ORDER BY user_id") == exp_before
        assert probe.rows(player, "SELECT user_id,used_count FROM partner_two_exp_usage WHERE user_id IN ('900001','900002') ORDER BY user_id") == usage_before
        assert probe.rows(player, 'SELECT user_id,"双修次数" FROM statistics WHERE user_id IN (\'900001\',\'900002\') ORDER BY user_id') == stats_before
        assert probe.rows(player, "SELECT status FROM partner_cultivation_invites") == [("pending",)]
        assert probe.rows(game, "SELECT operation_id FROM partner_cultivation_operations") == []
        probe.seed(player, "DROP TRIGGER reject_partner_invite_accept")
        recovered = await probe.command("同意双修", actor="900002", number=970031)
        assert "获得修为" in recovered, recovered
        assert probe.rows(player, "SELECT status FROM partner_cultivation_invites") == [("accepted",)]
        assert probe.rows(game, "SELECT COUNT(*) FROM partner_cultivation_operations") == [(1,)]
        probe.evidence.update(reason="partner_cultivation_invite_write_rejected", state_rolled_back=True, recovered=True)

    @case(
        "dungeon-team-create-replay",
        "创建队伍",
        "自定义队伍名",
        "注册玩家、真实组队迁移和群聊上下文",
        "创建队伍写入真实队伍状态，重复事件只返回原结果",
        group="remaining-player-parameters",
    )
    async def dungeon_team_create(probe):
        from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as module

        text = await probe.command("创建队伍", "创建队伍 参数队伍", number=970002)
        team_id = module.dungeon_team_application.team_id_for_user("900001")
        assert team_id and "队伍" in text, text
        snapshot = module.dungeon_team_application.snapshot(team_id)
        await probe.command("创建队伍", "创建队伍 参数队伍", number=970002)
        assert module.dungeon_team_application.snapshot(team_id) == snapshot
        probe.evidence.update(team_id=team_id, replay_unchanged=True)

    @case(
        "dungeon-team-create-write-recovery",
        "创建队伍",
        "合法队伍名与同消息恢复",
        "注册玩家、真实组队迁移、群聊上下文和隔离 player SQLite",
        "队伍主行拒写时不创建成员记录或成功回执，具体原因可见且故障解除后恢复",
        group="remaining-player-parameters",
    )
    async def dungeon_team_create_write_recovery(probe):
        from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
        from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as module

        player = probe.context.paths.player_db
        faults = (
            ("team-ignore", "teams", "BEFORE INSERT", "NEW.user_id", "SELECT RAISE(IGNORE)", "dungeon_team_create_state_write_rejected", "队伍主记录保存失败"),
            ("team-rewrite", "teams", "AFTER INSERT", "NEW.user_id", "UPDATE teams SET team_name='被触发器改写' WHERE user_id=NEW.user_id", "dungeon_team_create_state_projection_mismatch", "队伍主记录与创建操作不一致"),
            ("members-ignore", "dungeon_team_members", "BEFORE INSERT", "NEW.team_id", "SELECT RAISE(IGNORE)", "dungeon_team_create_members_write_rejected", "队伍成员记录保存失败"),
            ("members-rewrite", "dungeon_team_members", "AFTER INSERT", "NEW.team_id", "UPDATE dungeon_team_members SET version=9 WHERE team_id=NEW.team_id AND member_id=NEW.member_id", "dungeon_team_create_members_projection_mismatch", "队伍成员记录与创建操作不一致"),
            ("receipt-ignore", "dungeon_team_operations", "BEFORE INSERT", "NEW.operation_id", "SELECT RAISE(IGNORE)", "dungeon_team_create_receipt_write_rejected", "队伍创建记录保存失败"),
            ("receipt-rewrite", "dungeon_team_operations", "AFTER INSERT", "NEW.operation_id", "UPDATE dungeon_team_operations SET result_json='{}' WHERE operation_id=NEW.operation_id", "dungeon_team_create_receipt_projection_mismatch", "队伍创建记录与操作不一致"),
            ("receipt-side-effect", "dungeon_team_operations", "AFTER INSERT", "NEW.operation_id", "UPDATE teams SET team_name='回执末步改写' WHERE user_id=NEW.team_id", "dungeon_team_create_state_projection_mismatch", "队伍主记录与创建操作不一致"),
            ("members-abort", "dungeon_team_members", "BEFORE INSERT", "NEW.team_id", "SELECT RAISE(ABORT,'isolated team membership abort')", "unexpected", ""),
        )
        for index, (label, table, timing, condition_column, body, reason, phrase) in enumerate(faults):
            number = 970010 + index
            operation_id = f"dungeon-team-create:{number}:900001"
            team_id = f"900100_{number}"
            trigger = f"inject_dungeon_team_create_{index}"
            expected = condition_column + (f"='{team_id}'" if condition_column == "NEW.user_id" or condition_column == "NEW.team_id" else f"='{operation_id}'")
            probe.seed(
                player,
                f"CREATE TRIGGER {trigger} {timing} ON {table} WHEN {expected} BEGIN {body}; END",
            )
            text = await probe.command(
                "创建队伍", "创建队伍 红测队", number=number,
                allow_exception=reason == "unexpected",
            )
            evidence = {
                "reply": text,
                "teams": probe.rows(player, "SELECT user_id,team_name,members FROM teams WHERE user_id=?", (team_id,)),
                "members": probe.rows(player, "SELECT team_id,member_id,version FROM dungeon_team_members WHERE team_id=?", (team_id,)),
                "receipts": probe.rows(player, "SELECT operation_id,result_status,result_json FROM dungeon_team_operations WHERE operation_id=?", (operation_id,)),
                "logs": probe.calls[-1]["logs"],
            }
            probe.evidence[label] = evidence
            if reason == "unexpected":
                assert "定位号：" in text and "暂时无法确认操作结果" in text, evidence
                assert any("isolated team membership abort" in row["exception"] for row in evidence["logs"]), evidence
            else:
                assert phrase in text and "红测队" in text, evidence
            assert evidence["teams"] == [] and evidence["members"] == [] and evidence["receipts"] == [], evidence

            probe.seed(player, f"DROP TRIGGER {trigger}")
            recovered = await probe.command("创建队伍", "创建队伍 红测队", number=number)
            assert "红测队" in recovered and "创建成功" in recovered, recovered
            expected_rows = [("红测队", '["900001"]')]
            assert probe.rows(player, "SELECT team_name,members FROM teams WHERE user_id=?", (team_id,)) == expected_rows
            assert probe.rows(player, "SELECT team_id,member_id,version FROM dungeon_team_members WHERE team_id=?", (team_id,)) == [(team_id, "900001", 0)]
            assert probe.rows(player, "SELECT operation_id,result_status FROM dungeon_team_operations WHERE operation_id=?", (operation_id,)) == [(operation_id, "applied")]
            snapshot = module.dungeon_team_application.snapshot(team_id)
            replay = await probe.command("创建队伍", "创建队伍 红测队", number=number)
            assert "红测队" in replay and "创建成功" in replay, replay
            assert module.dungeon_team_application.snapshot(team_id) == snapshot
            conflict = await probe.command("创建队伍", "创建队伍 换参队伍", number=number)
            assert "另一项内容" in conflict and "换参队伍" not in conflict, conflict
            assert module.dungeon_team_application.snapshot(team_id) == snapshot
            probe.evidence[label].update(recovered=True, replay_stable=True, changed_payload_conflict=True)
            probe.seed(player, "DELETE FROM dungeon_team_operations WHERE operation_id=?", (operation_id,))
            probe.seed(player, "DELETE FROM dungeon_team_members WHERE team_id=?", (team_id,))
            probe.seed(player, "DELETE FROM teams WHERE user_id=?", (team_id,))
        for database in (player, probe.context.paths.game_db):
            with DatabaseUnitOfWork(database, read_only=True) as uow:
                assert uow.query_one("PRAGMA integrity_check") == {"integrity_check": "ok"}
        probe.evidence["integrity_check"] = "ok"

    @case(
        "dungeon-team-create-parameters",
        "创建队伍",
        "空名称、别名、空格/长名称、群聊前置和已有队伍/会话边界",
        "注册玩家、真实组队迁移及隔离 SQLite",
        "合法名称原样保存，正常拒绝保留规则且不创建队伍",
        group="remaining-player-parameters",
    )
    async def dungeon_team_create_parameters(probe):
        from unittest.mock import patch
        from nonebot.adapters.onebot.v11 import PrivateMessageEvent
        from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
        from tests import command_probe

        player = probe.context.paths.player_db
        assets_before = balances(probe), backpack(probe)
        default = await probe.command("创建队伍", "创建队伍", number=970030)
        assert "诊断道友的队伍" in default and "创建成功" in default, default
        already = await probe.command("创建队伍", "创建队伍 第二支队伍", number=970031)
        assert "已经在一个队伍中了" in already, already
        probe.seed(
            player,
            "INSERT INTO player_dungeon_status(user_id,dungeon_status) VALUES('900002','exploring') "
            "ON CONFLICT(user_id) DO UPDATE SET dungeon_status='exploring'",
        )
        session_row = probe.rows(
            player,
            "SELECT user_id,dungeon_status FROM player_dungeon_status WHERE user_id='900002'",
        )
        assert session_row == [("900002", "exploring")], session_row
        active = await probe.command("创建队伍", "创建队伍 会话队伍", actor="900002", number=970032)
        assert "正在探索副本" in active, active
        probe.seed(player, "UPDATE player_dungeon_status SET dungeon_status='not_started' WHERE user_id='900002'")
        alias = await probe.command("新建队伍", "新建队伍 别名队伍", actor="900002", number=970033)
        assert "别名队伍" in alias and "创建成功" in alias, alias
        long_name = "合法名称 " + "长" * 160
        long_reply = await probe.command("创建队伍", f"创建队伍   {long_name}   ", actor="900003", number=970034)
        assert long_name in long_reply and "创建成功" in long_reply, long_reply
        assert probe.rows(player, "SELECT team_name FROM teams WHERE user_id='900100_970034'") == [(long_name,)]

        make_group_event = command_probe.make_event

        def make_private_event(text, actor, number):
            data = make_group_event(text, actor, number).model_dump()
            data.pop("group_id")
            data.update(message_type="private", sub_type="friend")
            return PrivateMessageEvent.model_validate(data)

        with patch.object(command_probe, "make_event", side_effect=make_private_event):
            private = await probe.command("创建队伍", "创建队伍 私聊队伍", actor="900003", number=970035)
        assert "只能在群聊中使用" in private, private
        assert probe.rows(player, "SELECT user_id FROM teams WHERE user_id='private_970035'") == []
        assert (balances(probe), backpack(probe)) == assets_before
        for database in (player, probe.context.paths.game_db):
            with DatabaseUnitOfWork(database, read_only=True) as uow:
                assert uow.query_one("PRAGMA integrity_check") == {"integrity_check": "ok"}
        probe.evidence.update(default_name=True, user_has_team=True, active_session=True, alias=True, free_text_name=True, group_required=True, assets_unchanged=True, integrity_check="ok")

    @case(
        "arena-shop-page-real",
        "竞技场商店",
        "页码1",
        "竞技场配置和注册玩家",
        "读取竞技场商店指定页，不改变资产",
        group="remaining-player-parameters",
    )
    async def arena_shop_page(probe):
        before, stock = balances(probe), backpack(probe)
        text = await probe.command("竞技场商店", "竞技场商店 1")
        assert "竞技场商店" in text and balances(probe) == before and backpack(probe) == stock, text
        probe.evidence.update(page=1, readonly=True)

    @case(
        "fusion-catalog-page-real",
        "查看可合成物品",
        "页码1",
        "随包合成配置",
        "读取真实可合成物品目录指定页，不改变资产",
        group="remaining-player-parameters",
    )
    async def fusion_catalog_page(probe):
        before, stock = balances(probe), backpack(probe)
        text = await probe.command("查看可合成物品", "查看可合成物品 1")
        assert text and balances(probe) == before and backpack(probe) == stock, text
        probe.evidence.update(page=1, readonly=True)

    @case(
        "dungeon-purchase-invalid-reject",
        "副本兑换",
        "不存在商品ID 数量1",
        "副本商店入口和注册玩家",
        "具体商品不存在拒绝且资产不变",
        group="remaining-player-parameters",
        outcome="rejection",
    )
    async def dungeon_purchase_invalid(probe):
        before, stock = balances(probe), backpack(probe)
        text = await probe.command("副本兑换", "副本兑换 999999 1")
        assert before == balances(probe) and stock == backpack(probe), text
        assert any(token in text for token in ("不存在", "商品", "无效", "兑换")), text
        probe.evidence.update(invalid_item_id=999999, assets_unchanged=True)

    @case(
        "dungeon-purchase-receipt-ignore-recovery",
        "副本兑换",
        "合法商品 1999，数量 2",
        "注册玩家、真实副本商店商品和隔离 game SQLite",
        "回执拒写返回具体失败；灵石/背包零写，解除故障后同消息恢复且重放不二次兑换",
        group="dungeon-purchase-parameters",
        outcome="rejection",
    )
    async def dungeon_purchase_receipt_ignore_recovery(probe):
        import json

        database = probe.context.paths.game_db
        operation_id = "dungeon-purchase:970100:900001"
        probe.player(stone=1_000_000)
        stone_sql = "SELECT stone FROM user_xiuxian WHERE user_id='900001'"
        inventory_sql = "SELECT goods_num,bind_num FROM back WHERE user_id='900001' AND goods_id=1999"
        before = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        probe.seed(
            database,
            "CREATE TRIGGER reject_dungeon_purchase_receipt BEFORE INSERT ON dungeon_purchase_operations "
            "WHEN NEW.operation_id='dungeon-purchase:970100:900001' "
            "BEGIN SELECT RAISE(IGNORE); END",
        )
        failed = await probe.command("副本兑换", "副本兑换 1999 2", number=970100)
        after_rejection = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        receipt_rows = probe.rows(database, "SELECT operation_id FROM dungeon_purchase_operations")
        probe.evidence.update(
            red_reply=failed,
            before=before,
            after_rejection=after_rejection,
            receipt_rows=receipt_rows,
        )
        assert "记录未能完整保存" in failed, failed
        assert after_rejection == before
        assert receipt_rows == []
        assert_dungeon_purchase_integrity(database)
        ledger = probe.rows(
            database,
            "SELECT status,result_json FROM operation_ledger WHERE operation_id=? AND action='dungeon.purchase'",
            (operation_id,),
        )
        assert len(ledger) == 1 and ledger[0][0] == "failed", ledger
        failure = json.loads(ledger[0][1])
        assert failure["code"] == "dungeon_purchase_receipt_write_rejected", failure
        assert failure["data"]["subject"] == "actor", failure
        probe.seed(database, "DROP TRIGGER reject_dungeon_purchase_receipt")

        recovered = await probe.command("副本兑换", "副本兑换 1999 2", number=970100)
        assert "成功兑换" in recovered, recovered
        after = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        assert after[0] == [(800_000,)] and after[1] == [(2, 2)], after
        receipt = probe.rows(
            database,
            "SELECT result_status,quantity,cost,stone,inventory,response "
            "FROM dungeon_purchase_operations WHERE operation_id=?",
            (operation_id,),
        )
        assert receipt == [("applied", 2, 200_000, 800_000, 2, "成功兑换渡厄丹×2，消耗200000灵石。")], receipt
        replay = await probe.command("副本兑换", "副本兑换 1999 2", number=970100)
        assert "成功兑换" in replay and (probe.rows(database, stone_sql), probe.rows(database, inventory_sql)) == after
        assert_dungeon_purchase_integrity(database)
        probe.evidence.update(
            reason="dungeon_purchase_receipt_write_rejected",
            subject="actor",
            rolled_back=True,
            recovered=True,
            replay_unchanged=True,
        )

    async def dungeon_purchase_write_rejection(
        probe,
        *,
        number,
        trigger_name,
        trigger_sql,
        reason,
        expected_subject,
        expected_reply,
        seed_inventory=False,
    ):
        import json

        database = probe.context.paths.game_db
        operation_id = f"dungeon-purchase:{number}:900001"
        probe.player(stone=1_000_000)
        if seed_inventory:
            probe.grant_item(1999, 1)
        stone_sql = "SELECT stone FROM user_xiuxian WHERE user_id='900001'"
        inventory_sql = "SELECT goods_num,bind_num FROM back WHERE user_id='900001' AND goods_id=1999"
        receipt_sql = "SELECT operation_id FROM dungeon_purchase_operations WHERE operation_id=?"
        before = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        probe.seed(database, trigger_sql)
        failed = await probe.command("副本兑换", "副本兑换 1999 2", number=number)
        after_rejection = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        receipts = probe.rows(database, receipt_sql, (operation_id,))
        assert expected_reply in failed, failed
        assert after_rejection == before, (before, after_rejection)
        assert receipts == [], receipts
        assert_dungeon_purchase_integrity(database)
        ledger = probe.rows(
            database,
            "SELECT status,result_json FROM operation_ledger WHERE operation_id=? AND action='dungeon.purchase'",
            (operation_id,),
        )
        assert len(ledger) == 1 and ledger[0][0] == "failed", ledger
        failure = json.loads(ledger[0][1])
        assert failure["code"] == reason, failure
        assert failure["data"]["reason"] == reason and failure["data"]["subject"] == expected_subject, failure
        probe.seed(database, f"DROP TRIGGER {trigger_name}")

        recovered = await probe.command("副本兑换", "副本兑换 1999 2", number=number)
        after = (probe.rows(database, stone_sql), probe.rows(database, inventory_sql))
        assert "成功兑换" in recovered, recovered
        assert after[0] == [(800_000,)], after
        initial_goods, initial_bound = before[1][0] if before[1] else (0, 0)
        assert after[1] == [(initial_goods + 2, initial_bound + 2)], after
        receipt = probe.rows(
            database,
            "SELECT result_status,quantity,cost,stone,inventory,response "
            "FROM dungeon_purchase_operations WHERE operation_id=?",
            (operation_id,),
        )
        expected_inventory = initial_goods + 2
        assert receipt == [
            ("applied", 2, 200_000, 800_000, expected_inventory,
             f"成功兑换渡厄丹×2，消耗200000灵石。")
        ], receipt
        replay = await probe.command("副本兑换", "副本兑换 1999 2", number=number)
        assert "成功兑换" in replay
        assert (probe.rows(database, stone_sql), probe.rows(database, inventory_sql)) == after
        assert_dungeon_purchase_integrity(database)
        probe.evidence.update(
            reason=reason,
            subject=failure["data"]["subject"],
            before=before,
            after_rejection=after_rejection,
            rolled_back=True,
            recovered=True,
            replay_unchanged=True,
        )

    @case(
        "dungeon-purchase-stone-ignore-recovery",
        "副本兑换",
        "合法商品 1999，数量 2",
        "注册玩家、真实副本商店商品和隔离 game SQLite",
        "灵石拒写返回具体失败；灵石/背包零写，解除故障后同消息恢复且重放不二次兑换",
        group="dungeon-purchase-parameters",
        outcome="rejection",
    )
    async def dungeon_purchase_stone_ignore_recovery(probe):
        await dungeon_purchase_write_rejection(
            probe,
            number=970101,
            trigger_name="reject_dungeon_purchase_stone",
            trigger_sql=(
                "CREATE TRIGGER reject_dungeon_purchase_stone BEFORE UPDATE OF stone ON user_xiuxian "
                "WHEN NEW.user_id='900001' BEGIN SELECT RAISE(IGNORE); END"
            ),
            reason="dungeon_purchase_stone_write_rejected",
            expected_subject="actor",
            expected_reply="扣除灵石未能保存",
        )

    @case(
        "dungeon-purchase-inventory-ignore-recovery",
        "副本兑换",
        "合法商品 1999，数量 2",
        "注册玩家、已有一件同商品和隔离 game SQLite",
        "背包拒写返回具体失败；灵石/原库存零写，解除故障后同消息恢复且重放不二次兑换",
        group="dungeon-purchase-parameters",
        outcome="rejection",
    )
    async def dungeon_purchase_inventory_ignore_recovery(probe):
        await dungeon_purchase_write_rejection(
            probe,
            number=970102,
            trigger_name="reject_dungeon_purchase_inventory",
            trigger_sql=(
                "CREATE TRIGGER reject_dungeon_purchase_inventory BEFORE INSERT ON back "
                "WHEN NEW.user_id='900001' AND NEW.goods_id=1999 BEGIN SELECT RAISE(IGNORE); END"
            ),
            reason="dungeon_purchase_inventory_write_rejected",
            expected_subject="inventory",
            expected_reply="物品入库未能保存",
            seed_inventory=True,
        )

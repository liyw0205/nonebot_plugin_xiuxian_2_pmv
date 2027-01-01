"""按 BattleSystem 的消息模板回归战报统计，仅读取已生成的节点。"""

from nonebot_plugin_xiuxian_2.core.number_format import number_to
from nonebot_plugin_xiuxian_2.features.battle_report.domain import compute_statistics, normalize_node
from tests.test_battle_report_storage import battle_node, system_node


def _stats(*messages):
    nodes = [normalize_node(message, seq, 1)[0] for seq, message in enumerate(messages)]
    return compute_statistics("pvp", nodes)


def test_multi_hit_counts_each_visible_hit_under_the_same_skill():
    stats = _stats(
        battle_node("甲", "甲使用剑雨， 消耗气血50点、真元30点，对乙造成💥100伤害、200伤害！"),
        battle_node("甲", "甲使用剑雨， 对乙造成miss、护盾吸收60、无敌抵挡、💥300伤害！"),
        battle_node("甲", "甲使用剑雨， 对乙造成【宠物】灵盾护主，使本次伤害降低20！，40伤害、miss！"),
    )
    assert stats["totals"] == {"damage": 640, "hits": 4, "rounds": 1, "nodes": 3}
    assert stats["damage_by_source"] == [{"name": "甲", "amount": 640, "hits": 4}]
    assert stats["damage_by_skill"] == [{"name": "剑雨", "amount": 640, "hits": 4}]
    assert stats["pets"] == []


def test_damage_accepts_number_to_units_and_legacy_wanyi():
    # 包含复合单位（极无量大）和超出单位表后的科学计数法。
    amounts = [125 * 10 ** (power - 2) for power in range(4, 121, 4)]
    hits = "、".join(f"{number_to(amount)}伤害" for amount in amounts)
    stats = _stats(battle_node("甲", f"对乙造成{hits}、💥2.75万亿伤害！"))
    assert stats["totals"]["damage"] == sum(amounts) + 2_750_000_000_000
    assert stats["totals"]["hits"] == len(amounts) + 1


def test_skill_dot_does_not_credit_the_victim_or_guess_a_caster():
    stats = _stats(
        battle_node("甲", "甲使用焚心，对乙造成每回合1.5倍攻击力持续伤害，持续3回合"),
        battle_node("乙", "【宠物】灵盾护主，使本次伤害降低30！\n焚心💥会心一击，造成1.25万伤害！（剩余2回合）"),
        battle_node("乙", "焚心造成500伤害！（剩余1回合）"),
        battle_node("乙", "焚心的持续伤害被无敌抵挡！（剩余0回合）"),
        battle_node("乙", "乙发起攻击，对甲造成70伤害！（破盾生效：额外造成10.0%伤害）"),
    )
    assert stats["damage_by_source"] == [
        {"name": "未采集", "amount": 13000, "hits": 2},
        {"name": "乙", "amount": 70, "hits": 1},
    ]
    assert stats["damage_by_skill"] == [
        {"name": "焚心", "amount": 13000, "hits": 2},
        {"name": "普通攻击", "amount": 70, "hits": 1},
    ]
    assert stats["pets"] == []


def test_poison_bleed_and_unsigned_damage_have_no_identifiable_source():
    stats = _stats(
        battle_node("乙", "乙☠️中毒消耗气血40点"),
        battle_node("乙", "乙🩸流血损失气血20点"),
        battle_node("乙", "乙☠️中毒伤害被无敌抵挡"),
        battle_node("乙", "乙🩸流血损失气血0点"),
        system_node("造成10伤害！"),
        "造成5伤害！",
    )
    assert stats["damage_by_source"] == [{"name": "未采集", "amount": 75, "hits": 4}]
    assert stats["totals"]["damage"] == 75


def test_pet_recap_is_not_a_second_attack_and_guard_does_not_own_natal_damage():
    stats = _stats(
        battle_node("甲", "【宠物】灵火发动，连击乙3次，共造成2.5兆伤害！"),
        battle_node("甲", "【宠物】灵盾护主，凝成50点护盾！\n【青莲剑】道韵发动，对乙造成1.5京点真实伤害！"),
        system_node("宠物战绩：\n甲的灵狐：触发1次，造成2.5兆伤害\n乙的灵龟：触发1次，护盾50，护主1次"),
    )
    assert stats["totals"]["damage"] == 15_002_500_000_000_000
    assert stats["totals"]["hits"] == 2
    assert stats["pets"] == [
        {"name": "灵狐", "owner": "甲", "amount": 2_500_000_000_000, "hits": 1},
        {"name": "灵龟", "owner": "乙", "amount": 0, "hits": 1},
    ]
    assert stats["natal_treasures"] == [
        {"name": "青莲剑", "owner": "甲", "amount": 15_000_000_000_000_000, "hits": 1}
    ]

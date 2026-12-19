"""Player copy remains readable without changing commands or combat conditions."""

import unittest

from tests import test_void_realm_commands as fixtures
from nonebot_plugin_xiuxian_2.features.void_realm.commands import HELP
from nonebot_plugin_xiuxian_2.features.void_realm.content import EQUIPMENT, SKILLS
from nonebot_plugin_xiuxian_2.features.void_realm.descriptions import (
    MECHANICS, PARAM_NAMES, equipment_description, skill_description,
)
from nonebot_plugin_xiuxian_2.features.void_realm.replies import REASONS


class PlayerCopyTests(unittest.TestCase):
    def test_help_explains_costs_and_limits_without_developer_terms(self):
        text = " ".join(line for lines in HELP.values() for line in lines)
        for term in ("硬控", "字段", "快照", "投影", "CD0", "有效节点", "历史配置格式"):
            self.assertNotIn(term, text)
        self.assertIn("不减少毒火", " ".join(HELP["战斗"]))
        self.assertIn("目标条件不符", " ".join(HELP["战斗"]))
        self.assertIn("默认次日02:00", " ".join(HELP["每日"]))
        self.assertIn("实际时间", " ".join(HELP["每日"]))
        self.assertIn("跳过的关不计入完成数", " ".join(HELP["战绩"]))

    def test_descriptions_keep_damage_and_trigger_distinctions(self):
        self.assertIn("直接攻击", PARAM_NAMES["reduction"])
        self.assertIn("实际扣血", PARAM_NAMES["siphon_bp"])
        self.assertIn("攻击倍率", PARAM_NAMES["shield_coefficient"])
        self.assertIn("积累控制或控住", MECHANICS["slow_control_chase"])
        self.assertIn("免疫", MECHANICS["slow_control_chase"])
        text = equipment_description(next(iter(EQUIPMENT.values())))
        for condition in ("反击与反伤", "12护盾", "恢复1能量", "追加6伤害", "最多20伤害"):
            self.assertIn(condition, text)
        for skill in SKILLS.values():
            for stage in skill.stages:
                self.assertTrue(skill_description(stage))

    def test_rejections_keep_specific_causes_and_next_steps(self):
        self.assertIn("15分钟", REASONS["button_expired"])
        self.assertIn("过时", REASONS["button_content_version_expired"])
        self.assertIn("战斗规则", REASONS["saved_rules_version_unavailable"])
        self.assertIn("地图", REASONS["saved_map_profile_unavailable"])
        self.assertIn("没有保存", REASONS["battle_event_budget_exceeded"])
        self.assertIn("撤销", REASONS["pvp_active_release_rejected"])
        self.assertNotIn("旧版本", REASONS["saved_content_version_unavailable"])

    def test_menu_labels_change_but_command_targets_stay_compatible(self):
        fixture = fixtures.CommandTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        screen = fixture.call("")
        self.assertIn(("PVP搭配", "虚空幻境 PVP"), screen.buttons)
        self.assertIn(("搭配推荐", "虚空幻境 构筑建议"), screen.links)
        fixture.call("开始")
        before = fixture.repo.active(fixture.owner)[0].to_dict()
        for command in ("帮助 战斗", "PVP 编辑 顺序", "构筑建议 1 联动"):
            self.assertTrue(fixture.call(command).lines)
        self.assertEqual(fixture.repo.active(fixture.owner)[0].to_dict(), before)

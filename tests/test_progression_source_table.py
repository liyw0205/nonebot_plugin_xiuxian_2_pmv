"""修为奖励调用点与冻结代码契约保持一致，防止锚点及压制规则漂移。"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

import nonebot

nonebot.init()

PACKAGE = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"

# 文件 -> 按源码出现顺序的契约列表 (anchor, divide_by_three, apply_rank_suppress)。
# 契约不绑定绝对行号：同一文件内新增无关代码不应让本表漂移。
EXPECTED: dict[str, list[tuple[str, bool, str]]] = {
    "features/base/direct_breakthrough_effects.py": [("gap", False, "False")],
    "features/boss/exp_reward.py": [("gap", True, "default")],
    "features/training/event_planner.py": [("gap", True, "default")],
    "features/training/event_resolver.py": [
        ("gap", True, "default"),
        ("gap", True, "default"),
    ],
    'features/illusion/presentation/illusion_commands.py': [("gap", True, "default")],
    'features/buff/presentation/partner.py': [
        ("gap", False, "default"),
        ("gap", False, "False"),
    ],
    'features/past_life/past_life_events.py': [("gap", True, "default")],
    'features/sect/presentation/sect_commands.py': [
        ("gap", True, "default"),
        ("gap", True, "default"),
    ],
    'features/tower/presentation/tower_battle.py': [
        ("gap", True, "default"),
        ("gap", True, "default"),
        ("gap", True, "default"),
        ("gap", True, "default"),
    ],
    'features/world_events/reward_plans.py': [("gap", False, "default")],
}

# Generic compatibility delegates preserve caller-selected anchors; they do not
# decide a gameplay reward. Keep their behavior in the numeric facade tests.
FORWARDING_FUNCTIONS = {
    "compatibility/base_breakthrough_effects.py": "_percent_exp_reward",
    "infrastructure/database/number_binding.py": "percent_exp_reward",
}

# 高频玩法必须 ÷3 压制（文件 -> 该文件内的调用序号）。
REQUIRE_DIV3: dict[str, tuple[int, ...]] = {
    "features/boss/exp_reward.py": (0,),
    "features/training/event_planner.py": (0,),
    "features/training/event_resolver.py": (0, 1),
    'features/illusion/presentation/illusion_commands.py': (0,),
    'features/past_life/past_life_events.py': (0,),
    'features/sect/presentation/sect_commands.py': (0, 1),
    'features/tower/presentation/tower_battle.py': (0, 1, 2, 3),
}


def scan_calls() -> dict[str, list[tuple[int, str, bool, str]]]:
    """解析包内所有真实 percent_exp_reward 调用（跳过定义、注释与文档字符串）。

    返回 `文件 -> [(行号, anchor, divide_by_three, apply_rank_suppress), ...]`，
    列表顺序即源码出现顺序；行号只用于失败信息，不参与契约比对。
    """
    found: dict[str, list[tuple[int, str, bool, str]]] = {}
    for path in sorted(PACKAGE.rglob("*.py")):
        if "tests" in path.parts:
            continue
        src = path.read_text(encoding="utf-8", errors="ignore")
        rel = str(path.relative_to(PACKAGE))
        tree = ast.parse(src)
        forwarded_calls = {
            id(node)
            for function in ast.walk(tree)
            if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef))
            and function.name == FORWARDING_FUNCTIONS.get(rel)
            for node in ast.walk(function)
            if isinstance(node, ast.Call)
        }
        for node in sorted(ast.walk(tree), key=lambda item: getattr(item, "lineno", 0)):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
            if not name.endswith("percent_exp_reward"):
                continue
            if id(node) in forwarded_calls:
                continue
            keywords = {item.arg: item.value for item in node.keywords}
            anchor = keywords.get("anchor")
            divide = keywords.get("divide_by_three")
            suppress = keywords.get("apply_rank_suppress")
            found.setdefault(rel, []).append((
                node.lineno,
                anchor.value if isinstance(anchor, ast.Constant) else "current",
                isinstance(divide, ast.Constant) and divide.value is True,
                ast.unparse(suppress) if suppress is not None else "default",
            ))
    return found


class ProgressionSourceTableTests(unittest.TestCase):
    def test_call_counts_match_table(self) -> None:
        found = scan_calls()
        by_file = {path: len(calls) for path, calls in found.items()}
        expected_by_file = {path: len(contracts) for path, contracts in EXPECTED.items()}
        self.assertEqual(by_file, expected_by_file, "各文件调用点数量与总表声明不一致")

    def test_every_call_matches_documented_contract(self) -> None:
        found = scan_calls()
        for path, contracts in EXPECTED.items():
            actual = found.get(path, [])
            with self.subTest(path=path):
                self.assertEqual(len(actual), len(contracts), f"{path} 调用点数量与总表不一致")
            for expected, entry in zip(contracts, actual):
                line, anchor, div3, suppress = entry
                with self.subTest(site=f"{path}:{line}"):
                    self.assertEqual(
                        (anchor, div3, suppress),
                        expected,
                        f"{path}:{line} 的 anchor/÷3/压制与总表声明不一致",
                    )

    def test_no_reward_site_uses_current_anchor(self) -> None:
        """修为**发放**绝不使用 current 锚定（会随累计修为膨胀）。"""
        offenders = [
            f"{path}:{line}"
            for path, calls in scan_calls().items()
            for line, anchor, _div3, _supp in calls
            if anchor == "current"
        ]
        self.assertEqual(offenders, [], "存在 current 锚定的修为发放点")

    def test_high_frequency_repeatables_divide_by_three(self) -> None:
        found = scan_calls()
        for path, indices in REQUIRE_DIV3.items():
            calls = found.get(path, [])
            for index in indices:
                with self.subTest(site=f"{path}[{index}]"):
                    self.assertLess(index, len(calls), f"{path} 缺少第 {index} 处调用点")
                    line, _anchor, div3, _supp = calls[index]
                    self.assertTrue(div3, f"{path}:{line} 缺少 ÷3 压制")

    def test_boss_reward_is_wired_from_documented_helper(self) -> None:
        src = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("from ..exp_reward import boss_exp_reward", src)
        self.assertIn("boss_exp_reward(", src)


if __name__ == "__main__":
    unittest.main()

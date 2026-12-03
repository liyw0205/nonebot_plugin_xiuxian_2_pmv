"""Inventory semantics of the production random-recipe generator."""
import ast
import asyncio
import copy
from functools import lru_cache
from pathlib import Path
import random
from types import SimpleNamespace
import unittest


SOURCE = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/mixelixir/mixelixirutil.py"


@lru_cache(maxsize=1)
def recipe_code():
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    tree.body = [node for node in tree.body if not (
        isinstance(node, ast.ImportFrom) and node.level == 3 and node.module == "infrastructure.config.item_catalog"
    )]
    return compile(tree, str(SOURCE), "exec")


def load_recipes(seed=51):
    catalog = SimpleNamespace(get_data_by_item_type=lambda _types: {"pill": {"elixir_config": {"1": 1, "2": 1}}},
                              get_data_by_item_id=lambda _item_id: {"name": "pill"})
    namespace = dict(Items=lambda: catalog)
    exec(recipe_code(), namespace)
    rng = random.Random(seed)
    namespace.update(shuffle=rng.shuffle, sample=rng.sample)
    return namespace


def herbs():
    return {
        "main": {"name": "main", "level": "六品", "num": 10, "主药": {"type": 1, "power": 1, "h_a_c": 0}},
        "guide": {"name": "guide", "level": "一品", "num": 10, "药引": {"h_a_c": 0}},
        "support": {"name": "support", "level": "六品", "num": 10, "辅药": {"type": 2, "power": 1}},
    }


class RecipeInventoryCountsTests(unittest.TestCase):
    def test_index_preserves_short_duplicate_stack_and_missing_name(self):
        check = load_recipes()["_check_yaocai_sufficient"]
        inventory = {"a": {"name": "same", "num": 10}, "b": {"name": "same", "num": 1}}
        for requirement, expected in (({"same": 2}, False), ({"same": 1}, True), ({"absent": 99}, True), ({}, True)):
            with self.subTest(requirement=requirement):
                legacy = asyncio.run(check(inventory, requirement))
                indexed = asyncio.run(check(inventory, requirement, counts_by_name={"same": [10, 1]}))
                self.assertEqual(legacy, expected)
                self.assertEqual(indexed, legacy)

    def test_explicit_empty_index_does_not_read_inventory(self):
        class Unreadable(dict):
            def values(self):
                raise AssertionError("supplied index must avoid the inventory scan")

        check = load_recipes()["_check_yaocai_sufficient"]
        self.assertTrue(asyncio.run(check(Unreadable(), {"missing": 1}, counts_by_name={})))

    def test_complete_recipe_is_unchanged_and_inputs_are_not_mutated(self):
        namespace, inventory = load_recipes(), herbs()
        original = copy.deepcopy(inventory)
        result = asyncio.run(namespace["get_mix_elixir_msg"](inventory))
        self.assertEqual(result, [{
            "id": "pill", "配方简写": "主药main1药引guide1辅药support1",
            "主药": "main", "主药_num": 1, "主药_level": "六品",
            "药引": "guide", "药引_num": 1, "药引_level": "一品",
            "辅药": "support", "辅药_num": 1, "辅药_level": "六品",
        }])
        self.assertEqual(inventory, original)

    def test_duplicate_name_with_short_stack_still_excludes_recipe(self):
        inventory = herbs()
        inventory["duplicate"] = {"name": "main", "level": "一品", "num": 0}
        self.assertEqual(asyncio.run(load_recipes()["get_mix_elixir_msg"](inventory)), [])

    def test_later_request_uses_current_quantities(self):
        namespace, inventory = load_recipes(), herbs()
        self.assertTrue(asyncio.run(namespace["get_mix_elixir_msg"](inventory)))
        inventory["main"]["num"] = 0
        self.assertEqual(asyncio.run(namespace["get_mix_elixir_msg"](inventory)), [])

    def test_empty_input_and_existing_random_selection_cap(self):
        namespace = load_recipes()
        self.assertEqual(asyncio.run(namespace["get_mix_elixir_msg"]({})), [])
        inventory = {str(index): {"name": str(index), "num": 1} for index in range(100)}
        selected = asyncio.run(namespace["make_dict"](inventory))
        self.assertEqual(len(selected), 25)
        self.assertTrue(set(selected) <= inventory.keys())
        self.assertEqual(len(inventory), 100)


if __name__ == "__main__":
    unittest.main()

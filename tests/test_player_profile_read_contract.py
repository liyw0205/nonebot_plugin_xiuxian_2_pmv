from __future__ import annotations

import ast
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class PlayerProfileReadContractTest(unittest.TestCase):
    def test_map_status_lookup_uses_read_only_boundary(self) -> None:
        root = Path(__file__).resolve().parents[1]
        repository = (
            root / "nonebot_plugin_xiuxian_2" / "features" / "map" / "repository.py"
        ).read_text(encoding="utf-8")
        start = repository.index("class MapStatusSqlQueryRepository:")
        end = repository.index("class MapStatusSqlWriteRepository:", start)
        self.assertIn(
            "DatabaseUnitOfWork(self.player_database, read_only=True)",
            repository[start:end],
        )

    def test_check_user_reads_blackhouse_once_for_same_effective_identity(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks as utils
        from nonebot_plugin_xiuxian_2.adapters.nonebot import blackhouse

        avatar = Mock()
        avatar.get_active_user_id.return_value = "same-user"
        profile = {"user_id": "same-user", "is_ban": 0}
        with (
            patch.object(utils, "_player_avatar", return_value=avatar),
            patch.object(utils, "get_impersonating_target", return_value=None),
            patch.object(utils, "get_user_profile", return_value=profile),
            patch.object(blackhouse, "is_users_blackhoused", return_value={"same-user": False}) as lookup,
        ):
            result = utils.check_user("same-user")

        self.assertEqual(result, (True, profile, ""))
        lookup.assert_called_once_with(("same-user",))

    def test_check_user_still_checks_original_identity_when_avatar_differs(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks as utils
        from nonebot_plugin_xiuxian_2.adapters.nonebot import blackhouse

        avatar = Mock()
        avatar.get_active_user_id.return_value = "active-avatar"
        profile = {"user_id": "active-avatar", "is_ban": 0}
        with (
            patch.object(utils, "_player_avatar", return_value=avatar),
            patch.object(utils, "get_impersonating_target", return_value=None),
            patch.object(utils, "get_user_profile", return_value=profile),
            patch.object(
                blackhouse,
                "is_users_blackhoused",
                return_value={"active-avatar": False, "main-account": True},
            ) as lookup,
        ):
            result = utils.check_user("main-account")

        self.assertFalse(result[0])
        self.assertIn("小黑屋", result[2])
        self.assertEqual(
            [call.args[0] for call in lookup.call_args_list],
            [("active-avatar", "main-account")],
        )

    def test_info_projection_uses_profile_reader_for_identity_fields(self) -> None:
        root = Path(__file__).resolve().parents[1]
        source = (root / 'nonebot_plugin_xiuxian_2/features/info/user_info_projection.py').read_text(encoding="utf-8")
        self.assertNotIn("_sql_message().get_user_real_info", source)
        tree = ast.parse(source)
        profile_calls = [node for node in ast.walk(tree)
                         if isinstance(node, ast.Call) and ast.unparse(node.func) == "readers.profile"]
        self.assertEqual([[ast.unparse(arg) for arg in call.args] for call in profile_calls],
                         [["user_id"]])
        self.assertIn("readers.storage().get_user_names_by_ids(relation_ids + apprentice_ids)", source)
        self.assertIn("readers.apprentices(user_id, mentor_data)", source)
        calls = [node for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and ast.unparse(node.func) == "readers.attributes"]
        self.assertEqual(len(calls), 1)
        self.assertEqual([ast.unparse(arg) for arg in calls[0].args], ["user_id"])
        self.assertEqual([(kw.arg, ast.unparse(kw.value)) for kw in calls[0].keywords],
                         [(None, "attribute_providers")])
        providers = next(node.value for node in ast.walk(tree)
                         if isinstance(node, ast.Assign)
                         and any(isinstance(target, ast.Name) and target.id == "attribute_providers"
                                 for target in node.targets))
        self.assertIsInstance(providers, ast.Dict)
        self.assertEqual({ast.literal_eval(key): ast.unparse(value)
                          for key, value in zip(providers.keys, providers.values)}, {
            "buff_data_provider": "user_buff_data",
            "base_provider": "lambda _user_id: _base_attributes_from_profile(user_info)",
        })

if __name__ == "__main__":
    unittest.main()

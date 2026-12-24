from __future__ import annotations

import ast
import hashlib
import io
import json
import unittest
from pathlib import Path
from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import patch

from scripts.phase2_legacy_path_gate import (
    _refreshed_command_graph,
    evaluate_phase2_scope,
    load_phase2_scope_report,
    main,
)


def _snapshot_hash(inventory: dict, fields: list[str]) -> str:
    projection = {field: inventory.get(field) for field in fields}
    payload = json.dumps(
        projection,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _membership_hash(items: list[dict]) -> str:
    membership = [
        {
            key: item.get(key)
            for key in ("id", "kind", "entry", "source", "legacy_command_exclusion")
        }
        for item in items
    ]
    payload = json.dumps(membership, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _source_projection(inventory: dict, fields: list[str]) -> dict:
    return {field: inventory.get(field) for field in fields}


def _handler_line(source: str, handler: str) -> int:
    path = Path(__file__).resolve().parents[1] / source
    return next(node.lineno for node in ast.parse(path.read_text(encoding="utf-8")).body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == handler)


def _current_web_source(source: str) -> str:
    return source.replace("/xiuxian/xiuxian_web/", "/adapters/web/")


def _frozen_web_source(source: str) -> str:
    return source.replace("/adapters/web/", "/xiuxian/xiuxian_web/")


def _matcher_line(source: str, command: str) -> int:
    path = Path(__file__).resolve().parents[1] / source
    return next(node.lineno for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "on_command" and node.args
                and isinstance(node.args[0], ast.Constant) and node.args[0].value == command)


class Phase2LegacyPathGateTests(unittest.TestCase):
    def test_sect_frozen_commands_have_source_bound_owners_and_no_remaining_blocker(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py'
        expected = {
            "加入宗门": ("join_sect_", "join", "sect_member_join_operations", "legacy_sect_member_join.py"),
            "学习宗门功法": ("sect_mainbuff_learn_", "learn_main", "sect_mainbuff_learn_operations", "legacy_sect_main_buff_learn.py"),
        }
        for name, (handler, action, receipt, compatibility) in expected.items():
            with self.subTest(command=name):
                item = items[f"command:sect:{name}"]
                line = _handler_line(source, handler)
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                edges = [edge for edge in item["call_graph"]
                         if edge.startswith(f"{source}:{line} {handler} ->")]
                self.assertEqual(len(edges), 1)
                self.assertIn(f"SectApplication.{action}", edges[0])
                self.assertIn(f"{source}:{line}", item["evidence"])
                graph = " ".join(item["call_graph"])
                self.assertIn(f"SectRenameSqlRepository.{action}", graph)
                self.assertIn(receipt, graph)
                self.assertIn("explicit rollback-only", graph)
                self.assertIn(compatibility, " ".join(item["evidence"]))
                self.assertNotIn("legacy downstream effect not closed", graph)
        self.assertFalse(any(item["status"] == "受阻" for item in report["items"]
                             if (item.get("source") or {}).get("feature") == "sect"))
        self.assertEqual(report["path_count"], 491)
        self.assertEqual(report["status_counts"],
                         {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331})
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_beg_commands_have_source_bound_command_owners_and_no_remaining_blocker(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/beg/presentation/beg_commands.py'
        expected = {
            "仙途奇缘": ("beg_stone_", "daily_settle", "BegRepository.settle_daily"),
            "仙途奇缘帮助": ("beg_help_", "help", "render_beg_reply"),
            "新手礼包": ("novice_", "novice_claim", "BegRepository.claim_novice"),
        }
        for name, (handler, action, terminal) in expected.items():
            with self.subTest(command=name):
                item = items[f"command:beg:{name}"]
                line = _handler_line(source, handler)
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                edges = [edge for edge in item["call_graph"] if edge.startswith(f"{source}:{line} {handler} ->")]
                self.assertEqual(len(edges), 1)
                self.assertIn(f"BegCommandApplication.execute({action})", edges[0])
                self.assertIn(terminal, edges[0])
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn("tests/test_beg_command_ingress.py", item["evidence"])
                if action != "help":
                    self.assertIn("read-only BegCommandRepository.receipt/profile", edges[0])
                    self.assertIn("BegApplication.execute", edges[0])
        self.assertIn("separate activity transaction", " ".join(items["command:beg:仙途奇缘"]["call_graph"]))
        self.assertIn("without business DB access", " ".join(items["command:beg:仙途奇缘帮助"]["call_graph"]))
        self.assertFalse(any(item["status"] == "受阻" for item in report["items"]
                             if (item.get("source") or {}).get("feature") == "beg"))
        self.assertEqual(len(report["items"]), 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_bank_sub_boundary_has_command_owner_and_non_command_family_is_closed(self):
        root = Path(__file__).resolve().parents[1]
        report = load_phase2_scope_report(include_items=True)
        family = next(item for item in report["items"] if item["id"] == "legacy.matcher.non_command_dispatch")
        summary = json.loads((root / "tests/fixtures/refactor_phase2_legacy_paths.json").read_text(encoding="utf-8"))
        declared = next(item for item in summary["explicit_paths"] if item["id"] == family["id"])
        self.assertEqual(family["status"], "已迁移")
        for field in ("status", "reason", "call_graph", "evidence"):
            self.assertEqual(family[field], declared[field])
        graph = " ".join(family["call_graph"])
        for owner in ("bank_ -> execute -> BankCommandService.execute -> BankCommandApplication.execute",
                      "BankCommandReceiptRepository.find",
                      "BankDepositApplication", "BankWithdrawalApplication", "BankUpgradeApplication",
                      "BankInterestApplication", "BankAccountInfoApplication.get_info", "ReplyPlan",
                      "expected_saved_stone", "original expected_saved_at", "calculate_interest"):
            self.assertIn(owner, graph)
        self.assertIn("validates user/action/original amount before current account/configuration", graph)
        self.assertIn("information bypasses mutation receipts", graph)
        self.assertNotIn("legacy handler still owns result-to-reply mapping", graph)
        self.assertIn("group lifecycle notice route now registers through on_compat.on_notice", family["reason"])
        self.assertNotIn("Work matcher still owns offer generation", family["reason"])
        self.assertNotIn("deletes the canonical work_offer_snapshots row", family["reason"])
        self.assertIn("WorkRewardApplication.resolve_settlement", graph)
        self.assertIn("WorkReminderApplication", graph)
        self.assertNotIn("workhandle.do_work", graph)
        self.assertNotIn("on_notice route adapter outside on_compat", family["reason"])
        for owner in (
            "WorkStatusApplication",
            "EmptyFallbackApplication",
            "EntertainmentMediaParserMessageApplication",
            "GroupLifecycleNoticeApplication.handle",
        ):
            self.assertIn(owner, graph)
        self.assertIn("LegacyWorkOfferJsonAdapter.project", graph)
        self.assertIn("handle_group_lifecycle", graph)
        self.assertIn("GroupLifecycleNoticeApplication.handle", graph)
        self.assertIn("media_parse_link", graph)
        for evidence in ("nonebot_plugin_xiuxian_2/features/bank/command_application.py",
                         "nonebot_plugin_xiuxian_2/features/bank/command_service.py",
                         "nonebot_plugin_xiuxian_2/adapters/nonebot/bank.py",
                         "nonebot_plugin_xiuxian_2/features/bank/command_receipt_repository.py",
                         "nonebot_plugin_xiuxian_2/features/bank/command_replies.py",
                         "tests/test_bank_command_ingress.py"):
            self.assertIn(evidence, family["evidence"])
        welcome_source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/group_welcome.py'
        self.assertIn(f"{welcome_source}:25,34,37-49", family["evidence"])
        self.assertIn(
            "nonebot_plugin_xiuxian_2/features/group_lifecycle/notice_application.py:77,240",
            family["evidence"],
        )
        self.assertIn("tests/test_group_lifecycle_notice_application.py", family["evidence"])
        self.assertIn("on_compat.on_notice", graph)
        self.assertIn("preprocessed lifecycle results are reused", graph)
        self.assertNotIn("direct notice route remains outside on_compat", graph)
        self.assertEqual(len(report["items"]), 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_qqid_has_source_bound_recoverable_batch_owner(self):
        report = load_phase2_scope_report(include_items=True)
        item = next(item for item in report["items"] if item["id"] == "command:admin:转换QQID")
        source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/admin_commands.py'
        line = _handler_line(source, "migrate_qqid_cmd_")
        self.assertEqual(item["status"], "已迁移")
        self.assertNotIn("unknown_edge", item)
        edges = [edge for edge in item["call_graph"]
                 if edge.startswith(f"{source}:{line} migrate_qqid_cmd_ ->")]
        self.assertEqual(len(edges), 1)
        for owner in ("AdminQqidApplication.run", "AdminQqidBatchRepository",
                      "AdminApplication.update_user_id", "AdminIdUpdateSqlRepository"):
            self.assertIn(owner, edges[0])
        self.assertIn(f"{source}:{line}", item["evidence"])
        self.assertIn("tests/test_admin_qqid_conversion.py", item["evidence"])
        self.assertIn("legacy.admin.008", " ".join(item["call_graph"]))
        self.assertIn("not globally atomic", item["reason"])
        self.assertFalse(any(entry["status"] == "受阻" for entry in report["items"]
                             if (entry.get("source") or {}).get("feature") == "admin"))
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_runtime_controls_have_source_bound_feature_owner_edges(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/admin_commands.py'
        expected = {
            "生成秘境": ("create_new_rift_", "RiftApplication.generate", "RiftGenerationSqlRepository.generate", "test_admin_rift_generation.py"),
            "重载items": ("items_refresh_", "AdminItemCatalogApplication.reload", "AdminItemCatalogRepository.reload", "test_admin_items_reload.py"),
            "用户伪装": ("impersonate_user_command_", "AdminImpersonationApplication", "AdminImpersonationRepository", "test_admin_impersonation.py"),
        }
        for name, (handler, application, repository, suite) in expected.items():
            with self.subTest(command=name):
                line = _handler_line(source, handler)
                item = items[f"command:admin:{name}"]
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                owner_edges = [edge for edge in item["call_graph"]
                               if edge.startswith(f"{source}:{line} {handler} ->") and application in edge]
                self.assertEqual(len(owner_edges), 1)
                self.assertIn(repository, owner_edges[0])
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn("tests/" + suite, item["evidence"])
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_broadcast_commands_have_source_bound_feature_owner_edges(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/admin_commands.py'
        expected = {
            "群聊广播": ("group_broadcast_cmd_", "start", "create/claim/finish"),
            "私聊广播": ("private_broadcast_cmd_", "start", "create/claim/finish"),
            "全局广播": ("global_broadcast_cmd_", "start", "create/claim/finish"),
            "查看广播": ("view_broadcast_cmd_", "status", "status"),
            "取消广播": ("cancel_broadcast_cmd_", "cancel", "cancel"),
            "清空广播": ("clear_broadcast_cmd_", "clear", "clear"),
        }
        for name, (handler, application_method, repository_method) in expected.items():
            with self.subTest(command=name):
                line = _handler_line(source, handler)
                item = items[f"command:admin:{name}"]
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{source}:{line}", item["evidence"])
                edges = [edge for edge in item["call_graph"]
                         if edge.startswith(f"{source}:{line} {handler} ->")]
                self.assertEqual(len(edges), 1)
                self.assertIn("broadcast_manager.", edges[0])
                self.assertIn(f"AdminBroadcastApplication.{application_method}", edges[0])
                self.assertIn(f"AdminBroadcastRepository.{repository_method}", edges[0])
                graph = " ".join(item["call_graph"])
                self.assertIn("AdminBroadcastHistoryRepository.targets", graph)
                self.assertIn("read-only" if application_method != "start" else "read_only=True", graph)
                self.assertIn("sender", graph)
                self.assertIn("process-local", graph + item["reason"])
                self.assertIn("in flight", (graph + item["reason"]).replace("-", " "))
                self.assertNotIn("effect not closed", graph)
                for evidence in (
                    "tests/test_admin_broadcast_application.py",
                    "tests/test_admin_broadcast_history_repository.py",
                    "tests/test_admin_broadcast.py",
                ):
                    self.assertIn(evidence, item["evidence"])
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_command_controls_have_source_bound_shared_owner_edges(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/command_controls.py'
        expected = {
            "指令禁用": (28, "cmd_disable_", "apply_disable_targets"),
            "指令解禁": (53, "cmd_enable_", "apply_disable_targets"),
            "指令列表": (101, "cmd_list_", "collect_command_list_rows"),
        }
        for name, (line, handler, method) in expected.items():
            with self.subTest(command=name):
                item = items[f"command:admin:{name}"]
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                edges = [edge for edge in item["call_graph"]
                         if edge.startswith(f"{source}:{line} {handler} ->")]
                self.assertEqual(len(edges), 1)
                self.assertIn(f"AdminCommandControlApplication.{method}", edges[0])
                self.assertIn(f"AdminCommandControlRepository.{method}", edges[0])
                self.assertIn("command_disable.json", " ".join(item["call_graph"]))
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn("tests/test_admin_command_control.py", item["evidence"])
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_output_commands_are_compatibility_with_behavioral_evidence(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        event_names = ("消息信息", "取链接", "取raw", "取reply")
        output_names = ("修仙手册", "广播帮助", "艾特测试", "按钮测试", "全量申请")
        for name in event_names + output_names:
            with self.subTest(command=name):
                item = items[f"command:admin:{name}"]
                self.assertEqual(item["status"], "允许保留的兼容路径")
                self.assertNotIn("unknown_edge", item)
                suite = "event_debug" if name in event_names else "output_commands"
                self.assertIn(f"tests/test_admin_{suite}_compat.py", item["evidence"])
                self.assertTrue(any("record_send_message" in edge for edge in item["call_graph"]))
        self.assertEqual(report["integrity_errors"], [])

    def test_admin_blackhouse_commands_have_source_bound_sql_owner_edges(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        expected = {
            "小黑屋": ("blackhouse_", "AdminBlackhouseSqlRepository.snapshot/set_banned"),
            "解除小黑屋": ("unblackhouse_", "AdminBlackhouseSqlRepository.snapshot/set_banned"),
            "查看小黑屋": ("view_blackhouse_", "AdminBlackhouseSqlRepository.list_banned"),
        }
        source = 'nonebot_plugin_xiuxian_2/features/admin/presentation/admin_commands.py'
        for name, (handler, terminal) in expected.items():
            with self.subTest(command=name):
                line = _handler_line(source, handler)
                item = items[f"command:admin:{name}"]
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{source}:{line}", item["evidence"])
                handler_edges = [edge for edge in item["call_graph"]
                                 if edge.startswith(f"{source}:{line} {handler} ->")]
                self.assertEqual(sum(terminal in edge for edge in handler_edges), 1)
                self.assertFalse(any("effect not closed" in edge for edge in item["call_graph"]))
                for evidence in (
                    "tests/test_admin_blackhouse_status.py",
                    "tests/test_admin_blackhouse_routing.py",
                    "tests/test_admin_blackhouse_migration.py",
                    "tests/test_admin_blackhouse_repository.py",
                ):
                    self.assertIn(evidence, item["evidence"])
                graph = " ".join(item["call_graph"])
                self.assertIn("legacy.admin.007", graph)
                self.assertIn("legacy_json_and_is_ban_v1", graph)
                self.assertIn("admin_blackhouse_users", graph)
                self.assertIn("_filter_blackhoused_matchers", graph)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_command_binding_refresh_preserves_custom_downstream_edges(self):
        existing_graph = [
            "initialized NoneBot -> old command path",
            "legacy/back.py:10 back_cmd = on_command('我的背包') -> compatibility matcher",
            "legacy/back.py:19 back_cmd_ -> legacy downstream effect not closed in this frozen item",
            "legacy/back.py:19 back_cmd_ -> BackApplication.show_inventory -> BackSqlRepository.snapshot",
            "BackSqlRepository.snapshot -> read-only inventory query",
        ]
        record = {
            "file": "legacy/back.py",
            "line": 11,
            "name": "我的背包",
            "matcher_names": ["back_cmd"],
            "aliases": [],
            "handlers": [{"name": "back_cmd_", "line": 22}],
        }

        call_graph, evidence = _refreshed_command_graph(existing_graph, (record,))

        self.assertTrue(any("legacy/back.py:11 back_cmd = on_command" in edge for edge in call_graph))
        self.assertTrue(
            any("legacy/back.py:22 back_cmd_ -> BackApplication.show_inventory" in edge for edge in call_graph)
        )
        self.assertIn("BackSqlRepository.snapshot -> read-only inventory query", call_graph)
        self.assertFalse(any("legacy downstream effect not closed" in edge for edge in call_graph))
        self.assertIn("legacy/back.py:22", evidence)

    def test_command_binding_refresh_preserves_branch_qualified_edges(self):
        existing = [
            "legacy/admin.py:19 reset_ no-argument branch -> BatchRepository.reset",
            "legacy/admin.py:19 reset_ mention branch -> SingleRepository.reset",
        ]
        records = ({
            "file": "legacy/admin.py", "line": 11, "name": "reset",
            "matcher_names": ["reset"], "aliases": [],
            "handlers": [{"name": "reset_", "line": 25}],
        },)
        graph, evidence = _refreshed_command_graph(existing, records)
        for edge in existing:
            self.assertIn(edge.replace(":19 ", ":25 "), graph)
        self.assertFalse(any("legacy downstream effect not closed" in edge for edge in graph))
        self.assertIn("legacy/admin.py:25", evidence)

    def test_loaded_report_rebinds_stale_command_lines_without_writing_frozen_items(self):
        root = Path(__file__).resolve().parents[1]
        items_path = root / "tests/fixtures/refactor_phase2_legacy_path_items.json"
        original_items = items_path.read_bytes()
        report = load_phase2_scope_report(include_items=True)
        item = next(item for item in report["items"] if item["id"] == "command:title:称号帮助")
        source = 'nonebot_plugin_xiuxian_2/features/title/presentation/title_commands.py'
        handler_line = _handler_line(source, "title_help_")
        graph = " ".join(item["call_graph"])

        self.assertIn(
            f"{source}:{handler_line} title_help_ -> static __title_help__ text/buttons -> send_help_message -> handle_send",
            graph,
        )
        self.assertIn(f"{source}:{handler_line}", item["evidence"])
        self.assertEqual(report["integrity_errors"], [])
        self.assertEqual(items_path.read_bytes(), original_items)

    def test_status_help_compatibility_and_system_info_application_owner(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/status/presentation/status_commands.py'

        help_item = items["command:status:插件帮助"]
        help_line = _handler_line(source, "handle_status")
        self.assertEqual(help_item["status"], "允许保留的兼容路径")
        self.assertNotIn("unknown_edge", help_item)
        help_graph = " ".join(help_item["call_graph"])
        declaration = _matcher_line(source, "插件帮助")
        self.assertIn(f"{source}:{declaration} status_cmd = on_command('插件帮助') -> compatibility matcher", help_graph)
        self.assertIn(
            f"{source}:{help_line} handle_status -> static help text/buttons -> send_help_message -> handle_send",
            help_graph,
        )
        self.assertIn("Cooldown(cd_time=0) -> shared config/policy admission", help_graph)
        self.assertIn("shared message-history delivery", help_graph)
        self.assertIn(f"{source}:{help_line}", help_item["evidence"])
        self.assertIn(f"{source}:{help_line}", help_item["evidence"])
        self.assertIn("tests/test_phase2_legacy_path_gate.py", help_item["evidence"])
        self.assertNotIn("legacy downstream effect not closed", help_graph)

        system_item = items["command:status:系统信息"]
        system_line = _handler_line(source, "handle_sys_info")
        self.assertEqual(system_item["status"], "已迁移")
        self.assertNotIn("unknown_edge", system_item)
        system_graph = " ".join(system_item["call_graph"])
        system_declaration = _matcher_line(source, "系统信息")
        self.assertIn(f"{source}:{system_declaration} sys_info_cmd = on_command('系统信息') -> compatibility matcher", system_graph)
        self.assertIn(
            f"{source}:{system_line} handle_sys_info -> get_system_info -> StatusApplication.system_info -> SystemInfoProvider.snapshot -> SystemInfoSnapshot.render",
            system_graph,
        )
        self.assertIn("SystemInfoProvider.snapshot -> platform and optional psutil host metrics only", system_graph)
        self.assertIn("no feature persistence, repository, or ledger", system_graph)
        self.assertIn("handle_sys_info -> handle_send -> shared message-history delivery", system_graph)
        self.assertIn("Cooldown(cd_time=0) -> shared config/policy admission", system_graph)
        for evidence in (
            f"{source}:{system_line}",
            f"{source}:161-163,176-180",
            "nonebot_plugin_xiuxian_2/features/status/application.py:40-42",
            "nonebot_plugin_xiuxian_2/features/status/system_info.py:28-38,41-137",
            "tests/test_status_system_info_contract.py",
            "tests/test_phase2_legacy_path_gate.py",
        ):
            self.assertIn(evidence, system_item["evidence"])
        self.assertNotIn("legacy downstream effect not closed", system_graph)
        self.assertEqual(report["status_counts"],
                         {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331})
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_dashboard_web_routes_share_status_application_owners(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/adapters/web/system.py'
        expected = {
            "get_stats": (
                "/get_stats",
                ("_collect_dashboard_stats", "StatusApplication.dashboard_stats", "DashboardStatsSqlRepository.snapshot"),
                (
                    "nonebot_plugin_xiuxian_2/features/status/dashboard_stats_repository.py",
                    "tests/test_status_dashboard_stats_repository.py",
                ),
            ),
            "get_system_info_extended": (
                "/get_system_info_extended",
                ("_collect_system_snapshot", "StatusApplication.system_info", "SystemInfoProvider.snapshot"),
                (
                    "nonebot_plugin_xiuxian_2/features/status/system_info.py",
                    "tests/test_status_system_info_contract.py",
                ),
            ),
            "get_process_info": (
                "/get_process_info",
                ("_collect_process_snapshot(5)", "StatusApplication.process_info", "ProcessInfoProvider.snapshot"),
                (
                    "nonebot_plugin_xiuxian_2/features/status/process_info.py",
                    "tests/test_status_process_info.py",
                ),
            ),
            "api_dashboard_summary": (
                "/api/dashboard/summary",
                (
                    "_collect_dashboard_stats",
                    "StatusApplication.dashboard_stats",
                    "DashboardStatsSqlRepository.snapshot",
                    "_collect_system_snapshot",
                    "StatusApplication.system_info",
                    "_collect_process_snapshot(5)",
                    "StatusApplication.process_info",
                ),
                (
                    "nonebot_plugin_xiuxian_2/features/status/dashboard_stats_repository.py",
                    "nonebot_plugin_xiuxian_2/features/status/system_info.py",
                    "nonebot_plugin_xiuxian_2/features/status/process_info.py",
                ),
            ),
        }

        for handler, (route_path, owners, evidence_paths) in expected.items():
            with self.subTest(route=route_path):
                item = items[f"route:GET:{route_path}:{_frozen_web_source(source)}:{handler}"]
                line = _handler_line(source, handler)
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                graph = " ".join(item["call_graph"])
                self.assertIn(f"{source}:{line} {handler} ->", graph)
                for owner in owners:
                    self.assertIn(owner, graph)
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn("tests/test_dashboard_system_routes.py", item["evidence"])
                for evidence_path in evidence_paths:
                    self.assertTrue(
                        any(
                            evidence == evidence_path or evidence.startswith(f"{evidence_path}:")
                            for evidence in item["evidence"]
                        )
                    )
                self.assertNotIn("downstream state effect not closed", graph)

        self.assertEqual(report["status_counts"],
                         {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331})
        self.assertEqual(report["path_count"], 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_tasks_commands_share_progress_and_claim_application_owners(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/tasks/presentation/tasks_commands.py'
        expected = {
            "周常任务": ("weekly_task_", "build_status_message(weekly)"),
            "我的任务": ("task_info_", "build_status_message(all cycles)"),
            "每日任务": ("daily_task_", "build_status_message(daily)"),
        }
        for name, (handler, edge) in expected.items():
            with self.subTest(command=name):
                declaration = _matcher_line(source, name)
                line = _handler_line(source, handler)
                item = items[f"command:tasks:{name}"]
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{source}:{declaration}", item["evidence"])
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn(
                    f"{source}:{line} {handler} -> task_manager.{edge} -> "
                    "TaskProgressApplication.read_states -> TasksProgressRepository.read_states",
                    graph,
                )
                self.assertIn("read-only player projection", graph)
                self.assertIn("tests/test_tasks_command_owner.py", item["evidence"])
                self.assertNotIn("legacy downstream effect not closed", graph)

        claim = items["command:tasks:领取任务奖励"]
        claim_graph = " ".join(claim["call_graph"])
        self.assertEqual(claim["status"], "已迁移")
        self.assertNotIn("unknown_edge", claim)
        claim_declaration = _matcher_line(source, "领取任务奖励")
        claim_line = _handler_line(source, "claim_task_")
        self.assertIn(f"{source}:{claim_declaration}", claim["evidence"])
        self.assertIn(f"{source}:{claim_line}", claim["evidence"])
        self.assertIn(
            f"{source}:{claim_line} claim_task_ -> task_manager.claim_rewards -> "
            "TaskClaimApplication.claim_rewards -> TaskClaimPlayerRepository.prepare/finalize + "
            "TaskClaimGameRepository.grant/finalize",
            claim_graph,
        )
        self.assertIn("operation ledger/outbox/reconcile", claim_graph)
        self.assertIn("tests/test_task_reward_claim.py", claim["evidence"])
        self.assertIn("tests/test_tasks_command_owner.py", claim["evidence"])
        self.assertNotIn("legacy downstream effect not closed", claim_graph)
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_title_commands_close_existing_owners_without_reopening_transactions(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}

        migrated = {
            "装备称号": ("TitleRepository.equip", "tests/test_title_application.py"),
            "卸下称号": ("TitleRepository.unequip", "tests/test_title_application.py"),
            "我的称号": ("TitleEligibilityApplication.read_snapshot", "tests/test_title_eligibility.py"),
            "我的成就": ("TitleEligibilityApplication.read_snapshot", "tests/test_title_eligibility.py"),
            "检查称号": ("TitleEligibilityApplication.read_snapshot", "tests/test_title_eligibility.py"),
            "检查成就": ("TitleEligibilityApplication.read_snapshot", "tests/test_title_eligibility.py"),
        }
        for name, (owner, test_path) in migrated.items():
            with self.subTest(command=name):
                item = items[f"command:title:{name}"]
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertNotIn("legacy downstream effect not closed", graph)
                self.assertIn(owner, graph)
                if name in {"装备称号", "卸下称号"}:
                    self.assertIn("title_application.get_result/get_state", graph)
                elif name in {"我的成就", "检查成就"}:
                    self.assertIn("get_title_achievement_records", graph)
                self.assertIn(test_path, item["evidence"])
                self.assertIn("tests/test_phase2_legacy_path_gate.py", item["evidence"])

        compatible = {
            "刷新称号": ("refresh_title_cache clears the in-memory catalog", "title_data.py:28-43,586-592"),
            "称号帮助": ("static __title_help__ text/buttons", "title_commands.py:608-650"),
            "称号详情": ("static catalog lookup", "title_data.py:28-68"),
            "赠送称号": (
                "single-target lookup -> _sql_message().get_user_info_with_id/get_user_info_with_name",
                "features/title/application.py:31-37,194-211",
            ),
        }
        for name, (edge, evidence_suffix) in compatible.items():
            with self.subTest(command=name):
                item = items[f"command:title:{name}"]
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "允许保留的兼容路径")
                self.assertNotIn("unknown_edge", item)
                self.assertNotIn("legacy downstream effect not closed", graph)
                self.assertIn(edge, graph)
                self.assertTrue(any(evidence_suffix in evidence for evidence in item["evidence"]))
                self.assertIn("tests/test_phase2_legacy_path_gate.py", item["evidence"])

        self.assertFalse(any(
            items[f"command:title:{name}"]["status"] == "受阻"
            for name in ("我的称号", "我的成就", "检查称号", "检查成就")
        ))

        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )

    def test_world_events_demon_claim_command_owns_atomic_claim_statistic(self):
        report = load_phase2_scope_report(include_items=True)
        item = next(
            item for item in report["items"]
            if item["id"] == "command:world_events:领取魔修奖励"
        )
        source = 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py'
        graph = " ".join(item["call_graph"])

        self.assertEqual(item["status"], "已迁移")
        self.assertNotIn("unknown_edge", item)
        self.assertTrue(
            any(str(entry).startswith(f"{source}:") for entry in item["evidence"]),
            item["evidence"],
        )
        self.assertIn("claim_demon_reward_ ->", graph)
        self.assertIn("DemonClaimApplication.claim", graph)
        self.assertIn("WorldEventClaimSqlRepository.claim", graph)
        self.assertIn("player statistics increment", graph)
        self.assertIn("world_events.007", item["reason"])
        self.assertIn("tests/test_demon_claim_repository.py", item["evidence"])
        self.assertNotIn(
            "update_statistics_value",
            (Path(__file__).resolve().parents[1] / source).read_text(encoding="utf-8"),
        )
        self.assertEqual(report["integrity_errors"], [])
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertTrue(report["frozen_membership_valid"])

    def test_tianti_display_commands_share_existing_read_owners(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py'

        def evidence_at(path: str, evidence: list[str]) -> bool:
            """证据按文件路径判定，不钉绝对行号（同 world_events 先例）。

            行号会随同文件任何编辑漂移（本切片在文件头新增 import/两处 matcher 与实例），
            契约本身（命令状态、无 unknown_edge、call_graph 边、测试证据）不放宽。
            """
            return any(entry == path or entry.startswith(f"{path}:") for entry in evidence)

        my_tianti = items["command:tianti:我的炼体"]
        my_tianti_graph = " ".join(my_tianti["call_graph"])
        self.assertEqual(my_tianti["status"], "已迁移")
        self.assertNotIn("unknown_edge", my_tianti)
        self.assertTrue(evidence_at(source, my_tianti["evidence"]), my_tianti["evidence"])
        self.assertIn("TiantiTrainingApplication.read_profile", my_tianti_graph)
        self.assertIn("TiantiProfileSqlReader.read -> calculate_tianti_gain_rate", my_tianti_graph)
        self.assertIn("_get_tianti_sect_fairyland_level -> sect_application.get_sect_info", my_tianti_graph)
        self.assertIn("tests/test_tianti_frozen_entry_owner.py", my_tianti["evidence"])

        my_qiaoxue = items["command:tianti:我的体窍"]
        my_qiaoxue_graph = " ".join(my_qiaoxue["call_graph"])
        self.assertEqual(my_qiaoxue["status"], "已迁移")
        self.assertNotIn("unknown_edge", my_qiaoxue)
        self.assertTrue(evidence_at(source, my_qiaoxue["evidence"]), my_qiaoxue["evidence"])
        self.assertIn("TiantiTrainingApplication.read_profile", my_qiaoxue_graph)
        self.assertIn("TiantiProfileSqlReader.read -> calc_qiaoxue_bonus", my_qiaoxue_graph)
        self.assertIn("legacy static qiaoxue catalog adapter", my_qiaoxue_graph)
        self.assertIn("tests/test_tianti_frozen_entry_owner.py", my_qiaoxue["evidence"])

        static_commands = {"炼体帮助": None, "炼体境界": None}
        for name in static_commands:
            with self.subTest(command=name):
                item = items[f"command:tianti:{name}"]
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "允许保留的兼容路径")
                self.assertNotIn("unknown_edge", item)
                self.assertTrue(evidence_at(source, item["evidence"]), item["evidence"])
                self.assertIn("static message only; no Tianti state or asset access", graph)
                self.assertNotIn("legacy downstream effect not closed", graph)

        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_command_registry_web_routes_share_the_command_control_owner(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/adapters/web/command_registry_web.py'
        expected = {
            "route:GET:/command_registry:" + _frozen_web_source(source) + ":command_registry": (
                _handler_line(source, "command_registry"),
                "command_registry",
                "AdminCommandControlApplication.collect_command_list_rows",
                "tests/test_command_registry_routes.py:58-83",
            ),
            "route:POST:/api/command_registry/toggle:" + _frozen_web_source(source) + ":api_command_registry_toggle": (
                _handler_line(source, "api_command_registry_toggle"),
                "api_command_registry_toggle",
                "_set_explicit_commands -> AdminCommandControlApplication.set_commands_disabled",
                "tests/test_command_registry_routes.py:102-133",
            ),
            "route:POST:/api/command_registry/bulk_toggle:" + _frozen_web_source(source) + ":api_command_registry_bulk_toggle": (
                _handler_line(source, "api_command_registry_bulk_toggle"),
                "api_command_registry_bulk_toggle",
                "_set_explicit_commands -> AdminCommandControlApplication.set_commands_disabled",
                "tests/test_command_registry_routes.py:136-187",
            ),
        }
        route_items = [
            item for item in report["items"]
            if item.get("kind") == "legacy_routes"
            and _current_web_source((item.get("source") or {}).get("file", "")) == source
        ]
        self.assertEqual({item["id"] for item in route_items}, set(expected))
        for item_id, (line, function, owner, test_evidence) in expected.items():
            with self.subTest(route=item_id):
                item = items[item_id]
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{source}:{line}", item["evidence"])
                self.assertIn(test_evidence, item["evidence"])
                self.assertTrue(any(
                    edge.startswith(f"{source}:{line} {function} -> {owner}")
                    for edge in item["call_graph"]
                ))

        self.assertEqual(report["integrity_errors"], [])

    def test_frozen_repository_scope_has_call_graphs_and_is_ready(self):
        report = load_phase2_scope_report(include_items=True)

        self.assertTrue(report["ready"])
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["path_count"], 491)
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertEqual(report["blocked_count"], 0)
        self.assertTrue(all(item["call_graph"] and item["evidence"] for item in report["items"]))
        # The activity stage slice registered two new player commands (活动阶段 /
        # 活动阶段领取) and the activity rank slice one more (活动排行领取) in
        # the legacy package, which still owns matcher registration during the
        # compatibility release.  The gate records them in the default-command
        # backlog ("keep it in backlog; do not add it to Phase 2 completion
        # until an explicitly reviewed scope version adopts it"), so the derived
        # counts move 638->641 and 324->327 while the frozen membership file and
        # its hash stay untouched.  (活动排行 itself is a pre-existing frozen
        # command and is not counted again.)
        # The player stone-flow slice added one more player command
        # (我的灵石流水, registered in the legacy xiuxian_base package for the
        # same reason), moving the derived counts 641->642 and 327->328 while
        # the frozen membership file and its hash remain untouched.
        # The personal assets-overview slice added one more player command
        # (我的资产总览, same legacy xiuxian_base registration), moving the
        # derived counts 642->643 and 328->329 while the frozen membership
        # file and its hash remain untouched.
        # The sect contribution-flow slice added one more player command
        # (我的宗门贡献流水, registered in the legacy xiuxian_sect package),
        # moving the derived counts 643->644 and 329->330 while the frozen
        # membership file and its hash remain untouched.
        # The item-flow slice added one more player command (我的物品流水,
        # registered in the legacy xiuxian_back package), moving the derived
        # counts 644->645 and 330->331 while the frozen membership file and
        # its hash remain untouched.
        # The sign-in statistics slice added one more player command
        # (我的签到统计, registered in the legacy xiuxian_base package),
        # moving the derived counts 645->646 and 331->332 while the frozen
        # membership file and its hash remain untouched.
        # The breakthrough-statistics slice added one more player command
        # (我的突破统计, registered in the legacy xiuxian_base package),
        # moving the derived counts 646->647 and 332->333 while the frozen
        # membership file and its hash remain untouched.
        # The weekly-report slice added one more player command
        # (修行周报, registered in the legacy xiuxian_base package),
        # moving the derived counts 647->648 and 333->334 while the frozen
        # membership file and its hash remain untouched.
        # The power-breakdown slice added one more player command
        # (战力拆解, registered in the legacy xiuxian_base package),
        # moving the derived counts 648->649 and 334->335 while the frozen
        # membership file and its hash remain untouched.
        # The backpack-capacity slice added one more player command
        # (背包容量, registered in the legacy xiuxian_back package),
        # moving the derived counts 649->650 and 335->336 while the frozen
        # membership file and its hash remain untouched.
        # The sign-in makeup slice adds 修仙补签 through the migrated adapter
        # matcher group (like 修仙签到), not as a legacy declaration under
        # xiuxian/, so the derived legacy counts stay at 650/336 while the
        # frozen membership file and its hash remain untouched.
        # The Xianshi market-watch slice adds two player commands
        # (仙肆关注 / 仙肆行情, both registered in the legacy xiuxian_trade
        # package), moving the derived counts 650->652 and 336->338 while the
        # frozen membership file and its hash remain untouched.
        # The arena match-history slice adds one more player command
        # (我的竞技场战绩, registered in the legacy xiuxian_arena package),
        # moving the derived counts 652->653 and 338->339 while the frozen
        # membership file and its hash remain untouched.
        # The tower history slice adds one more player command
        # (我的通天塔记录, registered in the legacy xiuxian_tower package),
        # moving the derived counts 653->654 and 339->340 while the frozen
        # membership file and its hash remain untouched.
        # The sect task-history slice adds one more player command
        # (我的宗门任务记录, registered in the legacy xiuxian_sect package),
        # moving the derived counts 654->655 and 340->341 while the frozen
        # membership file and its hash remain untouched.
        # The dungeon exploration-history slice adds one more player command
        # (我的副本记录, registered in the legacy xiuxian_dungeon package),
        # moving the derived counts 655->656 and 341->342 while the frozen
        # membership file and its hash remain untouched.
        # The dongfu harvest-history slice adds one more player command
        # (我的洞府收获记录, registered in the legacy xiuxian_dongfu package),
        # moving the derived counts 656->657 and 342->343 while the frozen
        # membership file and its hash remain untouched.
        # The training event-history slice adds one more player command
        # (我的历练记录, registered in the legacy xiuxian_training package),
        # moving the derived counts 657->658 and 343->344 while the frozen
        # membership file and its hash remain untouched.
        # The medicine-bath lifecycle slice adds one more player command
        # (我的药浴记录, registered in the legacy xiuxian_tianti package),
        # moving the derived counts 658->659 and 344->345 while the frozen
        # membership file and its hash remain untouched.
        # The tianti progress-history slice adds one more player command
        # (我的炼体记录, registered in the legacy xiuxian_tianti package),
        # moving the derived counts 659->660 and 345->346 while the frozen
        # membership file and its hash remain untouched.
        # Directed collect conversion adds one declared compatibility command;
        # the frozen membership file and its hash remain unchanged.
        # The cultivation-record subhelp adds one legacy help matcher, moving
        # the derived counts 661->662 and 347->348 without changing membership.
        # Six completed one-time migration commands were explicitly retired;
        # one stays in the frozen membership as a checked exclusion.
        # Adapter-owned commands (activity, info, growth, daily, bank, and
        # dungeon slices) are no longer legacy presentation declarations. They
        # stay in the frozen scope and are validated through the expanded
        # command-binding index; the legacy discovery counters exclude them.
        self.assertEqual(report["default_legacy_command_count"], 614)
        self.assertEqual(report["default_legacy_command_backlog_count"], 329)
        scope_path = Path(__file__).resolve().parents[1] / "tests/fixtures/refactor_phase2_legacy_paths.json"
        scope = json.loads(scope_path.read_text(encoding="utf-8"))
        inventory_drift_count = sum(len(entries) for entries in report["source_inventory_added"].values())
        self.assertEqual(
            len(report["backlog"]),
            len(scope["backlog"]) + report["default_legacy_command_backlog_count"] + inventory_drift_count,
        )
        self.assertEqual(
            report["default_legacy_command_discovery"],
            "static_ast_startup_import_closure_not_live_runtime_observation",
        )
        self.assertFalse(any("Explicit path summary" in error for error in report["integrity_errors"]))
        self.assertEqual(report["path_count"], 491)
        self.assertIn(
            "admin.player_status.reset.single",
            {item["id"] for item in report["items"]},
        )
        id_update = next(item for item in report["items"] if item["id"] == "command:admin:ID更新")
        self.assertEqual(id_update["status"], "已迁移")
        self.assertTrue(any("AdminApplication.update_user_id" in edge for edge in id_update["call_graph"]))
        self.assertTrue(any("AdminIdUpdateSqlRepository._resume" in edge for edge in id_update["call_graph"]))
        bot_info = next(item for item in report["items"] if item["id"] == "command:status:bot信息")
        self.assertEqual(bot_info["status"], "已迁移")
        self.assertTrue(any("BotOverviewSqlRepository.snapshot" in edge for edge in bot_info["call_graph"]))
        my_id = next(item for item in report["items"] if item["id"] == "command:info:我的ID")
        self.assertEqual(my_id["status"], "已迁移")
        self.assertTrue(any("AvatarStateSqlRepository.get_active_id" in edge for edge in my_id["call_graph"]))
        interactive = [
            item for item in report["items"]
            if item.get("kind") == "commands" and (item.get("source") or {}).get("feature") == "interactive"
        ]
        self.assertEqual(len(interactive), 21)
        self.assertEqual(sum(item["status"] == "已迁移" for item in interactive), 4)
        self.assertEqual(sum(item["status"] == "允许保留的兼容路径" for item in interactive), 17)

        for name in ("早安", "晚安", "给点修为", "给点灵石"):
            item = next(entry for entry in interactive if entry["source"]["name"] == name)
            self.assertTrue(any("InteractiveApplication.execute" in edge for edge in item["call_graph"]))
            self.assertTrue(any("OperationLedger" in edge for edge in item["call_graph"]))
        legacy_fortune = next(
            item for item in report["items"] if item["id"] == "legacy-command-suppressed:今日运势"
        )
        self.assertEqual(legacy_fortune["status"], "不可达")
        backlog_command = next(
            item for item in report["backlog"] if item["id"] == "default-legacy-command:back:我的背包"
        )
        self.assertIn("features/back/presentation/back_commands.py", " ".join(backlog_command["call_graph"]))
        self.assertNotIn(backlog_command["id"], {item["id"] for item in report["items"]})
        news_query = next(
            item for item in report["items"] if item["id"] == "command:entertainment:60S读世界"
        )
        self.assertEqual(news_query["status"], "允许保留的兼容路径")
        self.assertTrue(any("http_client.get_json" in edge for edge in news_query["call_graph"]))
        dm = next(item for item in report["items"] if item["id"] == "command:admin:dm")
        self.assertEqual(dm["status"], "允许保留的兼容路径")
        self.assertTrue(any("delivery_service.reply" in edge for edge in dm["call_graph"]))
        self.assertTrue(any("message_archive.py" in evidence for evidence in dm["evidence"]))
        markdown_template = next(
            item for item in report["items"] if item["id"] == "command:admin:md模板"
        )
        self.assertEqual(markdown_template["status"], "允许保留的兼容路径")
        self.assertTrue(
            any("MessageSegment.markdown_template" in edge for edge in markdown_template["call_graph"])
        )
        self.assertTrue(
            any("message_archive.py" in evidence for evidence in markdown_template["evidence"])
        )
        steam_query = next(
            item for item in report["items"] if item["id"] == "command:entertainment:Steam喜加一"
        )
        self.assertEqual(steam_query["status"], "允许保留的兼容路径")
        self.assertTrue(
            any(
                "1 MiB" in edge and "streaming GET" in edge
                for edge in steam_query["call_graph"]
            )
        )
        self.assertTrue(any("infrastructure/http/proxy.py:187-225" in evidence for evidence in steam_query["evidence"]))
        newapi_info = next(
            item for item in report["items"] if item["id"] == "command:entertainment:newapi信息"
        )
        self.assertEqual(newapi_info["status"], "已迁移")
        self.assertTrue(any("EntertainmentRepository.resolve_info_targets" in edge for edge in newapi_info["call_graph"]))
        self.assertTrue(any("streaming JSON response cap 512 KiB" in edge for edge in newapi_info["call_graph"]))
        newapi_list = next(
            item for item in report["items"] if item["id"] == "command:entertainment:newapi查看"
        )
        self.assertEqual(newapi_list["status"], "已迁移")
        self.assertTrue(
            any("EntertainmentRepository.list_account_summaries" in edge for edge in newapi_list["call_graph"])
        )
        newapi_checkin = next(
            item for item in report["items"] if item["id"] == "command:entertainment:newapi签到"
        )
        self.assertEqual(newapi_checkin["status"], "已迁移")
        self.assertTrue(
            any("EntertainmentRepository.resolve_checkin_targets" in edge for edge in newapi_checkin["call_graph"])
        )
        self.assertTrue(
            any("EntertainmentRepository.append_checkin_history" in edge for edge in newapi_checkin["call_graph"])
        )
        self.assertTrue(any("1 MiB" in edge for edge in newapi_checkin["call_graph"]))
        for webdav_name in ("webdav查看", "webdav列表", "webdav信息", "webdav绑定", "webdav删除", "webdav链接", "webdav文件"):
            webdav = next(
                item for item in report["items"] if item["id"] == f"command:entertainment:{webdav_name}"
            )
            self.assertEqual(webdav["status"], "已迁移")
            self.assertTrue(any("EntertainmentApplication" in edge for edge in webdav["call_graph"]))
        newapi_checkin_risk = next(
            item for item in report["backlog"] if item["id"] == "newapi-checkin-remote-history-window"
        )
        self.assertEqual(newapi_checkin_risk["source"], "command:entertainment:newapi签到")
        newapi_delete = next(
            item for item in report["items"] if item["id"] == "command:entertainment:newapi删除"
        )
        self.assertEqual(newapi_delete["status"], "已迁移")
        self.assertTrue(any("EntertainmentApplication.delete_accounts" in edge for edge in newapi_delete["call_graph"]))
        self.assertTrue(any("immediate SQLite UoW" in edge for edge in newapi_delete["call_graph"]))
        newapi_help = next(
            item for item in report["items"] if item["id"] == "command:entertainment:newapi帮助"
        )
        self.assertEqual(newapi_help["status"], "允许保留的兼容路径")
        self.assertTrue(any("static __NEWAPI_HELP__" in edge for edge in newapi_help["call_graph"]))
        self.assertTrue(
            any("without opening the database or account files" in edge for edge in newapi_help["call_graph"])
        )
        self.assertTrue(
            any("shared operational message-history writer" in edge for edge in newapi_help["call_graph"])
        )
        self.assertFalse(
            any(item["id"] == "legacy-cooldown-rate-map-cardinality" for item in report["backlog"])
        )
        self.assertEqual(report["p7_gate"]["status"], "independent")

    def test_media_parse_command_and_regex_evidence_are_source_bound(self):
        root = Path(__file__).resolve().parents[1]
        source = 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/media_parse_link.py'
        tree = ast.parse((root / source).read_text(encoding="utf-8"))
        declaration_line = next(
            node.lineno
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "link_parse_cmd"
                for target in node.targets
            )
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Name)
            and node.value.func.id == "on_command"
        )
        handler_line = _handler_line(source, "link_parse_cmd_")
        report = load_phase2_scope_report(include_items=True)
        item = next(
            entry
            for entry in report["items"]
            if entry["id"] == "command:entertainment:链接解析"
        )
        graph = item["call_graph"]

        self.assertEqual(item["status"], "已迁移")
        self.assertIn(f"{source}:{declaration_line}", item["evidence"])
        self.assertIn(f"{source}:{handler_line}", item["evidence"])
        self.assertTrue(
            any(
                edge.startswith(f"{source}:{handler_line} link_parse_cmd_ ->")
                for edge in graph
            )
        )
        for handler, owner in (
            ("media_parse_cmd_url_", "handle_command_url"),
            ("media_share_link_regex_", "handle_embedded_share"),
            ("media_any_http_regex_", "handle_any_http"),
        ):
            line = _handler_line(source, handler)
            self.assertIn(f"{source}:{line}", item["evidence"])
            self.assertTrue(
                any(
                    edge.startswith(f"{source}:{line} {handler} ->")
                    and owner in edge
                    for edge in graph
                )
            )
        self.assertTrue(
            any("EntertainmentMediaParserMessageApplication.send_parse_result" in edge for edge in graph)
        )
        self.assertTrue(
            any(
                "command.py:431 fun_media_send_parse_result -> "
                "EntertainmentApplication.media_parser_messages.send_parse_result "
                "-> EntertainmentMediaParserMessageApplication.send_parse_result"
                in edge
                for edge in graph
            )
        )
        self.assertEqual(report["integrity_errors"], [])

    def test_web_page_session_and_static_routes_are_explicit_compatibility(self):
        report = load_phase2_scope_report(include_items=True)
        expected_handlers = {
            'route:GET:/:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:home': ("pages.py:16", "pages.py:16 home"),
            'route:GET:/favicon.ico:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:favicon': ("pages.py:23", "pages.py:23 favicon"),
            'route:GET,POST:/login:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:login': ("pages.py:33", "pages.py:33 login"),
            'route:GET:/logout:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:logout': ("pages.py:49", "pages.py:49 logout"),
            'route:GET:/robots.txt:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:robots_txt': ("pages.py:29", "pages.py:29 robots_txt"),
            'route:GET:/update:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/pages.py:update': ("pages.py:54", "pages.py:54 update"),
        }
        items = {item["id"]: item for item in report["items"]}

        self.assertTrue(expected_handlers.keys() <= items.keys())
        for item_id, (source_line, handler_edge) in expected_handlers.items():
            item = items[item_id]
            self.assertEqual(item["status"], "允许保留的兼容路径")
            source_location = f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}"
            self.assertIn(source_location, item["evidence"])
            self.assertTrue(any(handler_edge in edge for edge in item["call_graph"]))
            self.assertFalse(any("downstream state effect not closed" in edge for edge in item["call_graph"]))

        for route in ("check_update", "get_releases", "perform_update"):
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == route
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/pages.py'
            )
            self.assertEqual(item["status"], "已迁移")

        backups = next(
            item for item in report["items"]
            if item.get("source", {}).get("function") == "get_backups"
            and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/pages.py'
        )
        self.assertEqual(backups["status"], "已迁移")
        self.assertIn('nonebot_plugin_xiuxian_2/adapters/web/pages.py:129', backups["evidence"])
        self.assertTrue(
            any(
                "pages.py:129 get_backups -> PluginBackupCatalogApplication.list_plugin_backups"
                in edge
                for edge in backups["call_graph"]
            )
        )
        self.assertFalse(any("downstream state effect not closed" in edge for edge in backups["call_graph"]))

    def test_local_plugin_backup_file_routes_have_source_bound_application_edges(self):
        report = load_phase2_scope_report(include_items=True)
        expected = {
            "batch_delete_backups": (
                "backups.py:316",
                "backups.py:316 batch_delete_backups -> plugin_backup_file_application.delete_plugin_backups",
            ),
            "delete_backup": (
                "backups.py:614",
                "backups.py:614 delete_backup -> plugin_backup_file_application.delete_plugin_backup",
            ),
            "download_backup": (
                "backups.py:596",
                "backups.py:596 download_backup -> plugin_backup_file_application.open_plugin_backup",
            ),
        }
        for function, (source_line, handler_edge) in expected.items():
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == function
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/backups.py'
            )
            self.assertEqual(item["status"], "已迁移")
            self.assertIn(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}", item["evidence"])
            self.assertTrue(any(handler_edge in edge for edge in item["call_graph"]))
            self.assertFalse(any("downstream state effect not closed" in edge for edge in item["call_graph"]))

    def test_plugin_backup_restore_routes_have_source_bound_application_edges(self):
        report = load_phase2_scope_report(include_items=True)
        expected = {
            "cloud_restore_backup": (
                "backups.py:108",
                "backups.py:108 cloud_restore_backup -> plugin_backup_cloud_application.local_backup_exists",
            ),
            "restore_backup": (
                "backups.py:210",
                "backups.py:210 restore_backup -> plugin_backup_restore_application.restore_backup",
            ),
        }
        for function, (source_line, edge) in expected.items():
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == function
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/backups.py'
            )
            self.assertEqual(item["status"], "已迁移")
            self.assertIn(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}", item["evidence"])
            self.assertTrue(any(edge in call_edge for call_edge in item["call_graph"]))
            self.assertFalse(any("downstream state effect not closed" in edge for edge in item["call_graph"]))

    def test_cloud_plugin_backup_routes_have_source_bound_feature_edges(self):
        report = load_phase2_scope_report(include_items=True)
        expected = {
            "get_cloud_backups": (
                "backups.py:70",
                "backups.py:70 get_cloud_backups -> plugin_backup_cloud_application.list_cloud_backups",
            ),
            "sync_cloud_backup": (
                "backups.py:81",
                "backups.py:81 sync_cloud_backup -> plugin_backup_cloud_application.sync_cloud_backup",
            ),
            "batch_sync_cloud_backups": (
                "backups.py:339",
                "backups.py:339 batch_sync_cloud_backups -> plugin_backup_cloud_application.sync_cloud_backups",
            ),
            "batch_delete_cloud_backups": (
                "backups.py:419",
                "backups.py:419 batch_delete_cloud_backups -> plugin_backup_cloud_application.delete_cloud_backups",
            ),
        }
        for function, (source_line, handler_edge) in expected.items():
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == function
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/backups.py'
            )
            self.assertEqual(item["status"], "已迁移")
            self.assertIn(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}", item["evidence"])
            self.assertTrue(any(handler_edge in edge for edge in item["call_graph"]))
            self.assertFalse(any("downstream state effect not closed" in edge for edge in item["call_graph"]))

    def test_config_backup_routes_have_source_bound_feature_edges(self):
        report = load_phase2_scope_report(include_items=True)
        expected = {
            "cloud_backup_config": ("backups.py:141", "backup_cloud_config"),
            "get_cloud_config_backups": ("backups.py:153", "list_cloud_backups"),
            "sync_cloud_config_backup": ("backups.py:165", "sync_cloud_backup"),
            "cloud_restore_config_backup": ("backups.py:190", "restore_cloud_backup"),
            "export_config": ("backups.py:467", "export_config"),
            "import_config": ("backups.py:482", "import_config"),
            "backup_config": ("backups.py:513", "create_local_backup"),
            "get_config_backups": ("backups.py:533", "list_local_backups"),
            "restore_config_backup": ("backups.py:546", "restore_local_backup"),
            "delete_config_backup": ("backups.py:641", "delete_local_backup"),
        }
        for function, (source_line, application_method) in expected.items():
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == function
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/backups.py'
            )
            self.assertEqual(item["status"], "已迁移")
            self.assertIn(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}", item["evidence"])
            self.assertTrue(any(
                edge.startswith(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line} {function} ->")
                and f"ConfigBackupApplication.{application_method}" in edge
                for edge in item["call_graph"]
            ), (function, item["call_graph"]))
            self.assertFalse(any("downstream state effect not closed" in edge for edge in item["call_graph"]))

    def test_backup_feature_has_no_open_routes_and_manual_orchestration_is_source_bound(self):
        report = load_phase2_scope_report(include_items=True)
        self.assertEqual(report["integrity_errors"], [])
        items = [
            item for item in report["items"]
            if _current_web_source(item.get("source", {}).get("file", ""))
            == 'nonebot_plugin_xiuxian_2/adapters/web/backups.py'
        ]
        self.assertEqual(len(items), 30)
        self.assertTrue(all(item["status"] != "受阻" for item in items))
        page = next(item for item in items if item["source"]["function"] == "backups")
        manual = next(item for item in items if item["source"]["function"] == "manual_backup")
        self.assertEqual(page["status"], "允许保留的兼容路径")
        self.assertEqual(manual["status"], "已迁移")
        self.assertTrue(any("render_template('backups.html')" in edge for edge in page["call_graph"]))
        self.assertTrue(any("ManualBackupApplication.create_backup" in edge for edge in manual["call_graph"]))

    def test_updater_routes_have_source_bound_application_edges(self):
        report = load_phase2_scope_report(include_items=True)
        expected = {
            "check_update": ("pages.py:60", "pages.py:60 check_update -> UpdateApplication.check_update"),
            "get_releases": ("pages.py:90", "pages.py:90 get_releases -> UpdateApplication.latest_releases"),
            "perform_update": ("pages.py:107", "pages.py:107 perform_update -> UpdateApplication.perform_update_with_backup"),
        }
        for function, (source_line, edge) in expected.items():
            item = next(
                item for item in report["items"]
                if item.get("source", {}).get("function") == function
                and _current_web_source(item.get("source", {}).get("file", "")) == 'nonebot_plugin_xiuxian_2/adapters/web/pages.py'
            )
            self.assertEqual(item["status"], "已迁移")
            self.assertIn(f"nonebot_plugin_xiuxian_2/adapters/web/{source_line}", item["evidence"])
            self.assertTrue(any(edge in call_edge for call_edge in item["call_graph"]))

    def test_phase2_completes_when_every_frozen_item_is_closed(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "migrated",
                "kind": "explicit",
                "entry": "migrated path",
                "status": "已迁移",
                "call_graph": ["entry -> application"],
                "evidence": ["src.py:1"],
            },
            {
                "id": "compat",
                "kind": "explicit",
                "entry": "compat path",
                "status": "允许保留的兼容路径",
                "call_graph": ["entry -> compatibility adapter"],
                "evidence": ["src.py:2"],
            },
            {
                "id": "unreachable",
                "kind": "explicit",
                "entry": "unreachable path",
                "status": "不可达",
                "call_graph": ["no production caller"],
                "evidence": ["src.py:3"],
            },
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
            "p7_gate": {"status": "not_ready_yet", "independent": True},
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertTrue(report["ready"])
        self.assertEqual(report["status_counts"]["受阻"], 0)
        self.assertEqual(report["p7_gate"]["status"], "not_ready_yet")

    def test_blocked_status_prevents_completion(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {"id": "blocked", "kind": "explicit", "entry": "blocked path", "status": "受阻", "call_graph": ["entry -> legacy"], "evidence": ["x.py:1"]}
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertFalse(report["ready"])
        self.assertEqual(report["blocked_count"], 1)

    def test_frozen_command_must_be_reachable_unsuppressed_and_handler_bound(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "command:back:我的背包",
                "kind": "commands",
                "entry": "back:我的背包",
                "status": "受阻",
                "source": {"feature": "back", "name": "我的背包"},
                "call_graph": ["legacy/back.py:10 back_cmd -> back_cmd_"],
                "evidence": ["legacy/back.py:10", "legacy/back.py:20"],
            }
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }
        base_record = {
            "file": "legacy/back.py",
            "line": 10,
            "matcher_names": ["back_cmd"],
            "handlers": [{"name": "back_cmd_", "line": 20}],
        }

        for record, expected_error in (
            ({**base_record, "suppressed": True}, "is suppressed"),
            ({**base_record, "suppressed": False, "handlers": []}, "no bound handler"),
        ):
            with self.subTest(expected_error=expected_error):
                report = evaluate_phase2_scope(
                    scope,
                    inventory,
                    frozen_items=frozen_items,
                    frozen_scope_id="test-scope",
                    frozen_source_projection=_source_projection(inventory, fields),
                    default_legacy_commands={("back", "我的背包"): (record,)},
                )
                self.assertFalse(report["ready"])
                self.assertTrue(any(expected_error in error for error in report["integrity_errors"]))

    def test_command_call_graph_must_bind_handler_for_nonblocked_paths(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "command:back:我的背包",
                "kind": "commands",
                "entry": "back:我的背包",
                "status": "允许保留的兼容路径",
                "source": {"feature": "back", "name": "我的背包"},
                "call_graph": ["legacy/back.py:10 back_cmd = on_command('我的背包') -> compatibility matcher"],
                "evidence": ["legacy/back.py:10", "legacy/back.py:20"],
            }
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }
        command = {
            "feature": "back",
            "name": "我的背包",
            "file": "legacy/back.py",
            "line": 10,
            "matcher_names": ["back_cmd"],
            "aliases": [],
            "handlers": [{"name": "back_cmd_", "line": 20}],
            "suppressed": False,
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
            default_legacy_commands={("back", "我的背包"): (command,)},
        )

        self.assertTrue(
            any("omits source-bound handler back_cmd_" in error for error in report["integrity_errors"])
        )

        frozen_items[0]["call_graph"] = [
            "legacy/back.py:10 back_cmd = on_command('我的背包') -> compatibility matcher",
            "legacy/back.py:20 back_cmd_ -> reviewed downstream call-graph edges",
        ]
        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
            default_legacy_commands={("back", "我的背包"): (command,)},
        )
        self.assertTrue(
            any("Closed command has no source-bound downstream edge" in error for error in report["integrity_errors"])
        )

        frozen_items[0]["call_graph"] = [
            "legacy/back.py:10 back_cmd = on_command('我的背包') -> compatibility matcher",
            "back_cmd_ -> BackApplication.show_inventory",
        ]
        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
            default_legacy_commands={("back", "我的背包"): (command,)},
        )
        self.assertTrue(
            any("omits source-bound handler back_cmd_" in error for error in report["integrity_errors"])
        )

        frozen_items[0]["call_graph"].append(
            "legacy/back.py:20 back_cmd_ -> legacy downstream effect not closed in this frozen item"
        )
        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
            default_legacy_commands={("back", "我的背包"): (command,)},
        )
        self.assertTrue(
            any("Closed command status retains an unresolved downstream edge" in error for error in report["integrity_errors"])
        )

    def test_membership_hash_freezes_source_identity(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "command:back:我的背包",
                "kind": "commands",
                "entry": "back:我的背包",
                "status": "已迁移",
                "source": {"feature": "back", "name": "我的背包"},
                "call_graph": ["legacy/back.py:10 back_cmd -> back_cmd_"],
                "evidence": ["legacy/back.py:10", "legacy/back.py:20"],
            }
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }
        frozen_items[0]["source"] = {"feature": "admin", "name": "ID更新"}

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertFalse(report["frozen_membership_valid"])
        self.assertTrue(any("membership hash is invalid" in error for error in report["integrity_errors"]))

    def test_frozen_job_requires_registered_default_execution_path(self):
        inventory = {"commands": [], "legacy_jobs": ["backup_database_files"], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "job:backup_database_files",
                "kind": "legacy_jobs",
                "entry": "job:backup_database_files",
                "status": "允许保留的兼容路径",
                "source": {"job_id": "backup_database_files"},
                "call_graph": ["old scheduler path"],
                "evidence": ["legacy.py:1"],
            }
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertTrue(
            any("omits the default manual execution path" in error for error in report["integrity_errors"])
        )

    def test_closed_legacy_route_requires_source_bound_handler_edge(self):
        relative = 'nonebot_plugin_xiuxian_2/adapters/web/system.py'
        route = {
            "methods": ["GET"],
            "path": "/search_users",
            "file": relative,
            "function": "search_users",
        }
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": [route]}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        location = f"{relative}:{_handler_line(relative, 'search_users')}"

        def evaluate(call_graph, evidence):
            item = {
                "id": f"route:GET:/search_users:{relative}:search_users",
                "kind": "legacy_routes",
                "entry": f"GET /search_users -> {relative}:search_users",
                "status": "已迁移",
                "reason": "Delegates to the feature-owned profile query.",
                "source": {
                    "file": relative,
                    "function": "search_users",
                    "methods": ["GET"],
                    "path": "/search_users",
                },
                "call_graph": call_graph,
                "evidence": evidence,
            }
            scope = {
                "scope_id": "test-scope",
                "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
                "frozen_membership_sha256": _membership_hash([item]),
            }
            return evaluate_phase2_scope(
                scope,
                inventory,
                frozen_items=[item],
                frozen_scope_id="test-scope",
                frozen_source_projection=_source_projection(inventory, fields),
            )

        closed = evaluate(
            [
                f"{location} search_users -> search_users_application -> "
                "PlayerProfileApplication.search_users -> PlayerProfileSqlRepository.search_users"
            ],
            [location],
        )
        self.assertFalse(
            any("Closed legacy Web route" in error for error in closed["integrity_errors"])
        )

        unbound = evaluate(
            ["legacy route -> PlayerProfileApplication.search_users"],
            [location],
        )
        self.assertTrue(
            any("no source-bound handler edge" in error for error in unbound["integrity_errors"])
        )

    def test_new_inventory_entry_is_backlogged_without_expanding_scope(self):
        frozen_inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        changed_inventory = {**frozen_inventory, "commands": [{"feature": "new", "name": "new command", "aliases": []}]}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {"id": "already-closed", "kind": "explicit", "entry": "closed path", "status": "已迁移", "call_graph": ["entry -> application"], "evidence": ["x.py:1"]}
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(frozen_inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
            "backlog": [{"id": "candidate", "reason": "review before scope expansion"}],
        }

        report = evaluate_phase2_scope(
            scope,
            changed_inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(frozen_inventory, fields),
            include_items=True,
        )

        self.assertTrue(report["ready"])
        self.assertFalse(report["source_inventory_unchanged"])
        self.assertEqual([item["id"] for item in report["items"]], ["already-closed"])
        self.assertTrue(report["source_inventory_drift_notice"])
        self.assertEqual(report["source_inventory_added"]["commands"], changed_inventory["commands"])
        self.assertEqual(report["backlog"][0], scope["backlog"][0])
        self.assertEqual(
            report["backlog"][1],
            {
                "id": "inventory-drift:commands:new:new command",
                "source_field": "commands",
                "entry": changed_inventory["commands"][0],
                "reason": "Discovered after the Phase 2 scope freeze; review in backlog before any explicit scope-version change.",
            },
        )

    def test_default_legacy_discovery_is_backlogged_without_expanding_scope(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [
            {
                "id": "already-closed",
                "kind": "explicit",
                "entry": "closed path",
                "status": "已迁移",
                "call_graph": ["entry -> application"],
                "evidence": ["x.py:1"],
            }
        ]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
            "backlog": [],
        }
        discovered = {
            ("back", "我的背包"): (
                {
                    "feature": "back",
                    "name": "我的背包",
                    "file": "legacy/back.py",
                    "line": 10,
                    "matcher_names": ["back_cmd"],
                    "aliases": [],
                    "handlers": [{"name": "back_cmd_", "line": 20}],
                    "suppressed": False,
                },
            )
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
            default_legacy_commands=discovered,
            include_items=True,
        )

        self.assertTrue(report["ready"])
        self.assertEqual(report["path_count"], 1)
        self.assertEqual(report["default_legacy_command_backlog_count"], 1)
        candidate = report["backlog"][0]
        self.assertEqual(candidate["id"], "default-legacy-command:back:我的背包")
        self.assertTrue(any("back_cmd_" in edge for edge in candidate["call_graph"]))

    def test_invalid_status_and_missing_evidence_fail_closed(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_items = [{"id": "bad", "kind": "explicit", "entry": "bad", "status": "maybe", "call_graph": [], "evidence": []}]
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash(frozen_items),
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=frozen_items,
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertFalse(report["ready"])
        self.assertGreaterEqual(len(report["integrity_errors"]), 2)

    def test_explicit_path_summary_must_match_frozen_classification(self):
        inventory = {"commands": [], "legacy_jobs": [], "legacy_routes": []}
        fields = ["commands", "legacy_jobs", "legacy_routes"]
        frozen_item = {
            "id": "explicit",
            "kind": "command-effect",
            "entry": "example command effect",
            "status": "已迁移",
            "reason": "The default effect is feature-owned.",
            "call_graph": ["matcher -> application -> repository"],
            "evidence": ["feature/application.py:1"],
        }
        stale_summary = {**frozen_item, "status": "受阻"}
        scope = {
            "scope_id": "test-scope",
            "source_snapshot": {"fields": fields, "sha256": _snapshot_hash(inventory, fields)},
            "frozen_membership_sha256": _membership_hash([frozen_item]),
            "explicit_paths": [stale_summary],
        }

        report = evaluate_phase2_scope(
            scope,
            inventory,
            frozen_items=[frozen_item],
            frozen_scope_id="test-scope",
            frozen_source_projection=_source_projection(inventory, fields),
        )

        self.assertTrue(any("Explicit path summary differs from frozen entry: explicit" in error for error in report["integrity_errors"]))

    def test_reward_center_routes_share_compensation_owner_and_page_is_compatibility(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        expected = {
            'route:GET:/api/reward-center/records:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/reward_center.py:api_reward_records': (
                "RewardCenterSqlRepository.list_records",
                "tests/test_compensation_reward_definition_repository.py",
            ),
            'route:POST:/api/reward-center/records:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/reward_center.py:api_save_reward_record': (
                "CompensationApplication.upsert_compensation_definition",
                "tests/test_web_auth.py",
            ),
            'route:DELETE:/api/reward-center/records/<kind>/<record_id>:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/reward_center.py:api_delete_reward_record': (
                "delete_reward_definition",
                "tests/test_web_auth.py",
            ),
            'route:POST:/api/reward-center/records/<kind>/clear:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/reward_center.py:api_clear_reward_records': (
                "clear_reward_definitions",
                "tests/test_web_auth.py",
            ),
        }
        for item_id, (owner, test_path) in expected.items():
            with self.subTest(route=item_id):
                item = items[item_id]
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(owner, graph)
                self.assertNotIn("downstream state effect not closed", graph)
                self.assertTrue(any(test_path in evidence for evidence in item["evidence"]))

        page_id = 'route:GET:/reward-center:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/reward_center.py:reward_center'
        page = items[page_id]
        self.assertEqual(page["status"], "允许保留的兼容路径")
        self.assertNotIn("unknown_edge", page)
        self.assertIn("authenticated reward_center.html", " ".join(page["call_graph"]))
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )

    def test_legacy_logs_routes_share_file_and_message_owners(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source_file = 'nonebot_plugin_xiuxian_2/adapters/web/logs.py'
        expected = {
            "route:GET:/api/logs/users": ("api_logs_users", "MessageLogsRepository"),
            "route:GET:/api/logs/user_messages": ("api_logs_user_messages", "MessageLogsRepository"),
            "route:GET:/api/logs/files": ("api_logs_files", "LogFileRepository"),
            "route:GET:/api/logs/read": ("api_logs_read", "LogFileRepository"),
            "route:GET:/api/logs/tail": ("api_logs_tail", "LogFileRepository"),
        }
        for route_prefix, (function, owner) in expected.items():
            item = next(item for key, item in items.items() if key.startswith(route_prefix + ":"))
            graph = " ".join(item["call_graph"])
            with self.subTest(route=route_prefix):
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{source_file}:{_handler_line(source_file, function)} {function} ->", graph)
                self.assertIn(owner, graph)
                self.assertTrue(any("tests/test_logs_routes.py" in evidence for evidence in item["evidence"]))

        page = next(item for key, item in items.items() if key.startswith("route:GET:/logs:"))
        self.assertEqual(page["status"], "允许保留的兼容路径")
        self.assertNotIn("unknown_edge", page)
        self.assertIn("render_template(logs.html)", " ".join(page["call_graph"]))
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )

    def test_messages_routes_record_owner_edges_and_remaining_compatibility(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        source = 'nonebot_plugin_xiuxian_2/adapters/web/messages.py'
        migrated = {
            "api_messages_list": ("MessageHistoryRepository.list_messages", "tests/test_web_message_history_routes.py"),
            "api_messages_dates": ("MessageHistoryRepository.dates", "tests/test_web_message_history_routes.py"),
            "api_messages_sessions": ("MessageHistoryRepository.sessions", "tests/test_web_message_history_routes.py"),
            "api_messages_sessions_since": ("MessageHistoryRepository.sessions_since", "tests/test_web_message_history_routes.py"),
            "api_messages_list_since": ("MessageHistoryRepository.list_since", "tests/test_web_message_history_routes.py"),
            "api_messages_list_before": ("MessageHistoryRepository.list_before", "tests/test_web_message_history_routes.py"),
            "api_messages_config": ("AdminConfigApplication.get_message_db_config", "tests/test_admin_config_owner.py"),
            "api_messages_config_save": ("AdminConfigApplication.update_message_db_config", "tests/test_admin_config_owner.py"),
            "api_messages_group_remark": ("AdminConfigApplication.set_group_remark", "tests/test_admin_config_owner.py"),
            "api_messages_session_pin": ("AdminConfigApplication.is_session_pinned/set_session_pinned", "tests/test_admin_config_owner.py"),
            "api_messages_markdown_preview": ("render_markdown_preview", "tests/test_markdown_preview_security.py"),
            "api_messages_revoke": ("MessageRecallApplication.revoke", "tests/test_logs_message_recall_application.py"),
            "api_messages_broadcast": ("AdminBroadcastApplication.start", "tests/test_admin_broadcast.py"),
            "api_messages_broadcast_status": ("AdminBroadcastApplication.status", "tests/test_admin_broadcast.py"),
        }
        for function, (owner, test_path) in migrated.items():
            item = next(item for item in items.values() if item.get("source", {}).get("function") == function)
            graph = " ".join(item["call_graph"])
            location = f"{source}:{_handler_line(source, function)}"
            with self.subTest(route=function):
                self.assertEqual(item["status"], "已迁移")
                self.assertIn(f"{location} {function} ->", graph)
                self.assertIn(owner, graph)
                self.assertIn(location, item["evidence"])
                self.assertIn(test_path, item["evidence"])
                self.assertNotIn("downstream state effect not closed", graph)
                self.assertNotIn("unknown_edge", item)

        compatibility = {
            "api_messages_media_proxy": ("允许保留的兼容路径", "QQ rkey cache", "tests/test_message_media_proxy_safety.py"),
            "api_messages_bots": ("允许保留的兼容路径", "get_bots", 'nonebot_plugin_xiuxian_2/adapters/web/messages.py:641'),
            "messages_page": ("允许保留的兼容路径", "render_template(messages.html)", 'nonebot_plugin_xiuxian_2/adapters/web/panel_templates/messages.html'),
        }
        for function, (status, edge, evidence) in compatibility.items():
            item = next(item for item in items.values() if item.get("source", {}).get("function") == function)
            graph = " ".join(item["call_graph"])
            location = f"{source}:{_handler_line(source, function)}"
            with self.subTest(route=function):
                self.assertEqual(item["status"], status)
                self.assertIn(f"{location} {function} ->", graph)
                self.assertIn(edge, graph)
                self.assertIn(location, item["evidence"])
                self.assertIn(evidence, item["evidence"])
                self.assertNotIn("downstream state effect not closed", graph)
                self.assertNotIn("unknown_edge", item)

        send = next(item for item in items.values() if item.get("source", {}).get("function") == "api_messages_send")
        send_graph = " ".join(send["call_graph"])
        self.assertEqual(send["status"], "已迁移")
        self.assertIn("WebMessageSendApplication.send", send_graph)
        self.assertIn("MessageReplyRepository", send_graph)
        self.assertIn("run_async", send_graph)
        self.assertNotIn("unknown_edge", send)
        self.assertTrue(any("features/messages/send_application.py" in value for value in send["evidence"]))
        self.assertIn("tests/test_messages_send_application.py", send["evidence"])
        self.assertIn("tests/test_web_message_send_routes.py", send["evidence"])
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertEqual(len(report["items"]), 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_download_and_plugin_config_routes_delegate_to_feature_owners(self):
        report = load_phase2_scope_report(include_items=True)
        items = report["items"]
        expected = {
            "download_file": (
                'nonebot_plugin_xiuxian_2/adapters/web/system.py',
                "CacheFileApplication.resolve_download",
                (
                    "nonebot_plugin_xiuxian_2/features/cache_files/application.py",
                    "nonebot_plugin_xiuxian_2/features/cache_files/repository.py",
                    "tests/test_cache_file_routes.py",
                ),
            ),
            "config_management": (
                'nonebot_plugin_xiuxian_2/adapters/web/config.py',
                "PluginConfigApplication.config_by_category",
                (
                    "nonebot_plugin_xiuxian_2/features/plugin_config/application.py",
                    "nonebot_plugin_xiuxian_2/features/plugin_config/schema.py",
                    "tests/test_plugin_config_owner.py",
                ),
            ),
            "save_config": (
                'nonebot_plugin_xiuxian_2/adapters/web/config.py',
                "PluginConfigApplication.save_values",
                (
                    "nonebot_plugin_xiuxian_2/features/plugin_config/application.py",
                    "nonebot_plugin_xiuxian_2/infrastructure/config/literal.py",
                    "nonebot_plugin_xiuxian_2/infrastructure/filesystem/game_resources.py",
                    "tests/test_plugin_config_owner.py",
                ),
            ),
        }

        for function, (source, owner, evidence_paths) in expected.items():
            with self.subTest(route=function):
                item = next(
                    item for item in items
                    if item.get("source", {}).get("function") == function
                )
                location = f"{source}:{_handler_line(source, function)}"
                graph = " ".join(item["call_graph"])
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"{location} {function} ->", graph)
                self.assertIn(owner, graph)
                self.assertIn(location, item["evidence"])
                for evidence_path in evidence_paths:
                    self.assertTrue(
                        any(value.startswith(evidence_path) for value in item["evidence"]),
                        evidence_path,
                    )

        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_upload_image_route_has_source_bound_qq_upload_owner(self):
        report = load_phase2_scope_report(include_items=True)
        source = 'nonebot_plugin_xiuxian_2/adapters/web/system.py'
        owner = "nonebot_plugin_xiuxian_2/features/qq_image_upload/application.py"
        route_tests = "tests/test_web_upload_image_route.py"
        item = next(
            item for item in report["items"]
            if _current_web_source(item.get("source", {}).get("file", "")) == source
            and item.get("source", {}).get("function") == "upload_api_image"
        )
        location = f"{source}:{_handler_line(source, 'upload_api_image')}"
        graph = " ".join(item["call_graph"])

        self.assertEqual(item["status"], "已迁移")
        self.assertNotIn("unknown_edge", item)
        self.assertIn(f"{location} upload_api_image ->", graph)
        self.assertIn("QqImageUploadApplication.select_qq_bot", graph)
        self.assertIn("QqImageUploadApplication.upload_image", graph)
        self.assertIn("MessageSegment.upload_image_and_get_url", graph)
        self.assertIn("file.read()", graph)
        self.assertIn(location, item["evidence"])
        self.assertTrue(any(value.startswith(owner) for value in item["evidence"]))
        self.assertTrue(any(value.startswith(route_tests) for value in item["evidence"]))
        self.assertTrue(any("core.py:241-242,275-310,321-382" in value for value in item["evidence"]))
        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertEqual(len(report["items"]), 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_scheduler_admin_routes_have_application_owner_and_global_web_security(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        root = Path(__file__).resolve().parents[1]
        source = 'nonebot_plugin_xiuxian_2/adapters/web/scheduler.py'
        source_text = (root / source).read_text(encoding="utf-8")
        source_tree = ast.parse(source_text)
        application = "nonebot_plugin_xiuxian_2/features/scheduler/application.py"
        runtime = "nonebot_plugin_xiuxian_2/features/scheduler/runtime.py"
        manager = "nonebot_plugin_xiuxian_2/features/scheduler/apscheduler_manager.py"
        legacy_manager = 'nonebot_plugin_xiuxian_2/features/scheduler/job_manager.py'
        route_tests = "tests/test_web_scheduler_routes.py"
        expected = {
            "api_scheduler_jobs": (
                "list_jobs",
                'route:GET:/api/scheduler/jobs:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:api_scheduler_jobs',
                f"{route_tests}:80-104",
            ),
            "api_scheduler_job_enabled": (
                "set_enabled",
                'route:POST:/api/scheduler/jobs/<job_id>/enabled:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:api_scheduler_job_enabled',
                f"{route_tests}:107-142",
            ),
            "api_scheduler_job_run": (
                "queue_manual_run",
                'route:POST:/api/scheduler/jobs/<job_id>/run:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:api_scheduler_job_run',
                f"{route_tests}:166-198",
            ),
            "api_scheduler_job_schedule": (
                "reschedule",
                'route:POST:/api/scheduler/jobs/<job_id>/schedule:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:api_scheduler_job_schedule',
                f"{route_tests}:145-163",
            ),
            "api_scheduler_run": (
                "get_run",
                'route:GET:/api/scheduler/runs/<run_id>:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:api_scheduler_run',
                f"{route_tests}:166-198",
            ),
        }
        for function, (method, item_id, test_evidence) in expected.items():
            item = items[item_id]
            handler = next(
                node
                for node in source_tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
            )
            handler_source = ast.get_source_segment(source_text, handler) or ""
            location = f"{source}:{_handler_line(source, function)}"
            graph = " ".join(item["call_graph"])
            with self.subTest(route=function):
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn(f"scheduler_admin_application.{method}", handler_source)
                self.assertIn(f"{location} {function} ->", graph)
                self.assertIn(f"SchedulerAdminApplication.{method}", graph)
                self.assertIn("JobManager.", graph)
                self.assertIn(location, item["evidence"])
                self.assertTrue(any(value.startswith(application + ":") for value in item["evidence"]))
                self.assertTrue(any(value.startswith(runtime + ":") for value in item["evidence"]))
                self.assertTrue(any(value.startswith(manager + ":") for value in item["evidence"]))
                self.assertTrue(any(value.startswith(legacy_manager + ":") for value in item["evidence"]))
                self.assertIn(test_evidence, item["evidence"])
                self.assertTrue(any("access.py:67-72" in value for value in item["evidence"]))
                self.assertTrue(any("core.py:275-310,329-382" in value for value in item["evidence"]))
                self.assertNotIn("/api/v1/scheduler", item["entry"])

        access_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/access.py').read_text(
            encoding="utf-8"
        )
        core_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/core.py').read_text(
            encoding="utf-8"
        )
        self.assertIn('"scheduler_management": WebPermission.SCHEDULER', access_source)
        for endpoint in (
            "api_scheduler_jobs",
            "api_scheduler_job_enabled",
            "api_scheduler_job_schedule",
            "api_scheduler_job_run",
            "api_scheduler_run",
        ):
            self.assertIn(f'"{endpoint}": WebPermission.SCHEDULER', access_source)
        self.assertIn("@app.before_request", core_source)
        self.assertIn("authorization_error = _authorization_error()", core_source)
        self.assertIn("csrf_error = _validate_csrf_token()", core_source)
        legacy_manager_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/scheduler/job_manager.py'
        ).read_text(encoding="utf-8")
        manager_source = (
            root / "nonebot_plugin_xiuxian_2/features/scheduler/apscheduler_manager.py"
        ).read_text(encoding="utf-8")
        self.assertIn("from .apscheduler_manager import", legacy_manager_source)
        self.assertIn("class SchedulerJobManager:", manager_source)

        page = items[
            'route:GET:/scheduler:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/scheduler.py:scheduler_management'
        ]
        page_handler = next(
            node
            for node in source_tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "scheduler_management"
        )
        page_source = ast.get_source_segment(source_text, page_handler) or ""
        page_location = f"{source}:{_handler_line(source, 'scheduler_management')}"
        self.assertEqual(page["status"], "允许保留的兼容路径")
        self.assertNotIn("unknown_edge", page)
        self.assertIn('render_template("scheduler.html")', page_source)
        self.assertIn(f"{page_location} scheduler_management -> render_template(scheduler.html)", " ".join(page["call_graph"]))
        self.assertIn('nonebot_plugin_xiuxian_2/adapters/web/panel_templates/scheduler.html', page["evidence"])

        self.assertEqual(
            report["status_counts"],
            {"不可达": 21, "允许保留的兼容路径": 139, "受阻": 0, "已迁移": 331},
        )
        self.assertEqual(report["path_count"], 491)
        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_sticker_routes_and_send_resolution_share_sticker_application_owner(self):
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        root = Path(__file__).resolve().parents[1]
        source = 'nonebot_plugin_xiuxian_2/adapters/web/stickers.py'
        source_text = (root / source).read_text(encoding="utf-8")
        source_tree = ast.parse(source_text)
        application = "nonebot_plugin_xiuxian_2/features/stickers/application.py"
        repository = "nonebot_plugin_xiuxian_2/features/stickers/repository.py"
        owner_test = "tests/test_stickers_sticker_application.py"
        expected = {
            "api_messages_stickers": (
                'route:GET:/api/messages/stickers:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/stickers.py:api_messages_stickers',
                "catalog",
                "force_refresh=refresh",
            ),
            "api_messages_stickers_file": (
                'route:GET:/api/messages/stickers/file/<pack_id>/<path:filename>:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/stickers.py:api_messages_stickers_file',
                "resolve_file",
                "filename",
            ),
            "api_messages_stickers_install": (
                'route:POST:/api/messages/stickers/install:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/stickers.py:api_messages_stickers_install',
                "start_install",
                "pack_id",
            ),
            "api_messages_stickers_install_status": (
                'route:GET:/api/messages/stickers/install/<job_id>:nonebot_plugin_xiuxian_2/xiuxian/xiuxian_web/stickers.py:api_messages_stickers_install_status',
                "install_status",
                "job_id",
            ),
        }
        for function, (item_id, method, arguments) in expected.items():
            item = items[item_id]
            line = _handler_line(source, function)
            location = f"{source}:{line}"
            graph = " ".join(item["call_graph"])
            handler = next(
                node
                for node in source_tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
            )
            handler_source = ast.get_source_segment(source_text, handler) or ""
            with self.subTest(route=function):
                self.assertEqual(item["status"], "已迁移")
                self.assertNotIn("unknown_edge", item)
                self.assertIn("sticker_application", handler_source)
                self.assertIn(f"sticker_application.{method}", handler_source)
                self.assertIn(arguments, handler_source)
                self.assertIn(f"{location} {function} ->", graph)
                self.assertIn(f"StickerApplication.{method}", graph)
                self.assertIn("_require_admin", handler_source)
                self.assertIn(location, item["evidence"])
                self.assertTrue(any(value.startswith(application + ":") for value in item["evidence"]))
                if method != "install_status":
                    self.assertTrue(any(value.startswith(repository + ":") for value in item["evidence"]))
                self.assertIn("tests/test_web_stickers_routes.py", item["evidence"])
                self.assertIn(owner_test, item["evidence"])
                self.assertNotIn("downstream state effect not closed", graph)

        messages_source = 'nonebot_plugin_xiuxian_2/adapters/web/messages.py'
        messages_text = (root / messages_source).read_text(encoding="utf-8")
        send_handler = next(
            node
            for node in ast.parse(messages_text).body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "api_messages_send"
        )
        send_handler_source = ast.get_source_segment(messages_text, send_handler) or ""
        self.assertIn("_message_send_application().send", send_handler_source)
        self.assertNotIn("delivery_service.send", send_handler_source)
        self.assertNotIn("from .stickers import resolve_sticker_path", messages_text)
        self.assertIn("sticker_application", messages_text)
        send_application = (
            root / "nonebot_plugin_xiuxian_2/features/messages/send_application.py"
        ).read_text(encoding="utf-8")
        self.assertIn("self._sticker_application.resolve_sticker_path(sticker_token)", send_application)
        self.assertIn("await self._transport.send", send_application)

        self.assertTrue(report["frozen_membership_valid"])
        self.assertEqual(report["integrity_errors"], [])

    def test_check_cli_returns_nonzero_for_incomplete_frozen_scope(self):
        report = {
            "scope_id": "test-scope",
            "ready": False,
            "path_count": 1,
            "blocked_count": 1,
            "frozen_membership_valid": True,
            "integrity_errors": [],
            "source_inventory_drift_notice": None,
        }
        output = io.StringIO()
        with patch("scripts.phase2_legacy_path_gate.load_phase2_scope_report", return_value=report):
            with redirect_stdout(output), redirect_stderr(io.StringIO()):
                status = main(["--check"])

        self.assertEqual(status, 1)
        self.assertIn("blocked=1 frozen_membership_valid=True", output.getvalue())


if __name__ == "__main__":
    unittest.main()

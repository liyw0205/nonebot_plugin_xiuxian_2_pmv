"""Tests for 修仙绑定QQ号 identity binding, avatar verification and multi-ID merge."""

from __future__ import annotations

import io
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import nonebot

nonebot.init()

from PIL import Image

from nonebot_plugin_xiuxian_2.features.info.migrations import apply_qq_identity_binding_game
from nonebot_plugin_xiuxian_2.features.info.qq_identity_service import (
    QqIdentityService,
    _PENDING_CHOICES,
    _runtime_cache,
    resolve_bound_active_id,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.infrastructure.database.qq_identity_binding import (
    QqIdentityBindingStore,
    fetch_avatar_signature,
    parse_qq_number,
    qq_number_avatar_url,
    qq_openid_avatar_url,
    verify_avatar_match,
)
from nonebot_plugin_xiuxian_2.features.admin.migrations import (
    apply_admin_id_swap_operations,
    apply_admin_id_swap_receipts,
    apply_admin_id_update_operations,
    apply_admin_id_update_step_receipts,
)


APPID_A = "102569432"
APPID_B = "199999999"
OPENID_1 = "F6EF09E32E829CA7DFEF72B3052485F5"
QQ_1 = "2650115317"


def _png_bytes(color: tuple[int, int, int]) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (64, 64), color).save(buf, format="PNG")
    return buf.getvalue()


class _FakeResponse:
    def __init__(self, content: bytes, last_modified: str, x_info: str = "real data") -> None:
        self.status_code = 200
        self.content = content
        self.headers = {"Last-Modified": last_modified, "X-Info": x_info}

    def iter_content(self, chunk_size=65536):
        yield self.content


class QqIdentityBindingTests(unittest.TestCase):
    def setUp(self) -> None:
        _PENDING_CHOICES.clear()
        self.addCleanup(_PENDING_CHOICES.clear)
        _runtime_cache["ts"] = 0.0
        _runtime_cache["map"] = {}
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.databases = {
            "game_db": self.root / "game.db",
            "player_db": self.root / "player.db",
            "impart_db": self.root / "impart.db",
            "trade_db": self.root / "trade.db",
        }
        for key, db in self.databases.items():
            with DatabaseUnitOfWork(db, immediate=True) as uow:
                OperationLedger().ensure_schema(uow)
                OutboxStore().ensure_schema(uow)
                apply_admin_id_swap_receipts(uow)
                apply_admin_id_swap_operations(uow)
                apply_admin_id_update_step_receipts(uow)
                apply_admin_id_update_operations(uow)
                if key == "game_db":
                    apply_qq_identity_binding_game(uow)
                    uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, user_name TEXT, level TEXT, exp INTEGER, stone INTEGER)")
                    uow.execute("CREATE TABLE extra_user(user_id TEXT PRIMARY KEY, note TEXT)")
                else:
                    uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, item TEXT)")
                    uow.execute("INSERT INTO user_xiuxian VALUES('seed','x')")
        self.players_dir = self.root / "players"
        self.players_dir.mkdir(exist_ok=True)
        self.store = QqIdentityBindingStore(self.databases["game_db"])

    def _add_profile(self, uid: str, name: str = "道友", level: str = "筑基", stone: int = 100) -> None:
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as uow:
            uow.execute(
                "INSERT OR REPLACE INTO user_xiuxian(user_id,user_name,level,exp,stone) VALUES(?,?,?,?,?)",
                (uid, name, level, 500, stone),
            )

    def _probes(self, color=(10, 20, 30), lm="Sat, 31 Oct 2026 15:51:00 GMT"):
        raw = _png_bytes(color)
        return lambda url, **kw: _FakeResponse(raw, lm)

    def _service(self, fetcher=None, migrator=None):
        # Point runtime cache resolution at this isolated game.db too.
        self._patch_paths = patch(
            "nonebot_plugin_xiuxian_2.features.info.qq_identity_service.get_paths",
            return_value=type("P", (), {"game_db": self.databases["game_db"]})(),
        )
        self._patch_paths.start()
        self.addCleanup(self._patch_paths.stop)
        return QqIdentityService(
            databases=self.databases,
            players_dir=self.players_dir,
            avatar_fetcher=fetcher or (lambda url, **kw: fetch_avatar_signature(url, get=self._probes())),
            id_migrator_factory=migrator,
        )

    def test_parse_qq_and_urls(self) -> None:
        self.assertEqual(parse_qq_number(" 2650115317 "), QQ_1)
        self.assertIsNone(parse_qq_number("abc"))
        self.assertIsNone(parse_qq_number("123"))
        self.assertIn(f"/{APPID_A}/{OPENID_1}/", qq_openid_avatar_url(APPID_A, OPENID_1))
        self.assertIn(f"nk={QQ_1}", qq_number_avatar_url(QQ_1))

    def test_verify_avatar_three_rules_and_default_rejection(self) -> None:
        same_a = {"ok": True, "md5": "same", "last_modified_ts": 100, "is_default": False, "_pixels": b"\x01\x02\x03"}
        same_b = {"ok": True, "md5": "same", "last_modified_ts": 999, "is_default": False, "_pixels": b"\x09\x09\x09"}
        self.assertTrue(verify_avatar_match(same_a, same_b)[0])

        # Different raw MD5 but identical Last-Modified timestamp.
        lm_a = {"ok": True, "md5": "a", "last_modified_ts": 12345, "is_default": False, "_pixels": b"\x00"}
        lm_b = {"ok": True, "md5": "b", "last_modified_ts": 12345, "is_default": False, "_pixels": b"\xff"}
        self.assertTrue(verify_avatar_match(lm_a, lm_b)[0])

        # Different MD5 and Last-Modified but nearly identical decoded pixels.
        px_a = bytes([100] * 200)
        px_b = bytes([101] * 200)
        pa = {"ok": True, "md5": "a", "last_modified_ts": 100, "is_default": False, "_pixels": px_a}
        pb = {"ok": True, "md5": "b", "last_modified_ts": 999, "is_default": False, "_pixels": px_b}
        self.assertTrue(verify_avatar_match(pa, pb)[0])

        # 1990 Last-Modified default avatar must be rejected.
        dflt = fetch_avatar_signature("https://example/default", get=lambda u, **kw: _FakeResponse(_png_bytes((1, 2, 3)), "Mon, 01 Jan 1990 00:00:00 GMT", "notexist:-1208"))
        self.assertTrue(dflt["is_default"])
        ok, reason = verify_avatar_match(dflt, dflt)
        self.assertFalse(ok)
        self.assertIn("默认", reason)

    def test_unbound_uses_current_id_and_bound_maps_only_same_appid(self) -> None:
        # No binding yet -> resolve returns None (gameplay keeps raw openid).
        self.assertIsNone(resolve_bound_active_id(APPID_A, OPENID_1))
        ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument="")
        self.assertTrue(ok)
        self.assertIn("未绑定", text)

        # Bind with matching avatar and no pre-existing profiles.
        ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok, text)
        self.assertIn("绑定成功", text)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        # Different official bot appid must NOT inherit this binding.
        self.assertIsNone(resolve_bound_active_id(APPID_B, OPENID_1))

    def test_only_openid_profile_is_migrated_to_qq_id(self) -> None:
        self._add_profile(OPENID_1, name="旧身", level="金丹", stone=888)
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as uow:
            uow.execute("INSERT INTO user_xiuxian VALUES(?,?)", (OPENID_1, "item"))
        ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok, text)
        with DatabaseUnitOfWork(self.databases["game_db"], read_only=True) as uow:
            row = uow.query_one("SELECT level,stone FROM user_xiuxian WHERE user_id=?", (QQ_1,))
        self.assertIsNotNone(row)
        self.assertEqual(row["stone"], 888)
        self.assertIsNone(self._service().inspector.profile_summary(OPENID_1))


    def test_only_openid_profile_with_residual_qq_rows_and_dir_migrates_cleanly(self) -> None:
        self._add_profile(OPENID_1, name="旧身", level="合体", stone=4321)
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as uow:
            uow.execute("CREATE TABLE bank_accounts(user_id TEXT PRIMARY KEY, saved_stone INTEGER)")
            uow.execute("INSERT INTO bank_accounts VALUES(?,0)", (QQ_1,))
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as uow:
            uow.execute("INSERT INTO user_xiuxian VALUES(?,?)", (QQ_1, "残留"))
        # Remove QQ from player_db user_xiuxian (should NOT count as profile, but let's only test non-profile tables)
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as uow:
            uow.execute("DELETE FROM user_xiuxian WHERE user_id=?", (QQ_1,))
            uow.execute("CREATE TABLE bankinfo(user_id TEXT PRIMARY KEY, savestone INTEGER)")
            uow.execute("INSERT INTO bankinfo VALUES(?,0)", (QQ_1,))
        old_dir = self.players_dir / QQ_1
        old_dir.mkdir(parents=True, exist_ok=True)
        (old_dir / "bankinfo.json").write_text('{"savestone":0}', encoding="utf-8")

        # Ensure target QQ is truly seen as non-profile by inspector (user_xiuxian only in game.db).
        assert self.inspector_profile(QQ_1) is None
        ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok, text)
        self.assertIn("绑定成功", text)
        self.assertFalse(old_dir.exists(), "old residual directory must be archived")
        archived = list((self.root / "qq_bind_archived_dirs").glob(f"{QQ_1}_*/bankinfo.json"))
        self.assertEqual(len(archived), 1)
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as uow:
            self.assertIsNone(uow.query_one("SELECT * FROM bankinfo WHERE user_id=?", (QQ_1,)))
        with DatabaseUnitOfWork(self.databases["game_db"], read_only=True) as uow:
            self.assertIsNone(uow.query_one("SELECT * FROM bank_accounts WHERE user_id=?", (QQ_1,)))
            self.assertEqual(uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (QQ_1,))["stone"], 4321)

    def inspector_profile(self, uid: str):
        from nonebot_plugin_xiuxian_2.features.info.qq_identity_service import PlayerDataInspector
        return PlayerDataInspector(self.databases).profile_summary(uid)


    def test_retry_after_previous_rejected_ledger_row_still_succeeds(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.database import OperationLedger
        from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
        self._add_profile(OPENID_1, name="旧身", level="筑基", stone=999)
        # Seed a rejected ledger row for the canonical operation_id (left by a prior failed attempt).
        op_id = f"qq-bind-migrate:{APPID_A}:{OPENID_1}:{QQ_1}"
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as uow:
            ledger = OperationLedger()
            ledger.begin(uow, op_id, "admin.id-update", {"old_id": OPENID_1, "new_id": QQ_1})
            ledger.finish(uow, OperationOutcome.rejected(op_id, "admin.id-update", "新 ID 已存在或其玩家目录已占用，禁止覆盖。", code="user_id_conflict", data={"status": "rejected"}, audit_category="admin"))
        ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok, text)
        self.assertIsNotNone(self._service().inspector.profile_summary(QQ_1))
        self.assertIsNone(self._service().inspector.profile_summary(OPENID_1))

    def test_avatar_binding_migration_keeps_avatar_active_and_switch_back(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks
        from nonebot_plugin_xiuxian_2.features.info.avatar_application import PlayerAvatarApplication
        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_avatar_identity_player, apply_avatar_initialization_player

        avatar_id = "AVATAR_987654"
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as uow:
            apply_avatar_identity_player(uow)
            apply_avatar_initialization_player(uow)
            uow.execute(
                "INSERT INTO avatar(user_id,main_id,avatar_id,active_id,create_time) "
                "VALUES(?,?,?,?,?)",
                (OPENID_1, OPENID_1, avatar_id, avatar_id, "2026-12-01 00:00:00"),
            )
            # Shared group_id row in player_db referencing group ID equal to OPENID_1-like string? Use real group id.
            uow.execute("CREATE TABLE teams(user_id TEXT PRIMARY KEY, group_id TEXT, main_id TEXT)")
            uow.execute("INSERT INTO teams VALUES(?,?,?)", (OPENID_1, "GROUP_SHARED_1", OPENID_1))
            uow.execute("INSERT INTO teams VALUES(?,?,?)", ("OTHER_USER", OPENID_1, None))

        self._add_profile(OPENID_1, name="本体")
        self._add_profile(avatar_id, name="化身")
        (self.players_dir / OPENID_1).mkdir(parents=True, exist_ok=True)
        (self.players_dir / OPENID_1 / "a.json").write_text("{}", encoding="utf-8")
        (self.players_dir / avatar_id).mkdir(parents=True, exist_ok=True)

        app = PlayerAvatarApplication(self.databases["player_db"])
        player_checks.configure_player_avatar_application(app)
        self.addCleanup(player_checks.configure_player_avatar_application, None)

        from nonebot.adapters.qq.event import GroupAtMessageCreateEvent
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import (
            _apply_qq_identity_binding_mapping,
            patch_event_inplace,
        )

        with patch.object(player_checks, "get_user_profile", side_effect=lambda uid, **kw: (
            {"user_id": uid, "user_name": "x"} if self.inspector_profile(uid) else None
        )), patch("nonebot_plugin_xiuxian_2.adapters.nonebot.player_checks.get_impersonating_target", return_value=None), patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.blackhouse.is_users_blackhoused", return_value={}
        ):
            event = GroupAtMessageCreateEvent.model_construct(
                id="msg-avatar-1",
                content="我的ID",
                author=SimpleNamespace(member_openid=OPENID_1, id=OPENID_1, user_openid=OPENID_1, username="tester"),
                group_openid="group-openid-1",
                group_id="group-openid-1",
                timestamp="2027-01-01T12:00:00+08:00",
            )
            bot = SimpleNamespace(self_id=APPID_A)
            event = patch_event_inplace(event, bot)

            ok, text = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
            self.assertTrue(ok, text)
            # New message ingress after binding maps openid -> QQ_1.
            mapped_event = patch_event_inplace(event, bot)
            self.assertEqual(mapped_event.get_user_id(), QQ_1)

            # Active avatar ID must remain unchanged after migration.
            with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as uow:
                row = uow.query_one("SELECT * FROM avatar WHERE user_id=?", (QQ_1,))
            self.assertIsNotNone(row)
            self.assertEqual(str(row["main_id"]), QQ_1)
            self.assertEqual(str(row["avatar_id"]), avatar_id)
            self.assertEqual(str(row["active_id"]), avatar_id)
            status = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument="")[1]
            self.assertIn(avatar_id, status)
            self.assertIn("化身", status)

            is_user, user_info, msg = player_checks.check_user(mapped_event)
            self.assertTrue(is_user, msg)
            self.assertEqual(user_info["user_id"], avatar_id)

            # 身外化身 本体 restores active_id to main QQ.
            result = app.restore_active(operation_id="switch-back-1", user_id=QQ_1)
            self.assertTrue(result.ok)
            is_user2, user_info2, msg2 = player_checks.check_user(mapped_event)
            self.assertTrue(is_user2, msg2)
            self.assertEqual(user_info2["user_id"], QQ_1)

            # Shared group_id rows of other players must not be deleted by residual cleanup.
            with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as uow:
                other_row = uow.query_one("SELECT * FROM teams WHERE user_id='OTHER_USER'")
                self.assertIsNotNone(other_row)
                self.assertEqual(other_row["group_id"], OPENID_1)

    def test_migration_resumes_after_game_commit_before_binding(self) -> None:
        from nonebot_plugin_xiuxian_2.features.admin.id_update_repository import AdminIdUpdateSqlRepository

        self._add_profile(OPENID_1, "旧身", stone=234)
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("INSERT INTO user_xiuxian VALUES(?, '随身物品')", (OPENID_1,))
        (self.players_dir / OPENID_1).mkdir()
        (self.players_dir / OPENID_1 / "save").write_text("原存档", encoding="utf-8")
        args = dict(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        with patch.object(AdminIdUpdateSqlRepository, "_after_database_step", side_effect=OSError("stop")):
            ok, msg = self._service().handle(**args)
        self.assertFalse(ok, msg)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertIsNone(self.inspector_profile(OPENID_1))
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 234)
        self.assertTrue((self.players_dir / OPENID_1).is_dir())
        _PENDING_CHOICES.clear()
        ok, msg = self._service().handle(**args)
        self.assertTrue(ok, msg)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        self.assertEqual((self.players_dir / QQ_1 / "save").read_text(encoding="utf-8"), "原存档")
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as player:
            self.assertEqual(player.query_one("SELECT item FROM user_xiuxian WHERE user_id=?", (QQ_1,))["item"], "随身物品")

    def test_migration_retries_only_blocked_admin_step_after_cleanup_commit(self) -> None:
        from nonebot_plugin_xiuxian_2.features.admin.id_update_repository import AdminIdUpdateSqlRepository

        self._add_profile(OPENID_1, "旧身", stone=234)
        self._add_profile("OTHER", "其他玩家", stone=678)
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as game:
            game.execute("INSERT INTO extra_user VALUES(?, '旧残留')", (QQ_1,))
        (self.players_dir / QQ_1).mkdir()
        (self.players_dir / QQ_1 / "save").write_text("旧残留", encoding="utf-8")
        (self.players_dir / OPENID_1).mkdir()
        (self.players_dir / OPENID_1 / "save").write_text("原存档", encoding="utf-8")
        args = dict(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)

        def interrupted():
            raise OSError("stop after cleanup")

        service = self._service(migrator=interrupted)
        self.assertFalse(service.handle(**args)[0])
        plan = service.inspector.pending(APPID_A, OPENID_1)
        with DatabaseUnitOfWork(self.databases["game_db"], read_only=True) as game:
            self.assertIsNone(game.query_one("SELECT * FROM extra_user WHERE user_id=?", (QQ_1,)))
            self.assertEqual(OperationLedger().get(game, plan["op"], "info.qq-binding.game_db").status, "applied")

        # Simulate a competing job and the terminal rejection left by an older binder.
        admin = AdminIdUpdateSqlRepository(self.databases, self.players_dir)
        with patch.object(admin, "_after_database_step", side_effect=OSError("stop other job")):
            self.assertEqual(admin.update("other-job", "OTHER", "MOVED").code, "needs_reconcile")
        blocked = admin.update(plan["op"], OPENID_1, QQ_1)
        self.assertEqual((blocked.status, blocked.code), ("rejected", "reconcile_pending"))
        _PENDING_CHOICES.clear()
        self.assertFalse(self._service().handle(**args)[0])
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertTrue(admin.update("other-job", "OTHER", "MOVED").ok)

        # Interrupt the new attempt too. Its own partial migration must resume in place.
        with patch.object(AdminIdUpdateSqlRepository, "_after_database_step", side_effect=OSError("stop retry")):
            self.assertFalse(self._service().handle(**args)[0])
        self.assertIsNone(self.inspector_profile(OPENID_1))
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        ok, message = self._service().handle(**args)
        self.assertTrue(ok, message)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 234)
        self.assertEqual(self.inspector_profile("MOVED")["stone"], 678)
        self.assertEqual((self.players_dir / QQ_1 / "save").read_text(encoding="utf-8"), "原存档")
        archived = list((self.root / "qq_bind_archived_dirs").glob(f"{QQ_1}_*/save"))
        self.assertEqual([p.read_text(encoding="utf-8") for p in archived], ["旧残留"])
        with DatabaseUnitOfWork(self.databases["game_db"], read_only=True) as game:
            ledger = OperationLedger()
            self.assertEqual(ledger.get(game, plan["op"], "admin.id-update").outcome().code, "reconcile_pending")
            self.assertEqual(ledger.get(game, plan["op"], "info.qq-binding").status, "applied")
            self.assertEqual(game.query_one("SELECT count(*) AS n FROM operation_audit "
                                            "WHERE action='info.qq-binding.game_db'")["n"], 1)
            self.assertEqual(game.query_one("SELECT count(*) AS n FROM operation_ledger "
                                            "WHERE action='admin.id-update' AND status='rejected'")["n"], 1)

    def test_migration_conflict_never_recleans_a_new_qq_profile(self) -> None:
        self._add_profile(OPENID_1, "旧身", stone=123)
        def register_new_qq(operation_id, old_id, new_id):
            self._add_profile(new_id, "新注册", stone=987)
            return SimpleNamespace(ok=False, code="user_id_conflict", message="ID已占用")

        service = self._service(migrator=lambda: SimpleNamespace(update=register_new_qq))
        args = dict(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        ok, msg = service.handle(**args)
        self.assertFalse(ok, msg)
        self.assertIn("占用", msg)
        self.assertFalse(self._service().handle(**args)[0])
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 987)
        self.assertEqual(self.inspector_profile(OPENID_1)["stone"], 123)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))

    def test_pending_map_battle_prevents_migration_and_preserves_plan(self) -> None:
        self._add_profile(OPENID_1, "旧身", stone=123)
        snapshot = '{"status":"planned","task_id":"frozen-battle"}'
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("CREATE TABLE map_combat_settlement(user_id TEXT PRIMARY KEY,snapshot TEXT)")
            # Reading unrelated snapshots would trigger a UTF-8 decoding failure.
            player.execute("INSERT INTO map_combat_settlement VALUES('OTHER', CAST(X'FF' AS TEXT))")
            player.execute("INSERT INTO map_combat_settlement VALUES(?,?)", (OPENID_1, snapshot))
        ok, msg = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertFalse(ok, msg)
        self.assertIn("地图", msg)
        self.assertIsNone(self.inspector_profile(QQ_1))
        self.assertEqual(self.inspector_profile(OPENID_1)["stone"], 123)
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as player:
            self.assertEqual(player.query_one("SELECT snapshot FROM map_combat_settlement WHERE user_id=?",
                                              (OPENID_1,))["snapshot"], snapshot)

    def test_map_query_error_stops_binding_without_cleaning_target(self) -> None:
        self._add_profile(OPENID_1, "旧身", stone=123)
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("CREATE TABLE map_combat_settlement(user_id TEXT PRIMARY KEY, broken TEXT)")
            player.execute("INSERT INTO map_combat_settlement VALUES(?, '待核对')", (QQ_1,))
        ok, message = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertFalse(ok, message)
        self.assertIn("定位号", message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertEqual(self.inspector_profile(OPENID_1)["stone"], 123)
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as player:
            self.assertEqual(player.query_one("SELECT broken FROM map_combat_settlement WHERE user_id=?",
                                              (QQ_1,))["broken"], "待核对")

    def test_confirmation_rechecks_map_battles_for_discarded_profile_and_avatar(self) -> None:
        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_avatar_identity_player

        avatar = "AVATAR_PENDING"
        self._add_profile(avatar, "化身")
        (self.players_dir / OPENID_1).mkdir()
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            apply_avatar_identity_player(player)
            player.execute("INSERT INTO avatar VALUES(?,?,?,?,?)", (OPENID_1, OPENID_1, avatar, avatar, "2026"))
            player.execute("CREATE TABLE map_combat_settlement(user_id TEXT PRIMARY KEY,snapshot TEXT)")
            player.execute("INSERT INTO map_combat_settlement VALUES('OTHER', 'unrelated')")
        service = self._choose_qq()
        for uid in (OPENID_1, avatar):
            with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
                player.execute("INSERT INTO map_combat_settlement VALUES(?, 'planned')", (uid,))
            ok, message = self._confirm(service)
            self.assertFalse(ok, message)
            self.assertIn("地图", message)
            self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
            self.assertTrue((self.players_dir / OPENID_1).is_dir())
            self.assertIsNotNone(self.inspector_profile(OPENID_1))
            self.assertIsNotNone(self.inspector_profile(avatar))
            with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
                self.assertEqual(player.query_one("SELECT snapshot FROM map_combat_settlement WHERE user_id=?",
                                                  (uid,))["snapshot"], "planned")
                player.execute("UPDATE map_combat_settlement SET snapshot='' WHERE user_id=?", (uid,))
        ok, message = self._confirm(service)
        self.assertTrue(ok, message)
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 888)

    def test_delete_discarded_profile_cleans_orphan_avatars_and_unbinds_partner(self) -> None:
        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_avatar_identity_player

        avatar_id = "AVATAR_DROP_001"
        other_user = "OTHER_PARTNER"
        shared_group = "88888888"
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as uow:
            apply_avatar_identity_player(uow)
            uow.execute(
                "INSERT INTO avatar(user_id,main_id,avatar_id,active_id,create_time) VALUES(?,?,?,?,?)",
                (OPENID_1, OPENID_1, avatar_id, avatar_id, "2026-12-01"),
            )
            uow.execute("CREATE TABLE partner(user_id TEXT PRIMARY KEY, partner_id TEXT, bind_time TEXT, affection INTEGER DEFAULT 0)")
            uow.execute("INSERT INTO partner VALUES(?,?,?,?)", (OPENID_1, other_user, "2026-12-01", 10))
            uow.execute("INSERT INTO partner VALUES(?,?,?,?)", (other_user, OPENID_1, "2026-12-01", 20))
            # Partner with avatar_id as well.
            uow.execute("INSERT INTO partner VALUES(?,?,?,?)", ("THIRD_USER", avatar_id, "2026-12-01", 5))
            uow.execute("CREATE TABLE teams(user_id TEXT PRIMARY KEY, group_id TEXT)")
            uow.execute("INSERT INTO teams VALUES(?,?)", (other_user, shared_group))
            uow.execute("INSERT INTO user_xiuxian VALUES(?,?)", (avatar_id, "av-item"))

        self._add_profile(OPENID_1, name="弃用旧号")
        self._add_profile(avatar_id, name="弃用化身")
        self._add_profile(other_user, name="保留道侣")
        (self.players_dir / OPENID_1).mkdir(parents=True, exist_ok=True)
        (self.players_dir / avatar_id).mkdir(parents=True, exist_ok=True)
        (self.players_dir / other_user).mkdir(parents=True, exist_ok=True)

        svc = self._service()
        svc.inspector.delete_player_profile(OPENID_1, protected_ids=(QQ_1,))

        self.assertIsNone(self.inspector_profile(OPENID_1))
        self.assertIsNone(self.inspector_profile(avatar_id))
        self.assertIsNotNone(self.inspector_profile(other_user))
        self.assertFalse((self.players_dir / OPENID_1).exists())
        self.assertFalse((self.players_dir / avatar_id).exists())
        self.assertTrue((self.players_dir / other_user).is_dir())

        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as uow:
            partner_other = uow.query_one("SELECT * FROM partner WHERE user_id=?", (other_user,))
            self.assertIsNotNone(partner_other, "对方 partner 行严禁被整行删除")
            self.assertIsNone(partner_other["partner_id"])
            partner_third = uow.query_one("SELECT * FROM partner WHERE user_id=?", ("THIRD_USER",))
            self.assertIsNone(partner_third["partner_id"])
            avatar_row = uow.query_one("SELECT * FROM avatar WHERE user_id=?", (OPENID_1,))
            self.assertIsNone(avatar_row)
            # Other player's team/group rows untouched.
            self.assertIsNotNone(uow.query_one("SELECT * FROM teams WHERE group_id=?", (shared_group,)))
            self.assertIsNone(uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (avatar_id,)))

    def _choose_qq(self):
        self._add_profile(OPENID_1, name="旧号")
        self._add_profile(QQ_1, name="保留号", stone=888)
        service = self._service()
        for argument in (QQ_1, "选择QQ"):
            ok, message = service.handle(raw_openid=OPENID_1, appid=APPID_A, argument=argument)
            self.assertTrue(ok, message)
        return service

    def test_interrupted_cleanup_resumes_after_trade_delete_failure(self) -> None:
        for key in ("player_db", "trade_db"):
            with DatabaseUnitOfWork(self.databases[key], immediate=True) as uow:
                uow.execute("INSERT INTO user_xiuxian VALUES(?, '旧物')", (OPENID_1,))
        with DatabaseUnitOfWork(self.databases["trade_db"], immediate=True) as uow:
            uow.execute("CREATE TRIGGER stop_delete BEFORE DELETE ON user_xiuxian "
                        "BEGIN SELECT RAISE(ABORT, 'interrupted'); END")
        service = self._choose_qq()
        args = dict(raw_openid=OPENID_1, appid=APPID_A, argument=f"确认删除 {QQ_1[-6:]}")
        ok, message = service.handle(**args)
        self.assertFalse(ok, message)
        self.assertNotIn("已永久清理", message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 888)
        with DatabaseUnitOfWork(self.databases["trade_db"], immediate=True) as uow:
            uow.execute("DROP TRIGGER stop_delete")
        # Simulate restart without the in-memory prompt or the original service.
        _PENDING_CHOICES.clear()
        ok, message = self._service().handle(**args)
        self.assertTrue(ok, message)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        self.assertIsNone(self.inspector_profile(OPENID_1))
        for key in ("player_db", "trade_db"):
            with DatabaseUnitOfWork(self.databases[key], read_only=True) as uow:
                self.assertIsNone(uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (OPENID_1,)))

    def _confirm(self, service=None):
        return (service or self._service()).handle(raw_openid=OPENID_1, appid=APPID_A,
                                                   argument=f"确认删除 {QQ_1[-6:]}")

    def _reports(self):
        from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
        from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS

        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            for migration in MIGRATIONS:
                migration.apply(player)
        return BattleReportApplication(self.databases["player_db"])

    def test_binding_migrates_reports_without_inheriting_target_residue(self) -> None:
        from tests.test_battle_report_storage import play_list

        self._add_profile(OPENID_1, "原角色")
        reports = self._reports()
        ids = []
        for index, owner in enumerate((OPENID_1, QQ_1, "friend")):
            result = reports.store(operation_id=f"fight-{index}", owner_user_id=owner, gameplay="tower",
                                   nodes=play_list(), participants=(OPENID_1, QQ_1))
            self.assertTrue(result.ok, result.reason)
            ids.append(result.data["report_id"])
        ok, message = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok, message)
        self.assertEqual(reports.list_reports(OPENID_1).data["reports"], [])
        self.assertFalse(reports.read(OPENID_1, ids[0]).ok)
        self.assertEqual(reports.read(QQ_1, ids[1]).reason, "battle_report_missing")
        access = {row["report_id"]: row["access"] for row in reports.list_reports(QQ_1).data["reports"]}
        self.assertEqual(access, {ids[0]: "owner", ids[2]: "participant"})

    def test_binding_removes_discarded_reports_and_only_revokes_other_owners_grants(self) -> None:
        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_avatar_identity_player
        from tests.test_battle_report_storage import play_list

        avatar = "AVATAR_DISCARD"
        self._add_profile(avatar, "弃用化身")
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            apply_avatar_identity_player(player)
            player.execute("INSERT INTO avatar VALUES(?,?,?,?,?)", (OPENID_1, OPENID_1, avatar, avatar, "2026"))
        reports = self._reports()
        report_ids = []
        for index, owner in enumerate((OPENID_1, avatar, QQ_1)):
            result = reports.store(operation_id=f"fight-{index}", owner_user_id=owner, gameplay="tower",
                                   nodes=play_list(), participants=(OPENID_1, avatar, "friend"))
            self.assertTrue(result.ok, result.reason)
            report_ids.append(result.data["report_id"])
        kept = report_ids[-1]
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("CREATE TRIGGER stop_node_delete BEFORE DELETE ON battle_report_nodes "
                           "BEGIN SELECT RAISE(IGNORE); END")
        service = self._choose_qq()
        ok, message = self._confirm(service)
        self.assertFalse(ok, message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertTrue(reports.read(OPENID_1, kept).ok)
        self.assertTrue(reports.read(avatar, report_ids[1]).ok)
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("DROP TRIGGER stop_node_delete")
        _PENDING_CHOICES.clear()
        ok, message = self._confirm()
        self.assertTrue(ok, message)
        for uid in (OPENID_1, avatar):
            self._add_profile(uid, "复用旧ID")
            self.assertFalse(reports.read(uid, kept).ok)
            self.assertEqual(reports.list_reports(uid).data["reports"], [])
        self.assertTrue(reports.read(QQ_1, kept).ok)
        self.assertTrue(reports.read("friend", kept).ok)
        for rid in report_ids[:-1]:
            self.assertEqual(reports.read("friend", rid).reason, "battle_report_missing")
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as player:
            for table in ("battle_reports", "battle_report_nodes", "battle_report_participants",
                          "battle_report_operations"):
                rows = player.query_all(f"SELECT DISTINCT report_id FROM {table}")
                self.assertEqual([row["report_id"] for row in rows], [kept], table)
            saved = player.query_one("SELECT result_json FROM battle_report_operations")["result_json"]
            self.assertNotIn(OPENID_1, saved)
            self.assertNotIn(avatar, saved)

    def test_database_commit_failure_keeps_local_receipts_for_restart(self) -> None:
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            player.execute("INSERT INTO user_xiuxian VALUES(?, '角色物品')", (OPENID_1,))
            player.execute("CREATE TABLE hold(ref TEXT REFERENCES user_xiuxian(user_id) "
                           "DEFERRABLE INITIALLY DEFERRED)")
            player.execute("INSERT INTO hold VALUES(?)", (OPENID_1,))
        with DatabaseUnitOfWork(self.databases["trade_db"], immediate=True) as trade:
            trade.execute("INSERT INTO user_xiuxian VALUES(?, '旧物')", (OPENID_1,))
        service = self._choose_qq()
        ok, message = self._confirm(service)
        self.assertFalse(ok, message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertIsNotNone(self.inspector_profile(OPENID_1))
        with DatabaseUnitOfWork(self.databases["trade_db"], immediate=True) as trade:
            self.assertIsNone(trade.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (OPENID_1,)))
            self.assertEqual(trade.query_one("SELECT status FROM operation_ledger "
                                             "WHERE action='info.qq-binding.trade_db'")["status"], "applied")
            trade.execute("INSERT INTO user_xiuxian VALUES(?, '新物')", (OPENID_1,))
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            self.assertIsNotNone(player.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (OPENID_1,)))
            player.execute("DELETE FROM hold")
        _PENDING_CHOICES.clear()
        ok, message = self._confirm()
        self.assertTrue(ok, message)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        with DatabaseUnitOfWork(self.databases["trade_db"], read_only=True) as trade:
            self.assertEqual(trade.query_one("SELECT item FROM user_xiuxian WHERE user_id=?", (OPENID_1,))["item"], "新物")

    def test_restart_after_isolation_keeps_recreated_directory_and_original_avatar(self) -> None:
        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_avatar_identity_player

        avatar = "AVATAR_DROP"
        self._add_profile(avatar, "化身")
        with DatabaseUnitOfWork(self.databases["player_db"], immediate=True) as player:
            apply_avatar_identity_player(player)
            player.execute("INSERT INTO avatar VALUES(?,?,?,?,?)", (OPENID_1, OPENID_1, avatar, avatar, "2026"))
        self.players_dir = self.root / "alternate" / "players"
        for uid in (QQ_1, OPENID_1, avatar):
            directory = self.players_dir / uid
            directory.mkdir(parents=True)
            (directory / "save").write_text("原存档", encoding="utf-8")
        with patch("shutil.rmtree", side_effect=PermissionError("busy")):
            ok, message = self._confirm(self._choose_qq())
        self.assertFalse(ok, message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        self.assertIsNone(self.inspector_profile(avatar))
        self.assertFalse((self.players_dir / avatar).exists())
        _PENDING_CHOICES.clear()
        rebuilt = self.players_dir / OPENID_1
        rebuilt.mkdir()
        (rebuilt / "save").write_text("新存档", encoding="utf-8")
        ok, message = self._confirm()
        self.assertFalse(ok, message)
        self.assertEqual((rebuilt / "save").read_text(encoding="utf-8"), "新存档")
        rebuilt.rename(self.root / "recovered")
        ok, message = self._confirm()
        self.assertTrue(ok, message)
        self.assertEqual((self.players_dir / QQ_1 / "save").read_text(encoding="utf-8"), "原存档")
        self.assertEqual(list((self.players_dir.parent / "qq_bind_archived_dirs").iterdir()), [])

    def test_final_binding_failure_resumes_without_deleting_new_rows(self) -> None:
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as game:
            game.execute("CREATE TRIGGER block_switch BEFORE INSERT ON qq_identity_bindings "
                         "BEGIN SELECT RAISE(IGNORE); END")
        ok, message = self._confirm(self._choose_qq())
        self.assertFalse(ok, message)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))
        _PENDING_CHOICES.clear()
        ok, status = self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument="")
        self.assertIn("确认删除", status)
        self.assertFalse(self._service().handle(raw_openid=OPENID_1, appid=APPID_A, argument="选择当前")[0])
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as game:
            game.execute("DROP TRIGGER block_switch")
            game.execute("INSERT INTO extra_user VALUES(?, '恢复后新增')", (OPENID_1,))
        ok, message = self._confirm()
        self.assertTrue(ok, message)
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)
        with DatabaseUnitOfWork(self.databases["game_db"], read_only=True) as game:
            self.assertIsNotNone(game.query_one("SELECT 1 FROM extra_user WHERE user_id=?", (OPENID_1,)))

    def test_expiry_is_two_minutes_from_choice_and_status_uses_active_role(self) -> None:
        self._add_profile(OPENID_1, "旧号")
        self._add_profile(QQ_1, "生效号", stone=4321)
        svc = self._service()
        now = datetime(2027, 1, 1, tzinfo=timezone.utc)
        svc.clock = SimpleNamespace(now=lambda: now)
        args = dict(raw_openid=OPENID_1, appid=APPID_A)
        self.assertTrue(svc.handle(**args, argument=QQ_1)[0])
        now += timedelta(seconds=170)
        self.assertIn("2 分钟", svc.handle(**args, argument="选择QQ")[1])
        now += timedelta(seconds=119)
        self.assertTrue(self._confirm(svc)[0])
        status = svc.handle(**args, argument="")[1]
        self.assertIn("生效号", status)
        self.assertIn("4321", status)

    def test_expired_token_and_new_binding_request_cancel_unconfirmed_deletion(self) -> None:
        svc = self._choose_qq()
        svc.clock = SimpleNamespace(now=lambda: datetime.now(timezone.utc) + timedelta(seconds=125))
        self.assertFalse(self._confirm(svc)[0])
        svc = self._choose_qq()
        self.assertTrue(svc.handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)[0])
        self.assertFalse(self._confirm(svc)[0])
        self.assertIsNotNone(self.inspector_profile(OPENID_1))

    def test_binding_and_sect_ownership_rechecked_at_confirmation(self) -> None:
        svc = self._choose_qq()
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as game:
            game.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY, sect_owner TEXT)")
            game.execute("INSERT INTO sects VALUES(1, ?)", (OPENID_1,))
        ok, message = self._confirm(svc)
        self.assertFalse(ok, message)
        self.assertIn("宗主", message)
        with DatabaseUnitOfWork(self.databases["game_db"], immediate=True) as game:
            self.assertEqual(game.query_one("SELECT sect_owner FROM sects")["sect_owner"], OPENID_1)
            game.execute("UPDATE sects SET sect_owner='另一人'")
        self.store.upsert_binding(APPID_B, "other", "123456", OPENID_1)
        ok, message = self._confirm(svc)
        self.assertFalse(ok, message)
        self.assertIn("其他绑定", message)
        self.assertEqual(self.store.get_by_openid(APPID_B, "other")["active_user_id"], OPENID_1)
        self.assertIsNotNone(self.inspector_profile(OPENID_1))
        self.assertEqual(self.inspector_profile(QQ_1)["stone"], 888)

    def test_mismatch_avatar_is_rejected_without_side_effects(self) -> None:
        def fetcher(url, **kw):
            if "/g?b=qq" in url:
                return fetch_avatar_signature(url, get=lambda u, **k: _FakeResponse(_png_bytes((200, 50, 50)), "Sat, 31 Oct 2026 15:51:00 GMT"))
            return fetch_avatar_signature(url, get=lambda u, **k: _FakeResponse(_png_bytes((10, 10, 200)), "Sat, 30 Oct 2026 10:00:00 GMT"))
        ok, text = self._service(fetcher=fetcher).handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertFalse(ok)
        self.assertIn("头像", text)
        self.assertIsNone(self.store.get_by_openid(APPID_A, OPENID_1))

    def test_multi_id_conflict_requires_explicit_confirmation_before_delete(self) -> None:
        self._add_profile(OPENID_1, name="旧号", level="炼气", stone=10)
        self._add_profile(QQ_1, name="新号", level="元婴", stone=5000)
        svc = self._service()
        ok, text = svc.handle(raw_openid=OPENID_1, appid=APPID_A, argument=QQ_1)
        self.assertTrue(ok)
        self.assertIn("请选择", text)
        self.assertIn("永久删除", text)

        # Pick QQ as active, then confirm deletion with wrong token fails.
        ok2, msg2 = svc.handle(raw_openid=OPENID_1, appid=APPID_A, argument="选择QQ")
        self.assertTrue(ok2)
        self.assertIn("最后确认", msg2)
        ok_wrong, _ = svc.handle(raw_openid=OPENID_1, appid=APPID_A, argument="确认删除 000000")
        self.assertFalse(ok_wrong)
        self.assertIsNotNone(svc.inspector.profile_summary(OPENID_1))

        # Correct confirmation token deletes discarded ID and keeps QQ profile.
        tail = QQ_1[-6:]
        ok3, msg3 = svc.handle(raw_openid=OPENID_1, appid=APPID_A, argument=f"确认删除 {tail}")
        self.assertTrue(ok3, msg3)
        self.assertIsNone(svc.inspector.profile_summary(OPENID_1))
        self.assertIsNotNone(svc.inspector.profile_summary(QQ_1))
        self.assertEqual(resolve_bound_active_id(APPID_A, OPENID_1), QQ_1)


class QqEventMappingTests(unittest.TestCase):
    def test_patch_event_maps_get_user_id_but_keeps_author_openid_for_send(self) -> None:
        from types import SimpleNamespace
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import _apply_qq_identity_binding_mapping

        event = SimpleNamespace(
            author=SimpleNamespace(member_openid=OPENID_1, id=OPENID_1),
            user_id=OPENID_1,
            sender=SimpleNamespace(user_id=OPENID_1),
        )
        with patch(
            "nonebot_plugin_xiuxian_2.features.info.qq_identity_service.resolve_bound_active_id",
            return_value=QQ_1,
        ) as lookup:
            _apply_qq_identity_binding_mapping(event, SimpleNamespace(self_id=APPID_A))
        self.assertEqual(lookup.call_args.args, (APPID_A, OPENID_1))
        self.assertEqual(event.get_user_id(), QQ_1)
        self.assertEqual(event.user_id, QQ_1)
        self.assertEqual(event.author.member_openid, OPENID_1)
        self.assertEqual(event.author.id, OPENID_1)


if __name__ == "__main__":
    unittest.main()


class QqAtTargetMappingTests(unittest.TestCase):
    def test_get_at_user_id_maps_bound_openid_by_appid_and_leaves_unbound_and_numeric(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import get_at_user_id, get_at_user_ids

        msg = [{"type": "at", "data": {"user_id": OPENID_1}}]
        bot_a = SimpleNamespace(self_id=APPID_A)
        bot_b = SimpleNamespace(self_id=APPID_B)

        def fake_resolve(appid, raw_id):
            if appid == APPID_A and raw_id == OPENID_1:
                return QQ_1
            return None

        with patch(
            "nonebot_plugin_xiuxian_2.features.info.qq_identity_service.resolve_bound_active_id",
            side_effect=fake_resolve,
        ):
            self.assertEqual(get_at_user_id(msg, bot_a), QQ_1)
            self.assertEqual(get_at_user_ids(msg, bot_a), [QQ_1])
            # Different appid must NOT map.
            self.assertEqual(get_at_user_id(msg, bot_b), OPENID_1)
            # Pure numeric IDs never map.
            numeric_msg = [{"type": "at", "data": {"user_id": "123456789"}}]
            self.assertEqual(get_at_user_id(numeric_msg, bot_a), "123456789")

    def test_get_at_user_ids_without_bot_uses_runtime_appid_and_skips_bot_mention(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import get_at_user_ids

        msg = SimpleNamespace(
            mentions=[
                {"id": "BOT_SELF_OPENID", "is_you": True},
                {"member_openid": OPENID_1},
            ]
        )
        with patch("nonebot.get_bots", return_value={"b": SimpleNamespace(self_id=APPID_A)}), patch(
            "nonebot_plugin_xiuxian_2.features.info.qq_identity_service.resolve_bound_active_id",
            return_value=QQ_1,
        ):
            self.assertEqual(get_at_user_ids(msg), [QQ_1])


class QqHistoryAliasMergeTests(unittest.TestCase):
    def test_private_history_queries_merge_qq_and_openid_readonly(self) -> None:
        import sqlite3
        import tempfile

        from nonebot_plugin_xiuxian_2.features.info.migrations import apply_qq_identity_binding_game
        from nonebot_plugin_xiuxian_2.features.logs.history_repository import MessageHistoryRepository

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            game_db = root / "game.db"
            message_db = root / "message.db"
            with DatabaseUnitOfWork(game_db, immediate=True) as uow:
                apply_qq_identity_binding_game(uow)
                uow.execute(
                    "INSERT INTO qq_identity_bindings(appid,openid,qq_id,active_user_id,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?)",
                    (APPID_A, OPENID_1, QQ_1, QQ_1, "2027-01-01", "2027-01-01"),
                )
            with sqlite3.connect(message_db) as conn:
                conn.execute(
                    "CREATE TABLE messages(id INTEGER PRIMARY KEY, adapter TEXT, bot_id TEXT, scene TEXT, "
                    "group_id TEXT, user_id TEXT, username TEXT, content TEXT, created_at TEXT)"
                )
                conn.executemany(
                    "INSERT INTO messages(id,adapter,bot_id,scene,user_id,username,content,created_at) VALUES(?,?,?,?,?,?,?,?)",
                    [
                        (1, "QQ", APPID_A, "private", OPENID_1, "旧名", "绑定前消息", "2026-12-30 10:00:00"),
                        (2, "QQ", APPID_A, "private", QQ_1, "新名", "绑定后消息", "2027-01-01 10:00:00"),
                        (3, "QQ", APPID_B, "private", "OTHER_BOT_OPENID", "别的机器人", "其他appid消息", "2026-12-29 10:00:00"),
                    ],
                )
            repo = MessageHistoryRepository(message_db)
            resolver = lambda target, bot_id: [
                (OPENID_1, QQ_1, QQ_1)
            ] if (target in (OPENID_1, QQ_1) and bot_id in ("", APPID_A)) else []

            by_qq = repo.list_messages(
                scene="private", user_id=QQ_1, merge_bound_aliases=True, bot_id=APPID_A, alias_resolver=resolver
            )
            self.assertEqual([r["content"] for r in by_qq["rows"]], ["绑定后消息", "绑定前消息"])
            self.assertEqual(by_qq["total"], 2)
            by_openid = repo.list_messages(
                scene="private", user_id=OPENID_1, merge_bound_aliases=True, bot_id=APPID_A, alias_resolver=resolver
            )
            self.assertEqual(by_openid["total"], 2)

            before = repo.list_before(
                scene="private", target_id=QQ_1, before_row_id=100, page_size=50,
                merge_bound_aliases=True, bot_id=APPID_A, alias_resolver=resolver,
            )
            self.assertEqual(len(before["rows"]), 2)
            since = repo.list_since(
                scene="private", target_id=OPENID_1, last_row_id=0,
                merge_bound_aliases=True, bot_id=APPID_A, alias_resolver=resolver,
            )
            self.assertEqual([r["id"] for r in since["rows"]], [1, 2])
            dates = repo.dates(
                scene="private", target_id=QQ_1, bot_id=APPID_A,
                merge_bound_aliases=True, alias_resolver=resolver, today="2027-01-01",
            )
            self.assertEqual(len(dates["rows"]), 2)

            # Raw message.db user_id values are untouched.
            with sqlite3.connect(message_db) as conn:
                users = {r[0] for r in conn.execute("SELECT DISTINCT user_id FROM messages").fetchall()}
            self.assertEqual(users, {OPENID_1, QQ_1, "OTHER_BOT_OPENID"})

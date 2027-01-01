"""Tests for 修仙绑定QQ号 identity binding, avatar verification and multi-ID merge."""

from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from PIL import Image

from nonebot_plugin_xiuxian_2.features.info.migrations import apply_qq_identity_binding_game
from nonebot_plugin_xiuxian_2.features.info.qq_identity_service import (
    QqIdentityService,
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

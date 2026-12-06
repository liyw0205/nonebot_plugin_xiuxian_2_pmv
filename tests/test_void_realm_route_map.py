import json
import os
import sqlite3
import unittest
from copy import deepcopy
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from PIL import Image

import tests.test_void_realm_commands as fixtures
from nonebot_plugin_xiuxian_2.features.void_realm.route_map import project_route_map
from nonebot_plugin_xiuxian_2.features.void_realm.route_image import RouteImageRenderer, WIDTH, HEIGHT, positions
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.paths import get_paths


class ProjectionTests(unittest.TestCase):
    def test_malformed_topology_is_rejected_instead_of_drawing_invented_edges(self):
        run, _ = new_run("malformed", "owner", "seed", content_version="vr_2")
        for mutation in ("duplicate_side", "extra_depth", "missing_branch"):
            broken = deepcopy(run)
            if mutation == "duplicate_side":
                broken.map["1"][2]["side"] = "left"
            elif mutation == "extra_depth":
                broken.map["1"][0]["depth"] = 8
            else:
                broken.map["1"].pop(2)
            with self.assertRaises(Rejection) as caught:
                project_route_map(broken)
            self.assertEqual(caught.exception.reason, "route_map_invalid")

    def test_full_real_map_forks_returns_risk_and_single_common_boss(self):
        run, _ = new_run("topology", "onebot:bot:fixture", "seed", content_version="vr_2")
        before = run.to_dict()
        view = project_route_map(run)
        self.assertEqual(run.to_dict(), before)
        self.assertEqual({n["id"] for n in view["nodes"]}, {n["id"] for n in run.map["1"]})
        self.assertEqual(len(view["nodes"]), 28)
        self.assertEqual(view["anchor"], "start")
        self.assertEqual(sum(n["kind"] == "stage_boss" for n in view["nodes"]), 1)
        edges = set(view["edges"])
        for route in ("A", "B"):
            for depth in (2, 6):
                for side in ("left", "right"):
                    self.assertIn((f"s1/{route}/{depth - 1}/", f"s1/{route}/{depth}/{side}"), edges)
                    self.assertIn((f"s1/{route}/{depth}/{side}", f"s1/{route}/{depth + 1}/"), edges)
        for route in ("A", "B", "C"):
            self.assertIn((f"s1/{route}/7/", "s1/common/8"), edges)
        self.assertIn(("s1/common/8", "s1/common/9"), edges)
        self.assertIn(("s1/common/9", "s1/common/10"), edges)
        self.assertEqual([n["kind"] for n in view["nodes"] if n["route"] == "C" and n["depth"] in (5, 6, 7)], ["risk_elite", "risk_elite", "route_boss"])

    def test_branch_and_evidence_do_not_guess_missing_history_from_depth(self):
        run, _ = new_run("evidence", "owner", "seed", content_version="vr_2")
        run, _ = transition(run, "route", {"route": "A"})
        run.depth, run.phase = 6, "branch"
        run.history = [{"node": "s1/A/1/", "stage": 1, "outcome": "won"}, {"node": "s1/A/3/", "stage": 1, "outcome": "skipped"}]
        run.branches["1/A/2"] = "right"
        view = project_route_map(run)
        states = {n["id"]: n["state"] for n in view["nodes"]}
        self.assertEqual(view["fork"], ["s1/A/6/left", "s1/A/6/right"])
        self.assertEqual(states["s1/A/1/"], "done")
        self.assertEqual(states["s1/A/3/"], "skipped")
        self.assertEqual(states["s1/A/4/"], "unknown")
        self.assertEqual(states["s1/A/2/left"], "unreachable")
        self.assertEqual(states["s1/B/6/left"], "unreachable")
        self.assertEqual(states["s1/common/10"], "future")
        run, _ = transition(run, "branch", {"side": "right"})
        view = project_route_map(run)
        self.assertEqual(view["anchor"], "s1/A/6/right")
        self.assertEqual(next(n["state"] for n in view["nodes"] if n["id"] == "s1/A/6/left"), "unreachable")

    def test_all_active_phases_anchor_real_node_and_stage_change_uses_current_map(self):
        run, _ = new_run("positions", "owner", "seed", content_version="vr_2")
        run, _ = transition(run, "route", {"route": "C"})
        for depth, phase in ((1, "reward"), (2, "event"), (3, "shop"), (5, "battle"), (10, "boss_regroup")):
            run.depth, run.phase = depth, phase
            view = project_route_map(run)
            self.assertEqual(view["anchor"], run.node["id"])
            self.assertEqual(sum(n["state"] == "current" for n in view["nodes"]), 1)
        run.stage, run.depth, run.phase = 2, 1, "route"
        view = project_route_map(run)
        self.assertEqual(view["anchor"], "start")
        self.assertTrue(all(n["id"].startswith("s2/") for n in view["nodes"]))

    def test_real_route_commands_do_not_write_or_advance_any_cursor(self):
        f = fixtures.CommandTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.call("开始")
        for movement in (None, "选线 A", "进入"):
            if movement:
                f.call(movement)
            with sqlite3.connect(f.db) as conn:
                before = list(conn.iterdump())
            for _ in range(2):
                self.assertTrue(f.call("路线").lines)
                self.assertTrue(f.call("路线图").route_map)
            with sqlite3.connect(f.db) as conn:
                self.assertEqual(list(conn.iterdump()), before)
        f.call("结束")
        f.call("结束 确认")
        f.assert_rejection("active_run_missing", "路线图")

    def test_real_images_formats_positions_font_and_bounded_cache(self):
        font = Path(os.environ.get("VOID_ROUTE_TEST_FONT", get_paths().data / "font/SarasaMonoSC-Bold.ttf"))
        if not font.is_file():
            self.skipTest("trusted data font is not installed in this fixture")
        ticks = [0]
        renderer = RouteImageRenderer(max_entries=2, max_bytes=16 * 1024 * 1024, ttl=10, clock=lambda: ticks[0])
        artifacts = os.environ.get("VOID_ROUTE_ARTIFACT_DIR")
        for index, img_type in enumerate(("jpeg", "webp", "jpeg")):
            run, _ = new_run("image-" + str(index), "owner", "image-seed-" + str(index), content_version="vr_2")
            if index:
                run, _ = transition(run, "route", {"route": "A"})
                run.depth, run.phase = 6, "branch"
                run.branches["1/A/2"] = "left"
                run.history = [{"node": "s1/A/1/", "stage": 1, "outcome": "won"}, {"node": "s1/A/3/", "stage": 1, "outcome": "skipped"}]
            if index == 2:
                run.depth, run.phase = 10, "node"
                run, _ = transition(run, "enter")
                run.battle.turn = 6
                run.actor.base["speed"] = 999
                run.battle.start_turn()
                run, _ = transition(run, "act", {"op": "retreat"})
                self.assertEqual(run.phase, "boss_regroup")
            view = project_route_map(run)
            content, extension = renderer.render(view, font, img_type)
            picture = Image.open(BytesIO(content))
            self.assertEqual(picture.size, (WIDTH, HEIGHT))
            self.assertEqual(picture.format, img_type.upper())
            self.assertLess(len(content), 2 * 1024 * 1024)
            self.assertLessEqual(len(renderer.cache), 2)
            self.assertLessEqual(renderer.cache_bytes, renderer.max_bytes)
            self.assertGreater(picture.convert("L").getextrema()[1] - picture.convert("L").getextrema()[0], 150)
            coords = positions(view)
            self.assertEqual(len(coords), len(set(coords.values())))
            self.assertEqual(view, project_route_map(run))
            if artifacts:
                target = Path(artifacts)
                target.mkdir(parents=True, exist_ok=True)
                (target / f"route-{index}.{extension}").write_bytes(content)
                if index == 1:
                    picture.resize((390, round(HEIGHT * 390 / WIDTH))).save(target / "route-mobile.jpeg", quality=85)
                    picture.convert("L").save(target / "route-gray.jpeg", quality=85)
        run.stage, run.depth, run.phase = 2, 1, "route"
        renderer.render(project_route_map(run), font)
        self.assertFalse(any(k[0] == run.id and k[1] == 1 for k in renderer.cache))
        ticks[0] = 11
        renderer.render(project_route_map(run), font)
        self.assertEqual(len(renderer.cache), 1)
        renderer.evict_run(run.id)
        self.assertEqual(renderer.cache_bytes, 0)
        renderer = RouteImageRenderer(max_bytes=1)
        original_save = Image.Image.save
        def unsupported_webp(picture, output, format=None, **kwargs):
            if format == "WEBP":
                raise OSError("fixture webp unavailable")
            return original_save(picture, output, format=format, **kwargs)
        with patch.object(Image.Image, "save", unsupported_webp):
            content, extension = renderer.render(project_route_map(run), font, "webp")
        self.assertEqual(extension, "jpeg")
        self.assertEqual(Image.open(BytesIO(content)).format, "JPEG")
        self.assertEqual(renderer.cache_bytes, 0)


class RouteDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_post_commit_auto_once_query_retry_failure_and_round_button_only(self):
        import nonebot
        nonebot.init(command_start={"", "/"})
        from nonebot.adapters.onebot.v11 import Adapter, Bot, Message, PrivateMessageEvent
        from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import dispatch
        f = fixtures.CommandTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        holder = {"context": SimpleNamespace(services={"void_realm": f.commands})}
        bot = Bot(Adapter(nonebot.get_driver()), "bot")
        delivery = SimpleNamespace(reply=AsyncMock(), reply_enhanced=AsyncMock())
        def event(sequence):
            return PrivateMessageEvent.model_validate(dict(time=0, self_id=12345, post_type="message", sub_type="friend", message_type="private", user_id=10001, message_id=sequence, raw_message="", font=0, sender={"user_id": 10001}, message=Message("")))
        def render(view, font, img_type):
            self.assertIsNotNone(f.repo.active(f.owner))
            self.assertEqual(view["run_id"], f.repo.active(f.owner)[0].id)
            return b"\xff\xd8fixture", "jpeg"
        with patch("nonebot_plugin_xiuxian_2.features.void_realm.route_image.route_image_renderer.render", side_effect=render):
            await dispatch(holder, bot, event(1), "开始", delivery)
            self.assertEqual(delivery.reply.await_count, 1)
            before = f.repo.active(f.owner)
            await dispatch(holder, bot, event(1), "开始", delivery)
            self.assertEqual(delivery.reply.await_count, 1)
            self.assertEqual(f.repo.active(f.owner), before)
            delivery.reply.side_effect = RuntimeError("fixture image failure")
            await dispatch(holder, bot, event(2), "路线图", delivery)
            self.assertEqual(f.repo.active(f.owner), before)
            self.assertIn("进度已保留", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            self.assertIn("重试路线图", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            delivery.reply.side_effect = None
            await dispatch(holder, bot, event(3), "路线图", delivery)
            self.assertEqual(f.repo.active(f.owner), before)
            sent = delivery.reply.await_count
            await dispatch(holder, bot, event(4), "选线 A", delivery)
            run, _ = f.repo.active(f.owner)
            run.depth = next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["kind"] in ("normal", "elite"))
            with sqlite3.connect(f.db) as conn:
                conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
            await dispatch(holder, bot, event(5), "进入", delivery)
            await dispatch(holder, bot, event(6), "攻击", delivery)
            self.assertEqual(delivery.reply.await_count, sent)
            actions = delivery.reply_enhanced.await_args.kwargs["keyboard_rows"]
            self.assertTrue(any(label == "查看路线图" and target.endswith("虚空幻境 路线图") for row in actions for label, target in row))
            await dispatch(holder, bot, event(7), "重开", delivery)
            await dispatch(holder, bot, event(8), "重开 确认", delivery)
            self.assertEqual(delivery.reply.await_count, sent + 1)
            await dispatch(holder, bot, event(8), "重开 确认", delivery)
            self.assertEqual(delivery.reply.await_count, sent + 1)
        before = f.repo.active(f.owner)
        with patch("nonebot_plugin_xiuxian_2.features.void_realm.route_image.route_image_renderer.render", side_effect=ValueError("fixture render failure")):
            await dispatch(holder, bot, event(9), "路线图", delivery)
        self.assertEqual(f.repo.active(f.owner), before)
        self.assertIn("文字路线", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
        await dispatch(holder, bot, event(10), "重开", delivery)
        count = delivery.reply.await_count
        delivery.reply_enhanced.side_effect = RuntimeError("fixture initial text failure")
        with patch("nonebot_plugin_xiuxian_2.features.void_realm.route_image.route_image_renderer.render", return_value=(b"\xff\xd8\xfffixture", "jpeg")):
            with self.assertRaisesRegex(RuntimeError, "initial text failure"):
                await dispatch(holder, bot, event(11), "重开 确认", delivery)
        self.assertEqual(delivery.reply.await_count, count + 1)
        committed = f.repo.active(f.owner)
        self.assertNotEqual(committed[0].id, before[0].id)
        delivery.reply_enhanced.side_effect = None
        await dispatch(holder, bot, event(11), "重开 确认", delivery)
        self.assertEqual(delivery.reply.await_count, count + 1)
        self.assertEqual(f.repo.active(f.owner), committed)

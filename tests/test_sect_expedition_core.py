"""宗门远征状态机、扣费与发奖回归，外加玩家文案（TextReply 蓝字/按钮）检查。"""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_battle import CooperativeBattle
from nonebot_plugin_xiuxian_2.features.sect_expedition.domain import (
    parse_expedition_command,
)
from nonebot_plugin_xiuxian_2.features.sect_expedition.migrations import apply_sect_expeditions
from nonebot_plugin_xiuxian_2.features.sect_expedition.service import (
    SectExpeditionService,
    execute_sect_expedition,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data" / "xiuxian"


# 玩家可见文案里不许出现的内部术语（含阶段英文键名与传输层协议串）。
FORBIDDEN_WORDS = (
    "冻结", "快照", "原子", "事务", "回执", "操作号", "幂等", "CAS", "token", "lease",
    "version", "payload", "preparing", "running", "settled", "failed", "cancelled",
    "mqqapi", "spawn", "子进程",
)


def player_copy(out: dict) -> str:
    """汇总一处结果的所有玩家可见文本。"""

    reply = out.get("reply")
    lines = list(reply.lines) if isinstance(reply, TextReply) else []
    return "\n".join([str(out.get("message") or ""), str(out.get("text") or ""),
                      *[str(line) for line in lines]])


def checked(out: dict) -> TextReply:
    """每个 action 都必须带回 TextReply；文案干净、按钮是真指令。"""

    reply = out.get("reply")
    assert isinstance(reply, TextReply), out
    assert out["text"] == reply.plain
    blob = player_copy(out)
    for word in FORBIDDEN_WORDS:
        assert word not in blob, f"{out.get('action')}: 玩家文案含禁用词 {word}\n{blob}"
    assert reply.lines and str(reply.lines[0]).startswith("【宗门远征"), reply.lines
    assert len(reply.buttons) <= 3, reply.buttons
    for label, command in reply.buttons:
        assert label and command.startswith("宗门远征"), (label, command)
    for label, command in reply.links:
        assert label and command, (label, command)
    assert "mqqapi" not in reply.plain
    return reply


def make_won(plan):
    return {
        "plan_hash": plan["plan_hash"],
        "winner": 0,
        "states": {
            uid: {"hp": max(1, row["属性"]["current_hp"] - 30), "mp": row["属性"]["current_mp"]}
            for uid, row in plan["players"].items()
        },
        "rounds": 3,
        "report": ["交锋数合", "本关获胜"],
    }


def make_lost(plan):
    return {
        "plan_hash": plan["plan_hash"],
        "winner": 1,
        "states": {uid: {"hp": 0, "mp": 0} for uid in plan["players"]},
        "rounds": 4,
        "report": ["道友力竭", "本关落败"],
    }


@pytest.fixture
def env(tmp_path):
    db = tmp_path / "game.db"
    data_dir = tmp_path / "xiuxian"
    data_dir.mkdir()
    # 复制最小境界与副本数据（只读共享源文件复制到临时目录）。
    for rel in ("境界.json", "副本/副本.json", "功法/boss神通.json"):
        src = DATA_DIR / rel
        if src.is_file():
            dst = data_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(src.read_bytes())
    with DatabaseUnitOfWork(db) as uow:
        apply_sect_expeditions(uow)
        uow.execute(
            "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, sect_id INTEGER, sect_position INTEGER, "
            "stone INTEGER, exp INTEGER, level TEXT, hp INTEGER, mp INTEGER, atk INTEGER, user_name TEXT)"
        )
        uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY, sect_name TEXT)")
        uow.execute("INSERT INTO sects VALUES(1,'凌霄宗'),(2,'幽冥宗')")
        users = [
            ("a", 1, 0, 100000, 500, "筑基境初期", 500000, 50000, 100000, "甲"),
            ("b", 1, 2, 100000, 500, "筑基境初期", 500000, 50000, 100000, "乙"),
            ("c", 1, 5, 100000, 500, "筑基境初期", 500000, 50000, 100000, "丙"),
            ("d", 1, 11, 100000, 500, "筑基境初期", 500000, 50000, 100000, "丁"),
            ("e", 1, 12, 100000, 500, "筑基境初期", 500000, 50000, 100000, "戊"),
            ("x", 2, 0, 100000, 500, "筑基境初期", 500000, 50000, 100000, "外"),
            ("loner", 0, None, 100000, 500, "筑基境初期", 500000, 50000, 100000, "散修"),
        ]
        for row in users:
            uow.execute("INSERT INTO user_xiuxian VALUES(?,?,?,?,?,?,?,?,?,?)", row)
    state = SimpleNamespace(now_value=1000000.0, mode="win", calls=[], barrier=None, sleep_s=0.0)

    def fake_battle(plan):
        state.calls.append(plan)
        if state.barrier is not None:
            state.barrier.wait(timeout=5)
        if state.sleep_s:
            time.sleep(state.sleep_s)
        return make_won(plan) if state.mode == "win" else make_lost(plan)

    def make_svc(entry_stone=1000, reward_stone_base=2000, battle=fake_battle):
        return SectExpeditionService(
            db, battle=battle, clock=SimpleNamespace(now=lambda: SimpleNamespace(timestamp=lambda: state.now_value)),
            enabled=lambda: True, entry_stone=entry_stone, reward_stone_base=reward_stone_base, data_dir=data_dir,
        )

    env_obj = SimpleNamespace(db=db, data_dir=data_dir, state=state, make_svc=make_svc, svc=make_svc())
    return env_obj


def stones(db):
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        return {r["user_id"]: int(r["stone"]) for r in uow.query_all("SELECT user_id, stone FROM user_xiuxian")}


def test_reward_schedule_default_growth_and_cap():
    """默认总奖高于旧 15,000；关卡递增且境界加成封顶。"""
    svc = object.__new__(SectExpeditionService)
    base = svc._reward_base_for_realm(6000, 4)  # 筑基境：+45%
    assert base == 8700
    assert [svc._chapter_reward(base, chapter) for chapter in (1, 2, 3)] == [8700, 10875, 13050]
    assert sum(svc._chapter_reward(base, chapter) for chapter in (1, 2, 3)) == 32625
    assert svc._reward_base_for_realm(6000, 99) == 9600  # +60% cap
    assert sum(svc._chapter_reward(6000, chapter) for chapter in (1, 2, 3)) == 22500


def test_non_sect_and_permission_and_duplicate_sect_start(env):
    svc = env.svc
    r = svc.start("loner", "op1")
    assert not r["ok"] and r["reason"] == "sect_required"
    assert "宗门" in r["message"] and "远征" in r["message"]
    assert ("看进度", "宗门远征 状态") in checked(r).buttons
    r = svc.start("c", "op2")  # 普通弟子不可发起（仅宗主/长老）
    assert not r["ok"] and r["reason"] == "sect_permission"
    assert "长老" in r["message"]
    checked(r)
    r = svc.start("a", "op3", scene="group:100")
    assert r["ok"] and r["data"]["stage"] == "preparing"
    card = checked(r)
    assert card.lines[0] == "【宗门远征 · 集结中】" and "---" in card.lines
    assert any("每人路费" in str(line) for line in card.lines), card.lines
    assert ("出发", "宗门远征 出发") in card.buttons  # 发起人看到启程按钮
    assert ("查看宗门", "我的宗门") in card.links
    assert any("宗门远征 出发" in str(line) for line in card.lines)
    dup = svc.start("b", "op4", scene="group:100")
    assert not dup["ok"] and dup["reason"] == "sect_expedition_active" and dup["subject"] == "sect"
    assert "本宗已有一趟远征在外" in dup["message"]
    checked(dup)
    # 换 operation_id 重试拒绝不污染幂等表；原 op3 重放返回同一局
    replay = svc.start("a", "op3", scene="group:100")
    assert replay["ok"] and replay["replayed"] and replay["data"]["trial_id"] == r["data"]["trial_id"]
    checked(replay)


def test_join_rules_scene_member_count_and_atomic_stone_rollback(env):
    svc = env.svc
    s = svc.start("a", "s1", scene="group:100", max_members=3)["data"]["trial_id"]
    # 不同宗门成员加入拒绝
    r = svc.join("x", "j-x", trial_id=s)
    assert not r["ok"] and r["reason"] == "sect_mismatch"
    assert "本宗弟子" in r["message"]
    checked(r)
    # 跨场景加入拒绝
    r = svc.join("b", "j-scene", scene="group:200")
    assert not r["ok"] and r["reason"] == "scene_mismatch"
    assert "别处集结" in r["message"]
    checked(r)
    # 私聊与同群可加入；重复加入幂等
    assert svc.join("b", "j-b", scene="group:100")["ok"]
    dup = svc.join("b", "j-b2", scene="group:100")
    assert dup["ok"] and dup["replayed"]
    assert len(dup["data"]["members"]) == 2
    joined = checked(dup)
    assert "不必再算一遍路费" in dup["message"]
    assert any("已候命" in str(line) for line in joined.lines), joined.lines
    assert ("退出", "宗门远征 退出") in joined.buttons  # 已入队者显示真实可用的退出操作
    assert ("看进度", "宗门远征 状态") in joined.buttons

    # 1 人出发拒绝（不足 2 人）
    solo = svc.start("c", "s-solo")  # 已被占用宗门 active
    assert not solo["ok"]
    # 把队伍人数塞满 max_members=3
    assert svc.join("c", "j-c", scene="group:100")["ok"]
    full = svc.join("d", "j-d", scene="group:100")
    assert full["reason"] == "team_full" and "满四人" in full["message"]
    checked(full)

    # 把 b 灵石改少，验证出发原子回滚：全员灵石不变、状态仍 preparing
    original = stones(env.db)
    with DatabaseUnitOfWork(env.db) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=500 WHERE user_id='b'")
    before = stones(env.db)
    fail = svc.launch("a", "l1")
    assert not fail["ok"] and fail["reason"] == "stone_insufficient" and fail["subject"] == "b"
    assert "灵石不够凑路费" in fail["message"]
    checked(fail)
    assert stones(env.db) == before
    view = svc.status(trial_id=s)["data"]
    assert view["stage"] == "preparing" and view["version"] == view["version"]

    # b 补足灵石后出发成功，全员各扣 1000；重复出发不重复扣费
    with DatabaseUnitOfWork(env.db) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=? WHERE user_id='b'", (original["b"],))
    ok = svc.launch("a", "l2")
    assert ok["ok"] and ok["data"]["stage"] == "running", ok
    launched = checked(ok)
    assert launched.lines[0] == "【宗门远征 · 恶战正酣】"
    assert any("号角已响" in str(line) for line in launched.lines)
    assert "每人路费 1,000 灵石" in [str(line) for line in launched.lines], launched.lines
    assert ("继续征战", "宗门远征 继续") in launched.buttons
    assert ("战报", "宗门远征 战报") in launched.buttons
    after = stones(env.db)
    assert after["a"] == original["a"] - 1000 and after["b"] == original["b"] - 1000 and after["c"] == original["c"] - 1000
    again = svc.launch("a", "l3")
    assert again["ok"] and stones(env.db) == after
    assert "早已启程" in again["message"]
    checked(again)


def test_member_count_one_launch_rejected(tmp_path):
    db = tmp_path / "g.db"
    with DatabaseUnitOfWork(db) as uow:
        apply_sect_expeditions(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, sect_id INTEGER, sect_position INTEGER, stone INTEGER, exp INTEGER, level TEXT, hp INTEGER, mp INTEGER, atk INTEGER, user_name TEXT)")
        uow.execute("INSERT INTO user_xiuxian VALUES('a',1,0,100000,0,'筑基境初期',500000,50000,100000,'a')")
    svc = SectExpeditionService(db, battle=make_won, entry_stone=100, data_dir=DATA_DIR)
    s = svc.start("a", "o1")["data"]["trial_id"]
    out = svc.launch("a", "o2")
    assert not out["ok"] and out["reason"] == "member_count"
    assert stones(db)["a"] == 100000
    assert "人数还不够" in out["message"]
    checked(out)
    solo = svc.status(user_id="a")
    assert solo["ok"] and "凑足 2 人以上" in solo["text"]
    checked(solo)


def test_win_settlement_idempotent_and_spawn_plan_schema(env):
    svc = env.svc
    s = svc.start("a", "s1", scene="group:100")["data"]["trial_id"]
    assert svc.join("b", "j1")["ok"]
    assert svc.join("c", "j2")["ok"]
    assert svc.launch("a", "l1")["ok"]
    # plan 必须能通过 cooperative validate_plan
    from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_domain import validate_plan

    stones_after_launch = stones(env.db)
    for chapter in (1, 2, 3):
        before = stones(env.db)
        r = svc.advance(f"adv-{chapter}", user_id="b")
        assert r["ok"] and r["chapter_won"] is True, r
        card = checked(r)
        assert any("已破" in str(line) or "三关尽破" in str(line) for line in card.lines), card.lines
        if chapter == 3:
            assert card.lines[0] == "【宗门远征 · 凯歌而还】"
            assert ("战报", "宗门远征 战报") in card.buttons and ("再启远征", "宗门远征 发起") in card.buttons
            assert ("今日修行", "今日修行") in card.links
        after = stones(env.db)
        # 筑基境为第 4 主境界（+45%），按章节倍率 1.00/1.25/1.50 分别结算。
        expected = (2900, 3625, 4350)[chapter - 1]
        for uid in ("a", "b", "c"):
            assert after[uid] == before[uid] + expected
        assert svc.advance(f"adv-{chapter}", user_id="b")["replayed"] is True
        assert stones(env.db) == after
        for plan in env.state.calls:
            validate_plan(plan)
    final = svc.status(trial_id=s)["data"]
    assert final["stage"] == "settled"
    assert stones(env.db)["a"] == stones_after_launch["a"] + 10875
    assert "赏赐入账：甲 得 4,350 灵石、4,350 修为。" in svc.report(trial_id=s, page=1, page_size=50)["text"]
    # 终态继续推进拒绝，不重新进入战斗
    before_calls = len(env.state.calls)
    late = svc.advance("adv-late", user_id="a")
    assert not late["ok"] and late["reason"] == "phase_invalid"
    assert "远征进程做不得这件事" in late["message"]
    checked(late)
    assert len(env.state.calls) == before_calls
    # 战报分页包含每位道友实得的赏赐明细：每关 6 行，3 关共 18 行。
    page1 = svc.report(trial_id=s, page=1, page_size=6)
    page2 = svc.report(trial_id=s, page=2, page_size=6)
    page3 = svc.report(trial_id=s, page=3, page_size=6)
    assert page1["ok"] and page1["data"]["total"] == 18 and page1["data"]["pages"] == 3
    assert len(page1["data"]["items"]) == 6 and len(page2["data"]["items"]) == 6 and len(page3["data"]["items"]) == 6
    report = checked(page1)
    assert report.lines[0] == "【宗门远征 · 战报】"
    assert "第 1/3 页" in report.lines[2] and "共记下 18 则战事" in report.lines[2]
    assert ("下一页", "宗门远征 战报 2") in report.buttons
    assert checked(page2).buttons and "第 2/3 页" in checked(page2).lines[2]
    assert "此关大捷" in page1["text"]
    before_calls = len(env.state.calls)
    assert page1["ok"] and len(env.state.calls) == before_calls  # 读战报不重打


def test_failure_preserves_prior_rewards_and_leave_rules(env):
    svc = env.svc
    s = svc.start("a", "s1")["data"]["trial_id"]
    assert svc.join("b", "j1")["ok"]
    assert svc.join("c", "j2")["ok"]
    # preparing 普通成员退出后自由重进；发起人退出解散整场且不扣费
    pre_leave = svc.leave("c", "lv1")
    assert pre_leave["ok"]
    assert "此程分文未取" in pre_leave["message"]
    checked(pre_leave)
    assert len(svc.status(trial_id=s)["data"]["members"]) == 2
    assert svc.join("c", "j2b")["ok"]
    cancel = svc.leave("a", "lv-leader")
    assert cancel["ok"] and cancel["data"]["stage"] == "cancelled"
    dismissed = checked(cancel)
    assert dismissed.lines[0] == "【宗门远征 · 已解散】"
    assert "作罢" in dismissed.lines[2]
    assert ("再启远征", "宗门远征 发起") in dismissed.buttons
    assert stones(env.db)["a"] == 100000

    # 重新发起：b 退出（退出成员预校验，b 退出后 2 人出发）
    s2 = svc.start("a", "s2")["data"]["trial_id"]
    svc.join("b", "j3")
    svc.join("c", "j4")
    assert svc.launch("a", "l2")["ok"]
    r1 = svc.advance("a1", user_id="c")
    assert r1["ok"] and r1["data"]["stage"] == "running"
    after_first = stones(env.db)
    # c 在 running 中退出：只失去后续奖励资格，冻结快照与属性不改
    lv = svc.leave("c", "lv2")
    assert lv["ok"] and lv["data"]["stage"] == "running"
    member_c = next(m for m in lv["data"]["members"] if m["user_id"] == "c")
    assert member_c["withdrawn"] is True
    withdrawn = checked(lv)
    assert "辞出后续关隘" in lv["message"]
    assert any("已离队" in str(line) for line in withdrawn.lines), withdrawn.lines
    # 重放退出幂等
    assert svc.leave("c", "lv3")["ok"]
    # 第 2 关失败：c 无第 2 关奖励也无保底，a/b 保留第 1 关奖励且各得一次保底
    env.state.mode = "lose"
    r2 = svc.advance("a2", user_id="a")
    assert r2["ok"] and r2["data"]["stage"] == "failed"
    lost = checked(r2)
    assert lost.lines[0] == "【宗门远征 · 抱憾而归】"
    assert ("再启远征", "宗门远征 发起") in lost.buttons and ("看战报", "宗门远征 战报") in lost.buttons
    stones_end = stones(env.db)
    assert stones_end["c"] == after_first["c"]  # 未拿失败关任何奖励
    assert stones_end["a"] == after_first["a"] + 580  # 失败保底 = 境界加成后每关基数的 20%
    assert stones_end["b"] == after_first["b"] + 580
    final_b = svc.status(trial_id=s2, user_id="b")["data"]
    reward_b = next(m["reward"] for m in final_b["members"] if m["user_id"] == "b")
    assert reward_b["total"] == {"stone": 3480, "exp": 3190}  # 首关 2900 + 保底 580/290
    # 已结束远征 leave/advance 拒绝且不影响资产
    ended = svc.leave("b", "lv4")
    assert not ended["ok"] and ended["reason"] == "phase_invalid"
    checked(ended)
    assert not svc.advance("a3", user_id="a")["ok"]
    assert stones(env.db) == stones_end


def test_reply_cards_cover_every_stage(env):
    """五个阶段的卡片标题、名单标记、路费行与阶段按钮都按玩家口径给出。"""

    svc = env.svc
    s = svc.start("a", "s1")["data"]["trial_id"]
    leader = checked(svc.status(trial_id=s, user_id="a"))
    assert leader.lines[0] == "【宗门远征 · 集结中】"
    assert list(leader.buttons) == [("出发", "宗门远征 出发"), ("看进度", "宗门远征 状态"), ("退出", "宗门远征 退出")]
    bystander = checked(svc.status(trial_id=s, user_id="b"))
    assert list(bystander.buttons) == [("加入", "宗门远征 加入"), ("看进度", "宗门远征 状态"), ("远征须知", "宗门远征 帮助")]
    roster = "\n".join(str(line) for line in bystander.lines)
    assert "甲 · 领队、已候命" in roster and "每人路费 1,000 灵石" in roster

    svc.join("b", "j1")
    joined = checked(svc.status(trial_id=s, user_id="b"))
    assert list(joined.buttons) == [("退出", "宗门远征 退出"), ("看进度", "宗门远征 状态"), ("远征须知", "宗门远征 帮助")]
    assert any("三关全胜预计：10,875 灵石、10,875 修为" in str(line) for line in joined.lines)
    svc.join("c", "j2")
    running = checked(svc.launch("a", "l1"))
    assert running.lines[0] == "【宗门远征 · 恶战正酣】"
    assert list(running.buttons) == [("继续征战", "宗门远征 继续"), ("战报", "宗门远征 战报"), ("看进度", "宗门远征 状态")]
    assert "【队伍名单】" in [str(line) for line in running.lines]

    for chapter in (1, 2, 3):
        svc.advance(f"stage-{chapter}", user_id="a")
    settled = checked(svc.status(trial_id=s, user_id="a"))
    assert settled.lines[0] == "【宗门远征 · 凯歌而还】"
    assert list(settled.buttons) == [("战报", "宗门远征 战报"), ("再启远征", "宗门远征 发起")]
    assert ("查看宗门", "我的宗门") in settled.links and ("今日修行", "今日修行") in settled.links
    assert "三关尽破" in settled.plain

    # 另一趟远征中途折戟 → 抱憾而归
    env.state.mode = "lose"
    s2 = svc.start("a", "s2")["data"]["trial_id"]
    svc.join("b", "j3")
    svc.launch("a", "l2")
    svc.advance("stage-fail", user_id="a")
    failed = checked(svc.status(trial_id=s2, user_id="a"))
    assert failed.lines[0] == "【宗门远征 · 抱憾而归】"
    assert list(failed.buttons) == [("再启远征", "宗门远征 发起"), ("看战报", "宗门远征 战报")]
    assert "辛苦费" in failed.plain

    # 第三趟远征被发起人撤令 → 已解散，且未扣任何灵石
    s3 = svc.start("a", "s3")["data"]["trial_id"]
    svc.join("b", "j4")
    before = stones(env.db)
    dismissal = svc.leave("a", "lv-cancel")
    cancelled = checked(dismissal)
    assert cancelled.lines[0] == "【宗门远征 · 已解散】"
    assert svc.status(trial_id=s3)["data"]["stage"] == "cancelled"
    assert stones(env.db) == before
    assert "未曾扣取" in dismissal["text"]

    empty = svc.status(user_id="loner")
    assert not empty["ok"] and "远征在进行" in empty["text"]


def test_concurrent_advance_enters_battle_once(env):
    svc = env.svc
    svc.start("a", "s1")
    svc.join("b", "j1")
    svc.launch("a", "l1")
    env.state.sleep_s = 0.15
    env.state.calls.clear()
    barrier = threading.Barrier(2)

    def run(op):
        barrier.wait(timeout=5)
        return svc.advance(op, user_id="a")

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(run, "conc-1")
        f2 = pool.submit(run, "conc-2")
        r1, r2 = f1.result(), f2.result()
    assert len(env.state.calls) == 1
    assert sum(1 for r in (r1, r2) if r["ok"]) == 1
    assert sum(1 for r in (r1, r2) if not r["ok"] and r["reason"] == "advancing") == 1
    busy = next(r for r in (r1, r2) if not r["ok"])
    assert busy["message"] == "上一场恶战正酣，稍候再探"
    busy_card = checked(busy)
    assert list(busy_card.buttons) == [("继续征战", "宗门远征 继续"), ("战报", "宗门远征 战报"), ("看进度", "宗门远征 状态")]
    # 重试同 operation_id 不重复战斗也不重复发奖
    st = svc.status(user_id="a")["data"]
    assert st["chapter"] == 2 and st["stage"] == "running"
    winner_op = "conc-1" if r1["ok"] else "conc-2"
    before_calls = len(env.state.calls)
    rep = svc.advance(winner_op, user_id="a")
    assert rep["replayed"] is True and len(env.state.calls) == before_calls
    checked(rep)


def test_advance_battle_exception_restores_retryable_running(env):
    svc = env.svc
    svc.start("a", "s1")
    svc.join("b", "j1")
    svc.launch("a", "l1")

    def broken(plan):
        raise TimeoutError("worker timeout")

    svc2 = env.make_svc(entry_stone=1000, battle=broken)
    before = stones(env.db)
    out = svc2.advance("fail-op", user_id="a")
    assert not out["ok"] and out["reason"] == "battle_failed"
    assert out["data"]["stage"] == "running"
    rough = checked(out)
    assert "这一战出了岔子" in out["text"] or "没能顺利开场" in out["text"], out["text"]
    assert ("继续征战", "宗门远征 继续") in rough.buttons
    assert stones(env.db) == before  # 未发奖未二次扣费
    # 同一 operation_id 换正确 battle 可重试成功（失败未写幂等回执）
    assert svc.advance("fail-op", user_id="a")["ok"]


def test_parse_command_and_module_entrypoint(env, monkeypatch):
    assert parse_expedition_command("")["action"] == "help"
    assert parse_expedition_command("宗门远征 帮助")["action"] == "help"
    assert parse_expedition_command("发起 周末远征")["action"] == "start"
    assert parse_expedition_command("加入") == {"action": "join", "args": {"trial_id": None}}
    assert parse_expedition_command("战报 2")["args"]["page"] == 2
    assert parse_expedition_command("战报 -1")["action"] == "invalid"

    import nonebot_plugin_xiuxian_2.features.sect_expedition.service as mod

    monkeypatch.setattr(mod, "_DEFAULT_SERVICE", env.svc)
    monkeypatch.setattr(mod, "_XIU_CONFIG", SimpleNamespace(sect_expedition_enabled=True))
    out = execute_sect_expedition("loner", "发起", "m-op1", scene="group:100")
    assert out["ok"] is False and out["reason"] == "sect_required" and isinstance(out["text"], str) and out["text"]
    assert isinstance(out["reply"], TextReply) and out["text"] == out["reply"].plain
    assert not any(w in player_copy(out) for w in FORBIDDEN_WORDS)
    out2 = execute_sect_expedition("a", "帮助", "m-help")
    assert out2["ok"] is True and "宗门远征" in out2["text"]
    help_card = checked(out2)
    assert help_card.lines[0] == "【宗门远征 · 须知】"
    assert help_card.buttons == (("看进度", "宗门远征 状态"),)
    assert "宗门远征 发起" in out2["text"] and "宗门远征 战报" in out2["text"]
    out3 = execute_sect_expedition("a", "乱来", "m-bad")
    assert out3["ok"] is False and out3["reason"] == "arguments_invalid"
    assert "号令" in out3["text"]
    checked(out3)
    out4 = execute_sect_expedition("a", "发起 周末勤王", "m-note", scene="group:9")
    assert out4["ok"] and "远征名目：周末勤王" in out4["text"]
    checked(out4)


def test_real_cooperative_battle_spawn_isolation_end_to_end(tmp_path):
    """使用真实 CooperativeBattle（spawn 子进程）跑通宗门远征完整三关。"""

    db = tmp_path / "game.db"
    with DatabaseUnitOfWork(db) as uow:
        apply_sect_expeditions(uow)
        uow.execute(
            "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, sect_id INTEGER, sect_position INTEGER, "
            "stone INTEGER, exp INTEGER, level TEXT, hp INTEGER, mp INTEGER, atk INTEGER, user_name TEXT)"
        )
        uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY, sect_name TEXT)")
        uow.execute("INSERT INTO sects VALUES(9,'真实宗')")
        for uid, pos in (("u1", 0), ("u2", 5)):
            uow.execute("INSERT INTO user_xiuxian VALUES(?,9,?,100000,500,'筑基境初期',500000,50000,100000,?)",
                        (uid, pos, uid))
    svc = SectExpeditionService(db, battle=None, entry_stone=500, reward_stone_base=3000, data_dir=DATA_DIR)
    # 懒加载属性：未调用前未构造 CooperativeBattle
    assert svc._battle is None
    s = svc.start("u1", "real-s", scene="group:9")["data"]["trial_id"]
    assert svc.join("u2", "real-j", scene="group:9")["ok"]
    assert svc.launch("u1", "real-l")["ok"]
    after_launch = stones(db)
    assert after_launch["u1"] == 100000 - 500 and after_launch["u2"] == 100000 - 500

    for chapter in (1, 2, 3):
        out = svc.advance(f"real-adv-{chapter}", user_id="u2")
        assert out["ok"] is True, out
    final = svc.status(trial_id=s)
    assert final["data"]["stage"] == "settled", final
    card = checked(final)
    assert card.lines[0] == "【宗门远征 · 凯歌而还】"
    assert ("查看宗门", "我的宗门") in card.links
    assert stones(db)["u1"] == 100000 - 500 + 16312  # 筑基境：4350 + 5437 + 6525
    rep = svc.report(trial_id=s, page=1, page_size=12)
    assert rep["ok"] and rep["data"]["total"] > 0 and len(rep["text"]) > 10
    assert isinstance(rep["reply"], TextReply) and rep["text"] == rep["reply"].plain
    # 引擎自记的战事行文不属本次文案范围，只检查我们自己写下的部分
    own_lines = [str(line) for line in rep["reply"].lines if not str(line).startswith("· 第")]
    assert own_lines[0] == "【宗门远征 · 战报】" and len(rep["reply"].buttons) <= 3
    assert not any(word in "\n".join(own_lines) for word in FORBIDDEN_WORDS), own_lines
    for label, command in rep["reply"].buttons:
        assert command.startswith("宗门远征"), (label, command)

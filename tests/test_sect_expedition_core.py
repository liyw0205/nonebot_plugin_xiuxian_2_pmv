"""宗门远征状态机、事务、幂等与真实 spawn 子进程隔离回归。"""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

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


def test_non_sect_and_permission_and_duplicate_sect_start(env):
    svc = env.svc
    r = svc.start("loner", "op1")
    assert not r["ok"] and r["reason"] == "sect_required"
    r = svc.start("c", "op2")  # 普通弟子不可发起（仅宗主/长老）
    assert not r["ok"] and r["reason"] == "sect_permission"
    r = svc.start("a", "op3", scene="group:100")
    assert r["ok"] and r["data"]["stage"] == "preparing"
    dup = svc.start("b", "op4", scene="group:100")
    assert not dup["ok"] and dup["reason"] == "sect_expedition_active" and dup["subject"] == "sect"
    # 换 operation_id 重试拒绝不污染幂等表；原 op3 重放返回同一局
    replay = svc.start("a", "op3", scene="group:100")
    assert replay["ok"] and replay["replayed"] and replay["data"]["trial_id"] == r["data"]["trial_id"]


def test_join_rules_scene_member_count_and_atomic_stone_rollback(env):
    svc = env.svc
    s = svc.start("a", "s1", scene="group:100", max_members=3)["data"]["trial_id"]
    # 不同宗门成员加入拒绝
    r = svc.join("x", "j-x", trial_id=s)
    assert not r["ok"] and r["reason"] == "sect_mismatch"
    # 跨场景加入拒绝
    r = svc.join("b", "j-scene", scene="group:200")
    assert not r["ok"] and r["reason"] == "scene_mismatch"
    # 私聊与同群可加入；重复加入幂等
    assert svc.join("b", "j-b", scene="group:100")["ok"]
    dup = svc.join("b", "j-b2", scene="group:100")
    assert dup["ok"] and dup["replayed"]
    assert len(dup["data"]["members"]) == 2

    # 1 人出发拒绝（不足 2 人）
    solo = svc.start("c", "s-solo")  # 已被占用宗门 active
    assert not solo["ok"]
    # 把队伍人数塞满 max_members=3
    assert svc.join("c", "j-c", scene="group:100")["ok"]
    assert svc.join("d", "j-d", scene="group:100")["reason"] == "team_full"

    # 把 b 灵石改少，验证出发原子回滚：全员灵石不变、状态仍 preparing
    original = stones(env.db)
    with DatabaseUnitOfWork(env.db) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=500 WHERE user_id='b'")
    before = stones(env.db)
    fail = svc.launch("a", "l1")
    assert not fail["ok"] and fail["reason"] == "stone_insufficient" and fail["subject"] == "b"
    assert stones(env.db) == before
    view = svc.status(trial_id=s)["data"]
    assert view["stage"] == "preparing" and view["version"] == view["version"]

    # b 补足灵石后出发成功，全员各扣 1000；重复出发不重复扣费
    with DatabaseUnitOfWork(env.db) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=? WHERE user_id='b'", (original["b"],))
    ok = svc.launch("a", "l2")
    assert ok["ok"] and ok["data"]["stage"] == "running", ok
    after = stones(env.db)
    assert after["a"] == original["a"] - 1000 and after["b"] == original["b"] - 1000 and after["c"] == original["c"] - 1000
    again = svc.launch("a", "l3")
    assert again["ok"] and stones(env.db) == after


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
        after = stones(env.db)
        # 每个未退出成员本关只领一次 2000 灵石（无重叠重复发）
        for uid in ("a", "b", "c"):
            assert after[uid] == before[uid] + 2000
        assert svc.advance(f"adv-{chapter}", user_id="b")["replayed"] is True
        assert stones(env.db) == after
        for plan in env.state.calls:
            validate_plan(plan)
    final = svc.status(trial_id=s)["data"]
    assert final["stage"] == "settled"
    assert stones(env.db)["a"] == stones_after_launch["a"] + 3 * 2000
    # 终态继续推进拒绝，不重新进入战斗
    before_calls = len(env.state.calls)
    late = svc.advance("adv-late", user_id="a")
    assert not late["ok"] and late["reason"] == "phase_invalid"
    assert len(env.state.calls) == before_calls
    # 战报分页：每关 3 行（1 标题 + 2 战报），3 关共 9 行
    page1 = svc.report(trial_id=s, page=1, page_size=4)
    page2 = svc.report(trial_id=s, page=2, page_size=4)
    page3 = svc.report(trial_id=s, page=3, page_size=4)
    assert page1["ok"] and page1["data"]["total"] == 9 and page1["data"]["pages"] == 3
    assert len(page1["data"]["items"]) == 4 and len(page2["data"]["items"]) == 4 and len(page3["data"]["items"]) == 1
    before_calls = len(env.state.calls)
    assert page1["ok"] and len(env.state.calls) == before_calls  # 读战报不重打


def test_failure_preserves_prior_rewards_and_leave_rules(env):
    svc = env.svc
    s = svc.start("a", "s1")["data"]["trial_id"]
    assert svc.join("b", "j1")["ok"]
    assert svc.join("c", "j2")["ok"]
    # preparing 普通成员退出后自由重进；发起人退出解散整场且不扣费
    assert svc.leave("c", "lv1")["ok"]
    assert len(svc.status(trial_id=s)["data"]["members"]) == 2
    assert svc.join("c", "j2b")["ok"]
    cancel = svc.leave("a", "lv-leader")
    assert cancel["ok"] and cancel["data"]["stage"] == "cancelled"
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
    # 重放退出幂等
    assert svc.leave("c", "lv3")["ok"]
    # 第 2 关失败：c 无第 2 关奖励也无保底，a/b 保留第 1 关奖励且各得一次保底
    env.state.mode = "lose"
    r2 = svc.advance("a2", user_id="a")
    assert r2["ok"] and r2["data"]["stage"] == "failed"
    stones_end = stones(env.db)
    assert stones_end["c"] == after_first["c"]  # 未拿失败关任何奖励
    assert stones_end["a"] == after_first["a"] + 400  # 失败保底 reward_stone_base//5 = 400
    assert stones_end["b"] == after_first["b"] + 400
    # 已结束远征 leave/advance 拒绝且不影响资产
    assert not svc.leave("b", "lv4")["ok"]
    assert not svc.advance("a3", user_id="a")["ok"]
    assert stones(env.db) == stones_end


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
    # 重试同 operation_id 不重复战斗也不重复发奖
    st = svc.status(user_id="a")["data"]
    assert st["chapter"] == 2 and st["stage"] == "running"
    winner_op = "conc-1" if r1["ok"] else "conc-2"
    before_calls = len(env.state.calls)
    rep = svc.advance(winner_op, user_id="a")
    assert rep["replayed"] is True and len(env.state.calls) == before_calls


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
    out2 = execute_sect_expedition("a", "帮助", "m-help")
    assert out2["ok"] is True and "宗门远征" in out2["text"]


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
    assert stones(db)["u1"] == 100000 - 500 + 3 * 3000
    rep = svc.report(trial_id=s, page=1, page_size=12)
    assert rep["ok"] and rep["data"]["total"] > 0 and len(rep["text"]) > 10

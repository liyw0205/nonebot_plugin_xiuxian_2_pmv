"""Pure read-only growth coach: suggests concrete next steps without executing them."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...infrastructure.clock import SystemClock
from ...infrastructure.config.main import XiuConfig, added_ranks, convert_rank
from ...infrastructure.database import DatabaseUnitOfWork
from ...paths import get_paths
from ..daily.domain import DailyActor
from ..growth.domain import CATALOG, GOALS

logger = logging.getLogger(__name__)

BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")
MAX_TEXT_CHARS = 1200

# Shown once at the end when some read-only sources were unavailable; never names tables or fields.
GAP_NOTE = "有些记录暂时看不到，先按眼前能做的安排。"

# 今日修行来源的内部标识 -> 玩家看得懂的名字。
SOURCE_LABELS = {
    "tasks": "每日任务",
    "sect_weekly": "宗门周常",
    "pet_travel": "宠物游历",
    "activity": "活动",
    "demon_reward": "魔修战功",
    "work": "悬赏历练",
    "map": "地图委托",
    "dongfu": "洞府灵田",
}

# Only real on_command / CommandSpec names and on_regex patterns verified in the repo.
VERIFIED_COMMANDS = frozenset({
    "我要修仙",
    "修仙签到",
    "我的状态",
    "我的修仙信息",
    "突破",
    "直接突破",
    "渡厄突破",
    "渡劫",
    "开始渡劫",
    "我的突破概率",
    "修炼",
    "闭关",
    "出关",
    "丹药背包",
    "使用",
    "我的背包",
    "我的装备",
    "快速对比",
    "饰品背包",
    "饰品帮助",
    "饰品预设",
    "快速装备饰品",
    "快速装备饰品 1",
    "快速装备饰品 2",
    "快速装备饰品 3",
    "今日修行",
    "修行领取",
    "我的任务",
    "每日任务",
    "领取任务奖励",
    "领取任务奖励 每日",
    "领取任务奖励 周常",
    "修行目标",
    "修行目标 开启",
    "领取成长奖励",
    "悬赏令",
    "悬赏令查看",
    "悬赏令结算",
    "地图",
    "地图委托",
    "委托完成",
    "我的洞府",
    "洞府收获",
    "副本帮助",
    "副本信息",
    "宠物游历",
    "宠物游历状态",
    "领取宠物游历",
    "活动中心",
    "活动任务",
    "活动任务领取",
    "宗门列表",
    "加入宗门",
    "我的宗门",
    "宗门帮助",
    "宗门周常",
    "领取宗门周常",
    "宗门任务接取",
    "宗门任务完成",
    "仙肆查看",
    "仙肆查看 丹药",
    "仙肆查看 装备",
})

# Goal -> (view/advance command, direct action command when in-progress)
GOAL_COMMANDS = {
    "sign_once": ("修仙签到", "修仙签到"),
    "cultivate_30": ("修炼", "修炼"),
    "closing_once": ("出关", "出关"),
    "work_once": ("悬赏令查看", "悬赏令查看"),
    "boss_once": ("查询世界BOSS", "查询世界BOSS"),
    "map_once": ("地图委托", "地图委托"),
    "sect_once": ("宗门任务接取", "宗门任务接取"),
    "dungeon_once": ("副本信息", "副本信息"),
}

# Verified non-on_command commands that are real (regex / documented in GOALS).
_EXTRA_VERIFIED = {"查询世界BOSS"}
VERIFIED_COMMANDS = frozenset(VERIFIED_COMMANDS | _EXTRA_VERIFIED)

USER_COLUMNS = (
    "user_id", "level", "exp", "stone", "hp", "mp", "root", "root_type",
    "sect_id", "user_stamina", "is_sign", "level_up_cd", "level_up_rate",
)
EQUIP_TYPES = ("法器", "防具")


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def _fmt(value: int | float) -> str:
    n = int(value)
    if abs(n) >= 100_000_000:
        return f"{n / 100_000_000:.2f}亿"
    if abs(n) >= 10_000:
        return f"{n / 10_000:.2f}万"
    return str(n)


def _is_known_command(command: str) -> bool:
    if command in VERIFIED_COMMANDS:
        return True
    return any(command.startswith(f"{cmd} ") for cmd in VERIFIED_COMMANDS)


def _item_catalog() -> dict[str, dict]:
    """Load item definitions from static JSON files (read-only, no DB)."""
    catalog: dict[str, dict] = {}
    data_dir = Path(get_paths().data)
    for rel in ("丹药/丹药.json", "丹药/炼丹丹药.json", "装备/法器.json", "装备/防具.json"):
        path = data_dir / rel
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(raw, dict):
            for item_id, info in raw.items():
                if isinstance(info, dict) and info.get("name"):
                    try:
                        iid = int(item_id)
                    except (TypeError, ValueError):
                        continue
                    merged = dict(info)
                    merged["goods_id"] = iid
                    catalog[iid] = merged
    return catalog


def _level_catalog() -> dict[str, dict]:
    try:
        raw = json.loads((Path(get_paths().data) / "境界.json").read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


@dataclass
class _Context:
    profile: dict
    gaps: list[str]
    cd_row: dict | None = None
    back_rows: list[dict] | None = None
    back_missing: bool = False
    sign_today: bool = False


class GrowthCoachService:
    """Combine read-only SQL and Growth/Daily read APIs into 3-5 ranked tips."""

    def __init__(
        self,
        game_db,
        player_db,
        growth_application=None,
        daily_overview_application=None,
        clock=None,
    ):
        self.game_db = str(game_db) if game_db else ""
        self.player_db = str(player_db) if player_db else ""
        self.growth_application = growth_application
        self.daily_overview_application = daily_overview_application
        self.clock = clock or SystemClock()

    def _now(self) -> datetime:
        now = self.clock.now() if callable(getattr(self.clock, "now", None)) else self.clock()
        if now.tzinfo is None:
            now = now.replace(tzinfo=BUSINESS_ZONE)
        return now

    def advise(self, user_id: str, *, config: dict | None = None) -> dict:
        cfg = dict(config or {})
        uid = str(user_id or "").strip()
        enabled = cfg.get("growth_coach_enabled", True) is not False
        if not enabled:
            disabled_reply = build_disabled_reply()
            return {
                "ok": False,
                "reason": "feature_disabled",
                "subject": "growth_coach",
                "reply": disabled_reply,
                "text": disabled_reply.plain,
                "advice": [],
                "data_gaps": [],
            }
        context = self._load_context(uid)
        if context is None:
            missing_reply = build_not_started_reply()
            return {
                "ok": False,
                "reason": "user_missing",
                "subject": "profile",
                "reply": missing_reply,
                "text": missing_reply.plain,
                "advice": [],
                "data_gaps": ["还没查到这个角色的修仙档案"],
            }

        growth_status = self._read_growth(uid, context.gaps, cfg)
        if cfg.get("daily_relief_enabled", True) is False:
            daily_entries = None
            context.gaps.append("今日修行还没开通，这部分先不参考")
        else:
            daily_entries = self._read_daily(uid, context, context.gaps)

        advice = self._build_rules(context, growth_status, daily_entries, cfg)
        # Normalize priority, deduplicate commands, keep 3..5 (or as many as safely available)
        deduped = []
        seen_cmd = set()
        for item in advice:
            cmd = item["command"]
            if cmd in seen_cmd and len(advice) > 3:
                continue
            seen_cmd.add(cmd)
            deduped.append(item)
        deduped = deduped[:5]
        while len(deduped) < 3:
            extra = self._fallback_advice(context, len(deduped) + 1)
            if any(x["command"] == extra["command"] for x in deduped):
                break
            deduped.append(extra)
        for idx, item in enumerate(deduped, 1):
            item["priority"] = idx

        gaps = list(dict.fromkeys(context.gaps))
        advice_reply = build_advice_reply(
            deduped, level=str(context.profile.get("level") or ""), gaps=gaps, subject="growth_coach"
        )
        return {
            "ok": True,
            "level": context.profile.get("level"),
            "advice": deduped,
            "data_gaps": gaps,
            "reply": advice_reply,
            "text": advice_reply.plain,
        }

    # ------------------------------------------------------------------
    # Read-only data collection
    # ------------------------------------------------------------------
    def _load_context(self, uid: str) -> _Context | None:
        gaps: list[str] = []
        profile = None
        if not self.game_db or not Path(self.game_db).is_file():
            gaps.append("暂时找不到这个角色的修仙档案")
            return None
        try:
            with DatabaseUnitOfWork(self.game_db, read_only=True, require_exists=True) as uow:
                cols = {r["name"] for r in uow.query_all("PRAGMA table_info(user_xiuxian)")}
                if "user_id" not in cols:
                    gaps.append("档案记录不完整，这次只按能看到的信息给建议")
                    return None
                select_cols = [c for c in USER_COLUMNS if c in cols]
                row = uow.query_one(
                    f"SELECT {','.join(select_cols)} FROM user_xiuxian WHERE user_id=?",
                    (uid,),
                )
                profile = dict(row) if row else None
        except Exception as exc:
            gaps.append("档案暂时读不出来，先按眼前能做的安排")
            return None
        if profile is None:
            return None

        ctx = _Context(profile=profile, gaps=gaps, back_rows=None)
        now = self._now()

        # user_cd (game_db): type 0=正常, 1=闭关, 2=悬赏, 3=秘境, 4=虚神界闭关, 5=修炼
        try:
            with DatabaseUnitOfWork(self.game_db, read_only=True, require_exists=True) as uow:
                ctx.cd_row = uow.query_one(
                    "SELECT type, create_time FROM user_cd WHERE user_id=?", (uid,)
                )
        except sqlite3.OperationalError as exc:
            ctx.cd_row = None
            gaps.append("看不全你此刻正在忙什么，建议里可能重复已经做过的事")
        except Exception:
            ctx.cd_row = None

        # back items (game_db)
        try:
            with DatabaseUnitOfWork(self.game_db, read_only=True, require_exists=True) as uow:
                cols = {r["name"] for r in uow.query_all("PRAGMA table_info(back)")}
                if not cols:
                    raise sqlite3.OperationalError("no such table: back")
                need = ["goods_id", "goods_name", "goods_type", "goods_num", "state"]
                sel = [c for c in need if c in cols]
                ctx.back_rows = [
                    dict(r) for r in uow.query_all(
                        f"SELECT {','.join(sel)} FROM back WHERE user_id=?", (uid,)
                    )
                ]
        except Exception:
            ctx.back_rows = None
            ctx.back_missing = True
            gaps.append("背包暂时翻不开，丹药和装备这部分先不参考")

        # Sign-in daily reset: compare sign_in flag with latest sign_in_operations date if available.
        ctx.sign_today = bool(_to_int(profile.get("is_sign"), 0))
        if ctx.sign_today:
            try:
                with DatabaseUnitOfWork(self.game_db, read_only=True, require_exists=True) as uow:
                    sign_row = uow.query_one(
                        "SELECT MAX(created_at) AS last_at FROM sign_in_operations WHERE user_id=?",
                        (uid,),
                    )
                    last_at = sign_row.get("last_at") if sign_row else None
                    if last_at:
                        parsed = _parse_dt(last_at)
                        if parsed is not None:
                            ctx.sign_today = parsed.astimezone(BUSINESS_ZONE).date() == now.astimezone(BUSINESS_ZONE).date()
            except Exception:
                # Cannot verify date; trust is_sign but note gap.
                gaps.append("签到的具体日期没法核对，先按档案上记的签到状态判断")
        return ctx

    def _read_growth(self, uid: str, gaps: list[str], cfg: dict) -> dict | None:
        enabled_cfg = cfg.get("growth_guide_enabled", True) is True
        app = self.growth_application
        if app is None and self.player_db and self.game_db and Path(self.player_db).is_file():
            try:
                from ..growth.application import GrowthGuideApplication
                app = GrowthGuideApplication(
                    self.player_db,
                    self.game_db,
                    clock=self.clock,
                    enabled=lambda: enabled_cfg,
                )
            except Exception as exc:
                gaps.append("修行目标暂时看不了，这部分先不参考")
                return None
        if app is None:
            gaps.append("修行目标暂时看不了，这部分先不参考")
            return None
        actor = SimpleNamespace(user_id=uid)
        try:
            status = app.status(actor, None)
        except DomainError as exc:
            reason = str(exc.details.get("reason") or exc.code)
            gaps.append("修行目标暂时看不了，这部分先不参考")
            return None
        except sqlite3.OperationalError as exc:
            gaps.append("修行目标还没备好，可以晚点发送「修行目标」看看")
            return None
        except Exception as exc:
            gaps.append("修行目标暂时看不了，这部分先不参考")
            return None
        if not getattr(status, "enabled", True) and not enabled_cfg:
            gaps.append("修行目标功能开关已关闭，未纳入目标建议")
            return None
        return {
            "initialized": bool(getattr(status, "initialized", False)),
            "enabled": bool(getattr(status, "enabled", True)) and enabled_cfg,
            "goals": tuple(getattr(status, "goals", ()) or ()),
            "optional_used": _to_int(getattr(status, "optional_used", 0)),
            "graduation_state": str(getattr(status, "graduation_state", "") or ""),
        }

    def _read_daily(self, uid: str, ctx: _Context, gaps: list[str]) -> list[Any] | None:
        app = self.daily_overview_application
        if app is None:
            # Only query safe summary via read-only SQL fallback instead of forcing construction.
            entries = self._read_tasks_sql(uid, ctx, gaps)
            return entries
        # DailyOverviewApplication.read uses read_only=True UOW and providers only read SQL.
        # Guard: only reuse when it exposes a read-only `read` method.
        read_method = getattr(app, "read", None)
        if not callable(read_method):
            gaps.append("daily_overview_application 不提供只读 read 接口，未调用")
            return self._read_tasks_sql(uid, ctx, gaps)
        try:
            actor = DailyActor(f"coach:{uid}", uid)
            overview = read_method(actor, None, 1)
            entries = list(getattr(overview, "entries", ()) or ())
            # Read remaining pages read-only up to total so claimable on later pages is visible.
            total = _to_int(getattr(overview, "total", len(entries)))
            page = 2
            while len(entries) < total and page <= 30:
                more = read_method(actor, None, page)
                more_entries = list(getattr(more, "entries", ()) or ())
                if not more_entries:
                    break
                entries.extend(more_entries)
                page += 1
            unavailable = {e.source_key for e in entries if getattr(e, "state", "") == "unavailable"}
            if unavailable:
                gaps.append(f"今日修行部分来源不可用（{', '.join(sorted(unavailable))}），相关可领取项可能未计入")
            return entries
        except Exception as exc:
            gaps.append(f"今日修行只读读取失败（{type(exc).__name__}），已改用任务表只读兜底")
            return self._read_tasks_sql(uid, ctx, gaps)

    def _read_tasks_sql(self, uid: str, ctx: _Context, gaps: list[str]) -> list[Any] | None:
        if not self.player_db or not Path(self.player_db).is_file():
            gaps.append("player_db 不可用且未提供今日修行接口，无法查询每日任务进度")
            return None
        try:
            with DatabaseUnitOfWork(self.player_db, read_only=True, require_exists=True) as uow:
                row = uow.query_one(
                    "SELECT daily_period, daily_progress, daily_claimed FROM xiuxian_tasks WHERE user_id=?",
                    (uid,),
                )
        except Exception:
            gaps.append("每日任务记录暂时读不到，今天可领的奖励先没法核对")
            return None
        from ..tasks.definitions import TASKS
        today_key = self._now().astimezone(BUSINESS_ZONE).strftime("%Y-%m-%d")
        result = []
        if row and str(row.get("daily_period") or "") == today_key:
            try:
                progress = json.loads(row.get("daily_progress") or "{}")
                claimed = set(json.loads(row.get("daily_claimed") or "[]"))
            except Exception:
                progress, claimed = {}, set()
            for t in TASKS:
                if t.cycle != "daily":
                    continue
                p = _to_int(progress.get(t.key, 0))
                state = "claimed" if t.key in claimed else ("claimable" if p >= t.target else "running")
                result.append(SimpleNamespace(source_key="tasks", title=t.name, state=state, detail_command="领取任务奖励"))
        return result

    # ------------------------------------------------------------------
    # Rule engine
    # ------------------------------------------------------------------
    def _build_rules(self, ctx: _Context, growth: dict | None, daily: list[Any] | None, cfg: dict) -> list[dict]:
        p = ctx.profile
        level = str(p.get("level") or "江湖好手")
        exp = max(0, _to_int(p.get("exp"), 0))
        hp = max(0, _to_int(p.get("hp"), 0))
        mp = max(0, _to_int(p.get("mp"), 0))
        stone = _to_int(p.get("stone"), 0)
        stamina = _to_int(p.get("user_stamina"), 0)
        max_stamina = _to_int(cfg.get("max_stamina"), getattr(XiuConfig(), "max_stamina", 500) or 500)
        max_hp = max(1, exp // 2)
        hp_pct = hp / max_hp if max_hp else 1.0
        injured = hp <= exp / 10 or hp_pct < 0.3

        cd = ctx.cd_row or {}
        cd_type = _to_int(cd.get("type"), 0) if cd else 0
        cd_state_names = {1: "闭关中", 2: "悬赏进行中", 3: "秘境探索中", 4: "虚神界闭关中", 5: "修炼中"}
        busy_label = cd_state_names.get(cd_type, "忙碌中")

        items: list[dict] = []

        def add(priority: int, title: str, reason: str, command: str, category: str):
            if not command or not _is_known_command(command):
                logger.warning("Skipping unverified coach command: %s", command)
                return
            items.append({
                "priority": priority,
                "title": title,
                "reason": reason,
                "command": command,
                "category": category,
                "actionable": True,
            })

        # 1. HP recovery — highest priority when injured.
        if injured:
            catalog = _item_catalog()
            hp_pills = self._usable_hp_pills(ctx, catalog, level)
            if hp_pills:
                best_name, qty = hp_pills[0]
                add(1, "服用回血丹恢复气血",
                    f"你现在气血只剩 {hp}/{_fmt(max_hp)}（约{hp_pct * 100:.1f}%），受了重伤，切磋之类的活动会受限，自身也不会自动回血；背包里的「{best_name}」还有 {qty} 颗，正好可以服下。",
                    f"使用 {best_name}", "恢复")
            else:
                # 闭关 itself is NOT blocked by injury, and 出关 restores HP.
                if cd_type == 1:
                    add(1, "出关结算恢复气血",
                        f"你正在闭关，但气血只剩 {hp}，已受重伤；出关结算可恢复气血（上限为修为的一半 {_fmt(max_hp)}），还能拿到这段时间的修为。",
                        "出关", "恢复")
                elif cd_type == 0:
                    add(1, "进入闭关并通过出关恢复",
                        f"你现在气血只有 {hp}，约为上限的 {hp_pct * 100:.1f}%，已经受重伤；闭关不碍事，出关还能回满气血，背包里暂时没有合用的回血丹。",
                        "闭关", "恢复")
                else:
                    add(1, "查看丹药背包准备回血",
                        f"当前气血 {hp}（{hp_pct * 100:.1f}%）处于重伤危险线且正在{busy_label}；建议先结束当前玩法后使用回血丹恢复。",
                        "丹药背包", "恢复")
            if stone > 0 or not hp_pills:
                add(2, "查看背包与仙肆回血丹",
                    f"气血 {hp}/{_fmt(max_hp)} 偏低，背包暂无可立即使用的回血丹；可打开丹药背包查看或用仙肆查看丹药。",
                    "丹药背包" if not hp_pills else "仙肆查看 丹药", "恢复")

        # 2. Breakthrough — if exp sufficient and not in cooldown.
        levels = convert_rank("江湖好手")[1]
        level_data = _level_catalog()
        next_level = None
        need_exp = None
        if level in levels:
            idx = list(levels).index(level)
            if idx < len(levels) - 1:
                next_level = levels[idx + 1]
                need_exp = _to_int((level_data.get(next_level) or {}).get("power"), 0)
        trib_min = getattr(XiuConfig(), "tribulation_min_level", "祭道境圆满")
        needs_tribulation = (
            level.endswith("圆满") and level in levels and trib_min in levels
            and levels.index(level) >= levels.index(trib_min)
        )
        in_cd = False
        if p.get("level_up_cd"):
            last_cd = _parse_dt(p.get("level_up_cd"))
            cd_minutes = float(getattr(XiuConfig(), "level_up_cd", 0) or 0)
            if last_cd is not None and cd_minutes > 0:
                if (datetime.now(timezone.utc) - last_cd.astimezone(timezone.utc)).total_seconds() < cd_minutes * 60:
                    in_cd = True

        if need_exp is not None and exp >= need_exp and not in_cd:
            base_prio = 2 if injured else 1
            if needs_tribulation:
                add(base_prio, f"修为已满，渡劫冲击{next_level}",
                    f"当前境界 {level}，修为 {_fmt(exp)} 已达到下一境界 {next_level} 所需 {_fmt(need_exp)}；该境界需渡劫突破。",
                    "开始渡劫", "突破")
                add(base_prio + 1, "查看渡劫成功率与准备",
                    f"准备冲击 {next_level}（修为已达标 {_fmt(exp)}/{_fmt(need_exp)}），可先查看当前渡劫概率和消耗。",
                    "渡劫", "突破")
            else:
                has_pill = any(
                    _to_int(b.get("goods_id")) == 1999 and _to_int(b.get("goods_num")) > 0
                    for b in (ctx.back_rows or ())
                )
                cmd = "渡厄突破" if has_pill else "直接突破"
                extra_note = "背包有渡厄丹可护身，推荐渡厄突破。" if has_pill else "无渡厄丹时直接突破失败会损失少量修为但累积下次成功率。"
                add(base_prio, f"修为达标，突破至{next_level}",
                    f"当前 {level}，修为 {_fmt(exp)} 已够突破到 {next_level}（需 {_fmt(need_exp)}），气血 {hp}/{_fmt(max_hp)}。{extra_note}",
                    cmd, "突破")
                add(base_prio + 1, "查看突破概率与统计",
                    f"当前境界 {level} 修为已满足突破条件（{_fmt(exp)}/{_fmt(need_exp)}），突破前可确认成功率。",
                    "我的突破概率", "突破")
        elif in_cd and next_level is not None:
            add(4, "突破冷却中，查看突破信息",
                f"修为 {_fmt(exp)} 已接近或满足 {next_level} 要求，但当前处于突破冷却期，可先查看突破概率。",
                "突破", "突破")

        # 3. Growth guide goals (initialization, claimable rewards, focused goal progress).
        if growth is not None:
            if not growth["initialized"]:
                if growth["enabled"]:
                    add(2 if not injured else 3, "开启修行目标领新手灵石",
                        f"你当前 {level}、灵石 {_fmt(stone)}，尚未开启修行目标；开启后按步完成目标可领灵石奖励。",
                        "修行目标 开启", "目标")
                else:
                    ctx.gaps.append("修行目标已关闭且当前角色未初始化，未提供初始化建议")
            else:
                if not growth["enabled"]:
                    ctx.gaps.append("修行目标功能开关已关闭，未生成目标领奖/推进建议")
                else:
                    claimable_goals = []
                    progress_goals = []
                    for gs in growth["goals"]:
                        key = getattr(gs, "goal_key", "")
                        claim_state = getattr(gs, "claim_state", "")
                        state = getattr(gs, "state", "")
                        if key not in CATALOG:
                            continue
                        goal = CATALOG[key]
                        # GoalStatus in this repo uses claim_state: applied / available / blocked.
                        is_claimable = (claim_state == "available") if claim_state != "applied" else False
                        # Also accept simplified test doubles exposing state == 'available' + amount>=target.
                        if claim_state not in ("available", "applied", "blocked"):
                            is_claimable = (state == "available" and _to_int(getattr(gs, "amount", 0)) >= goal.target)
                        amount = _to_int(getattr(gs, "amount", 0), 0)
                        if is_claimable and claim_state != "blocked":
                            claimable_goals.append(goal)
                        elif claim_state not in ("applied",) and amount < goal.target:
                            progress_goals.append((goal, amount))

                    for goal in claimable_goals[:1]:
                        add(2 if goal.kind != "optional" else 3,
                            f"领取成长奖励「{goal.title}」",
                            f"修行目标「{goal.title}」已达成，可领取对应灵石奖励；当前灵石 {_fmt(stone)}。",
                            f"领取成长奖励 {goal.title}", "目标")
                    # Next focused uncompleted goal
                    if not claimable_goals and progress_goals:
                        goal, amount = progress_goals[0]
                        view_cmd, act_cmd = GOAL_COMMANDS.get(goal.key, ("修行目标", ""))
                        cmd = view_cmd
                        if goal.key == "sign_once" and not ctx.sign_today and cd_type == 0:
                            cmd = "修仙签到"
                            reason = f"今日尚未签到，当前灵石 {_fmt(stone)}；发送「修仙签到」即可签到并推进成长目标「{goal.title}」。"
                        elif goal.key == "closing_once" and cd_type == 1:
                            cmd = "出关"
                            reason = f"你正在闭关中（气血 {hp}/{_fmt(max_hp)}），发送「出关」结算即可完成目标「{goal.title}」并恢复气血。"
                        else:
                            reason = f"成长目标「{goal.title}」进度 {amount}/{goal.target}（{goal.description}），当前境界 {level}，可前往推进。"
                        add(3, f"推进成长目标：{goal.title}", reason, cmd, "目标")

        # 4. Daily claimable rewards (from read-only overview or SQL).
        if daily is not None:
            claimable = [e for e in daily if getattr(e, "state", "") == "claimable"]
            if claimable:
                titles = "、".join(str(getattr(e, "title", "")) for e in claimable[:3])
                add(2 if not injured else 4, "领取今日修行可领奖励",
                    f"今日修行有 {len(claimable)} 项奖励可领取（{titles}），不领可能错过每日重置；当前灵石 {_fmt(stone)}。",
                    "修行领取", "资源")
            if not ctx.sign_today and cd_type == 0:
                add(2, "完成今日修仙签到",
                    f"今日尚未完成签到（当前境界 {level}、灵石 {_fmt(stone)}），签到可获灵石并推进每日任务与成长目标。",
                    "修仙签到", "资源")

        # 5. Cultivation / closing based on stamina & busy state.
        if cd_type == 0:
            if stamina >= max(10, int(max_stamina * 0.3)):
                add(3, "体力充足，开始修炼积累修为",
                    f"当前体力 {stamina}/{max_stamina} 充足、境界 {level}、修为 {_fmt(exp)}，当前空闲可直接修炼。",
                    "修炼", "修炼")
            elif stamina < max_stamina * 0.2:
                if stone > 0:
                    add(4, "体力偏低，闭关挂机修炼",
                        f"当前体力仅 {stamina}/{max_stamina}，闭关挂机不受体力消耗限制且出关可恢复状态；当前灵石 {_fmt(stone)}。",
                        "闭关", "修炼")
                else:
                    add(4, "体力偏低，查看当前状态",
                        f"当前体力 {stamina}/{max_stamina} 较低且灵石不足（{_fmt(stone)}），可查看状态并规划恢复。",
                        "我的状态", "修炼")
            else:
                add(3, "继续修炼提升修为",
                    f"当前空闲，体力 {stamina}/{max_stamina}，境界 {level} 修为 {_fmt(exp)}，持续修炼稳步提升。",
                    "修炼", "修炼")
        elif cd_type == 1:
            add(3, "正在闭关，择时出关结算",
                f"你正处于闭关状态（气血 {hp}/{_fmt(max_hp)}、真元 {mp}/{_fmt(exp)}），闭关结束后发送出关领取修为并恢复状态。",
                "出关", "修炼")

        # 6. Equipment comparison / improvement.
        eq_advice = self._equipment_advice(ctx)
        if eq_advice:
            items.append(eq_advice)
        elif ctx.back_missing:
            pass

        # 7. Sect guidance when unaffiliated.
        if not p.get("sect_id") and level not in ("江湖好手",):
            add(4, "查看宗门列表寻找宗门",
                f"你当前境界 {level} 尚未加入宗门；加入宗门后可接宗门任务、领宗门丹药并参与宗门周常（需自行选择目标宗门ID）。",
                "宗门列表", "宗门")

        # 8. Fallback safe checks to always have useful entries.
        items.extend([
            {
                "priority": 99, "title": "查看今日修行总览",
                "reason": f"当前境界 {level}、灵石 {_fmt(stone)}，查看今日任务、悬赏与活动进度安排修行路线。",
                "command": "今日修行", "category": "资源", "actionable": True,
            },
            {
                "priority": 100, "title": "查看角色当前状态",
                "reason": f"核对气血 {hp}/{_fmt(max_hp)}、真元 {mp}、修为 {_fmt(exp)} 与体力 {stamina}/{max_stamina}。",
                "command": "我的状态", "category": "修炼", "actionable": True,
            },
            {
                "priority": 101, "title": "查看成长目标",
                "reason": "查看新手修行目标与领奖记录，按步骤拿齐成长灵石奖励。",
                "command": "修行目标", "category": "目标", "actionable": True,
            },
        ])

        # Sort by priority, dedupe by (command) first then allow distinct titles if space
        items.sort(key=lambda x: x["priority"])
        ordered = []
        seen_keys = set()
        for it in items:
            k = it["command"]
            if k in seen_keys:
                continue
            seen_keys.add(k)
            ordered.append(it)

        # Ensure 3..5 suggestions whenever possible
        if len(ordered) < 3:
            for fb in (
                {"title": "查看背包与丹药", "reason": f"当前灵石 {_fmt(stone)}、境界 {level}，检查背包丹药和装备储备。", "command": "丹药背包", "category": "资源"},
                {"title": "查看个人装备", "reason": f"查看当前境界 {level} 下的已穿戴装备，确认是否有提升空间。", "command": "我的装备", "category": "装备"},
            ):
                if fb["command"] not in seen_keys:
                    seen_keys.add(fb["command"])
                    ordered.append({**fb, "priority": len(ordered) + 1, "actionable": True})
                if len(ordered) >= 3:
                    break

        top = ordered[:5]
        for i, it in enumerate(top, 1):
            it["priority"] = i
        return top

    def _fallback_advice(self, ctx: _Context, prio: int) -> dict:
        return {
            "priority": prio,
            "title": "查看今日修行安排",
            "reason": f"当前境界 {ctx.profile.get('level')}，可查看今日任务、签到和可领取奖励。",
            "command": "今日修行",
            "category": "资源",
            "actionable": True,
        }

    def _usable_hp_pills(self, ctx: _Context, catalog: dict[int, dict], level: str) -> list[tuple[str, int]]:
        if ctx.back_rows is None:
            return []
        user_rank = convert_rank(level)[0]
        if user_rank is None:
            user_rank = 0
        add_r = added_ranks()
        found = []
        for row in ctx.back_rows:
            qty = _to_int(row.get("goods_num"), 0)
            if qty <= 0:
                continue
            gid = _to_int(row.get("goods_id"))
            info = catalog.get(gid)
            if not info or info.get("buff_type") != "hp":
                continue
            gr = _to_int(info.get("rank"), 1) + add_r - 2
            # Mortals bypass rank limit; otherwise goods_rank >= user_rank and not too low.
            if str(ctx.profile.get("root")) != "凡人" and gr < user_rank:
                continue
            if info.get("all_num") is not None:
                # remaining limit not available per-row without all_num, skip conservative if >0
                pass
            found.append((str(info.get("name")), qty, _to_int(info.get("rank"), 1)))
        # Prefer highest rank pill (larger heal) — sort desc by rank
        found.sort(key=lambda x: -x[2])
        return [(name, qty) for name, qty, _ in found]

    def _equipment_advice(self, ctx: _Context) -> dict | None:
        rows = ctx.back_rows
        if rows is None:
            return None
        catalog = _item_catalog()
        user_rank = convert_rank(str(ctx.profile.get("level") or ""))[0] or 0
        add_r = added_ranks()
        reincarnation = str(ctx.profile.get("root_type")) in ("轮回道果", "真·轮回道果", "永恒道果", "命运道果")

        by_type: dict[str, list[tuple[dict, dict, int]]] = {t: [] for t in EQUIP_TYPES}
        for row in rows:
            gid = _to_int(row.get("goods_id"))
            info = catalog.get(gid)
            if not info:
                continue
            item_type = str(info.get("item_type") or "")
            if item_type not in EQUIP_TYPES or str(row.get("goods_type")) != "装备":
                continue
            if _to_int(row.get("goods_num"), 0) <= 0:
                continue
            equipped = _to_int(row.get("state"), 0) == 1
            by_type[item_type].append((info, row, 1 if equipped else 0))

        for slot, arr in by_type.items():
            equipped_list = [x for x in arr if x[2] == 1]
            unequipped = []
            for info, row, _ in arr:
                if _to_int(row.get("state"), 0) == 1:
                    continue
                raw_rank = _to_int(info.get("rank"), 1)
                gr = (23 if raw_rank == -5 else raw_rank) + add_r
                if reincarnation:
                    gr = max(1, gr + 3)
                # Use handler rule: user_rank (convert_rank) <= goods_rank_calculated passes
                if user_rank <= gr and " " not in str(info.get("name", "")):
                    unequipped.append((info, row))
            if equipped_list:
                cur_info = equipped_list[0][0]
                cur_rank = _to_int(cur_info.get("rank"), 0)
                cur_eff = cur_rank
                for info, _row in unequipped:
                    r = _to_int(info.get("rank"), 0)
                    # Lower numeric rank = higher tier in this catalog (54 is 下品符器, 1 is top, -5 special).
                    # Also compare atk/def bonus to avoid picking a mismatched type purely by rank.
                    if r < cur_rank and _score_eq(info) > _score_eq(cur_info) * 1.05:
                        name1 = str(cur_info["name"])
                        name2 = str(info["name"])
                        return {
                            "priority": 4,
                            "title": f"先对比{name1}与{name2}",
                            "reason": f"背包里的「{name2}」（品阶 {_rank_name(name2)}）或许胜过你现在的「{name1}」（品阶 {_rank_name(name1)}），先对比一下再决定要不要换。",
                            "command": f"快速对比 {name1} {name2}",
                            "category": "装备",
                            "actionable": True,
                        }
            elif unequipped:
                best = sorted(unequipped, key=lambda x: _score_eq(x[0]), reverse=True)[0][0]
                name = str(best["name"])
                if " " not in name:
                    return {
                        "priority": 4,
                        "title": f"给{slot}栏添件「{name}」",
                        "reason": f"你的{slot}栏还空着，背包里的「{name}」（品阶 {_rank_name(name)}）正好可以穿上。",
                        "command": f"使用 {name}",
                        "category": "装备",
                        "actionable": True,
                    }
        return None


def _score_eq(info: dict) -> float:
    return (
        float(info.get("atk_buff") or 0) * 2
        + float(info.get("def_buff") or 0)
        + float(info.get("mp_buff") or 0) * 0.5
    )


def _parse_dt(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=BUSINESS_ZONE)
    s = str(value).strip()
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        try:
            dt = datetime.strptime(s[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BUSINESS_ZONE)
    return dt



def _rank_name(item_name: str) -> str:
    """Return a player-facing grade for an item name, without internal rank values."""
    try:
        for info in _item_catalog().values():
            if str(info.get("name") or "") == str(item_name):
                grade = str(info.get("level") or "").strip()
                if grade:
                    return grade
    except Exception:
        pass
    return "未知品阶"


def build_advice_reply(advice, *, level="", gaps=(), subject=""):
    """Compose a player-facing suggestion card with blue command links and buttons."""
    from ...core.messaging import TextReply

    heading = "【修仙建议" + (f" · {level}" if level else "") + "】"
    lines = [heading, "---", "下面的建议只是给你参考，不会替你动手。"]
    links = []
    for idx, item in enumerate(list(advice)[:5], 1):
        title = str(item.get("title") or "").strip()
        reason = str(item.get("reason") or "").strip()
        command = str(item.get("command") or "").strip()
        label = _btn_label(command)
        lines.append([f"{idx}. {title}", ("  " + label, command)] if command else f"{idx}. {title}")
        if reason:
            lines.append(reason)
    if list(gaps):
        lines.append("")
        lines.append(GAP_NOTE)
    buttons = ()
    commands = [str(i.get("command") or "") for i in list(advice)[:5]]
    if any(c.startswith("修行目标") for c in commands):
        buttons = (("修行目标", "修行目标"), ("我的状态", "我的状态"))
    else:
        buttons = (("我的状态", "我的状态"), ("今日修行", "今日修行"))
    return TextReply(tuple(lines), links=tuple(links), buttons=buttons,
                     reason="", subject=subject)


def _btn_label(command: str) -> str:
    text = str(command or "").strip()
    if not text:
        return "查看"
    head = text.split()[0]
    mapping = {
        "修炼": "去修炼", "闭关": "去闭关", "出关": "出关", "直接突破": "去突破",
        "渡厄突破": "渡厄突破", "开始渡劫": "开始渡劫", "修仙签到": "去签到",
        "修行领取": "领取今日奖励", "今日修行": "看今日修行", "修行目标": "看修行目标",
        "丹药背包": "翻丹药背包", "快速对比": "对比看看", "使用": "去穿戴",
        "我的状态": "看状态", "我的装备": "看装备", "我的背包": "看背包",
    }
    return mapping.get(head, "去看看")


def build_not_started_reply():
    from ...core.messaging import TextReply
    return TextReply(
        ("【修仙建议】", "还没在仙途上留下你的名字——先入门，再谈长生。"),
        buttons=(("我要修仙", "我要修仙"),),
    )


def build_disabled_reply():
    from ...core.messaging import TextReply
    return TextReply(
        ("【修仙建议】", "这个功能暂时没有开放，改天再来问问吧。"),
        buttons=(("我的状态", "我的状态"),),
    )


def format_advice_text(result: dict) -> str:
    """Render plain text without markdown links or mqqapi:// (<=1200 chars)."""
    lines = ["【修仙建议】以下建议仅供参考，不会替你自动执行："]
    advice = list(result.get("advice") or [])[:5]
    for idx, item in enumerate(advice, 1):
        title = str(item.get("title") or "").strip()
        reason = str(item.get("reason") or "").strip()
        command = str(item.get("command") or "").strip()
        lines.append(f"{idx}. {title}（{item.get('category', '修炼')}）")
        lines.append(f"   原因：{reason}")
        lines.append(f"   建议指令：{command}")
    gaps = list(result.get("data_gaps") or [])
    if gaps:
        lines.append("说明：部分数据读取受限，建议依据有限（" + "；".join(str(g) for g in gaps[:3]) + "）。")
    text = "\n".join(lines)
    if len(text) > MAX_TEXT_CHARS:
        text = text[:MAX_TEXT_CHARS - 20].rstrip() + "\n（已截断，可逐条发送建议指令）"
    return text


def _load_persisted_config(config_path: Path) -> dict:
    env_switch = os.environ.get("XIUXIAN_GROWTH_COACH_ENABLED")
    if env_switch is not None and env_switch.strip().lower() in ("0", "false", "off", "no"):
        return {"growth_coach_enabled": False}
    try:
        if config_path.is_file():
            data = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def advise_for_user(user_id: str) -> dict:
    """Module-level entry for adapters; resolves DB paths lazily and stays read-only."""
    uid = str(user_id or "").strip()
    paths = get_paths()
    clock = SystemClock()
    persisted = _load_persisted_config(paths.config_file)
    if persisted.get("growth_coach_enabled", True) is False:
        return {
            "ok": False,
            "reason": "feature_disabled",
            "subject": "growth_coach",
            "text": "成长建议功能当前已关闭（growth_coach_enabled=false）。",
            "advice": [],
            "data_gaps": [],
        }

    growth_app = None
    try:
        from ..growth.application import GrowthGuideApplication
        growth_app = GrowthGuideApplication(
            paths.player_db,
            paths.game_db,
            clock=clock,
            enabled=lambda: persisted.get("growth_guide_enabled", True) is True,
        )
    except Exception as exc:
        logger.warning("GrowthCoach lazy GrowthGuideApplication init failed: %s", type(exc).__name__)

    daily_app = None
    if persisted.get("daily_relief_enabled", True) is not False:
        try:
            from ..daily.overview import DailyOverviewApplication
            from ..daily.overview_activity import read_activity
            from ..daily.overview_sources import (
                read_demon, read_dongfu, read_map, read_pet, read_sect, read_tasks, read_work,
            )
            from ..activity.presentation.activity_config import _load_config_projection_readonly
            from ..infrastructure.config.item_catalog import Items

            items_catalog = Items()
            providers = (
                read_tasks, read_sect, read_pet, read_activity,
                read_demon, read_work, read_map, read_dongfu,
            )
            source_keys = {
                "tasks": "tasks_enabled", "sect_weekly": "sect_enabled", "pet_travel": "pet_enabled",
                "activity": "activity_enabled", "demon_reward": "world_events_enabled",
                "work": "work_enabled", "map": "map_enabled", "dongfu": "dongfu_enabled",
            }

            def enabled(source):
                return persisted.get("daily_relief_enabled", True) is True and persisted.get(source_keys[source], True) is True

            daily_app = DailyOverviewApplication(
                {"game_db": paths.game_db, "player_db": paths.player_db},
                providers,
                clock=clock.now,
                enabled=enabled,
            )
            daily_app.activity_config_loader = lambda: _load_config_projection_readonly(strict=False)
            daily_app.item_reader = lambda item_id: items_catalog.get_data_by_item_id(item_id) or {}
        except Exception as exc:
            logger.warning("GrowthCoach lazy DailyOverviewApplication init failed: %s", type(exc).__name__)

    service = GrowthCoachService(
        paths.game_db,
        paths.player_db,
        growth_application=growth_app,
        daily_overview_application=daily_app,
        clock=clock,
    )
    return service.advise(uid, config=persisted)


__all__ = ["GrowthCoachService", "advise_for_user", "format_advice_text", "VERIFIED_COMMANDS"]

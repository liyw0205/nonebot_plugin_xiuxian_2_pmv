"""宗门远征应用服务：报名集结、启程扣费、逐关战斗与按关发奖，并渲染玩家文案卡片。"""

from __future__ import annotations

import json
import logging
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...paths import get_paths
from ..daily.domain import encode
from ..dungeon.cooperative_domain import (
    RULE_VERSION,
    stage_plan,
    validate_plan,
    validate_result,
)
from .domain import (
    CHAPTER_NAMES,
    DEFAULT_MAX_CHAPTERS,
    LEADER_POSITIONS,
    DEFAULT_MAX_MEMBERS,
    MIN_MEMBERS,
    REASONS,
    ROLE_ROTATION,
    REWARD_CHAPTER_BONUS_PER_STEP,
    REWARD_FAILURE_RATIO,
    REWARD_REALM_BONUS_PER_STEP,
    REWARD_REALM_BONUS_STEPS,
    STAGE_CANCELLED,
    STAGE_CHOICES,
    STAGE_FAILED,
    STAGE_PREPARING,
    STAGE_RUNNING,
    STAGE_SETTLED,
    failure_from_error,
    member_limit,
    page_number,
    parse_expedition_command,
    reject,
    result,
    scene_allowed,
)
from .migrations import apply_sect_expeditions
from .repository import ExpeditionRepository, payload_digest

logger = logging.getLogger(__name__)

# 远征按上海业务日结算每日贡献上限；固定 +8 不依赖系统时区数据。
try:
    from zoneinfo import ZoneInfo

    BUSINESS_TZ = ZoneInfo("Asia/Shanghai")
except Exception:  # pragma: no cover - 缺 tzdata 的环境退化为固定偏移
    BUSINESS_TZ = timezone(timedelta(hours=8))

STAGE_LABELS = {
    STAGE_PREPARING: "集结中",
    STAGE_RUNNING: "恶战正酣",
    STAGE_SETTLED: "凯歌而还",
    STAGE_FAILED: "抱憾而归",
    STAGE_CANCELLED: "已解散",
}
DEFAULT_CHOICES = {1: "稳守", 2: "绕行", 3: "持久"}
DEFAULT_PREPARE_SECONDS = 3600
LEASE_SECONDS = 30.0

HELP_LINES = (
    "【宗门远征 · 须知】",
    "---",
    "同宗道友结伴远征，连破三关：破阵、渡厄、镇岳。",
    "",
    "• 宗门远征 发起——宗主、副宗主或长老开口；本宗同时只限一趟远征在外。",
    "• 宗门远征 加入——本宗弟子入队同行，2~4 人；重复加入不会重复算路费。",
    "• 宗门远征 出发——发起人定下启程，按当时在队的人头每人扣一份路费。",
    "• 宗门远征 继续——推进下一关，胜败都记进战报，本队道友都能开口催战。",
    "• 宗门远征 退出——未启程退出分文不取，发起人退出则此局作罢；已启程退出只放弃后面几关的赏赐。",
    "• 宗门远征 状态——看走到哪一关；宗门远征 战报 [页码]——翻阅已记下的战事（每页 12 则）。",
    "• 赏赐——每胜一关，在队道友各得灵石、等额修为与宗门贡献；贡献每人每天有上限，可用于宗门商店与修炼。境界越高、关卡越深，灵石与修为越多；中途折戟另有辛苦费。",
)
HELP_TEXT = "\n".join(HELP_LINES)


# ---------------------------------------------------------------------- #
# 玩家文案渲染：正文 + 蓝字 + 按钮（TextReply）
# ---------------------------------------------------------------------- #
SEPARATOR = "---"

BUTTON_STATUS = ("看进度", "宗门远征 状态")
BUTTON_JOIN = ("加入", "宗门远征 加入")
BUTTON_LEAVE = ("退出", "宗门远征 退出")
BUTTON_LAUNCH = ("出发", "宗门远征 出发")
BUTTON_ADVANCE = ("继续征战", "宗门远征 继续")
BUTTON_REPORT = ("战报", "宗门远征 战报")
BUTTON_REPORT_VIEW = ("看战报", "宗门远征 战报")
BUTTON_RESTART = ("再启远征", "宗门远征 发起")
BUTTON_HELP = ("远征须知", "宗门远征 帮助")

LINK_SECT = ("查看宗门", "我的宗门")
LINK_DAILY = ("今日修行", "今日修行")


def stone_text(value) -> str:
    """灵石数额的玩家读法：12000 → 12,000。"""

    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return str(value if value is not None else 0)


def _reply(lines, *, links=(), buttons=(), reason: str = "", subject: str = "") -> TextReply:
    return TextReply(tuple(str(line) for line in lines), tuple(links), tuple(buttons),
                     str(reason or ""), str(subject or ""))


def _int_or(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalized_reward(raw) -> dict:
    """把历史奖励记录归一成可安全累加的形状，坏数据一律当 0 处理。"""

    reward = dict(raw) if isinstance(raw, dict) else {}
    chapters = reward.get("chapters")
    if not isinstance(chapters, dict):
        chapters = {}
    total = reward.get("total")
    if not isinstance(total, dict):
        total = {}
    total["stone"] = max(0, _int_or(total.get("stone"), 0))
    total["exp"] = max(0, _int_or(total.get("exp"), 0))
    if "contribution" in total:
        total["contribution"] = max(0, _int_or(total.get("contribution"), 0))
    by_day = reward.get("contribution_by_day")
    if not isinstance(by_day, dict):
        by_day = {}
    reward["chapters"] = chapters
    reward["total"] = total
    reward["contribution_by_day"] = {
        str(key): max(0, _int_or(value, 0)) for key, value in by_day.items()
    }
    reward["contribution_total"] = max(0, _int_or(reward.get("contribution_total"), 0))
    return reward


def _reward_total(raw) -> dict:
    """只读展示用的安全取法：奖励记录缺失或形状不对时按零处理。"""

    return _normalized_reward(raw)["total"]


def _chapter_title(chapter) -> str:
    return str(CHAPTER_NAMES.get(_int_or(chapter, 0)) or "远征途中")


def _chapter_short(chapter) -> str:
    """句中提到关隘时用短称：远征第一关·破阵 → 第一关·破阵。"""

    return _chapter_title(chapter).replace("远征", "", 1)


def _member_line(member: dict, stage: str) -> str:
    name = str(member.get("display_name") or member.get("user_id") or "无名道友")
    tags: list[str] = []
    if member.get("is_leader"):
        tags.append("领队")
    if member.get("withdrawn"):
        tags.append("已离队")
    elif stage == STAGE_CANCELLED:
        tags.append("曾同行")
    elif stage == STAGE_PREPARING:
        tags.append("已候命" if member.get("ready") else "未候命")
    else:
        tags.append("在阵")
    realm = str(member.get("level") or "").strip()
    if realm:
        tags.append(realm)
    total = _reward_total(member.get("reward"))
    stone = total["stone"]
    if stone > 0:
        tags.append(f"已得 {stone_text(stone)} 灵石")
    contribution = total.get("contribution", 0)
    if contribution > 0:
        tags.append(f"已得 {stone_text(contribution)} 宗门贡献")
    return f"{name} · {'、'.join(tags)}"


def _member_of(view: dict, viewer: str):
    for member in view.get("members") or []:
        if str(member.get("user_id")) == str(viewer):
            return member
    return None


def _stage_buttons(stage: str, view: dict, viewer: str) -> tuple[tuple[str, str], ...]:
    if stage == STAGE_PREPARING:
        if viewer and viewer == str(view.get("leader_id") or ""):
            return (BUTTON_LAUNCH, BUTTON_STATUS, BUTTON_LEAVE)
        if _member_of(view, viewer) is not None:
            return (BUTTON_LEAVE, BUTTON_STATUS, BUTTON_HELP)
        return (BUTTON_JOIN, BUTTON_STATUS, BUTTON_HELP)
    if stage == STAGE_RUNNING:
        return (BUTTON_ADVANCE, BUTTON_REPORT, BUTTON_STATUS)
    if stage == STAGE_SETTLED:
        return (BUTTON_REPORT, BUTTON_RESTART)
    if stage == STAGE_FAILED:
        return (BUTTON_RESTART, BUTTON_REPORT_VIEW)
    return (BUTTON_RESTART, BUTTON_STATUS)


def _next_step(view: dict, stage: str, viewer: str) -> str:
    if view.get("computing"):
        return "此关正在恶战之中，稍候再发「宗门远征 状态」探问战况。"
    if stage == STAGE_PREPARING:
        if viewer and viewer == str(view.get("leader_id") or ""):
            return "凑足 2 人以上，发送「宗门远征 出发」即可启程。"
        if _member_of(view, viewer) is not None:
            return "你已在队中候命，只待发起人「宗门远征 出发」。"
        return "发送「宗门远征 加入」便可随同宗同行。"
    if stage == STAGE_RUNNING:
        return f"发送「宗门远征 继续」会一会{_chapter_short(view.get('chapter'))}的守关之敌。"
    if stage == STAGE_SETTLED:
        return "三关俱破，赏赐已入账；「宗门远征 战报」可回味这一程。"
    if stage == STAGE_FAILED:
        return "此程已止，已得的赏赐照旧留下，同行者另有一份辛苦费；整顿人马后可「宗门远征 发起」再启远征。"
    return "这趟远征已然作罢，未动一分灵石；随时能够「宗门远征 发起」重来。"


def _own_take(view: dict, viewer: str) -> str:
    member = _member_of(view, viewer)
    if member is None:
        return ""
    total = _reward_total(member.get("reward"))
    stone = total["stone"]
    exp = total["exp"]
    contribution = total.get("contribution", 0)
    if stone <= 0 and exp <= 0 and contribution <= 0:
        return ""
    parts = []
    if stone:
        parts.append(f"{stone_text(stone)} 灵石")
    if exp:
        parts.append(f"{stone_text(exp)} 修为")
    if contribution:
        parts.append(f"{stone_text(contribution)} 宗门贡献")
    return "你此程已得：" + "、".join(parts) + "。"


def _status_card(view: dict, *, viewer: str = "", narrative: str = "",
                 reason: str = "", subject: str = "") -> TextReply:
    stage = str(view.get("stage") or "")
    label = STAGE_LABELS.get(stage, "远征程")
    members = [m for m in (view.get("members") or []) if isinstance(m, dict)]
    lines: list[str] = [f"【宗门远征 · {label}】", SEPARATOR]
    if narrative:
        lines.extend(str(narrative).split("\n"))
    sect = str(view.get("sect_name") or "").strip() or "本宗"
    cap = _int_or(view.get("max_members"), DEFAULT_MAX_MEMBERS)
    roster = f"{len(members)}/{cap} 人" if stage == STAGE_PREPARING else f"{len(members)} 人"
    lines.append(f"{sect}出征 · 同宗 {roster}同行")
    if stage in (STAGE_RUNNING, STAGE_SETTLED, STAGE_FAILED):
        keys = [_int_or(key, 0) for key in (view.get("chapters") or {})]
        fought = max(keys) if keys else 0
        last = view.get("last_chapter_summary")
        noted = _int_or(view.get("report_count"), 0)
        if stage == STAGE_RUNNING:
            lines.append(f"战至 {_chapter_title(view.get('chapter'))}"
                         f"（{_int_or(view.get('chapter'), 1)}/{_int_or(view.get('max_chapters'), DEFAULT_MAX_CHAPTERS)}）")
            if isinstance(last, dict) and fought:
                lines.append(f"上一关 {_chapter_title(fought)}"
                             f"{'大捷' if _int_or(last.get('winner'), 1) == 0 else '折戟'}，已记下 {noted} 则战事。")
        else:
            outcome = "三关尽破" if stage == STAGE_SETTLED else "就此止步"
            head = _chapter_title(fought or view.get("chapter"))
            verdict = "大捷" if stage == STAGE_SETTLED else "折戟"
            lines.append(f"{outcome} · 末战 {head}{verdict}，共记下 {noted} 则战事")
    if members:
        lines.extend(["", "【队伍名单】"])
        lines.extend(_member_line(member, stage) for member in members)
    lines.append("")
    entry = view.get("entry_stone")
    free = entry is None or _int_or(entry, 0) <= 0
    if free:
        lines.append("此程不收路费" if stage != STAGE_CANCELLED else "此程未曾取一分灵石")
    elif stage == STAGE_CANCELLED:
        lines.append(f"每人路费 {stone_text(entry)} 灵石，终究未曾扣取")
    elif stage in (STAGE_SETTLED, STAGE_FAILED):
        lines.append(f"每人路费 {stone_text(entry)} 灵石，启程时已收")
    else:
        lines.append(f"每人路费 {stone_text(entry)} 灵石")
    mine = _own_take(view, viewer)
    if mine:
        lines.append(mine)
    member = _member_of(view, viewer)
    if member is not None and stage == STAGE_PREPARING:
        estimate_stone = _int_or(member.get("estimated_reward_stone"), 0)
        estimate_exp = _int_or(member.get("estimated_reward_exp"), 0)
        if estimate_stone or estimate_exp:
            lines.append(f"三关全胜预计：{stone_text(estimate_stone)} 灵石、{stone_text(estimate_exp)} 修为（本趟上限）。")
        estimate_contribution = _int_or(member.get("estimated_contribution"), 0)
        if estimate_contribution:
            lines.append(f"另可得 {stone_text(estimate_contribution)} 宗门贡献，可用于宗门商店与修炼提升。")
        elif _int_or(member.get("contribution_per_chapter"), 0) > 0:
            lines.append("今日远征贡献已记满，灵石与修为照旧发放，明日再来另有新得。")
    elif member is not None and stage == STAGE_RUNNING and not member.get("withdrawn"):
        next_stone = _int_or((view.get("next_reward") or {}).get(str(viewer)), 0)
        if next_stone:
            lines.append(f"下一关得胜预计再得 {stone_text(next_stone)} 灵石与同额修为。")
        next_contribution = _int_or((view.get("next_contribution") or {}).get(str(viewer)), 0)
        if next_contribution:
            lines.append(f"下一关得胜还可得 {stone_text(next_contribution)} 宗门贡献。")
        elif _int_or(member.get("contribution_per_chapter"), 0) > 0:
            lines.append("今日远征贡献已记满，下一关的灵石与修为照旧发放。")
    lines.append(_next_step(view, stage, viewer))
    links = [LINK_SECT]
    if stage == STAGE_PREPARING:
        if viewer == str(view.get("leader_id") or ""):
            links.append(("确认出发", "宗门远征 出发"))
        elif _member_of(view, viewer) is not None:
            links.append(("退出队伍", "宗门远征 退出"))
        else:
            links.append(("加入远征", "宗门远征 加入"))
    elif stage == STAGE_RUNNING:
        links.extend((("继续征战", "宗门远征 继续"), ("查看战报", "宗门远征 战报")))
    else:
        links.extend((("查看战报", "宗门远征 战报"), ("再启远征", "宗门远征 发起")))
    if stage == STAGE_SETTLED:
        links.append(LINK_DAILY)
    return _reply(lines, links=links, buttons=_stage_buttons(stage, view, viewer),
                  reason=reason, subject=subject)


def _report_card(out: dict, viewer: str = "") -> TextReply:
    data = out.get("data") if isinstance(out.get("data"), dict) else {}
    page = max(1, _int_or(data.get("page"), 1))
    pages = max(1, _int_or(data.get("pages"), 1))
    total = max(0, _int_or(data.get("total"), 0))
    items = [item for item in (data.get("items") or []) if isinstance(item, dict)]
    if page <= pages:
        head = f"第 {page}/{pages} 页 · 共记下 {total} 则战事"
    else:
        head = f"远征共 {pages} 页战事，第 {page} 页上是空的"
    lines = ["【宗门远征 · 战报】", SEPARATOR, head]
    if items:
        lines.append("")
        for item in items:
            content = str(item.get("content") or "").strip() or "（此则战事未曾留下文字）"
            lines.append(f"· 第{_int_or(item.get('chapter'), 1)}关｜{content}")
    else:
        lines.append("")
        lines.append(str(out.get("message") or "这一页不曾记下战事，换一个页码再看看。"))
    buttons = [BUTTON_STATUS]
    if page < pages:
        buttons.append(("下一页", f"宗门远征 战报 {page + 1}"))
    if page > 1 and page <= pages + 1:
        buttons.append(("上一页", f"宗门远征 战报 {page - 1}"))
    lines.append("")
    lines.append("看完可发「宗门远征 状态」回看全局。")
    return _reply(lines, buttons=tuple(buttons[:3]))


def _help_card(out: dict) -> TextReply:
    message = str(out.get("message") or HELP_TEXT)
    return _reply(message.split("\n"), links=(("发起远征", "宗门远征 发起"), ("加入远征", "宗门远征 加入"),
                  ("退出队伍", "宗门远征 退出"), ("出发", "宗门远征 出发"),
                  ("继续征战", "宗门远征 继续"), ("查看状态", "宗门远征 状态"),
                  ("查看战报", "宗门远征 战报")), buttons=(BUTTON_STATUS,))


def _failure_card(out: dict, viewer: str = "") -> TextReply:
    data = out.get("data") if isinstance(out.get("data"), dict) else {}
    reason = str(out.get("reason") or "")
    subject = str(out.get("subject") or "")
    message = str(out.get("message") or REASONS.get(reason) or "远征这一步没能走通。")
    # 恶战未歇/开战失手都发生在交战阶段，按钮仍按「继续征战」口径给出。
    hinted = STAGE_RUNNING if reason in ("advancing", "battle_failed") else ""
    stage = str(data.get("stage") or hinted)
    lines = ["【宗门远征】", SEPARATOR]
    lines.extend(message.split("\n"))
    chapter = _chapter_short(data.get("chapter")) if data.get("chapter") else ""
    if stage and chapter and chapter not in message:
        lines.extend(["", f"此程仍停在 {chapter}。"])
    if stage and data.get("members"):
        return _status_card(data, viewer=viewer, narrative=message, reason=reason, subject=subject)
    buttons = _stage_buttons(stage, data, viewer) if stage else (BUTTON_STATUS, BUTTON_HELP)
    return _reply(lines, buttons=buttons, reason=reason, subject=subject)


def build_reply(action: str, out: dict, *, viewer: str = "") -> TextReply:
    """把一次处理结果渲染成玩家可读的卡片（正文 + 蓝字 + 阶段按钮）。"""

    if not isinstance(out, dict):
        return _reply((str(out or "宗门远征这一程已有了新动向。"),), buttons=(BUTTON_STATUS,))
    data = out.get("data") if isinstance(out.get("data"), dict) else {}
    if not out.get("ok"):
        return _failure_card(out, viewer)
    if action in ("help", "unknown"):
        return _help_card(out)
    if action == "report":
        return _report_card(out, viewer)
    if data.get("stage"):
        return _status_card(data, viewer=viewer, narrative=str(out.get("message") or ""))
    message = str(out.get("message") or "宗门远征这一程已有了新动向。")
    return _reply(["【宗门远征】", SEPARATOR, *message.split("\n")], buttons=(BUTTON_STATUS, BUTTON_HELP))


def attach_reply(action: str, out: dict, *, viewer: str = "") -> dict:
    """为结果字典补上 reply: TextReply，并令 text 与 reply.plain 一致。"""

    if not isinstance(out, dict):
        return out
    value = dict(out)
    reply = build_reply(action, value, viewer=str(viewer or ""))
    value["reply"] = reply
    value["text"] = reply.plain
    return value


def _default_choice(chapter: int) -> str:
    return DEFAULT_CHOICES.get(chapter, STAGE_CHOICES.get(chapter, "稳守"))


class SectExpeditionService:
    def __init__(self, database, battle=None, clock=None, enabled=lambda: True,
                 entry_stone: int = 0, reward_stone_base: int = 6000, *, data_dir=None,
                 reward_stone_base_provider=None, reward_contribution_per_chapter: int = 100_000,
                 reward_contribution_daily_cap: int = 300_000,
                 reward_contribution_per_chapter_provider=None,
                 reward_contribution_daily_cap_provider=None):
        self.database = Path(database)
        self.repository = ExpeditionRepository(self.database)
        self._battle = battle
        self.clock = clock
        self.enabled = enabled
        self.entry_stone = max(0, int(entry_stone))
        self.reward_stone_base = max(0, int(reward_stone_base))
        self.reward_stone_base_provider = reward_stone_base_provider
        self.reward_contribution_per_chapter = max(0, int(reward_contribution_per_chapter))
        self.reward_contribution_daily_cap = max(0, int(reward_contribution_daily_cap))
        self.reward_contribution_per_chapter_provider = reward_contribution_per_chapter_provider
        self.reward_contribution_daily_cap_provider = reward_contribution_daily_cap_provider
        self.data_dir = Path(data_dir) if data_dir else Path(get_paths().data)
        self._advancing: set[tuple[str, str]] = set()
        self._advancing_lock = Lock()
        self._ensure_schema()

    def _ensure_schema(self) -> None:
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self.repository.transaction() as uow:
            apply_sect_expeditions(uow)

    def now(self) -> float:
        if self.clock is None:
            return time.time()
        value = self.clock.now() if callable(getattr(self.clock, "now", None)) else self.clock()
        return float(value.timestamp()) if hasattr(value, "timestamp") else float(value)

    def battle(self):
        if self._battle is None:
            from ..dungeon.cooperative_battle import CooperativeBattle

            self._battle = CooperativeBattle()
        return self._battle

    @staticmethod
    def _guard_call(action: str, fn, *args, viewer: str = "", **kwargs) -> dict:
        try:
            out = fn(*args, **kwargs)
        except Exception as exc:
            if isinstance(exc, DomainError):
                out = failure_from_error(action, exc)
            else:
                logger.exception("sect expedition action failed: action=%s", action)
                out = failure_from_error(action, exc)
        return attach_reply(action, out, viewer=str(viewer or ""))

    # ------------------------------------------------------------------ #
    # 公开 API（统一返回 dict）
    # ------------------------------------------------------------------ #
    def start(self, user_id, operation_id, *, scene: str = "", max_members: int = DEFAULT_MAX_MEMBERS) -> dict:
        return self._guard_call("start", self._start, str(user_id), operation_id, scene, max_members,
                                viewer=str(user_id))

    def join(self, user_id, operation_id, trial_id=None, *, scene: str = "") -> dict:
        return self._guard_call("join", self._join, str(user_id), operation_id, trial_id, scene,
                                viewer=str(user_id))

    def leave(self, user_id, operation_id, trial_id=None) -> dict:
        return self._guard_call("leave", self._leave, str(user_id), operation_id, trial_id,
                                viewer=str(user_id))

    def launch(self, user_id, operation_id, trial_id=None) -> dict:
        return self._guard_call("launch", self._launch, str(user_id), operation_id, trial_id,
                                viewer=str(user_id))

    def advance(self, operation_id, trial_id=None, user_id=None) -> dict:
        return self._guard_call("advance", self._advance, operation_id, trial_id, user_id,
                                viewer=str(user_id or ""))

    def status(self, user_id=None, trial_id=None) -> dict:
        return self._guard_call("status", self._status, user_id, trial_id, viewer=str(user_id or ""))

    def report(self, trial_id=None, page=1, user_id=None, page_size: int = 12) -> dict:
        return self._guard_call("report", self._report, trial_id, page, user_id, page_size,
                                viewer=str(user_id or ""))

    # ------------------------------------------------------------------ #
    # start / join / leave / launch
    # ------------------------------------------------------------------ #
    def _run_mutate(self, action: str, operation_id: str, payload: dict, handler) -> dict:
        if not operation_id or not str(operation_id).strip():
            reject("request_missing")
        digest = payload_digest(dict(action=action, **payload))
        with self.repository.transaction() as uow:
            replay = self.repository.replay(uow, str(operation_id), digest)
            if replay is not None:
                replay.setdefault("action", action)
                replay.setdefault("text", replay.get("message", ""))
                return replay
            out = handler(uow)
            out.setdefault("action", action)
            out.setdefault("text", out.get("message", ""))
            out["replayed"] = bool(out.get("replayed", False))
            self.repository.receipt(uow, str(operation_id), digest, out, self.now())
            return out

    def _start(self, user_id: str, operation_id: str, scene: str, max_members: int) -> dict:
        if not self.enabled():
            reject("disabled", user_id)
        limit = member_limit(max_members)

        def handler(uow):
            profile = self.repository.profile_safe(uow, user_id)
            if profile is None:
                reject("profile_missing", user_id)
            sect_id = int(profile.get("sect_id") or 0)
            if sect_id <= 0:
                reject("sect_required", user_id)
            if not self.repository.sect_exists(uow, sect_id):
                reject("sect_required", user_id)
            pos = profile.get("sect_position")
            pos_int = int(pos) if pos is not None else 0
            is_owner = False
            sect_row = uow.query_one("SELECT sect_owner FROM sects WHERE sect_id=?", (sect_id,)) \
                if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='sects' AND sql LIKE '%sect_owner%'") is not None else None
            if sect_row and sect_row.get("sect_owner") is not None:
                is_owner = str(sect_row["sect_owner"]) == user_id
            if pos_int not in LEADER_POSITIONS and not is_owner:
                reject("sect_permission", user_id)
            active = self.repository.active_sect_trial(uow, sect_id)
            if active is not None:
                reject("sect_expedition_active", "sect")
            other_active = self.repository.active_member_trials(uow, user_id)
            if other_active:
                reject("sect_expedition_joined", user_id)
            now = self.now()
            trial_id = uuid4().hex
            seed = int.from_bytes(sha256(f"{trial_id}:{operation_id}".encode()).digest()[:4], "big")
            base_plan = {"max_members": limit, "rules": self._rules_snapshot()}
            uow.execute(
                "INSERT INTO sect_expeditions(trial_id,sect_id,leader_id,stage,chapter,max_chapters,version,seed,"
                "plan_json,result_json,scene,created_at,updated_at,deadline) VALUES(?,?,?,?,1,?,1,?,?,?,?,?,?,?)",
                (trial_id, sect_id, user_id, STAGE_PREPARING, DEFAULT_MAX_CHAPTERS, seed,
                 encode(base_plan), "{}", str(scene or ""), now, now, now + DEFAULT_PREPARE_SECONDS),
            )
            uow.execute(
                "INSERT INTO sect_expedition_members(trial_id,user_id,joined_at,ready,withdrawn,reward_json) VALUES(?,?,?,1,0,'{}')",
                (trial_id, user_id, now),
            )
            view = self._view(uow, trial_id)
            msg = f"「{view['sect_name'] or '本宗'}」的远征大旗已然竖起，只候同宗道友结伴同行（至多 {limit} 人）。"
            return result("start", True, msg, view)

        return self._run_mutate("start", operation_id, {"user_id": user_id, "scene": scene or "", "max_members": limit}, handler)

    def _rules_snapshot(self) -> dict:
        entry = self.entry_stone
        reward = self.reward_stone_base
        contribution = self.reward_contribution_per_chapter
        contribution_daily_cap = self.reward_contribution_daily_cap
        entry = _setting_int("sect_expedition_entry_stone", entry)
        reward = _setting_int("sect_expedition_reward_stone_base", reward)
        contribution = _setting_int("sect_expedition_contribution_per_chapter", contribution)
        contribution_daily_cap = _setting_int("sect_expedition_contribution_daily_cap", contribution_daily_cap)
        if self.reward_stone_base_provider is not None:
            try:
                reward = max(0, int(self.reward_stone_base_provider()))
            except Exception:
                pass
        if self.reward_contribution_per_chapter_provider is not None:
            try:
                contribution = max(0, int(self.reward_contribution_per_chapter_provider()))
            except Exception:
                pass
        if self.reward_contribution_daily_cap_provider is not None:
            try:
                contribution_daily_cap = max(0, int(self.reward_contribution_daily_cap_provider()))
            except Exception:
                pass
        return {
            "entry_stone": entry,
            "reward_stone_base": reward,
            "failure_stone_base": int(reward * REWARD_FAILURE_RATIO),
            "realm_bonus_per_step": REWARD_REALM_BONUS_PER_STEP,
            "realm_bonus_steps": REWARD_REALM_BONUS_STEPS,
            "chapter_bonus_per_step": REWARD_CHAPTER_BONUS_PER_STEP,
            "contribution_per_chapter": contribution,
            "contribution_daily_cap": contribution_daily_cap,
        }

    @staticmethod
    def _business_day_key(timestamp: float) -> str:
        return datetime.fromtimestamp(float(timestamp), BUSINESS_TZ).date().isoformat()

    @staticmethod
    def _daily_contribution_used(uow, user_id: str, day_key: str) -> int:
        """Sum this player's expedition contribution already granted today.

        Each membership row records only what that one expedition granted on the
        day, so summing rows cannot double count a day's cap.
        """
        rows = uow.query_all(
            "SELECT reward_json FROM sect_expedition_members WHERE user_id=? LIMIT 10000",
            (str(user_id),),
        )
        total = 0
        for row in rows:
            try:
                reward = _normalized_reward(json.loads(row.get("reward_json") or "{}"))
            except (TypeError, ValueError):
                continue
            total += reward["contribution_by_day"].get(day_key, 0)
        return total

    @staticmethod
    def _reward_base_for_realm(base: int, realm_index: int) -> int:
        """基础每关奖励按境界递增，境界加成最多 60%，避免高境界无上限膨胀。"""
        steps = min(max(0, int(realm_index) - 1), REWARD_REALM_BONUS_STEPS)
        # 0.15 等小数连续相乘可能落在 44.999999999...，直接 int 会少 1%。
        bonus_percent = round(steps * REWARD_REALM_BONUS_PER_STEP * 100)
        return int(base) * (100 + bonus_percent) // 100

    @staticmethod
    def _chapter_reward(base: int, chapter: int) -> int:
        """后续关卡每关再增 25%；三关倍率依次 1.00/1.25/1.50。"""
        return int(base) * (100 + max(0, int(chapter) - 1) * int(REWARD_CHAPTER_BONUS_PER_STEP * 100)) // 100

    def _resolve_trial(self, uow, trial_id=None, *, user_id=None, prefer_sect_preparing=False) -> str:
        if trial_id:
            return str(trial_id)
        if prefer_sect_preparing and user_id is not None:
            profile = self.repository.profile_safe(uow, str(user_id))
            if profile and int(profile.get("sect_id") or 0) > 0:
                active = self.repository.active_sect_trial(uow, int(profile["sect_id"]))
                if active is not None and active["stage"] == STAGE_PREPARING:
                    return str(active["trial_id"])
        found = self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None
        if not found:
            reject("trial_missing", str(user_id or ""))
        return found

    def _join(self, user_id: str, operation_id: str, trial_id, scene: str) -> dict:
        if not self.enabled():
            reject("disabled", user_id)

        def handler(uow):
            profile = self.repository.profile_safe(uow, user_id)
            if profile is None:
                reject("profile_missing", user_id)
            sect_id = int(profile.get("sect_id") or 0)
            if sect_id <= 0:
                reject("sect_required", user_id)
            selected = self._resolve_trial(uow, trial_id, user_id=user_id, prefer_sect_preparing=True)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            if not scene_allowed(trial["scene"], scene or ""):
                reject("scene_mismatch", user_id)
            existing = self.repository.member(uow, selected, user_id)
            if existing is not None and not int(existing["withdrawn"]):
                view = self._view(uow, selected)
                out = result("join", True, "你已在远征队中，这一趟不必再算一遍路费。", view)
                out["replayed"] = True
                return out
            if trial["stage"] != STAGE_PREPARING:
                reject("phase_invalid", selected)
            if int(trial["sect_id"]) != sect_id:
                reject("sect_mismatch", user_id)
            other_active = [row for row in self.repository.active_member_trials(uow, user_id)
                            if row["trial_id"] != selected]
            if other_active:
                reject("sect_expedition_joined", user_id)
            base_plan = json.loads(trial["plan_json"] or "{}")
            max_members = int(base_plan.get("max_members") or DEFAULT_MAX_MEMBERS)
            members = self.repository.members(uow, selected)
            if len(members) >= max_members:
                reject("team_full", "team")
            now = self.now()
            if existing is not None:
                uow.execute(
                    "UPDATE sect_expedition_members SET withdrawn=0, ready=1, joined_at=? WHERE trial_id=? AND user_id=?",
                    (now, selected, user_id),
                )
            else:
                uow.execute(
                    "INSERT INTO sect_expedition_members(trial_id,user_id,joined_at,ready,withdrawn,reward_json) VALUES(?,?,?,1,0,'{}')",
                    (selected, user_id, now),
                )
            view = self._view(uow, selected)
            return result("join", True,
                          f"你已入队，同行共 {len(members) + 1} 人；路费待人齐启程时由发起人一并代收。", view)

        return self._run_mutate("join", operation_id, {"user_id": user_id, "trial_id": trial_id or "", "scene": scene or ""}, handler)

    def _leave(self, user_id: str, operation_id: str, trial_id) -> dict:
        def handler(uow):
            selected = self._resolve_trial(uow, trial_id, user_id=user_id)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            member = self.repository.member(uow, selected, user_id)
            if member is None:
                reject("not_member", user_id)
            row_stage = trial["stage"]
            if row_stage == STAGE_PREPARING:
                if str(trial["leader_id"]) == user_id:
                    row = dict(trial)
                    row["stage"] = STAGE_CANCELLED
                    row["updated_at"] = self.now()
                    row["result_json"] = trial["result_json"]
                    self.repository.save_trial(uow, row, int(trial["version"]))
                    view = self._view(uow, selected)
                    return result("leave", True, "你既撤令，这趟远征就此作罢；尚未启程，谁的灵石也不曾动过。", view)
                uow.execute("DELETE FROM sect_expedition_members WHERE trial_id=? AND user_id=?", (selected, user_id))
                row = dict(trial, updated_at=self.now())
                self.repository.save_trial(uow, row, int(trial["version"]))
                return result("leave", True, "你已辞别队伍，此程分文未取，来日同行再叙。", self._view(uow, selected))
            if row_stage == STAGE_RUNNING:
                if int(member["withdrawn"]):
                    out = result("leave", True, "你早前已辞出后续关隘，此战仍照旧推进。", self._view(uow, selected))
                    out["replayed"] = True
                    return out
                uow.execute("UPDATE sect_expedition_members SET withdrawn=1, ready=0 WHERE trial_id=? AND user_id=?",
                            (selected, user_id))
                row = dict(trial, updated_at=self.now())
                self.repository.save_trial(uow, row, int(trial["version"]))
                view = self._view(uow, selected)
                return result("leave", True,
                              "你已辞出后续关隘：此战仍按启程定下的人马打到底，先前所得照旧留下，往后的赏赐不再有你。", view)
            reject("phase_invalid", selected)

        return self._run_mutate("leave", operation_id, {"user_id": user_id, "trial_id": trial_id or ""}, handler)

    def _launch(self, user_id: str, operation_id: str, trial_id) -> dict:
        def handler(uow):
            selected = self._resolve_trial(uow, trial_id, user_id=user_id)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            if str(trial["leader_id"]) != user_id:
                reject("not_leader", user_id)
            if trial["stage"] == STAGE_RUNNING:
                # 重复出发友好幂等：不重新冻结、不重复扣费。
                out = result("launch", True, "这一趟远征早已启程，此刻正在恶战之中。", self._view(uow, selected))
                out["replayed"] = True
                return out
            if trial["stage"] != STAGE_PREPARING:
                reject("phase_invalid", selected)
            members = self.repository.members(uow, selected)
            base_plan = json.loads(trial["plan_json"] or "{}")
            limit = int(base_plan.get("max_members") or DEFAULT_MAX_MEMBERS)
            if not (MIN_MEMBERS <= len(members) <= min(limit, 4)):
                reject("member_count", "team")
            # 校验同宗未变
            for member in members:
                profile = self.repository.profile_safe(uow, member["user_id"])
                if profile is None or int(profile.get("sect_id") or 0) != int(trial["sect_id"]):
                    reject("sect_mismatch", member["user_id"])
            snapshot = self._freeze_snapshot(uow, members, int(trial["seed"]), limit)
            rules = base_plan.get("rules") if isinstance(base_plan.get("rules"), dict) else self._rules_snapshot()
            snapshot["rules"] = dict(self._rules_snapshot(), **rules, max_members=limit)
            snapshot["rules"]["member_reward_base"] = {
                uid: self._reward_base_for_realm(int(rules.get("reward_stone_base", self.reward_stone_base)),
                                                  int(meta.get("realm_index", 1)))
                for uid, meta in snapshot.get("profile_metas", {}).items()
            }
            entry_cost = int(rules.get("entry_stone", self.entry_stone))
            # 先冻结名单再原子扣费；任一成员余额不足即抛错回滚整笔事务（含所有扣费）。
            for member in members:
                self.repository.stone_change(uow, member["user_id"], -entry_cost)
            row = dict(trial)
            row["stage"] = STAGE_RUNNING
            row["chapter"] = 1
            row["plan_json"] = encode(snapshot)
            row["updated_at"] = self.now()
            self.repository.save_trial(uow, row, int(trial["version"]))
            view = self._view(uow, selected)
            msg = (f"号角已响，{len(members)} 位道友各出 {stone_text(entry_cost)} 灵石凑作路费，"
                   f"队伍已开赴{_chapter_short(1)}。")
            return result("launch", True, msg, view)

        return self._run_mutate("launch", operation_id, {"user_id": user_id, "trial_id": trial_id or ""}, handler)

    # ------------------------------------------------------------------ #
    # 属性与怪物快照构造（符合 CooperativeBattle plan schema）
    # ------------------------------------------------------------------ #
    def _realm_table(self) -> dict:
        path = self.data_dir / "境界.json"
        if path.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except ValueError:
                return {}
        return {}

    @staticmethod
    def _realm_main(level: str) -> str:
        from ..dungeon.explore_encounters import JINJIE_LIST

        text = str(level or "感气境初期")
        for main in sorted(JINJIE_LIST, key=len, reverse=True):
            if text.startswith(main):
                return main
        return "感气境"

    def _player_snapshot(self, profile: dict) -> tuple[dict, str, dict]:
        from ..dungeon.explore_encounters import JINJIE_LIST

        uid = str(profile["user_id"])
        level = str(profile.get("level") or "感气境初期")
        realms = self._realm_table()
        realm_row = realms.get(level) or {}
        main = self._realm_main(level)
        try:
            realm_index = JINJIE_LIST.index(main) + 1
        except ValueError:
            realm_index = 1
        base_hp = int(profile.get("hp") or 0)
        base_mp = int(profile.get("mp") or 0)
        base_atk = int(profile.get("atk") or 0)
        anchor_hp = max(1000, int(realm_row.get("HP") or 10000))
        anchor_mp = max(1000, int(realm_row.get("MP") or 10000))
        max_hp = max(1000, base_hp if base_hp > 0 else anchor_hp)
        max_mp = max(500, base_mp if base_mp > 0 else anchor_mp)
        attack = max(200, base_atk if base_atk > 0 else max(anchor_hp // 5, 500))
        attributes = {
            "user_id": uid,
            "nickname": str(profile.get("user_name") or uid),
            "max_hp": max_hp,
            "current_hp": max_hp,
            "max_mp": max_mp,
            "current_mp": max_mp,
            "attack": attack,
            "exp": max(0, int(profile.get("exp") or 0)),
            "critical_rate": 0,
            "critical_damage": 1.5,
            "crit_resist": 0,
            "crit_damage_reduction": 0,
            "boss_damage_bonus": 0,
            "damage_reduction": 0,
            "armor_penetration": 0,
            "accuracy": 100,
            "dodge": 0,
            "speed": 10,
            "start_skills": [],
            "set_bonus_effects": [],
        }
        player = {"属性": attributes, "本命法宝": None, "宠物": None, "其他": {}}
        profile_meta = {"realm": main, "realm_index": max(1, realm_index), "realm_exp": int(realm_row.get("exp") or 10000),
                        "level": level}
        return player, main, profile_meta

    def _freeze_snapshot(self, uow, members: list[dict], seed: int, max_members: int) -> dict:
        players: dict[str, Any] = {}
        roles: dict[str, str] = {}
        states: dict[str, Any] = {}
        levels: dict[str, str] = {}
        profile_metas: dict[str, Any] = {}
        for index, member in enumerate(members):
            uid = str(member["user_id"])
            profile = self.repository.profile_safe(uow, uid)
            player, _main, meta = self._player_snapshot(profile or {"user_id": uid})
            players[uid] = player
            roles[uid] = ROLE_ROTATION[index % len(ROLE_ROTATION)]
            attr = player["属性"]
            states[uid] = {"hp": attr["max_hp"], "mp": attr["max_mp"],
                           "max_hp": attr["max_hp"], "max_mp": attr["max_mp"]}
            levels[uid] = meta["level"]
            profile_metas[uid] = meta
        enemies = self._enemies(profile_metas, seed)
        return {
            "players": players,
            "enemies": enemies,
            "roles": roles,
            "levels": levels,
            "member_states": states,
            "profile_metas": profile_metas,
            "rules": dict(self._rules_snapshot(), max_members=max_members),
        }

    def _enemies(self, profile_metas: dict, seed: int) -> list[dict]:
        from ..dungeon.cooperative_source import CooperativeSource

        try:
            source = CooperativeSource(self.database, self.database, self.data_dir)
            return source.enemies(profile_metas, str(seed))
        except Exception as exc:
            logger.warning("sect expedition enemy catalog fallback: %s", type(exc).__name__)
            base = max((meta["realm_exp"] for meta in profile_metas.values()), default=10000)
            enemies = []
            for index, kind in enumerate(("common", "elite", "boss")):
                hp = max(100, int(base * (0.05 + 0.03 * index)))
                atk = max(10, int(base * (0.02 + 0.01 * index)))
                enemy = {
                    "name": f"远征守关者·{index + 1}",
                    "jj": "感气境",
                    "气血": hp,
                    "总血量": hp,
                    "真元": max(1000, base),
                    "攻击": atk,
                    "skills": [],
                    "monster_type": "boss" if kind == "boss" else "minion",
                }
                attr = {
                    "user_id": index, "nickname": enemy["name"], "max_hp": hp, "current_hp": hp,
                    "max_mp": max(1000, base), "current_mp": max(1000, base), "attack": atk, "exp": 2,
                    "critical_rate": 0, "critical_damage": 1.5, "crit_resist": 0, "crit_damage_reduction": 0,
                    "boss_damage_bonus": 0, "damage_reduction": 0, "armor_penetration": 0, "accuracy": 100,
                    "dodge": 0, "speed": 10, "start_skills": [], "set_bonus_effects": [],
                    "monster_type": enemy["monster_type"],
                }
                enemy["battle_data"] = {"属性": attr, "技能": {}, "增益": []}
                enemies.append(enemy)
            return enemies

    # ------------------------------------------------------------------ #
    # advance（事务外 spawn 子进程，事务内 CAS 提交并发奖）
    # ------------------------------------------------------------------ #
    def _make_plan(self, trial: dict, snapshot: dict, chapter: int, withdrawn: set[str]) -> dict:
        # 战斗按冻结快照成员与继承血量推进（离队者不改变战斗阵容，仅失去后续领奖资格）。
        stage_members = []
        for uid, player in snapshot["players"].items():
            state = dict(snapshot["member_states"][uid])
            stage_members.append({
                "user_id": uid,
                "role": snapshot["roles"].get(uid, "破阵"),
                "status": "joined",
                "state": state,
            })
        pseudo_trial = {
            "trial_id": trial["trial_id"],
            "rule_version": RULE_VERSION,
            "seed": trial["seed"],
            "stage": chapter,
            "snapshot": {"players": snapshot["players"], "enemies": snapshot["enemies"]},
        }
        plan = stage_plan(pseudo_trial, stage_members, _default_choice(chapter))
        validate_plan(plan)
        return plan

    def _advance(self, operation_id: str, trial_id, user_id) -> dict:
        if not operation_id or not str(operation_id).strip():
            reject("request_missing")
        actor = str(user_id) if user_id is not None else None
        payload = {"user_id": actor or "", "trial_id": str(trial_id or "")}
        digest = payload_digest(dict(action="advance", **payload))

        with self.repository.transaction() as uow:
            replay = self.repository.replay(uow, str(operation_id), digest)
            if replay is not None:
                replay.setdefault("action", "advance")
                replay.setdefault("text", replay.get("message", ""))
                return replay
            selected = self._resolve_trial(uow, trial_id, user_id=actor)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            members = self.repository.members(uow, selected)
            if actor is not None:
                if str(trial["leader_id"]) != actor and not any(m["user_id"] == actor for m in members):
                    reject("not_member", actor)
            if trial["stage"] != STAGE_RUNNING:
                reject("phase_invalid", selected)
            result_doc = json.loads(trial["result_json"] or "{}")
            lease = result_doc.get("lease") or {}
            now = self.now()
            if float(lease.get("until", 0)) > now:
                reject("advancing", selected)
            snapshot = json.loads(trial["plan_json"])
            chapter = int(trial["chapter"])
            if chapter < 1 or chapter > int(trial["max_chapters"]):
                reject("phase_invalid", selected)
            plan = self._make_plan(trial, snapshot, chapter, {m["user_id"] for m in members if int(m["withdrawn"])})
            token = uuid4().hex
            result_doc["lease"] = {"token": token, "chapter": chapter, "until": now + LEASE_SECONDS}
            row = dict(trial, result_json=encode(result_doc), updated_at=now)
            self.repository.save_trial(uow, row, int(trial["version"]))

        key = (str(self.database), selected)
        with self._advancing_lock:
            if key in self._advancing:
                # 同实例并发第二路在写 lease 前一般已被拦截；双保险清理。
                self._clear_lease(selected, token)
                reject("advancing", selected)
            self._advancing.add(key)
        try:
            battle_result = self.battle()(plan)
            validate_result(plan, battle_result)
        except Exception as exc:
            self._clear_lease(selected, token)
            logger.warning("sect expedition battle deferred trial=%s chapter=%s: %s", selected, chapter, type(exc).__name__)
            return result("advance", False,
                          f"这一战没能顺利开场，队伍仍停在{_chapter_short(chapter)}，稍后可再发一次「宗门远征 继续」。",
                          {"trial_id": selected, "stage": STAGE_RUNNING, "chapter": chapter},
                          reason="battle_failed", subject=str(type(exc).__name__))
        finally:
            with self._advancing_lock:
                self._advancing.discard(key)

        with self.repository.transaction() as uow:
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            result_doc = json.loads(trial["result_json"] or "{}")
            lease = result_doc.get("lease") or {}
            if trial["stage"] != STAGE_RUNNING or lease.get("token") != token or int(trial["chapter"]) != chapter:
                # 已被其它提交结算：返回当前状态而不重复发奖。
                replay_now = self.repository.replay(uow, str(operation_id), digest)
                if replay_now is not None:
                    return replay_now
                view = self._view(uow, selected)
                out = result("advance", True, f"{_chapter_short(chapter)}已由同行道友打完，赏赐不重复发放。", view)
                out["replayed"] = True
                self.repository.receipt(uow, str(operation_id), digest, out, self.now())
                return out

            snapshot = json.loads(trial["plan_json"])
            member_states = snapshot.get("member_states", {})
            for uid, st in battle_result.get("states", {}).items():
                if uid in member_states:
                    member_states[uid]["hp"] = max(0, int(st["hp"]))
                    member_states[uid]["mp"] = max(0, int(st["mp"]))
            snapshot["member_states"] = member_states

            members = self.repository.members(uow, selected)
            rules = snapshot.get("rules", {})
            base_reward = int(rules.get("reward_stone_base", self.reward_stone_base))
            granted: dict[str, dict] = {}
            now = self.now()

            chapters_log = result_doc.setdefault("chapters", {})
            won = int(battle_result["winner"]) == 0

            reward_kind = "chapter" if won else "failure_consolation"

            for m in members:
                reward = _normalized_reward(m.get("reward"))
                m["reward"] = reward
                eligible = (not int(m["withdrawn"])) and (m["user_id"] in plan["players"])
                member_base = _int_or((rules.get("member_reward_base") or {}).get(m["user_id"]), base_reward)
                if won:
                    stone_each = self._chapter_reward(member_base, chapter)
                    exp_each = stone_each
                else:
                    stone_each = member_base * int(REWARD_FAILURE_RATIO * 100) // 100
                    exp_each = stone_each // 2
                if won:
                    key_c = str(chapter)
                    if eligible and key_c not in reward["chapters"]:
                        stone_bal = self.repository.stone_change(uow, m["user_id"], stone_each)
                        self.repository.exp_change(uow, m["user_id"], exp_each)
                        day_key = self._business_day_key(now)
                        day_used = self._daily_contribution_used(uow, m["user_id"], day_key)
                        contribution_per_chapter = max(0, _int_or(
                            rules.get("contribution_per_chapter", self.reward_contribution_per_chapter),
                            self.reward_contribution_per_chapter,
                        ))
                        contribution_cap = max(0, _int_or(
                            rules.get("contribution_daily_cap", self.reward_contribution_daily_cap),
                            self.reward_contribution_daily_cap,
                        ))
                        contribution_each = min(contribution_per_chapter, max(0, contribution_cap - day_used))
                        if contribution_each:
                            credited = self.repository.contribution_change(uow, m["user_id"], contribution_each)
                            contribution_each = max(0, int(credited))
                        if contribution_each:
                            # 本场当天累计：跨场次的当日合计由 _daily_contribution_used 汇总，不能记在这里。
                            reward["contribution_by_day"][day_key] = (
                                reward["contribution_by_day"].get(day_key, 0) + contribution_each
                            )
                            reward["contribution_total"] += contribution_each
                            reward["total"]["contribution"] = reward["total"].get("contribution", 0) + contribution_each
                        reward["chapters"][key_c] = {
                            "stone": stone_each, "exp": exp_each, "contribution": contribution_each,
                            "kind": reward_kind,
                        }
                        reward["total"]["stone"] += stone_each
                        reward["total"]["exp"] += exp_each
                        granted[m["user_id"]] = {
                            "stone": stone_each, "exp": exp_each, "contribution": contribution_each,
                            "stone_balance": stone_bal,
                        }
                    self.repository.save_member_reward(uow, selected, m, now)
                elif eligible:
                    # 失败保底：仅对尚未拿到保底的成员发放一次；已胜关卡奖励不动。
                    key_f = "failure"
                    if key_f not in reward:
                        stone_bal = self.repository.stone_change(uow, m["user_id"], stone_each)
                        self.repository.exp_change(uow, m["user_id"], exp_each)
                        reward[key_f] = {"stone": stone_each, "exp": exp_each, "kind": reward_kind}
                        reward["total"]["stone"] = int(reward["total"].get("stone", 0)) + stone_each
                        reward["total"]["exp"] = int(reward["total"].get("exp", 0)) + exp_each
                        granted[m["user_id"]] = {"stone": stone_each, "exp": exp_each, "stone_balance": stone_bal}
                    self.repository.save_member_reward(uow, selected, m, now)

            report_lines = [str(line) for line in battle_result.get("report", [])]
            header = f"此关{'大捷' if won else '折戟'} · 历经 {int(battle_result.get('rounds') or 0)} 回合"
            reward_lines = []
            for uid, awarded in granted.items():
                name, _level = self._member_identity(uow, uid)
                contribution_text = (f"、{stone_text(awarded.get('contribution', 0))} 宗门贡献"
                                     if awarded.get("contribution", 0) else "")
                reward_lines.append(
                    f"赏赐入账：{name} 得 {stone_text(awarded['stone'])} 灵石、"
                    f"{stone_text(awarded['exp'])} 修为{contribution_text}。"
                )
            self.repository.append_report(uow, selected, chapter, "battle", [header, *reward_lines, *report_lines], {
                "winner": int(battle_result["winner"]), "rounds": battle_result.get("rounds", 0),
                "plan_hash": battle_result.get("plan_hash", ""), "rewards": granted,
            }, now)

            chapters_log[str(chapter)] = {
                "winner": int(battle_result["winner"]),
                "rounds": int(battle_result.get("rounds") or 0),
                "plan_hash": str(battle_result.get("plan_hash", "")),
                "decision": plan.get("decision", ""),
                "rewards": granted,
            }
            result_doc.pop("lease", None)
            result_doc["member_states"] = snapshot["member_states"]

            row = dict(trial)
            row["plan_json"] = encode(snapshot)
            if won:
                if chapter >= int(trial["max_chapters"]):
                    row["stage"] = STAGE_SETTLED
                    row["chapter"] = chapter
                else:
                    row["stage"] = STAGE_RUNNING
                    row["chapter"] = chapter + 1
            else:
                row["stage"] = STAGE_FAILED
                row["chapter"] = chapter
            row["result_json"] = encode(result_doc)
            row["updated_at"] = now
            self.repository.save_trial(uow, row, int(trial["version"]))

            view = self._view(uow, selected)
            any_contribution = any(int(a.get("contribution") or 0) for a in granted.values())
            contribution_rule = int(rules.get("contribution_per_chapter", self.reward_contribution_per_chapter) or 0)
            contribution_offered = contribution_rule > 0 and bool(granted)
            contribution_capped = contribution_offered and not any_contribution
            if won and row["stage"] == STAGE_SETTLED:
                msg = (f"{_chapter_short(chapter)}一战定局，三关尽破！"
                       f"此程赏赐已分头入账，可发「宗门远征 战报」回味这一趟。")
            elif won:
                extra = "与宗门贡献" if any_contribution else ""
                msg = f"{_chapter_short(chapter)}已破，在队道友各得一份灵石、修为{extra}，稍作调息便取下一关。"
                if contribution_capped:
                    msg += "今日的宗门贡献已记满，明日再来另有新得。"
            else:
                msg = f"{_chapter_short(chapter)}折戟，此程就此收兵；已得的赏赐照旧留下，同行者另领一份辛苦费。"
            out = result("advance", True, msg, view)
            out["chapter_won"] = won
            out["granted_rewards"] = granted
            self.repository.receipt(uow, str(operation_id), digest, out, now)
            return out

    def _clear_lease(self, trial_id: str, token: str) -> None:
        try:
            with self.repository.transaction() as uow:
                trial = self.repository.trial(uow, trial_id)
                if trial is None:
                    return
                doc = json.loads(trial["result_json"] or "{}")
                lease = doc.get("lease") or {}
                if lease.get("token") == token:
                    doc.pop("lease", None)
                    row = dict(trial, result_json=encode(doc), updated_at=self.now())
                    self.repository.save_trial(uow, row, int(trial["version"]))
        except Exception:
            logger.exception("sect expedition clear lease failed: trial=%s", trial_id)

    # ------------------------------------------------------------------ #
    # status / report / render_text
    # ------------------------------------------------------------------ #
    def _view(self, uow, trial_id: str) -> dict:
        trial = self.repository.trial(uow, trial_id)
        if trial is None:
            reject("trial_missing", trial_id)
        members = self.repository.members(uow, trial_id)
        result_doc = json.loads(trial["result_json"] or "{}")
        snapshot = {}
        raw_plan: dict = {}
        try:
            loaded = json.loads(trial["plan_json"] or "{}")
            if isinstance(loaded, dict):
                raw_plan = loaded
            if "players" in raw_plan:
                snapshot = {"member_count": len(raw_plan.get("players", {})),
                            "levels": raw_plan.get("levels", {})}
        except ValueError:
            raw_plan = {}
        plan_rules = raw_plan.get("rules") if isinstance(raw_plan.get("rules"), dict) else {}
        max_members = _int_or(plan_rules.get("max_members") or raw_plan.get("max_members"), DEFAULT_MAX_MEMBERS)
        entry_stone = _int_or(plan_rules.get("entry_stone", self.entry_stone), 0)
        rules = plan_rules or self._rules_snapshot()
        next_reward: dict[str, int] = {}
        next_contribution: dict[str, int] = {}
        member_views = []
        day_key = self._business_day_key(self.now())
        contribution_per = max(0, _int_or(rules.get("contribution_per_chapter", self.reward_contribution_per_chapter)))
        contribution_cap = max(0, _int_or(rules.get("contribution_daily_cap", self.reward_contribution_daily_cap)))
        for m in members:
            reward = _normalized_reward(m.get("reward"))
            display_name, level = self._member_identity(uow, str(m["user_id"]))
            profile = self.repository.profile_safe(uow, str(m["user_id"])) or {}
            _player, _main, meta = self._player_snapshot(profile or {"user_id": m["user_id"]})
            current_base = self._reward_base_for_realm(
                _int_or(rules.get("reward_stone_base", self.reward_stone_base), self.reward_stone_base),
                _int_or(meta.get("realm_index"), 1),
            )
            frozen_bases = rules.get("member_reward_base") if isinstance(rules.get("member_reward_base"), dict) else {}
            member_base = _int_or(frozen_bases.get(str(m["user_id"])), current_base)
            estimated = sum(self._chapter_reward(member_base, chapter)
                            for chapter in range(1, int(trial["max_chapters"]) + 1))
            daily_contribution_used = self._daily_contribution_used(uow, str(m["user_id"]), day_key)
            contribution_remaining = max(0, contribution_cap - daily_contribution_used)
            if trial["stage"] == STAGE_PREPARING:
                future_chapters = int(trial["max_chapters"])
            elif trial["stage"] == STAGE_RUNNING:
                future_chapters = max(0, int(trial["max_chapters"]) - int(trial["chapter"]) + 1)
            else:
                future_chapters = 0
            estimated_contribution = min(contribution_per * future_chapters, contribution_remaining)
            if trial["stage"] == STAGE_RUNNING:
                next_reward[str(m["user_id"])] = self._chapter_reward(member_base, int(trial["chapter"]))
                next_contribution[str(m["user_id"])] = min(contribution_per, contribution_remaining)
            member_views.append({
                "user_id": m["user_id"],
                "ready": bool(m["ready"]),
                "withdrawn": bool(m["withdrawn"]),
                "is_leader": m["user_id"] == trial["leader_id"],
                "reward": reward,
                "display_name": display_name,
                "level": level,
                "estimated_reward_stone": estimated,
                "estimated_reward_exp": estimated,
                "estimated_contribution": estimated_contribution,
                "contribution_per_chapter": contribution_per,
            })
        chapter_results = result_doc.get("chapters", {})
        last_chapter = max((int(k) for k in chapter_results), default=0)
        last_summary = chapter_results.get(str(last_chapter)) if last_chapter else None
        report_count_row = uow.query_one(
            "SELECT COUNT(*) AS count FROM sect_expedition_reports WHERE trial_id=?", (trial_id,)
        )
        return {
            "trial_id": trial["trial_id"],
            "sect_id": int(trial["sect_id"]),
            "sect_name": self.repository.sect_name(uow, int(trial["sect_id"])),
            "leader_id": trial["leader_id"],
            "stage": trial["stage"],
            "stage_label": STAGE_LABELS.get(trial["stage"], trial["stage"]),
            "chapter": int(trial["chapter"]),
            "max_chapters": int(trial["max_chapters"]),
            "version": int(trial["version"]),
            "scene": trial["scene"],
            "created_at": float(trial["created_at"]),
            "updated_at": float(trial["updated_at"]),
            "deadline": float(trial["deadline"]),
            "entry_stone": entry_stone,
            "max_members": max_members,
            "rules": rules,
            "next_reward": next_reward,
            "next_contribution": next_contribution,
            "snapshot": snapshot,
            "members": member_views,
            "chapters": chapter_results,
            "chapter_results": chapter_results,
            "last_chapter_summary": last_summary,
            "report_count": int(report_count_row["count"]) if report_count_row else 0,
            "computing": bool((result_doc.get("lease") or {}).get("until", 0) > self.now()),
        }

    def _member_identity(self, uow, user_id: str) -> tuple[str, str]:
        """取队员在名册上的称呼与境界，只读展示不因名册缺失而失败。"""

        try:
            profile = self.repository.profile_safe(uow, user_id) or {}
        except Exception:  # noqa: BLE001
            profile = {}
        return str(profile.get("user_name") or user_id), str(profile.get("level") or "")

    def _status(self, user_id, trial_id) -> dict:
        with self.repository.transaction(read_only=True) as uow:
            selected = trial_id
            if not selected:
                selected = self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None
                if not selected and user_id is not None:
                    profile = self.repository.profile_safe(uow, str(user_id))
                    if profile and int(profile.get("sect_id") or 0) > 0:
                        active = self.repository.active_sect_trial(uow, int(profile["sect_id"]))
                        if active is not None:
                            selected = active["trial_id"]
            if not selected:
                return result("status", False, REASONS["trial_missing"], {},
                              reason="trial_missing", subject=str(user_id or ""))
            view = self._view(uow, selected)
        out = result("status", True, "此刻战况如下。", view)
        return out

    def _report(self, trial_id, page, user_id, page_size) -> dict:
        page_no = page_number(page)
        size = max(1, min(int(page_size), 50))
        with self.repository.transaction(read_only=True) as uow:
            selected = str(trial_id) if trial_id else (self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None)
            if not selected:
                reject("trial_missing", str(user_id or ""))
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            total_row = uow.query_one(
                "SELECT COUNT(*) AS count FROM sect_expedition_reports WHERE trial_id=?", (selected,)
            )
            total = int(total_row["count"]) if total_row else 0
            if total == 0:
                reject("report_missing", selected)
            rows = uow.query_all(
                "SELECT chapter, row_index, content, result_json, created_at FROM sect_expedition_reports "
                "WHERE trial_id=? ORDER BY chapter, row_index LIMIT ? OFFSET ?",
                (selected, size, (page_no - 1) * size),
            )
            items = [{
                "chapter": int(r["chapter"]),
                "row_index": int(r["row_index"]),
                "content": r["content"],
                "created_at": float(r["created_at"]),
            } for r in rows]
        pages = max(1, (total + size - 1) // size)
        data = {
            "trial_id": selected, "page": page_no, "page_size": size, "pages": pages,
            "total": total, "items": items, "reports": items,
        }
        if items:
            message = f"已为你翻到第 {page_no}/{pages} 页战报。"
        else:
            message = f"这一页都不曾记下战事，远征共 {pages} 页战报，换一个页码再看看。"
        return result("report", True, message, data)

    @staticmethod
    def render_text(value: dict | None) -> str:
        if not isinstance(value, dict):
            return str(value or "")
        reply = value.get("reply")
        if isinstance(reply, TextReply):
            return reply.plain
        text = value.get("text") or value.get("message")
        return str(text) if text else encode(value.get("data", {}))

    def help(self) -> dict:
        rules = self._rules_snapshot()
        base = int(rules.get("reward_stone_base", self.reward_stone_base))
        contribution = int(rules.get("contribution_per_chapter", self.reward_contribution_per_chapter) or 0)
        contribution_cap = int(rules.get("contribution_daily_cap", self.reward_contribution_daily_cap) or 0)
        note = (f"本服规矩：路费 {stone_text(rules.get('entry_stone', self.entry_stone))} 灵石/人；"
                f"每关基础赏 {stone_text(base)} 灵石与修为/人，随境界加成最多 +60%，后两关再各增 25%；"
                "三关全胜预计按境界约 22,500–36,000 灵石与同额修为/人；"
                f"另每关胜出得 {stone_text(contribution)} 宗门贡献，每人每天最多 {stone_text(contribution_cap)}，"
                "可用于宗门商店与提升宗门修炼上限。")
        out = result("help", True, "\n".join([*HELP_LINES, "", note]), {})
        out["data"] = {"entry_stone": int(rules.get("entry_stone", self.entry_stone) or 0),
                       "reward_stone": int(rules.get("reward_stone_base", self.reward_stone_base) or 0),
                       "contribution_per_chapter": contribution,
                       "contribution_daily_cap": contribution_cap}
        out["ok"] = True
        return attach_reply("help", out)


# ---------------------------------------------------------------------- #
# 主代理适配器统一入口（模块级函数，内部懒加载默认 service）
# ---------------------------------------------------------------------- #
_DEFAULT_SERVICE: SectExpeditionService | None = None
_DEFAULT_SERVICE_LOCK = Lock()
_XIU_CONFIG: Any = None
_SETTINGS_PROVIDER = None


def configure_sect_expedition_settings(provider=None) -> None:
    """Bind the runtime settings snapshot so reloadable expedition rules apply.

    ``provider(name, default)`` is supplied by the composition root; without it
    the service falls back to legacy ``XiuConfig`` attributes and code defaults.
    """

    global _SETTINGS_PROVIDER
    _SETTINGS_PROVIDER = provider


def _setting_int(name: str, default: int) -> int:
    value = None
    provider = _SETTINGS_PROVIDER
    if provider is not None:
        try:
            value = provider(name, None)
        except Exception:
            value = None
    if value is None:
        try:
            value = getattr(_xiu_config(), name, None)
        except Exception:
            value = None
    try:
        return max(0, int(value)) if value is not None else max(0, int(default))
    except (TypeError, ValueError):
        return max(0, int(default))


def _xiu_config():
    global _XIU_CONFIG
    if _XIU_CONFIG is None:
        from ...infrastructure.config.main import XiuConfig

        _XIU_CONFIG = XiuConfig()
    return _XIU_CONFIG


def _expedition_enabled() -> bool:
    provider = _SETTINGS_PROVIDER
    if provider is not None:
        try:
            value = provider("sect_expedition_enabled", None)
            if value is not None:
                return bool(value)
        except Exception:
            pass
    try:
        return bool(getattr(_xiu_config(), "sect_expedition_enabled", True))
    except Exception:
        return True


def default_service() -> SectExpeditionService:
    global _DEFAULT_SERVICE
    if _DEFAULT_SERVICE is None:
        with _DEFAULT_SERVICE_LOCK:
            if _DEFAULT_SERVICE is None:
                paths = get_paths()
                _DEFAULT_SERVICE = SectExpeditionService(
                    paths.game_db,
                    clock=None,
                    enabled=_expedition_enabled,
                    entry_stone=_setting_int("sect_expedition_entry_stone", 0),
                    reward_stone_base=_setting_int("sect_expedition_reward_stone_base", 6000),
                    reward_stone_base_provider=lambda: _setting_int("sect_expedition_reward_stone_base", 6000),
                    reward_contribution_per_chapter=_setting_int("sect_expedition_contribution_per_chapter", 100_000),
                    reward_contribution_daily_cap=_setting_int("sect_expedition_contribution_daily_cap", 300_000),
                    reward_contribution_per_chapter_provider=lambda: _setting_int(
                        "sect_expedition_contribution_per_chapter", 100_000),
                    reward_contribution_daily_cap_provider=lambda: _setting_int(
                        "sect_expedition_contribution_daily_cap", 300_000),
                )
    return _DEFAULT_SERVICE


def execute_sect_expedition(user_id: str, raw_args: str, operation_id: str, scene: str = "") -> dict:
    parsed = parse_expedition_command(raw_args)
    action = parsed["action"]
    args = parsed.get("args", {})
    svc = default_service()
    viewer = str(user_id or "")
    if action == "help":
        out = attach_reply("help", svc.help(), viewer=viewer)
    elif action == "invalid":
        out = attach_reply("unknown", result(
            "unknown", False,
            f"没有「{str(args.get('text') or '').strip() or '此'}」这一号号令。"
            "远征的号令只有：发起、加入、退出、出发、继续、状态、战报、帮助。",
            {}, reason="arguments_invalid", subject=str(args.get("text", ""))), viewer=viewer)
    elif action == "start":
        out = svc.start(str(user_id), str(operation_id), scene=scene or "")
        if args.get("scene_note") and out.get("ok"):
            out = dict(out)
            out["message"] = f"{out.get('message', '')}\n远征名目：{args['scene_note']}"
            out = attach_reply("start", out, viewer=viewer)
    elif action == "join":
        out = svc.join(str(user_id), str(operation_id), trial_id=args.get("trial_id"), scene=scene or "")
    elif action == "leave":
        out = svc.leave(str(user_id), str(operation_id))
    elif action == "launch":
        out = svc.launch(str(user_id), str(operation_id))
    elif action == "advance":
        out = svc.advance(str(operation_id), user_id=str(user_id))
    elif action == "status":
        out = svc.status(user_id=str(user_id), trial_id=args.get("trial_id"))
    elif action == "report":
        out = svc.report(trial_id=None, page=args.get("page", 1), user_id=str(user_id))
    else:
        out = attach_reply(action or "unknown", result(action or "unknown", False, HELP_TEXT, {},
                                                      reason="arguments_invalid"), viewer=viewer)
    out = attach_reply(out.get("action", action) or "unknown", out, viewer=viewer)
    reply = out["reply"]
    text = reply.plain
    message = str(out.get("message") or "") or text
    return {
        "ok": bool(out.get("ok")),
        "reason": str(out.get("reason") or ""),
        "subject": str(out.get("subject") or ""),
        "message": message,
        "text": text,
        "data": out.get("data", {}),
        "action": out.get("action", action),
        "reply": reply,
    }


__all__ = [
    "HELP_LINES", "HELP_TEXT", "SectExpeditionService", "attach_reply", "build_reply",
    "default_service", "execute_sect_expedition", "parse_expedition_command", "stone_text",
]

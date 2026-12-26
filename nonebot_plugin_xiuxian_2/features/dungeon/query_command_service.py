from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.number_format import number_to
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ..activity.messages import ActivityCommandLink, ActivityMessage
from .explore_history import format_dungeon_explore_history
from .team_presentation import build_team_view, build_team_view_message, render_pending_invite


QueryAction = Literal["info", "shop", "status", "history", "team", "team_help", "dungeon_help"]
DUNGEON_SHOP = {
    1999: {"name": "渡厄丹", "cost": 100000},
    20012: {"name": "秘境加速券", "cost": 500000},
    20004: {"name": "蕴灵石", "cost": 1000000},
}
STATUS_REJECTIONS = (
    "dungeon_status_initialization_write_rejected",
)
__dungeon_help__ = """
**副本帮助**
---
**指令**
- 副本信息
> 查看今日开放的副本
- 探索副本
> 开始挑战副本
- 我的副本状态
> 查看个人副本进度
- 我的副本记录
> 查看近7天探索结果与奖励摘要
- 副本帮助
> 查看本帮助
""".strip()
__team_help__ = """
**组队帮助**
---
**指令**
- 创建队伍 [队伍名]
> 创建新队伍
- 邀请组队 道号
> 邀请其他道友入队
- 同意组队
> 同意组队邀请
- 拒绝组队
> 拒绝组队邀请
- 离开队伍
> 离开当前队伍
- 踢出队伍 道号
> 踢出队员（队长）
- 解散队伍
> 解散队伍（队长）
- 查看队伍
> 查看队伍信息
- 转让队长 道号
> 把队长转让给队员
- 组队帮助
> 查看本帮助
""".strip()


class DungeonQueryManager(Protocol):
    # These existing reads can initialize/reset state; the implementation owns the transaction.
    def get_dungeon_progress(self) -> dict[str, Any]: ...
    def get_player_status(self, user_id: str) -> dict[str, Any]: ...


class DungeonTeamQueries(Protocol):
    def team_id_for_user(self, user_id: str) -> str | None: ...
    def team_info(self, team_id: str) -> dict[str, Any] | None: ...
    def pending_invite(self, user_id: str, now_timestamp: float) -> Any: ...


class DungeonHistoryQueries(Protocol):
    def summary(self, user_id: str) -> dict[str, Any]: ...


@dataclass(frozen=True)
class DungeonNavigationReply(TextReply):
    navigation: ActivityMessage | None = None


def reply(text: str | ActivityMessage, buttons: tuple[tuple[str, str], ...] = (), *, reason: str = "", subject: str = "") -> ReplyPlan:
    if isinstance(text, ActivityMessage):
        return ReplyPlan(DungeonNavigationReply((text.plain,), buttons=buttons, navigation=text), intent=INTENT_MARKDOWN)
    return ReplyPlan(TextReply((text,), buttons=buttons, reason=reason, subject=subject), intent=INTENT_MARKDOWN)


class DungeonQueryCommandService:
    def __init__(
        self, *, manager: DungeonQueryManager | None = None, team: DungeonTeamQueries | None = None,
        history: DungeonHistoryQueries | None = None,
        profile_lookup: Callable[[str], Mapping[str, Any] | None] | None = None,
        timestamp: Callable[[], float] | None = None, shop: Mapping[int, Mapping[str, Any]] = DUNGEON_SHOP,
    ) -> None:
        self.manager, self.team, self.history = manager, team, history
        self.profile_lookup, self.timestamp, self.shop = profile_lookup, timestamp, shop

    def execute(self, context: CommandContext, action: QueryAction) -> ReplyPlan:
        if action == "team_help":
            return reply(__team_help__, (("创建队伍", "创建队伍"), ("查看队伍", "查看队伍"), ("队伍帮助", "队伍帮助")))
        if action == "dungeon_help":
            return reply(__dungeon_help__, (("副本信息", "副本信息"), ("探索副本", "探索副本"), ("副本状态", "我的副本状态")))
        if action == "shop":
            lines = ["【副本商店】"]
            for item_id, item in self.shop.items():
                item_link = ActivityCommandLink(item["name"], f"副本兑换 {item_id} 1")
                lines.append((f"{item_id} | ", item_link, f" | {number_to(item['cost'])}灵石"))
            lines.append("使用：副本兑换 物品ID 数量")
            return reply(ActivityMessage.from_lines(lines), (("兑换", "副本兑换"), ("探索", "探索副本"), ("状态", "我的副本状态")))
        if action == "info":
            data = self.manager.get_dungeon_progress()
            return reply(
                ActivityMessage.from_lines((
                    "【今日副本】",
                    f"名称：{data['name']}",
                    f"简介：{data['description']}",
                    f"副本类型：{data.get('type', 'explore')}",
                    f"总层数：{data['total_layers']}层",
                    f"副本日期：{data['date']}",
                    ("操作：使用「", ActivityCommandLink("探索副本", "探索副本"), "」开始冒险。"),
                )),
                (("探索副本", "探索副本"), ("副本状态", "我的副本状态"), ("副本帮助", "副本帮助")),
            )
        if not context.user_id:
            return reply("缺少玩家身份，无法查询。", reason="user_missing", subject="actor")
        user_id = str(context.user_id)
        if action == "history":
            return reply(format_dungeon_explore_history(self.history.summary(user_id)))
        if action == "team":
            team_id = self.team.team_id_for_user(user_id)
            if not team_id:
                return self.invite_or_no_team(user_id)
            team_info = self.team.team_info(team_id)
            if not team_info:
                return reply("队伍信息异常！", (("队伍帮助", "队伍帮助"),))
            view = build_team_view(team_info, self._name)
            return reply(build_team_view_message(view), (("探索副本", "探索副本"), ("离开队伍", "离开队伍"), ("队伍帮助", "队伍帮助")))
        if action == "status":
            try:
                status = self.manager.get_player_status(user_id)
            except DomainError as exc:
                reason = exc.details.get("reason") or exc.code
                if exc.code not in STATUS_REJECTIONS or not reason_text(reason):
                    raise
                return reply("我的副本状态：" + reason_text(reason), reason=reason, subject=str(exc.details.get("subject", "")))
            name = status.get("dungeon_name", "未知")
            status_text = {
                "not_started": "未开始", "exploring": "探索中", "completed": "已完成", "exited": "已退出",
            }.get(status.get("dungeon_status", "not_started"), "未知")
            total, current = status.get("total_layers", 0), status.get("current_layer", 0)
            return reply(
                f"【副本信息】\n副本：{name}\n状态：{status_text}\n层数：{current}/{total}层\n"
                f"进度：{(current / total * 100) if total > 0 else 0:.1f}%",
                (("探索副本", "探索副本"), ("副本信息", "副本信息"), ("副本帮助", "副本帮助")),
            )
        raise ValueError(f"unknown dungeon query action: {action}")

    def _name(self, user_id: str) -> str:
        return (self.profile_lookup(user_id) or {}).get("user_name", f"未知用户({user_id})")

    def invite_or_no_team(self, user_id: str) -> ReplyPlan:
        now = self.timestamp()
        invite = self.team.pending_invite(user_id, now)
        if invite is None:
            return reply("你不在任何队伍中！\n📢 使用【创建队伍 队伍名】来创建队伍！", (("创建队伍", "创建队伍"), ("队伍帮助", "队伍帮助")))
        team = self.team.team_info(invite.team_id) or {}
        view = render_pending_invite(
            team_name=str(team.get("team_name") or invite.team_id), inviter_name=self._name(invite.inviter_id),
            group_id=invite.group_id, remaining_seconds=invite.expires_at - now,
        )
        return reply(view.message, (("同意组队", "同意组队"), ("拒绝组队", "拒绝组队")))

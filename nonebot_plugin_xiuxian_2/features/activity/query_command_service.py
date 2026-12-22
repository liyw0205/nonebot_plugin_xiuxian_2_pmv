from __future__ import annotations

from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import ReplyPlan
from .messages import ActivityMessage


PLAYER_QUERIES = frozenset({"info", "pass", "bag", "points", "shop"})
OPTIONAL_PLAYER_QUERIES = frozenset({"center", "stage", "rewards", "tasks", "gameplay", "rank", "community"})


class ActivityQueryCommandService:
    def __init__(self, read_model=None, *, help_text="", manage_text=""):
        self.read_model = read_model
        self.help_text = help_text
        self.manage_text = manage_text

    def execute(self, context: CommandContext, action: str, text: str = "") -> ReplyPlan:
        uid = str(context.user_id or "")
        if action in PLAYER_QUERIES and not uid:
            return ReplyPlan(TextReply((reason_text("user_missing"),), reason="user_missing", subject="actor"))
        if action == "help":
            return ReplyPlan(TextReply((self.help_text,), buttons=(("信息", "活动"), ("签到", "活动签到"), ("背包", "活动背包"))))
        if action == "manage":
            return ReplyPlan(TextReply((self.manage_text,), buttons=(("开启", "开启活动 集字"), ("关闭", "关闭活动 集字"))))
        model = self.read_model
        if action == "center":
            content = model.activity_center_message(uid or None)
        elif action == "community":
            content = model.festival_progress_message(uid or None, kind="community_goal", query=text)
        elif action == "bag":
            content = model.collect_bag_guidance_message(uid)
            if not content.plain:
                content = ActivityMessage.from_lines((model.collect_bag_text(uid),))
        elif action == "info":
            content = model.activity_info_text(uid)
        elif action == "stage":
            content = model.activity_stage_text(uid or None)
        elif action == "rewards":
            content = model.reward_catalog_message(uid) if uid else model.rewards_text()
        elif action == "tasks":
            content = model.task_progress_text(uid) if uid else model.task_catalog_text()
        elif action == "pass":
            content = model.pass_text(uid)
        elif action == "gameplay":
            content = model.gameplay_personal_message(uid) if uid else model.gameplay_text()
        elif action == "rank":
            query = text.strip()
            content = model.rank_board_text(uid, query) if query else model.rank_overview_text(uid)
        elif action == "points":
            content = model.points_text(uid)
        elif action == "shop":
            content = model.point_shop_guidance_text(uid) or model.point_shop_text(uid)
        elif action == "boss":
            content = model.boss_status_text(uid)
        elif action == "boss_rank":
            content = model.boss_rank_text("", 15)
        else:
            raise ValueError(f"Unknown activity query: {action}")
        return ReplyPlan(content if isinstance(content, ActivityMessage) else TextReply((content,)))

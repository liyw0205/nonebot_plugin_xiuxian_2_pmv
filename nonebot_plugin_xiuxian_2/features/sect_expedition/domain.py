"""宗门远征：阶段常量、拒绝文案与参数校验。"""

from __future__ import annotations

from ...core.errors import DomainError

STAGE_PREPARING = "preparing"
STAGE_RUNNING = "running"
STAGE_SETTLED = "settled"
STAGE_FAILED = "failed"
STAGE_CANCELLED = "cancelled"
ACTIVE_STAGES = (STAGE_PREPARING, STAGE_RUNNING)
TERMINAL_STAGES = (STAGE_SETTLED, STAGE_FAILED, STAGE_CANCELLED)

DEFAULT_MAX_CHAPTERS = 3
DEFAULT_MAX_MEMBERS = 4
MIN_MEMBERS = 2
MAX_MEMBERS_LIMIT = 4
# 宗主(0)、副宗主(1)、长老(2) 可发起宗门远征。
LEADER_POSITIONS = frozenset({0, 1, 2})
CHAPTER_NAMES = {1: "远征第一关·破阵", 2: "远征第二关·渡厄", 3: "远征最终BOSS·镇岳"}
STAGE_CHOICES = {1: "稳守", 2: "绕行", 3: "持久"}
ROLE_ROTATION = ("破阵", "护持", "辅灵", "破阵")
MAX_REPORT_PAGE_SIZE = 50

REASONS = {
    "disabled": "宗门远征暂未开放，请稍后再试。",
    "arguments_invalid": "指令参数不正确，请发送「宗门远征 帮助」查看用法。",
    "profile_missing": "尚未查到你的修仙角色，请先踏入仙途。",
    "sect_required": "你尚未加入宗门，无法参与宗门远征。",
    "sect_permission": "只有宗主、副宗主或长老才能发起宗门远征。",
    "sect_expedition_active": "本宗门已有一场进行中的宗门远征，请先结束当前远征。",
    "sect_expedition_joined": "你已在另一场宗门远征队伍中，请先退出原队伍。",
    "trial_missing": "当前没有可操作的宗门远征，请先由宗门发起远征。",
    "not_leader": "只有远征发起人才能执行该操作。",
    "not_member": "你不在本次宗门远征队伍中。",
    "sect_mismatch": "只有本宗门成员才能加入或操作本次宗门远征。",
    "scene_mismatch": "请回到发起远征的群聊中操作，或私聊查看状态。",
    "member_count": "远征队伍需2至4人才能出发，请先召集同宗道友。",
    "team_full": "远征队伍已满员（最多4人）。",
    "phase_invalid": "当前远征阶段不允许此操作。",
    "stone_insufficient": "队伍中有道友灵石不足，支付不了远征入场费。",
    "stone_write_rejected": "远征灵石扣费或发奖写入失败，本次操作已整体回滚。",
    "operation_conflict": "操作号已用于另一项不同请求，请重新生成操作号。",
    "request_missing": "缺少操作标识，请稍后重试。",
    "advancing": "当前关卡正在交战中，请稍候再查看状态。",
    "report_missing": "本次远征还没有已完成的战斗战报。",
    "battle_failed": "战斗子进程执行异常，远征保持当前关卡，可稍后重试「继续」。",
}


class ExpeditionReject(DomainError):
    """结构化业务拒绝：保留 reason 与 subject。"""

    def __init__(self, reason: str, subject: str = ""):
        self.reason = reason
        self.subject = str(subject)
        super().__init__(reason, REASONS.get(reason, reason), {"reason": reason, "subject": self.subject})


def reject(reason: str, subject: str = "") -> None:
    raise ExpeditionReject(reason, subject)


def result(action: str, ok: bool, message: str, data: dict | None = None, *,
           reason: str = "", subject: str = "") -> dict:
    return {
        "ok": bool(ok),
        "action": str(action),
        "message": str(message),
        "text": str(message),
        "data": data if isinstance(data, dict) else {},
        "reason": "" if ok else str(reason),
        "subject": "" if ok else str(subject),
    }


def failure_from_error(action: str, exc: Exception) -> dict:
    if isinstance(exc, ExpeditionReject):
        reason, subject, message = exc.reason, exc.subject, exc.message
    elif isinstance(exc, DomainError):
        details = exc.details if isinstance(exc.details, dict) else {}
        reason = str(details.get("reason") or exc.code)
        subject = str(details.get("subject") or "")
        message = exc.message or REASONS.get(reason, reason)
    else:
        reason, subject, message = "internal_error", "", f"宗门远征处理异常（{type(exc).__name__}），请稍后重试。"
    return result(action, False, message, {}, reason=reason, subject=subject)


def page_number(value, default: int = 1) -> int:
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        reject("arguments_invalid")
    if number < 1 or number > 1000000:
        reject("arguments_invalid")
    return number


def member_limit(value) -> int:
    try:
        limit = int(value)
    except (TypeError, ValueError):
        reject("arguments_invalid", "max_members")
    if limit < MIN_MEMBERS or limit > MAX_MEMBERS_LIMIT:
        reject("arguments_invalid", "max_members")
    return limit


def scene_allowed(trial_scene: str, scene: str) -> bool:
    # 与仙途共闯一致：绑定群的场次只允许该群或私聊；scene 为空时宽松放行。
    if not scene or not trial_scene:
        return True
    return scene == trial_scene or scene == "private" or (trial_scene.startswith("group:") and scene == trial_scene[6:])


def parse_expedition_command(text: str | None) -> dict:
    """解析「宗门远征」后的子命令文本（或整条指令）。"""

    raw = str(text or "").strip()
    for prefix in ("宗门远征", "远征"):
        if raw == prefix:
            raw = ""
            break
        if raw.startswith(prefix) and len(raw) > len(prefix) and raw[len(prefix)] in (" ", "\t", "\n"):
            raw = raw[len(prefix):].strip()
            break
    if not raw or raw in ("帮助", "help", "?", "？"):
        return {"action": "help", "args": {}}
    parts = raw.split()
    head, rest = parts[0], parts[1:]
    if head == "发起":
        scene_note = " ".join(rest).strip()
        return {"action": "start", "args": {"scene_note": scene_note}}
    if head == "加入":
        return {"action": "join", "args": {"trial_id": rest[0] if rest else None}}
    if head in ("退出", "取消"):
        return {"action": "leave", "args": {}}
    if head == "出发":
        return {"action": "launch", "args": {}}
    if head in ("继续", "推进"):
        return {"action": "advance", "args": {}}
    if head == "状态":
        return {"action": "status", "args": {"trial_id": rest[0] if rest else None}}
    if head == "战报":
        if rest:
            try:
                page = int(rest[0])
            except ValueError:
                return {"action": "invalid", "args": {"text": raw}}
            if page < 1:
                return {"action": "invalid", "args": {"text": raw}}
        else:
            page = 1
        return {"action": "report", "args": {"page": page}}
    return {"action": "invalid", "args": {"text": raw}}


__all__ = [
    "ACTIVE_STAGES", "CHAPTER_NAMES", "DEFAULT_MAX_CHAPTERS", "DEFAULT_MAX_MEMBERS",
    "ExpeditionReject", "LEADER_POSITIONS", "MAX_MEMBERS_LIMIT", "MAX_REPORT_PAGE_SIZE",
    "MIN_MEMBERS", "REASONS", "ROLE_ROTATION", "STAGE_CANCELLED", "STAGE_CHOICES",
    "STAGE_FAILED", "STAGE_PREPARING", "STAGE_RUNNING", "STAGE_SETTLED", "TERMINAL_STAGES",
    "failure_from_error", "member_limit", "page_number", "parse_expedition_command",
    "reject", "result", "scene_allowed",
]

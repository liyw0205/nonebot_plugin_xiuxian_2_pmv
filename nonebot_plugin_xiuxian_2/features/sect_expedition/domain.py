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
CHAPTER_NAMES = {1: "远征第一关·破阵", 2: "远征第二关·渡厄", 3: "远征第三关·镇岳"}
STAGE_CHOICES = {1: "稳守", 2: "绕行", 3: "持久"}
ROLE_ROTATION = ("破阵", "护持", "辅灵", "破阵")
MAX_REPORT_PAGE_SIZE = 50
REWARD_REALM_BONUS_PER_STEP = 0.15
REWARD_REALM_BONUS_STEPS = 4
REWARD_CHAPTER_BONUS_PER_STEP = 0.25
REWARD_FAILURE_RATIO = 0.20

REASONS = {
    "disabled": "宗门远征今日未曾开启，且待来日再邀同宗道友同行。",
    "arguments_invalid": "这句号令本宗参不透，发送「宗门远征 帮助」看看如何调兵。",
    "profile_missing": "名册上寻不见你的修行记录，先「我要修仙」踏入仙途再说。",
    "sect_required": "你尚无宗门可依，结不成这份同宗之谊，远征未能成行。",
    "sect_permission": "远征要由宗主、副宗主或长老发话，你在本宗还差些资历。",
    "sect_expedition_active": "本宗已有一趟远征在外，一事不两役，先收了这一局再启新程。",
    "sect_expedition_joined": "你已随另一支远征队在外，先「宗门远征 退出」那一边再来。",
    "trial_missing": "眼下没有贵宗的远征在进行，请让长老发起",
    "not_leader": "这一步须远征发起人点头，你且请同宗长老来发令。",
    "not_member": "你不在这一支远征队中，发送「宗门远征 加入」方可同行。",
    "sect_mismatch": "远征只带本宗弟子，这位道友与贵宗缘浅，同行不得。",
    "scene_mismatch": "这趟远征是在别处集结的，请回原来那处商议；私聊里随时能看进度与战报。",
    "member_count": "远征队至少要两名、至多四名同宗道友，眼下人数还不够，先召集人手。",
    "team_full": "这支远征队已满四人，再无人可添。",
    "phase_invalid": "眼下的远征进程做不得这件事，发送「宗门远征 状态」看看走到哪一关。",
    "stone_insufficient": "队里有人灵石不够凑路费，远征未能成行",
    "stone_write_rejected": "灵石的进出没能记全账，这一趟分毫未动，请稍后重试或请管理员核对。",
    "operation_conflict": "这一句号令与先前记下的对不上，远征未生变化，请重新发一次。",
    "request_missing": "这一句号令没能递到远征堂前，远征未生变化，请重新发一次。",
    "advancing": "上一场恶战正酣，稍候再探",
    "report_missing": "这一趟远征还没有打完的战事，先「宗门远征 继续」会一会守关之敌。",
    "battle_failed": "这一战出了岔子，远征停在当前关，可稍后重试「宗门远征 继续」",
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
        reason, subject, message = "internal_error", "", "远征这一程遇上了想不通的岔子，队伍与灵石都未变动，请稍后再试。"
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

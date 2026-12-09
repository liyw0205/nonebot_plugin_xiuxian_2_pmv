"""Prepare and format stage/rank rewards without calling a reward sender."""

from __future__ import annotations

from typing import Any, Callable
from uuid import uuid4

from ...core.numeric import require_exact_integer
from .fixed_claim_repository import ActivityFixedClaimRepository, encoded, refuse


class ActivityFixedClaims:
    def __init__(self, database, *, kind: str, reward_parser: Callable | None = None, max_goods_num: int | None = None):
        self.repository = ActivityFixedClaimRepository(database)
        self.kind = kind
        self.reward_parser = reward_parser
        self.max_goods_num = max_goods_num

    @staticmethod
    def operation_id(value: str) -> str:
        return str(value).strip() or f"activity-fixed:{uuid4().hex}"

    def plan(self, *, activity_key, keys, label, reward_rows, evidence) -> dict:
        saved = self.repository.saved_plan(evidence["user_id"], activity_key, self.kind, list(keys))
        if saved is not None:
            return saved
        parser = self.reward_parser
        if parser is None:
            from ..compensation.presentation.common import get_item_list
            parser = get_item_list
        limit = self.max_goods_num
        if callable(limit):
            limit = limit()
        if limit is None:
            from ...infrastructure.config.main import XiuConfig
            limit = int(XiuConfig().max_goods_num)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            refuse("activity_reward_limit_invalid", "背包数量上限配置异常，暂不能领取活动奖励。", "reward")
        rewards = []
        try:
            for text in reward_rows:
                parsed = parser(text)
                if not parsed:
                    raise ValueError("empty reward")
                for raw in parsed:
                    if isinstance(raw["quantity"], bool):
                        raise ValueError("boolean reward quantity")
                    item = {"type": str(raw["type"]), "quantity": require_exact_integer(raw["quantity"], field="reward_quantity", subject="reward")}
                    if item["quantity"] <= 0:
                        raise ValueError("non-positive reward")
                    if item["type"] != "stone":
                        if isinstance(raw["id"], bool):
                            raise ValueError("boolean item id")
                        item.update(id=require_exact_integer(raw["id"], field="item_id", subject="reward"), name=str(raw["name"]))
                        if item["id"] <= 0 or not item["name"] or not item["type"]:
                            raise ValueError("invalid item reward")
                        if item["type"] in {"辅修功法", "神通", "功法", "身法", "瞳术"}:
                            item["type"] = "技能"
                        elif item["type"] in {"法器", "防具"}:
                            item["type"] = "装备"
                    rewards.append(item)
        except (ValueError, KeyError, TypeError):
            refuse("activity_reward_config_invalid", f"{label}的奖励配置无法解析，请联系管理员核对。", "reward")
        return {"activity_key": str(activity_key), "kind": self.kind, "keys": list(keys), "label": str(label),
                "reward_text": "、".join(reward_rows), "rewards": rewards, "max_goods_num": int(limit), "evidence": evidence}

    @staticmethod
    def result(ok: bool, text: str, reason: str | None, detailed: bool, subject: str = "actor"):
        if not detailed:
            return bool(ok), str(text)
        result: dict[str, Any] = {"status": "applied" if ok else "rejected", "message": str(text)}
        if reason:
            result.update(reason=reason, subject=subject)
        return result

    def settle(self, operation_id, user_id, query, validate, now, detailed):
        result = self.repository.settle(operation_id, user_id, self.kind, query, validate, now.strftime("%Y-%m-%d %H:%M:%S"))
        label = "阶段" if self.kind == "stage" else "排行"
        if result["status"] == "already_claimed":
            return self.result(False, f"{label}奖励已领取", f"{self.kind}_rewards_claimed", detailed)
        lines = [f"活动{label}奖励领取成功："]
        for row in result["results"]:
            if row["status"] == "already_claimed":
                lines.append(f"- {row['label']}：已领取")
            else:
                lines.append(f"- {row['label']}：{row['reward_text']}")
        return self.result(True, "\n".join(lines), None, detailed)

    def claim_instance(self, user_id, operation_id, frozen_plan, validate, now):
        if (not operation_id or frozen_plan["kind"] != self.kind
                or frozen_plan["evidence"]["user_id"] != user_id):
            refuse("activity_claim_identity_invalid", "领取请求与当前角色或奖励类型不符。", "request")
        query = "instance:" + encoded([frozen_plan["activity_key"], frozen_plan["keys"]])
        self.repository.prepare(operation_id, user_id, self.kind, query, [frozen_plan])
        result = self.repository.settle(
            operation_id, user_id, self.kind, query, validate, now.strftime("%Y-%m-%d %H:%M:%S"),
        )
        # An instance can have been delivered by a different manual/batch request.
        delivered = [row for row in result["results"] if row.get("operation_id") == operation_id]
        return {**result, "status": "applied" if delivered else "already_claimed"}

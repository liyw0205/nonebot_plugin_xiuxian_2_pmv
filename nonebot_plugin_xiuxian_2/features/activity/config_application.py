from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import Any, TYPE_CHECKING

from .config_repository import ActivityConfigSqlRepository


@dataclass(frozen=True)
class ActivityConfigToggleResult:
    message: str
    reason: str = ""
    subject: str = ""


_TYPE_TARGETS = {
    "集字": "collect_words", "集字活动": "collect_words",
    "积分": "event_points", "积分活动": "event_points",
    "活动积分": "event_points", "活动商店": "event_points",
    "首领": "activity_boss", "活动首领": "activity_boss",
    "BOSS": "activity_boss", "boss": "activity_boss",
}

if TYPE_CHECKING:
    from .config_event_service import (
        ActivityConfigMutationResult,
        ActivityConfigState,
    )


class ActivityConfigApplication:
    """Mutate the versioned campaign configuration without touching game_db."""

    def __init__(self, repository: ActivityConfigSqlRepository | None = None) -> None:
        self.repository = repository or ActivityConfigSqlRepository()

    def read(self) -> ActivityConfigState:
        return self.repository.read()

    def replace(
        self,
        *,
        operation_id: str,
        expected_revision: int,
        config: dict[str, Any],
        operator_id: str,
        result_text: str = "活动配置已保存",
    ) -> ActivityConfigMutationResult:
        operation_id = str(operation_id or "").strip()
        expected_revision = int(expected_revision)
        if not operation_id or expected_revision < 0:
            raise ValueError("operation_id and nonnegative expected_revision are required")
        identity = {
            "action": "replace",
            "config": config,
            "operator_id": str(operator_id),
        }
        return self.repository.replace(
            operation_id,
            identity,
            expected_revision,
            config,
            result_text=result_text,
        )

    def set_enabled(
        self,
        *,
        operation_id: str,
        enabled: bool,
        target: str | None = None,
        operator_id: str = "",
    ) -> str:
        return self.set_enabled_result(
            operation_id=operation_id, enabled=enabled, target=target, operator_id=operator_id,
        ).message

    def set_enabled_result(
        self,
        *,
        operation_id: str,
        enabled: bool,
        target: str | None = None,
        operator_id: str = "",
    ) -> ActivityConfigToggleResult:
        from .presentation.activity_config import DEFAULT_ACTIVITY_PASS, _migrate_config
        from .activity_utils import _clean_text

        operation_id = str(operation_id or "").strip()
        if not operation_id:
            raise ValueError("operation_id is required")
        target_text = _clean_text(target)
        enabled = bool(enabled)
        action_text = "开启" if enabled else "关闭"
        identity = {
            "action": "toggle",
            "enabled": enabled,
            "operator_id": str(operator_id),
            "target": target_text,
        }
        previous = self.repository.replay(operation_id, identity)
        if previous is not None:
            reason = "" if self._target_exists(target_text, previous.config or {}) else "activity_not_found"
            return self._toggle_result(previous, reason=reason)

        state = self.read()
        config, _ = _migrate_config(deepcopy(state.config))

        def commit(message: str, *, reason: str = "") -> ActivityConfigToggleResult:
            result = self.repository.replace(
                operation_id,
                identity,
                state.revision,
                config,
                result_text=message,
            )
            if result.status == "duplicate":
                reason = "" if self._target_exists(target_text, result.config or {}) else "activity_not_found"
            return self._toggle_result(result, reason=reason)

        if not target_text:
            config["enabled"] = enabled
            return commit(f"已{action_text}签到活动")

        if target_text in {"全部", "所有", "all", "ALL"}:
            config["enabled"] = enabled
            for activity in config.get("gameplay_activities") or []:
                if isinstance(activity, dict):
                    activity["enabled"] = enabled
            extensions = config.setdefault("extensions", {})
            if isinstance(extensions, dict):
                activity_pass = extensions.setdefault(
                    "activity_pass", deepcopy(DEFAULT_ACTIVITY_PASS)
                )
                if isinstance(activity_pass, dict):
                    activity_pass["enabled"] = enabled
            return commit(f"已{action_text}全部活动")

        if target_text in {"签到", "节日签到", "签到活动"}:
            config["enabled"] = enabled
            return commit(f"已{action_text}签到活动")

        if target_text in {"玩法", "玩法活动"}:
            changed_count = 0
            for activity in config.get("gameplay_activities") or []:
                if isinstance(activity, dict):
                    activity["enabled"] = enabled
                    changed_count += 1
            message = (
                f"已{action_text}{changed_count}个玩法活动"
                if changed_count
                else "当前没有配置玩法活动"
            )
            return commit(message)

        if target_text in {"战令", "活动战令", "通行证", "活动通行证", "活跃"}:
            extensions = config.setdefault("extensions", {})
            if not isinstance(extensions, dict):
                extensions = {}
                config["extensions"] = extensions
            activity_pass = extensions.setdefault(
                "activity_pass", deepcopy(DEFAULT_ACTIVITY_PASS)
            )
            if not isinstance(activity_pass, dict):
                activity_pass = deepcopy(DEFAULT_ACTIVITY_PASS)
                extensions["activity_pass"] = activity_pass
            activity_pass["enabled"] = enabled
            return commit(f"已{action_text}活动战令")

        if target_text in _TYPE_TARGETS:
            target_type = _TYPE_TARGETS[target_text]
            changed_count = 0
            for activity in config.get("gameplay_activities") or []:
                if (
                    isinstance(activity, dict)
                    and _clean_text(activity.get("type"), "collect_words") == target_type
                ):
                    activity["enabled"] = enabled
                    changed_count += 1
            message = (
                f"已{action_text}{changed_count}个{target_text}"
                if changed_count
                else f"当前没有配置{target_text}"
            )
            return commit(message)

        for activity in config.get("gameplay_activities") or []:
            if not isinstance(activity, dict):
                continue
            names = {
                _clean_text(activity.get("key")),
                _clean_text(activity.get("name")),
                _clean_text(activity.get("template_key")),
                _clean_text(activity.get("type")),
            }
            if target_text in names:
                activity["enabled"] = enabled
                return commit(f"已{action_text}{target_text}")
        return commit(f"未找到活动：{target_text}", reason="activity_not_found")

    @staticmethod
    def _target_exists(target: str, config: dict[str, Any]) -> bool:
        from .activity_utils import _clean_text

        if target in {"", "全部", "所有", "all", "ALL", "签到", "节日签到", "签到活动",
                      "玩法", "玩法活动", "战令", "活动战令", "通行证", "活动通行证", "活跃", *_TYPE_TARGETS}:
            return True
        return any(
            target in {_clean_text(activity.get(key)) for key in ("key", "name", "template_key", "type")}
            for activity in config.get("gameplay_activities") or [] if isinstance(activity, dict)
        )

    @staticmethod
    def _toggle_result(result: ActivityConfigMutationResult, *, reason: str = "") -> ActivityConfigToggleResult:
        if result.status == "operation_conflict":
            return ActivityConfigToggleResult("同一消息事件不能用于不同的活动配置操作", "operation_conflict", "operation")
        if result.status == "state_changed":
            return ActivityConfigToggleResult("活动配置已更新，请重新载入后再操作", "state_changed", "activity")
        if not result.succeeded:
            return ActivityConfigToggleResult("活动设置保存失败：内容已变化，请刷新后重试。", result.status or "config_write_conflict", "activity")
        return ActivityConfigToggleResult(result.result_text, reason, "activity" if reason else "")


__all__ = ["ActivityConfigApplication", "ActivityConfigToggleResult"]

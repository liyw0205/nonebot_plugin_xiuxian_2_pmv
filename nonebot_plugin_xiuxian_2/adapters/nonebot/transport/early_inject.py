"""插件加载时强制使用内置能力：vendor 路径 + Intent/事件运行时补丁。

即使 `nb run` 已先 register 了 pip adapter，也能在 WebSocket Identify 前：
1. 打开 group_members intent（bit 24）
2. 注册 GROUP_MEMBER_ADD / GROUP_MEMBER_REMOVE 事件类（模块级 + model_rebuild）

不依赖启动脚本 / PYTHONPATH。
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Mapping


def inject_vendor_adapter_paths(plugin_root=None) -> list[str]:
    try:
        import nonebot.adapters as nonebot_adapters
    except Exception:
        return []

    from pathlib import Path

    roots: list[Path] = []
    if plugin_root is not None:
        roots.append(Path(plugin_root))
    roots.append(Path(__file__).resolve().parents[3])

    plugin = next((p for p in roots if p.exists()), None)
    if plugin is None:
        return []

    vendor = plugin / "adapters" / "nonebot" / "transport" / "vendor"
    vendor_paths: list[str] = []
    for name in ("adapter_qq", "adapter_onebot"):
        path = vendor / name / "nonebot" / "adapters"
        if path.is_dir():
            vendor_paths.append(str(path.resolve()))
    if not vendor_paths:
        return []

    vendor_set = set(vendor_paths)
    rest = [p for p in map(str, nonebot_adapters.__path__) if p not in vendor_set]
    while len(nonebot_adapters.__path__):
        nonebot_adapters.__path__.pop()
    for p in vendor_paths + rest:
        nonebot_adapters.__path__.append(p)
    return vendor_paths


def force_group_members_intent() -> bool:
    """强制 Identify 时带上 group_members bit。"""
    try:
        from nonebot.adapters.qq import config as qq_config
    except Exception:
        return False

    intents_cls = getattr(qq_config, "Intents", None)
    if intents_cls is None:
        return False

    if not getattr(intents_cls.to_int, "__xiuxian_group_members_forced__", False):
        original = intents_cls.to_int

        def to_int(self, *args, **kwargs):  # type: ignore[no-untyped-def]
            try:
                if hasattr(self, "group_members"):
                    try:
                        self.group_members = True
                    except Exception:
                        try:
                            object.__setattr__(self, "group_members", True)
                        except Exception:
                            pass
            except Exception:
                pass
            value = int(original(self, *args, **kwargs))
            return value | (1 << 24)

        to_int.__xiuxian_group_members_forced__ = True  # type: ignore[attr-defined]
        intents_cls.to_int = to_int  # type: ignore[method-assign]

    fields = getattr(intents_cls, "model_fields", None) or getattr(intents_cls, "__fields__", {})
    if "group_members" in fields:
        try:
            fields["group_members"].default = True
        except Exception:
            pass

    try:
        from nonebot import get_driver

        for bot in getattr(get_driver().config, "qq_bots", None) or []:
            intent = getattr(bot, "intent", None)
            if intent is None:
                continue
            if hasattr(intent, "group_members"):
                try:
                    intent.group_members = True
                except Exception:
                    try:
                        object.__setattr__(intent, "group_members", True)
                    except Exception:
                        pass
    except Exception:
        pass
    return True


def _ensure_event_type_member(event_type_cls: type[Enum], name: str, value: str) -> Any:
    if name in event_type_cls.__members__:
        return event_type_cls[name]
    try:
        member = object.__new__(event_type_cls)
        member._name_ = name
        member._value_ = value
        if issubclass(event_type_cls, str):
            str.__init__(member, value)
        event_type_cls._value2member_map_[value] = member  # type: ignore[attr-defined]
        event_type_cls._member_map_[name] = member  # type: ignore[attr-defined]
        if name not in event_type_cls._member_names_:  # type: ignore[attr-defined]
            event_type_cls._member_names_.append(name)  # type: ignore[attr-defined]
        type.__setattr__(event_type_cls, name, member)
        return member
    except Exception:
        return value


def _model_rebuild(cls: type) -> None:
    rebuild = getattr(cls, "model_rebuild", None)
    if callable(rebuild):
        try:
            rebuild(force=True)
        except TypeError:
            rebuild()
        except Exception:
            pass


def _is_usable_event_model(cls: Any) -> bool:
    if cls is None or not isinstance(cls, type):
        return False
    # 动态局部类 / 未 rebuild 的 pydantic model 会在 TypeAdapter 时报 class-not-fully-defined
    name = getattr(cls, "__qualname__", "") or ""
    if "<locals>" in name:
        return False
    sample = {
        "timestamp": datetime.now(),
        "group_openid": "G",
        "member_openid": "U",
        "event_id": "GROUP_MEMBER_ADD:x",
    }
    try:
        from nonebot.compat import type_validate_python

        type_validate_python(cls, sample)
        return True
    except Exception:
        try:
            _model_rebuild(cls)
            from nonebot.compat import type_validate_python

            type_validate_python(cls, sample)
            return True
        except Exception:
            return False


def force_group_member_events() -> bool:
    """给已加载的 pip adapter 补注册成员进退群事件（模块级类 + rebuild）。"""
    try:
        from nonebot.adapters.qq import event as qq_event
    except Exception:
        return False

    event_classes = getattr(qq_event, "EVENT_CLASSES", None)
    if not isinstance(event_classes, dict):
        return False

    # 已有且可用则跳过
    if _is_usable_event_model(event_classes.get("GROUP_MEMBER_ADD")) and _is_usable_event_model(
        event_classes.get("GROUP_MEMBER_REMOVE")
    ):
        return True

    EventType = getattr(qq_event, "EventType", None)
    NoticeEvent = getattr(qq_event, "NoticeEvent", None)
    if EventType is None or NoticeEvent is None:
        return False

    try:
        from nonebot.compat import override
    except Exception:  # pragma: no cover

        def override(func):  # type: ignore
            return func

    add_type = _ensure_event_type_member(EventType, "GROUP_MEMBER_ADD", "GROUP_MEMBER_ADD")
    remove_type = _ensure_event_type_member(
        EventType, "GROUP_MEMBER_REMOVE", "GROUP_MEMBER_REMOVE"
    )

    # 优先复用 vendor 已有模块级类
    GroupMemberEvent = getattr(qq_event, "GroupMemberEvent", None)
    GroupMemberAddEvent = getattr(qq_event, "GroupMemberAddEvent", None)
    GroupMemberRemoveEvent = getattr(qq_event, "GroupMemberRemoveEvent", None)

    if GroupMemberEvent is None or "<locals>" in getattr(GroupMemberEvent, "__qualname__", ""):

        class GroupMemberEvent(NoticeEvent):  # type: ignore[no-redef,valid-type,misc]
            timestamp: datetime
            group_openid: str
            member_openid: str

            @override
            def get_user_id(self) -> str:
                return self.member_openid

            @override
            def get_session_id(self) -> str:
                return f"group_{self.group_openid}_{self.member_openid}"

        GroupMemberEvent.__module__ = qq_event.__name__
        GroupMemberEvent.__qualname__ = "GroupMemberEvent"
        qq_event.GroupMemberEvent = GroupMemberEvent  # type: ignore[attr-defined]
        _model_rebuild(GroupMemberEvent)

    if GroupMemberAddEvent is None or not _is_usable_event_model(GroupMemberAddEvent):

        class GroupMemberAddEvent(GroupMemberEvent):  # type: ignore[valid-type,misc]
            __type__ = add_type

        GroupMemberAddEvent.__module__ = qq_event.__name__
        GroupMemberAddEvent.__qualname__ = "GroupMemberAddEvent"
        qq_event.GroupMemberAddEvent = GroupMemberAddEvent  # type: ignore[attr-defined]
        _model_rebuild(GroupMemberAddEvent)

    if GroupMemberRemoveEvent is None or not _is_usable_event_model(GroupMemberRemoveEvent):

        class GroupMemberRemoveEvent(GroupMemberEvent):  # type: ignore[valid-type,misc]
            __type__ = remove_type

        GroupMemberRemoveEvent.__module__ = qq_event.__name__
        GroupMemberRemoveEvent.__qualname__ = "GroupMemberRemoveEvent"
        qq_event.GroupMemberRemoveEvent = GroupMemberRemoveEvent  # type: ignore[attr-defined]
        _model_rebuild(GroupMemberRemoveEvent)

    event_classes["GROUP_MEMBER_ADD"] = qq_event.GroupMemberAddEvent
    event_classes["GROUP_MEMBER_REMOVE"] = qq_event.GroupMemberRemoveEvent

    # 最终可用性检查
    return _is_usable_event_model(event_classes["GROUP_MEMBER_ADD"]) and _is_usable_event_model(
        event_classes["GROUP_MEMBER_REMOVE"]
    )


def normalize_payload_data(data: Any) -> dict[str, Any]:
    """Normalize inbound QQ ``Dispatch.data`` into a mapping the model accepts.

    Two real-world shapes break event validation for otherwise valid messages:

    * ``RESUMED`` reconnect dispatches send ``data`` as a plain string, so the
      adapter's ``{"event_id": payload.id, **payload.data}`` raises
      ``TypeError: 'str' object is not a mapping`` and the connection state is
      lost.  Those become an empty mapping (the connection handler only needs
      the type).
    * A reference (引用) message can carry ``msg_elements`` entries with only
      ``content``.  The pip model requires ``message_type`` and ``msg_idx``, so
      validation fails and the whole group message is dropped before any handler
      runs.  Missing fields are filled with neutral defaults; present values are
      kept untouched (``msg_elements[0]`` is what reply detection reads).

    Anything else is returned unchanged (shallow copy only when rewritten).
    """
    if not isinstance(data, Mapping):
        return {}
    elements = data.get("msg_elements")
    if not isinstance(elements, list):
        return dict(data)

    normalized: list[Any] = []
    changed = False
    for element in elements:
        if isinstance(element, Mapping) and (
            "message_type" not in element or "msg_idx" not in element
        ):
            filled = dict(element)
            filled.setdefault("content", "")
            filled.setdefault("message_type", 0)
            filled.setdefault("msg_idx", "")
            normalized.append(filled)
            changed = True
        else:
            normalized.append(element)
    if not changed:
        return dict(data)
    patched = dict(data)
    patched["msg_elements"] = normalized
    return patched


def _payload_to_event_with_guard(original: Any, payload: Any) -> Any:
    """Apply :func:`normalize_payload_data`, then defer to the adapter."""
    data = getattr(payload, "data", None)
    normalized = normalize_payload_data(data)
    if normalized != data or not isinstance(data, Mapping):
        copy_payload = getattr(payload, "model_copy", None) or payload.copy
        payload = copy_payload(update={"data": normalized})
    try:
        return original(payload)
    except TypeError as exc:
        # QQ may push new/rare event types whose payload cannot instantiate the base
        # abstract Event model. Let adapter dispatch_event log a concise single-line
        # warning instead of dumping a full pydantic abstract-instantiation traceback.
        if "abstract class" in str(exc) or "abstract method" in str(exc):
            raise ValueError(f"skipped unsupported QQ event payload type={getattr(payload, 'type', '?')}") from None
        raise


def force_payload_mapping_guard() -> bool:
    """给已预加载的 QQ 类补上 vendor 的字符串 Dispatch 保护。"""
    try:
        from nonebot.adapters.qq import Adapter
    except ImportError:
        return False

    original = Adapter.payload_to_event
    if getattr(original, "__xiuxian_payload_mapping_guard__", False):
        return True

    def payload_to_event(payload):  # type: ignore[no-untyped-def]
        # RESUMED 的 data 可以是字符串；引用消息的 msg_elements 可能缺字段。
        return _payload_to_event_with_guard(original, payload)

    payload_to_event.__xiuxian_payload_mapping_guard__ = True  # type: ignore[attr-defined]
    Adapter.payload_to_event = staticmethod(payload_to_event)
    return True



def _add_optional_str_field(model_cls, field_name, default=""):
    try:
        from pydantic.fields import FieldInfo
    except Exception:
        return
    model_cls.model_fields[field_name] = FieldInfo(annotation=str | None, default=default)
    model_cls.model_rebuild(force=True)


def force_author_profile_fields() -> bool:
    """补齐官方 2026-11-16 起群消息下发的 author.avatar / member_nickname 字段（兼容 pip 1.7.1 忽略 extra 字段）。"""
    try:
        from nonebot.adapters.qq.models.qq import FriendAuthor, GroupMemberAuthor
    except Exception:
        return False
    for cls, fname in ((GroupMemberAuthor, "avatar"), (GroupMemberAuthor, "member_nickname"), (FriendAuthor, "avatar")):
        if fname not in cls.model_fields or cls.model_fields[fname].annotation is not (str | None):
            _add_optional_str_field(cls, fname, None)
    if "member_openid" in GroupMemberAuthor.model_fields and GroupMemberAuthor.model_fields["member_openid"].is_required():
        _add_optional_str_field(GroupMemberAuthor, "member_openid", "")

    # Pydantic event models cache the nested author schema when the adapter is
    # imported. Rebuilding only the author model leaves that stale schema in
    # place, so the platform avatar is still silently discarded by 1.7.1.
    try:
        from nonebot.adapters.qq import event as qq_event

        for event_name in (
            "GroupMessageCreateEvent",
            "GroupAtMessageCreateEvent",
            "C2CMessageCreateEvent",
        ):
            event_cls = getattr(qq_event, event_name, None)
            if isinstance(event_cls, type):
                _model_rebuild(event_cls)
    except Exception:
        return False
    return True


def force_qq_reply_matching() -> bool:
    """同步上游 1.7.4 _check_reply 引用匹配：优先用 ref_msg_idx 匹配 msg_elements，而不是盲取第一项。"""
    try:
        import nonebot.adapters.qq.bot as qq_bot_mod
        from nonebot.adapters.qq.event import GuildMessageEvent
    except Exception:
        return False
    if getattr(qq_bot_mod._check_reply, "__xiuxian_ref_idx_patch__", False):
        return True

    async def _check_reply_synced(bot, event):
        if isinstance(event, GuildMessageEvent):
            if event.message_reference is None:
                return
            try:
                event.reply = await bot.get_message_of_id(
                    channel_id=event.channel_id,
                    message_id=event.message_reference.message_id,
                )
                if event.reply.author.id == bot.self_info.id:
                    event.to_me = True
            except Exception as exc:
                qq_bot_mod.log("WARNING", f"Error when getting message reply info: {exc!r}", exc)
            return

        if not event.msg_elements:
            return
        prefix = "ref_msg_idx="
        ref_msg_idx = None
        scene = getattr(event, "message_scene", None)
        if scene is not None:
            ref_msg_idx = next(
                (value.removeprefix(prefix) for value in (getattr(scene, "ext", None) or []) if isinstance(value, str) and value.startswith(prefix)),
                None,
            )
        if ref_msg_idx:
            event.reply = next((el for el in event.msg_elements if getattr(el, "msg_idx", None) == ref_msg_idx), event.msg_elements[0])
        elif getattr(event, "message_type", None) in (None, 103):
            event.reply = event.msg_elements[0]
        else:
            return
        if not event.reply:
            return
        if event.reply.author and event.reply.author.bot and event.reply.author.username == bot.self_info.username:
            event.to_me = True

    _check_reply_synced.__xiuxian_ref_idx_patch__ = True
    qq_bot_mod._check_reply = _check_reply_synced
    return True


def force_builtin_qq_adapter() -> dict[str, Any]:
    """一站式：路径注入 + intent + 事件与解析补丁。"""
    injected = inject_vendor_adapter_paths()
    intent_ok = force_group_members_intent()
    events_ok = force_group_member_events()
    payload_ok = force_payload_mapping_guard()
    avatar_fields_ok = force_author_profile_fields()
    reply_matching_ok = force_qq_reply_matching()
    try:
        from nonebot.adapters.qq import adapter as qq_adapter

        adapter_file = str(qq_adapter.__file__ or "")
    except ImportError:
        adapter_file = ""
    result = {
        "vendor_paths": injected,
        "intent_forced": intent_ok,
        "member_events_forced": events_ok,
        "payload_guard_forced": payload_ok,
        "author_profile_fields_forced": avatar_fields_ok,
        "reply_matching_forced": reply_matching_ok,
        "qq_adapter_file": adapter_file,
    }
    try:
        from nonebot.log import logger

        logger.opt(colors=True).info(
            f"<green>[xiuxian_adapter]</green> 强制内置适配能力: "
            f"vendor={len(injected)} intent={intent_ok} member_events={events_ok} "
            f"payload_guard={payload_ok} qq_file={adapter_file}"
        )
    except Exception:
        pass
    return result

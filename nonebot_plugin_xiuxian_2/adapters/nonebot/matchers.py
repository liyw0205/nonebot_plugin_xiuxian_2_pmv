from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Mapping
from contextvars import ContextVar
import importlib
import inspect
import re
import sys
from typing import TYPE_CHECKING, Any

from nonebot import get_driver
from nonebot.internal.matcher.provider import MatcherProvider
from nonebot.log import logger
from nonebot.matcher import matchers
from nonebot.plugin.on import (
    on as _nb_on,
    on_command as _nb_on_command,
    on_endswith as _nb_on_endswith,
    on_fullmatch as _nb_on_fullmatch,
    on_keyword as _nb_on_keyword,
    on_message as _nb_on_message,
    on_regex as _nb_on_regex,
    on_shell_command as _nb_on_shell_command,
    on_startswith as _nb_on_startswith,
)
from nonebot.rule import TrieRule

from ...bootstrap.legacy import register_legacy_startup
from ...bootstrap.entrypoints import FEATURE_COMMAND_IDENTITIES, command_feature_identity
from .blackhouse import is_users_blackhoused, prime_user_blackhouse_status
from .command_control import (
    disabled_command_keys_for_route,
    is_command_disabled,
    resolve_primary_name,
    sync_command_registry,
)

if TYPE_CHECKING:
    from nonebot.adapters import Event
    from nonebot.matcher import Matcher


CommandValue = str | tuple[str, ...]
CommandInput = CommandValue | list[CommandValue] | set[CommandValue]
TextValue = str | tuple[str, ...]

# 旧版 nonebot 的 on_command/on_message 不接受 force_whitespace；新版才有。
_ON_COMMAND_SUPPORTS_FORCE_WHITESPACE = (
    "force_whitespace" in inspect.signature(_nb_on_command).parameters
)
_ON_MESSAGE_SUPPORTS_FORCE_WHITESPACE = (
    "force_whitespace" in inspect.signature(_nb_on_message).parameters
)

_CURRENT_EVENT: ContextVar[object | None] = ContextVar(
    "xiuxian_on_compat_event",
    default=None,
)
_INSTALLED = False
_MATCHER_ROUTES: dict[type["Matcher"], "_RouteMeta"] = {}
_PRIMARY_COMMAND_NAMES: dict[type["Matcher"], str] = {}
_COMMAND_SUBMODULES: dict[type["Matcher"], str] = {}

# Commands whose runtime ownership has moved to the refactored adapter.  The
# historical modules remain importable for compatibility facades, but their
# decorators must not create a second live matcher during the release cycle.
_MIGRATED_COMMANDS = frozenset(
    {
        "今日运势",
        "占卜",
        "卜卦",
        "求签",
        "运势",
        "算命",
        "修仙签到",
        "签到",
        "送灵石",
    }
)
_MIGRATED_COMMAND_KEYS = frozenset(value.casefold() for value in _MIGRATED_COMMANDS)


class _SuppressedLegacyMatcher:
    """Decorator-compatible shell for a command owned by the new adapter."""

    priority = 1
    block = True

    @classmethod
    def handle(cls, parameterless=None):
        def decorator(function):
            return function

        return decorator


class _RouteMeta:
    __slots__ = ("commands", "fullmatches", "generic", "prefixes")

    def __init__(
        self,
        *,
        commands: set[tuple[str, ...]] | None = None,
        prefixes: set[str] | None = None,
        fullmatches: set[str] | None = None,
        generic: bool = False,
    ):
        self.commands = commands or set()
        self.prefixes = prefixes or set()
        self.fullmatches = fullmatches or set()
        self.generic = generic


class _FilteredMatcherList(list):
    def __init__(
        self,
        source: list[type["Matcher"]],
        selected: list[type["Matcher"]],
    ):
        super().__init__(selected)
        self._source = source

    def append(self, matcher: type["Matcher"]) -> None:
        self._source.append(matcher)
        super().append(matcher)

    def remove(self, matcher: type["Matcher"]) -> None:
        self._source.remove(matcher)
        if matcher in self:
            super().remove(matcher)


def _is_enabled() -> bool:
    try:
        return bool(getattr(get_driver().config, "xiuxian_on_compat_gate", True))
    except Exception:
        return True


def _is_xiuxian_module(module_name: str | None) -> bool:
    if not module_name:
        return False
    return (
        bool(command_feature_identity(module_name))
        or module_name.endswith(".adapters.nonebot.events")
        or module_name == "xiuxian"
        or module_name.startswith("xiuxian.")
        or module_name == "nonebot_plugin_xiuxian_2.xiuxian"
        or module_name.startswith("nonebot_plugin_xiuxian_2.xiuxian.")
        or ".xiuxian." in module_name
        or module_name.endswith(".xiuxian")
    )


def _should_route_matcher(matcher: type["Matcher"]) -> bool:
    return _is_xiuxian_module(getattr(matcher, "module_name", None))


def _command_tuple(command: CommandValue) -> tuple[str, ...]:
    if isinstance(command, str):
        return (command,)
    return tuple(command)


def _split_commands(
    cmd: CommandInput,
    aliases: set[CommandValue] | None,
) -> tuple[CommandValue, set[CommandValue] | None, set[tuple[str, ...]]]:
    if isinstance(cmd, (list, set)):
        raw_commands = list(cmd)
        if not raw_commands:
            raise ValueError("on_command requires at least one command")
        primary = raw_commands[0]
        alias_values = set(raw_commands[1:])
    else:
        primary = cmd
        alias_values = set()

    if aliases:
        alias_values.update(aliases)

    commands = {_command_tuple(primary)}
    commands.update(_command_tuple(alias) for alias in alias_values)
    return primary, alias_values or None, commands


def _normal_text_values(msg: TextValue) -> set[str]:
    return {msg} if isinstance(msg, str) else set(map(str, msg))


def _literal_regex_prefix(pattern: str) -> str:
    if not pattern.startswith("^"):
        return ""

    meta_chars = set(".^$*+?{}[]\\|()")
    escaped_literals = meta_chars | {" "}
    chars: list[str] = []
    i = 1
    while i < len(pattern):
        char = pattern[i]
        if char == "\\":
            if i + 1 < len(pattern) and pattern[i + 1] in escaped_literals:
                chars.append(pattern[i + 1])
                i += 2
                continue
            break
        if char in meta_chars:
            break
        chars.append(char)
        i += 1
    return "".join(chars)


def _register_route(
    matcher: type["Matcher"],
    meta: _RouteMeta,
    *,
    primary_name: str | None = None,
    feature: str | None = None,
) -> type["Matcher"]:
    identity = FEATURE_COMMAND_IDENTITIES.get(feature, "xiuxian_" + feature) if feature is not None else None
    if identity is not None or _should_route_matcher(matcher):
        _MATCHER_ROUTES[matcher] = meta
        if primary_name:
            stripped = primary_name.strip()
            if stripped:
                _PRIMARY_COMMAND_NAMES[matcher] = stripped
                _COMMAND_SUBMODULES[matcher] = identity or _xiuxian_submodule_from_matcher(matcher)
    return matcher


_COMMAND_DISABLE_EXEMPT_SUBMODULE = "xiuxian_admin"


def _matcher_exempt_command_disable(matcher: type["Matcher"]) -> bool:
    mod = _COMMAND_SUBMODULES.get(matcher) or _xiuxian_submodule_from_matcher(matcher)
    return mod == _COMMAND_DISABLE_EXEMPT_SUBMODULE


def _xiuxian_submodule_from_matcher(matcher: type["Matcher"]) -> str:
    mod = getattr(matcher, "module_name", None) or ""
    if not mod:
        return ""
    identity = command_feature_identity(mod)
    if identity:
        return identity
    if mod.endswith(".__init__"):
        mod = mod[: -len(".__init__")]
    for part in mod.split("."):
        if part.startswith("xiuxian_"):
            return part
    parts = mod.split(".")
    return parts[-1] if parts else mod


def _primary_command_name(cmd: CommandInput) -> str:
    if isinstance(cmd, (list, set)):
        raw = list(cmd)
        if not raw:
            raise ValueError("on_command requires at least one command")
        primary = raw[0]
    else:
        primary = cmd
    if isinstance(primary, str):
        return primary
    return " ".join(primary)


def _primary_text_name(msg: TextValue) -> str:
    if isinstance(msg, str):
        return msg
    return " ".join(str(part) for part in msg)


def _collect_registered_command_registry() -> dict[str, str]:
    registry: dict[str, str] = {}
    active = {matcher for group in matchers.values() for matcher in group}
    for matcher, primary in _PRIMARY_COMMAND_NAMES.items():
        if matcher not in active or not primary or primary in registry:
            continue
        registry[primary] = _COMMAND_SUBMODULES.get(matcher) or _xiuxian_submodule_from_matcher(
            matcher
        )
    return registry


def _collect_alias_to_primary_map() -> dict[str, str]:
    alias: dict[str, str] = {}
    active = {matcher for group in matchers.values() for matcher in group}
    for matcher, meta in _MATCHER_ROUTES.items():
        primary = _PRIMARY_COMMAND_NAMES.get(matcher)
        if matcher not in active or not primary:
            continue
        alias[primary] = primary
        for command in meta.commands:
            alias[" ".join(command)] = primary
        for value in meta.fullmatches:
            alias[value] = primary
        for prefix in meta.prefixes:
            alias[prefix] = primary
    return alias


def _collect_registered_command_names() -> set[str]:
    return set(_collect_registered_command_registry().keys())


def _matcher_is_disabled(
    matcher: type["Matcher"],
    disabled_primaries: set[str],
) -> bool:
    if _matcher_exempt_command_disable(matcher):
        return False
    primary = _PRIMARY_COMMAND_NAMES.get(matcher)
    if primary:
        return primary in disabled_primaries
    meta = _MATCHER_ROUTES.get(matcher)
    if meta is None:
        return False
    for command in meta.commands:
        if resolve_primary_name(" ".join(command)) in disabled_primaries:
            return True
    for value in meta.fullmatches:
        if resolve_primary_name(value) in disabled_primaries:
            return True
    for prefix in meta.prefixes:
        if resolve_primary_name(prefix) in disabled_primaries:
            return True
    return False


def _filter_disabled_matchers(
    candidates: list[type["Matcher"]],
    selected: set[type["Matcher"]],
    command: tuple[str, ...] | None,
    text: str,
) -> list[type["Matcher"]]:
    controllable = {
        matcher
        for matcher in candidates
        if matcher in selected
        and matcher in _MATCHER_ROUTES
        and not _matcher_exempt_command_disable(matcher)
    }
    if not controllable:
        return candidates
    try:
        keys = disabled_command_keys_for_route(command, text)
        keys.update(_PRIMARY_COMMAND_NAMES[matcher] for matcher in controllable if matcher in _PRIMARY_COMMAND_NAMES)
        disabled_primaries = {p for p in keys if p and is_command_disabled(p)}
        if not disabled_primaries:
            return candidates
        blocked = {
            matcher
            for matcher in selected
            if _matcher_is_disabled(matcher, disabled_primaries)
        }
    except Exception as exc:
        logger.opt(exception=exc).error("command control lookup failed closed")
        return [matcher for matcher in candidates if matcher not in controllable]
    if blocked:
        label = (
            next(iter(disabled_primaries))
            if len(disabled_primaries) == 1
            else "、".join(sorted(disabled_primaries))
        )
        logger.info("[修仙 指令禁用] {} 指令已禁用", label)

    return [matcher for matcher in candidates if matcher not in blocked]


def _event_user_id(event: "Event") -> str:
    try:
        uid = event.get_user_id()
        if uid:
            return str(uid)
    except Exception:
        pass
    for attr in ("user_id", "user_openid", "author_id"):
        value = getattr(event, attr, None)
        if value:
            return str(value)
    return ""


def _filter_blackhoused_matchers(
    candidates: list[type["Matcher"]],
    event: "Event",
) -> list[type["Matcher"]]:
    """小黑屋全局封禁：拦截所有 routed matcher，管理模块指令除外。"""
    blocked = {
        matcher
        for matcher in candidates
        if matcher in _MATCHER_ROUTES and not _matcher_exempt_command_disable(matcher)
    }
    if not blocked:
        return candidates
    uid = _event_user_id(event)
    if not uid or not prime_user_blackhouse_status(uid):
        return candidates
    logger.info("[修仙 小黑屋] 用户 {} 指令已全局封禁", uid)
    # A blocked request has no handler to consume the primed status.
    is_users_blackhoused((uid,))
    return [matcher for matcher in candidates if matcher not in blocked]


def _get_plain_text(event: "Event") -> str:
    try:
        return str(event.get_plaintext())
    except Exception:
        pass

    for attr in ("raw_message", "plaintext", "content"):
        value = getattr(event, attr, None)
        if value:
            return str(value)
    return ""


def _get_first_text(event: "Event") -> str:
    """取消息中第一个非空文本段。

    QQ 艾特场景常见结构：
    Text('') + MentionUser(...) + Text(' 取链接')
    旧逻辑只看 message[0]，空 Text 会直接判定无指令，落到 empty_fallback。
    """
    try:
        message = event.get_message()
    except Exception:
        return ""

    if not message:
        return ""

    for segment in message:
        try:
            is_text = segment.is_text()
        except Exception:
            is_text = getattr(segment, "type", "") in ("text", "plain")
        if not is_text:
            # 跳过 mention/reply/image 等，继续找真正指令文本
            continue
        text = str(segment).lstrip()
        if text:
            return text
    return ""


def _normalize_route_text(text: str) -> str:
    """归一化路由用纯文本：去首尾空白，去掉开头多余空白。"""
    return (text or "").strip()


def _get_command(event: "Event") -> tuple[str, ...] | None:
    try:
        if event.get_type() != "message":
            return None
    except Exception:
        return None

    text = _get_first_text(event)
    if not text:
        # 兜底：整段纯文本（已去空白）再试一次，兼容艾特后指令
        text = _normalize_route_text(_get_plain_text(event))
    if not text:
        return None

    try:
        prefix = TrieRule.prefix.longest_prefix(text)
    except Exception:
        return None

    if not prefix:
        return None
    return prefix.value.command


def _route_event(event: "Event") -> tuple[tuple[str, ...] | None, str] | None:
    try:
        if event.get_type() != "message":
            return None
    except Exception:
        return None

    cached = getattr(event, "_xiuxian_on_compat_route", None)
    if cached is not None:
        return cached

    plain = _normalize_route_text(_get_plain_text(event))
    route = (_get_command(event), plain)
    try:
        setattr(event, "_xiuxian_on_compat_route", route)
    except Exception:
        pass
    return route


class XiuxianOnCompatProvider(MatcherProvider):
    def __init__(self, source: Mapping[int, list[type["Matcher"]]]):
        self._matchers: defaultdict[int, list[type["Matcher"]]] = defaultdict(list)
        for priority, matcher_list in source.items():
            self._matchers[priority] = list(matcher_list)

        self._signature: tuple[tuple[int, int], ...] = ()
        self._routed_by_priority: dict[int, set[type["Matcher"]]] = {}
        self._command_index: dict[int, dict[tuple[str, ...], set[type["Matcher"]]]] = {}
        self._prefix_index: dict[int, list[tuple[str, set[type["Matcher"]]]]] = {}
        self._fullmatch_index: dict[int, dict[str, set[type["Matcher"]]]] = {}
        self._generic_index: dict[int, set[type["Matcher"]]] = {}
        self.rebuild(log=False)

    def __getitem__(self, priority: int) -> list[type["Matcher"]]:
        matcher_list = self._matchers[priority]
        event = _CURRENT_EVENT.get()
        if event is None:
            return matcher_list

        self._rebuild_if_changed()
        route = _route_event(event)  # type: ignore[arg-type]
        if route is None:
            return matcher_list

        command, text = route
        routed = self._routed_by_priority.get(priority)
        if not routed:
            return matcher_list

        selected: set[type["Matcher"]] = set()
        if command is not None:
            selected.update(self._command_index.get(priority, {}).get(command, ()))

        if text:
            selected.update(self._fullmatch_index.get(priority, {}).get(text, ()))
            for prefix, prefix_matchers in self._prefix_index.get(priority, ()):
                if text.startswith(prefix):
                    selected.update(prefix_matchers)

        selected.update(self._generic_index.get(priority, ()))
        if not selected:
            filtered = [matcher for matcher in matcher_list if matcher not in routed]
        else:
            filtered = [
                matcher
                for matcher in matcher_list
                if matcher not in routed or matcher in selected
            ]
        if not _is_enabled():
            filtered = list(matcher_list)
        filtered = _filter_disabled_matchers(filtered, selected, command, text)
        filtered = _filter_blackhoused_matchers(filtered, event)  # type: ignore[arg-type]
        return _FilteredMatcherList(matcher_list, filtered)

    def __setitem__(self, priority: int, matcher_list: list[type["Matcher"]]) -> None:
        self._matchers[priority] = matcher_list
        self.rebuild()

    def __delitem__(self, priority: int) -> None:
        del self._matchers[priority]
        self.rebuild()

    def __iter__(self) -> Iterator[int]:
        return iter(self._matchers)

    def __len__(self) -> int:
        return len(self._matchers)

    def rebuild(self, *, log: bool = True) -> None:
        self._signature = self._make_signature()
        self._routed_by_priority.clear()
        self._command_index.clear()
        self._prefix_index.clear()
        self._fullmatch_index.clear()
        self._generic_index.clear()

        command_count = 0
        prefix_count = 0
        generic_count = 0

        for priority, matcher_list in self._matchers.items():
            for matcher in matcher_list:
                meta = _MATCHER_ROUTES.get(matcher)
                if meta is None:
                    continue

                self._routed_by_priority.setdefault(priority, set()).add(matcher)
                for command in meta.commands:
                    self._command_index.setdefault(priority, {}).setdefault(
                        command,
                        set(),
                    ).add(matcher)
                    command_count += 1

                for prefix in meta.prefixes:
                    if prefix:
                        self._add_prefix(priority, prefix, matcher)
                        prefix_count += 1

                for value in meta.fullmatches:
                    self._fullmatch_index.setdefault(priority, {}).setdefault(
                        value,
                        set(),
                    ).add(matcher)
                    command_count += 1

                if meta.generic or (
                    not meta.commands and not meta.prefixes and not meta.fullmatches
                ):
                    self._generic_index.setdefault(priority, set()).add(matcher)
                    generic_count += 1

        if log:
            logger.info(
                "[修仙 on_compat] 已索引命令/全匹配 {} 个，前缀/正则 {} 个，通用消息 {} 个",
                command_count,
                prefix_count,
                generic_count,
            )

    def _add_prefix(
        self,
        priority: int,
        prefix: str,
        matcher: type["Matcher"],
    ) -> None:
        entries = self._prefix_index.setdefault(priority, [])
        for existing_prefix, existing_matchers in entries:
            if existing_prefix == prefix:
                existing_matchers.add(matcher)
                return
        entries.append((prefix, {matcher}))
        entries.sort(key=lambda item: len(item[0]), reverse=True)

    def _make_signature(self) -> tuple[tuple[int, int], ...]:
        return tuple(
            (priority, len(matcher_list))
            for priority, matcher_list in sorted(self._matchers.items())
        )

    def _rebuild_if_changed(self) -> None:
        signature = self._make_signature()
        if signature != self._signature:
            self.rebuild()


def rebuild_on_compat_index() -> None:
    sync_command_registry(_collect_registered_command_registry(), aliases=_collect_alias_to_primary_map())
    provider = getattr(matchers, "provider", None)
    if isinstance(provider, XiuxianOnCompatProvider):
        provider.rebuild()


def _segment_is_text(segment: Any) -> bool:
    try:
        return bool(segment.is_text())
    except Exception:
        return getattr(segment, "type", "") in ("text", "plain")


def _segment_text(segment: Any) -> str:
    try:
        data = getattr(segment, "data", None)
        if isinstance(data, dict) and "text" in data:
            return str(data.get("text") or "")
    except Exception:
        pass
    return str(segment)


def _segment_is_leading_noise(segment: Any) -> bool:
    """艾特/空文本等前缀，不参与指令 Trie 匹配。"""
    typ = str(getattr(segment, "type", "") or "")
    if typ.startswith("mention"):
        return True
    if typ in ("at", "reply"):
        return True
    if _segment_is_text(segment):
        return not _segment_text(segment).strip()
    return False


def _normalize_leading_at_for_command(event: "Event") -> None:
    """把指令文本挪到 message 开头，让 nonebot TrieRule/CommandRule 能命中。

    QQ 官方艾特常见：
    Text('') + MentionUser(bot) + Text(' 取链接')
    TrieRule 只看 message[0]，空 Text 会导致 Command 永远匹配失败。
    仅去掉开头的空文本/艾特/引用，不改后续参数段。
    """
    try:
        if event.get_type() != "message":
            return
    except Exception:
        return

    try:
        message = event.get_message()
    except Exception:
        return
    if not message:
        return

    # 已是非空文本开头则无需处理
    try:
        first = message[0]
        if _segment_is_text(first) and _segment_text(first).strip():
            return
    except Exception:
        return

    drop = 0
    for segment in message:
        if _segment_is_leading_noise(segment):
            drop += 1
            continue
        break
    if drop <= 0:
        return

    try:
        new_msg = message.__class__(list(message)[drop:])
    except Exception:
        try:
            new_msg = message.__class__()
            for segment in list(message)[drop:]:
                new_msg.append(segment)
        except Exception:
            return
    if not new_msg:
        return

    # 去掉指令前残留空白
    try:
        if _segment_is_text(new_msg[0]):
            text = _segment_text(new_msg[0]).lstrip()
            if isinstance(getattr(new_msg[0], "data", None), dict):
                new_msg[0].data["text"] = text
    except Exception:
        pass

    try:
        event.message = new_msg
    except Exception:
        try:
            object.__setattr__(event, "message", new_msg)
        except Exception:
            return

    # 清掉 on_compat 路由缓存，避免用旧 message 结果
    try:
        if hasattr(event, "_xiuxian_on_compat_route"):
            delattr(event, "_xiuxian_on_compat_route")
    except Exception:
        try:
            setattr(event, "_xiuxian_on_compat_route", None)
        except Exception:
            pass


def _message_is_empty(event: object) -> bool:
    """仅当**消息事件**确实带了空的消息段时返回 True。

    nonebot 的 ``TrieRule.get_value`` 直接取 ``message[0]``，空消息因此抛
    ``IndexError: list index out of range``（线上 ``Error while parsing command
    for event`` 的根因）。

    非消息事件（notice / request / meta）本来就没有 ``message``，它们有各自的
    handler，必须继续分发——所以缺少 ``message`` 一律**不算**空消息。
    """

    message = getattr(event, "message", None)
    if message is None:
        return False
    try:
        return len(message) == 0  # type: ignore[arg-type]
    except Exception:
        return False


def _wrap_handle_event(handle_event):
    if getattr(handle_event, "_xiuxian_on_compat_wrapped", False):
        return handle_event

    async def wrapped(bot, event):
        try:
            _normalize_leading_at_for_command(event)
        except Exception:
            pass
        if _message_is_empty(event):
            return None
        token = _CURRENT_EVENT.set(event)
        try:
            return await handle_event(bot, event)
        finally:
            _CURRENT_EVENT.reset(token)

    wrapped._xiuxian_on_compat_wrapped = True
    wrapped._xiuxian_on_compat_original = handle_event
    return wrapped


def _patch_handle_event() -> None:
    import nonebot.message as nonebot_message

    wrapped = _wrap_handle_event(nonebot_message.handle_event)
    nonebot_message.handle_event = wrapped

    for module_name in (
        "nonebot.adapters.onebot.v11.bot",
        "nonebot.adapters.onebot.v12.bot",
        "nonebot.adapters.qq.bot",
    ):
        try:
            module = importlib.import_module(module_name)
        except Exception:
            module = sys.modules.get(module_name)

        if module is not None and hasattr(module, "handle_event"):
            module.handle_event = wrapped


def install_on_compat() -> None:
    global _INSTALLED
    if _INSTALLED:
        return

    if not isinstance(matchers.provider, XiuxianOnCompatProvider):
        matchers.set_provider(XiuxianOnCompatProvider)
    _patch_handle_event()

    @register_legacy_startup
    async def _refresh_on_compat_index():
        rebuild_on_compat_index()

    _INSTALLED = True


def on(*args, _depth: int = 0, **kwargs):
    install_on_compat()
    matcher = _nb_on(*args, _depth=_depth + 1, **kwargs)
    return _register_route(matcher, _RouteMeta(generic=True))


def on_notice(*args, _depth: int = 0, **kwargs):
    """Register a notice matcher through the compatibility provider."""
    return on("notice", *args, _depth=_depth + 1, **kwargs)


def on_message(*args, _depth: int = 0, **kwargs):
    install_on_compat()
    if not _ON_MESSAGE_SUPPORTS_FORCE_WHITESPACE:
        kwargs.pop("force_whitespace", None)
    matcher = _nb_on_message(*args, _depth=_depth + 1, **kwargs)
    return _register_route(matcher, _RouteMeta(generic=True))


def on_command(
    cmd: CommandInput,
    rule=None,
    aliases: set[CommandValue] | None = None,
    force_whitespace: str | bool | None = None,
    _depth: int = 0,
    feature: str | None = None,
    **kwargs,
):
    install_on_compat()
    primary, alias_values, commands = _split_commands(cmd, aliases)
    if feature is None and any(
        str(part).strip().casefold() in _MIGRATED_COMMAND_KEYS
        for command in commands
        for part in command
    ):
        return _SuppressedLegacyMatcher
    call_kwargs = {
        "rule": rule,
        "aliases": alias_values,
        "_depth": _depth + 1,
        **kwargs,
    }
    # 仅新版 nonebot 支持 force_whitespace；旧版传了会炸整包 import
    if _ON_COMMAND_SUPPORTS_FORCE_WHITESPACE:
        call_kwargs["force_whitespace"] = force_whitespace
    matcher = _nb_on_command(primary, **call_kwargs)
    return _register_route(
        matcher,
        _RouteMeta(commands=commands),
        primary_name=_primary_command_name(cmd),
        feature=feature,
    )


def on_shell_command(
    cmd: CommandInput,
    rule=None,
    aliases: set[CommandValue] | None = None,
    parser=None,
    _depth: int = 0,
    **kwargs,
):
    install_on_compat()
    primary, alias_values, commands = _split_commands(cmd, aliases)
    matcher = _nb_on_shell_command(
        primary,
        rule=rule,
        aliases=alias_values,
        parser=parser,
        _depth=_depth + 1,
        **kwargs,
    )
    return _register_route(
        matcher,
        _RouteMeta(commands=commands),
        primary_name=_primary_command_name(cmd),
    )


def on_regex(
    pattern: str,
    flags: int | re.RegexFlag = 0,
    rule=None,
    _depth: int = 0,
    **kwargs,
):
    install_on_compat()
    matcher = _nb_on_regex(pattern, flags=flags, rule=rule, _depth=_depth + 1, **kwargs)
    regex_flags = re.RegexFlag(flags)
    if regex_flags & re.IGNORECASE:
        return _register_route(matcher, _RouteMeta(generic=True))

    prefix = _literal_regex_prefix(pattern)
    if prefix:
        return _register_route(
            matcher,
            _RouteMeta(prefixes={prefix}),
            primary_name=prefix,
        )
    return _register_route(matcher, _RouteMeta(generic=True))


def on_startswith(
    msg: TextValue,
    rule=None,
    ignorecase: bool = False,
    _depth: int = 0,
    **kwargs,
):
    install_on_compat()
    matcher = _nb_on_startswith(
        msg,
        rule=rule,
        ignorecase=ignorecase,
        _depth=_depth + 1,
        **kwargs,
    )
    if ignorecase:
        return _register_route(matcher, _RouteMeta(generic=True))

    return _register_route(
        matcher,
        _RouteMeta(prefixes=_normal_text_values(msg)),
        primary_name=_primary_text_name(msg),
    )


def on_fullmatch(
    msg: TextValue,
    rule=None,
    ignorecase: bool = False,
    _depth: int = 0,
    **kwargs,
):
    install_on_compat()
    matcher = _nb_on_fullmatch(
        msg,
        rule=rule,
        ignorecase=ignorecase,
        _depth=_depth + 1,
        **kwargs,
    )
    if ignorecase:
        return _register_route(matcher, _RouteMeta(generic=True))

    return _register_route(
        matcher,
        _RouteMeta(fullmatches=_normal_text_values(msg)),
        primary_name=_primary_text_name(msg),
    )


def on_endswith(
    msg: TextValue,
    rule=None,
    ignorecase: bool = False,
    _depth: int = 0,
    **kwargs,
):
    install_on_compat()
    matcher = _nb_on_endswith(
        msg,
        rule=rule,
        ignorecase=ignorecase,
        _depth=_depth + 1,
        **kwargs,
    )
    return _register_route(matcher, _RouteMeta(generic=True))


def on_keyword(keywords: set[str], *args, _depth: int = 0, **kwargs):
    install_on_compat()
    matcher = _nb_on_keyword(keywords, *args, _depth=_depth + 1, **kwargs)
    return _register_route(matcher, _RouteMeta(generic=True))


__all__ = [
    "XiuxianOnCompatProvider",
    "install_on_compat",
    "rebuild_on_compat_index",
    "on",
    "on_notice",
    "on_message",
    "on_command",
    "on_shell_command",
    "on_regex",
    "on_startswith",
    "on_fullmatch",
    "on_endswith",
    "on_keyword",
]

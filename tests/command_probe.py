"""Offline command diagnostics using the live matcher registry and NoneBot DI.

Run in a fresh process: python -m tests.command_probe --report /tmp/report.json.
No driver startup hooks, jobs, Web server or real transport are started.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
from contextvars import ContextVar
from copy import deepcopy
import inspect
import importlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time
import traceback
from unittest.mock import patch

import tests

_boundary_denials = ContextVar("probe_boundary_denials", default=None)
_SOURCE_MARKER = ".rank-hotpath-source"


def isolate_source(source_root: Path | None = None) -> Path:
    if "nonebot_plugin_xiuxian_2" in sys.modules:
        raise AssertionError("command diagnostics require a fresh process")
    source = (Path(source_root).resolve() if source_root is not None else
              Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2")
    if (source / "nonebot_plugin_xiuxian_2").is_dir():
        source = source / "nonebot_plugin_xiuxian_2"
    if not (source / "__init__.py").is_file():
        raise RuntimeError(f"fixture package source is missing: {source}")
    source_copy = tests._data_dir.parent / "command-source"
    if source_copy.exists():
        marker = source_copy / _SOURCE_MARKER
        if marker.is_file():
            shutil.rmtree(source_copy)
        else:
            raise AssertionError(f"refusing to remove unowned command source: {source_copy}")
    destination = source_copy / source.name
    static_assets = {source / "features/activity/presentation/activity_config.json"}

    def ignore(directory, names):
        return [name for name in names if name == "__pycache__" or not (
            Path(directory, name).is_dir() or name.endswith(".py")
            or Path(directory, name) in static_assets
        )]

    source_copy.mkdir(parents=True)
    (source_copy / _SOURCE_MARKER).write_text("rank hotpath probe source\n", encoding="ascii")
    try:
        shutil.copytree(source, destination, ignore=ignore)
    except Exception:
        shutil.rmtree(source_copy)
        raise
    sys.path.insert(0, str(destination.parent))
    required = (source_copy / source.name) / 'features/info'
    if not ((source_copy / source.name) / 'features/info/presentation/info_commands.py').is_file() or not ((source_copy / source.name) / 'features/info/presentation/user_info.py').is_file():
        raise RuntimeError(f"fixture command source is incomplete: {required}")
    return destination


def _import_info_from_fixture(source_root: Path):
    """Import the required command package and reject a suppressed partial load."""
    module_name = "nonebot_plugin_xiuxian_2.features.info.presentation.info_commands"
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        context = (
            f"{module_name} import failed; cwd={Path.cwd()}; "
            f"source_root={source_root}; sys.path={sys.path[:6]}"
        )
        raise RuntimeError(context) from exc

    module_file = getattr(module, "__file__", None)
    if not module_file or not Path(module_file).resolve().is_relative_to(source_root.resolve()):
        raise RuntimeError(
            f"{module_name} resolved outside fixture source: {module_file}; "
            f"source_root={source_root}; sys.path={sys.path[:6]}"
        )
    missing = [
        name for name in (
            "xiuxian_message", "xiuxian_message_", "xiuxian_message_img", "xiuxian_message_img_",
        ) if not hasattr(module, name)
    ]
    if missing:
        raise RuntimeError(
            f"{module_name} loaded partially; missing={missing}; "
            f"source_root={source_root}; module_file={module_file}"
        )
    return module


class ProbeBlocked(RuntimeError):
    """A dependency deliberately unavailable in the offline diagnostic."""


class ImmediateTrainingWait:
    """Replace only the command module's waiting dependency, not asyncio itself."""

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, seconds):
        if seconds != 60:
            raise AssertionError(f"unexpected training delay: {seconds}")


def install_boundary(root: Path) -> None:
    root = root.resolve()
    sys.dont_write_bytecode = True

    def audit(event, args):
        def deny(message):
            denials = _boundary_denials.get()
            if denials is not None:
                denials.append(message)
            raise ProbeBlocked(message)

        if event in {"socket.connect", "socket.connect_ex", "socket.bind", "subprocess.Popen", "os.system", "os.exec", "os.fork"}:
            deny(f"offline boundary: {event}")
        target = None
        if event == "open":
            path, mode, flags = args
            writing = bool(flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC))
            if writing and not isinstance(path, int):
                target = Path(path)
                if target == Path(os.devnull):
                    return
        elif event == "sqlite3.connect":
            database = str(args[0])
            if database != ":memory:":
                database_path = Path(database.removeprefix("file:").split("?", 1)[0]).resolve()
                if not database_path.is_relative_to(root):
                    deny(
                        f"offline boundary: database outside fixture: "
                        f"{database_path} (allowed root: {root})"
                    )
        elif event in {"os.remove", "os.rmdir", "os.mkdir", "os.chmod", "os.rename"}:
            target = Path(args[0])
            if event == "os.mkdir" and target.is_dir():
                return
            dir_fd = args[1] if event in {"os.remove", "os.rmdir"} else None
            if isinstance(dir_fd, int) and dir_fd >= 0 and not target.is_absolute():
                target = Path(os.readlink(f"/proc/self/fd/{dir_fd}")) / target
            if event == "os.rename" and not Path(args[1]).resolve().is_relative_to(root.parent):
                deny("offline boundary: rename outside fixture")
        if target is not None and not target.resolve().is_relative_to(root.parent):
            deny(f"offline boundary: {event} outside fixture: {target}")

    sys.addaudithook(audit)


async def prepare(*, seed: bool = True, minimal_map: bool = False,
                  skip_training_wait: bool = True, minimal_training: bool = False):
    os.environ.setdefault("TZ", "Asia/Shanghai")
    import nonebot

    if minimal_map:
        # Avoid loading every historical plugin when only a real map matcher is under test.
        import nonebot_plugin_xiuxian_2

    nonebot.init(command_start={"", "/"}, superusers={"900003"}, log_level="ERROR")
    import nonebot_plugin_xiuxian_2
    source_root = Path(tests._data_dir).parent / "command-source" / "nonebot_plugin_xiuxian_2"
    if not minimal_map:
        _import_info_from_fixture(source_root)
    from nonebot_plugin_xiuxian_2.bootstrap.context import build_runtime_context
    from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import (
        PlayerDataManager, TradeDataManager, XIUXIAN_IMPART_BUFF, XiuxianDateManage,
    )

    game = XiuxianDateManage()
    player = PlayerDataManager()
    trade = TradeDataManager()
    impart = XIUXIAN_IMPART_BUFF()
    from nonebot_plugin_xiuxian_2.adapters.nonebot.gateway import NoneBotMessageGateway
    from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import configure_default_delivery_transport
    from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import delivery_service

    # Minimal probes bypass install_driver_hooks; retain the real transport
    # composition before any command attempts to send a reply.
    configure_default_delivery_transport()
    context = build_runtime_context(
        data_dir=tests._data_dir, legacy_startup=False,
        message_gateway=NoneBotMessageGateway(delivery_service),
    )
    if minimal_map:
        from nonebot_plugin_xiuxian_2.features.admin.migrations import apply_admin_blackhouse
        from nonebot_plugin_xiuxian_2.features.map.migrations import apply_map_player_state_schema
        from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import apply_message_store_schema
        from nonebot_plugin_xiuxian_2.infrastructure.database.uow import DatabaseUnitOfWork
        if not minimal_training:
            from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as xiuxian_map

            if not Path(xiuxian_map.__file__).resolve().is_relative_to(source_root.resolve()):
                raise RuntimeError(f"map matcher resolved outside fixture source: {xiuxian_map.__file__}")
        for spec in context.database.specs():
            with DatabaseUnitOfWork(spec.path):
                pass
        with DatabaseUnitOfWork(context.paths.game_db) as uow:
            apply_admin_blackhouse(uow)
        if not minimal_training:
            with DatabaseUnitOfWork(context.paths.player_db) as uow:
                apply_map_player_state_schema(uow)
        with DatabaseUnitOfWork(context.paths.message_db) as uow:
            apply_message_store_schema(uow)
        if seed:
            for uid, name in (("900001", "诊断道友"), ("900002", "诊断对手"), ("900003", "诊断管理")):
                game.create_user(uid, "金", "天灵根", 1000, "2026-11-11 00:00:00", name)
            game.conn.execute("UPDATE user_xiuxian SET stone=1000000, exp=100000, hp=1000, mp=1000, atk=100, user_stamina=100")
            game.conn.commit()
        return context, (game, player, trade, impart)

    from nonebot_plugin_xiuxian_2.plugin import install_driver_hooks, startup

    driver = nonebot.get_driver()
    install_driver_hooks(driver)
    state, _, context, lifecycle = await startup(context)
    if state.error:
        raise AssertionError(state.error)
    # Migrated matcher closures resolve the same runtime context as driver startup.
    hook = driver._xiuxian_refactored_lifecycle_hooks[0]
    closure = inspect.getclosurevars(hook).nonlocals
    closure["holder"].update(context=context, lifecycle=lifecycle)
    from nonebot_plugin_xiuxian_2.adapters.nonebot.commands import register_migrated_matchers

    register_migrated_matchers(driver, closure["holder"])
    if seed:
        for uid, name in (("900001", "诊断道友"), ("900002", "诊断对手"), ("900003", "诊断管理")):
            game.create_user(uid, "金", "天灵根", 1000, "2026-11-11 00:00:00", name)
        game.conn.execute("UPDATE user_xiuxian SET stone=1000000, exp=100000, hp=1000, mp=1000, atk=100, user_stamina=100")
        game.conn.commit()
    from nonebot_plugin_xiuxian_2.features.pet import storage as pet_system

    pet_system._ensure_pet_storage()
    from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as xiuxian_buff

    if skip_training_wait:
        xiuxian_buff.asyncio = ImmediateTrainingWait()
    # Legacy JSON consumers keep their real implementation but write only fixtures.
    from nonebot_plugin_xiuxian_2.features.illusion.presentation.IllusionData import IllusionData
    from nonebot_plugin_xiuxian_2.features.base.presentation import xiangyuan
    from nonebot_plugin_xiuxian_2.features.buff.presentation.mentor_exp_cd import mentor_exp_cd
    from nonebot_plugin_xiuxian_2.features.impart_pk.presentation.impart_pk import impart_pk

    legacy = tests._data_dir / "diagnostic-legacy"
    legacy.mkdir(exist_ok=True)
    IllusionData.DATA_PATH = legacy / "illusion"
    IllusionData.STATS_FILE = IllusionData.DATA_PATH / "illusion_stats.json"
    xiangyuan.XIANGYUAN_DATA_PATH = legacy / "xiangyuan"
    mentor_exp_cd.data_path = legacy / "mentor_exp_cd.json"
    impart_pk.data_path = legacy / "impart_pk.json"
    return context, (game, player, trade, impart)


def inventory():
    from nonebot.matcher import matchers
    from nonebot.rule import CommandRule, FullmatchRule, StartswithRule, RegexRule
    from nonebot_plugin_xiuxian_2.adapters.nonebot.matchers import _MATCHER_ROUTES, _PRIMARY_COMMAND_NAMES

    result = []
    for priority in sorted(matchers):
        for matcher in matchers[priority]:
            module = matcher.module_name or ""
            if "nonebot_plugin_xiuxian_2" not in module or matcher.type != "message":
                continue
            commands, patterns = set(), []
            rule_terms = []
            for checker in matcher.rule.checkers:
                rule = checker.call
                if isinstance(rule, CommandRule):
                    values = sorted(" ".join(parts) for parts in rule.cmds)
                    commands.update(values)
                    rule_terms.extend({"kind": "command", "value": value} for value in values)
                elif isinstance(rule, (FullmatchRule, StartswithRule)):
                    values = sorted(map(str, rule.msg))
                    commands.update(values)
                    kind = "fullmatch" if isinstance(rule, FullmatchRule) else "prefix"
                    rule_terms.extend({"kind": kind, "value": value} for value in values)
                elif isinstance(rule, RegexRule):
                    patterns.append(rule.regex)
                    rule_terms.append({"kind": "regex", "value": rule.regex})
            meta = _MATCHER_ROUTES.get(matcher)
            primary = _PRIMARY_COMMAND_NAMES.get(matcher)
            if not primary and commands:
                primary = min(commands, key=lambda value: (len(value), value))
            if not primary and meta and meta.prefixes:
                primary = max(meta.prefixes, key=len)
            if not primary and patterns:
                primary = patterns[0]
            if not primary:
                continue  # Generic message/notice consumers are not commands.
            handlers = [inspect.unwrap(handler.call) for handler in matcher.handlers]
            line = handlers[0].__code__.co_firstlineno if handlers else 0
            handler_sources = [
                {
                    "name": function.__name__,
                    **_source_location(function),
                }
                for function in handlers
            ]
            permission = getattr(matcher, "permission", None)
            permission_checkers = sorted(
                _callable_identity(getattr(checker, "call", checker))
                for checker in getattr(permission, "checkers", ())
            )
            rule_checkers = sorted(
                _callable_identity(getattr(checker, "call", checker))
                for checker in getattr(matcher.rule, "checkers", ())
            )
            result.append({
                "id": f"{module}:{line}", "command": primary,
                "aliases": sorted(commands - {primary}), "patterns": patterns,
                "rule_terms": sorted(rule_terms, key=lambda item: (item["kind"], item["value"])),
                "module": module, "handlers": [function.__name__ for function in handlers],
                "handler_sources": handler_sources,
                "line": line, "priority": matcher.priority,
                "block": bool(getattr(matcher, "block", False)),
                "permission_mode": "any" if permission_checkers else "none",
                "permission_checkers": permission_checkers,
                "rule_checkers": rule_checkers,
                "matcher": matcher,
            })
    return sorted(result, key=lambda item: item["id"])


def _callable_identity(value):
    module = str(getattr(value, "__module__", "") or "")
    name = str(
        getattr(value, "__qualname__", None)
        or getattr(value, "__name__", None)
        or type(value).__qualname__
    )
    return f"{module}.{name}" if module else name


def _source_location(value):
    try:
        source_file = inspect.getsourcefile(value)
        line = inspect.getsourcelines(value)[1]
    except (OSError, TypeError):
        return {"file": None, "line": None}
    return {
        "file": str(Path(source_file).resolve()) if source_file else None,
        "line": line,
    }


class FixtureSnapshot:
    def __init__(self, root, managers, *, minimal_map: bool = False):
        self.root, self.managers = root, managers
        self.databases = {}
        self.json_files = {path: path.read_bytes() for path in root.parent.rglob("*.json")}
        if minimal_map:
            self.json_stores = []
        else:
            from nonebot_plugin_xiuxian_2.features.buff.presentation.mentor_exp_cd import mentor_exp_cd
            from nonebot_plugin_xiuxian_2.features.impart_pk.presentation.impart_pk import impart_pk

            self.json_stores = [(store, deepcopy(store.data)) for store in (mentor_exp_cd, impart_pk)]
        for path in root.rglob("*.db"):
            memory = sqlite3.connect(":memory:")
            with sqlite3.connect(path) as source:
                source.backup(memory)
            self.databases[path] = memory

    def restore(self):
        from nonebot_plugin_xiuxian_2.adapters.nonebot.cooldown import _shutdown_cooldown_runtimes, limit_all_data

        _shutdown_cooldown_runtimes()
        limit_all_data.clear()
        for path in self.root.parent.rglob("*.json"):
            if path not in self.json_files:
                path.unlink()
        for path, content in self.json_files.items():
            if not path.exists() or path.read_bytes() != content:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
        for store, data in self.json_stores:
            store.data = deepcopy(data)
        for manager in self.managers:
            manager.conn.rollback()
            for method in ("_clear_read_cache", "_clear_field_list_cache"):
                if callable(getattr(manager, method, None)):
                    getattr(manager, method)()
            for attribute in ("_ensured_tables", "_ensured_fields"):
                if hasattr(manager, attribute):
                    getattr(manager, attribute).clear()
        for path, memory in self.databases.items():
            with sqlite3.connect(path) as target:
                deadline = time.monotonic() + 2

                def progress(status, remaining, total):
                    if time.monotonic() > deadline:
                        raise AssertionError(f"fixture restore blocked: {path.name}")

                memory.backup(target, pages=256, progress=progress)


def make_event(text, uid, number, *, event_type="group"):
    from nonebot.adapters.onebot.v11 import GroupMessageEvent, Message, PrivateMessageEvent

    common = {
        "time": 1794412800, "self_id": 900000, "post_type": "message",
        "user_id": int(uid), "message_id": number, "message": Message(text),
        "original_message": Message(text), "raw_message": text, "font": 0,
        "to_me": True,
        "sender": {"user_id": int(uid), "nickname": "诊断道友", "role": "owner"},
    }
    if event_type == "private":
        return PrivateMessageEvent.model_validate({
            **common, "sub_type": "friend", "message_type": "private",
        })
    if event_type != "group":
        raise ValueError(f"unsupported probe event type: {event_type}")
    return GroupMessageEvent.model_validate({
        **common, "sub_type": "normal", "message_type": "group", "group_id": 900100,
    })


async def run_case(
    entry, scenario, number, *, input_text=None, actor=None, timeout=8,
    event_type="group",
):
    import nonebot
    from nonebot.adapters.onebot.v11 import Adapter, Bot
    from nonebot.exception import StopPropagation
    from nonebot.log import logger
    from nonebot.matcher import matchers
    from nonebot.message import check_and_run_matcher
    from nonebot.rule import TrieRule
    from nonebot_plugin_xiuxian_2.adapters.nonebot.matchers import _CURRENT_EVENT, _route_event
    from nonebot_plugin_xiuxian_2.infrastructure.messaging import MessageGatewayAdapter

    uid = "900099" if scenario == "unregistered_player" else "900001"
    if scenario == "admin_missing":
        uid = "900003"
    uid = actor or uid
    argument = " 1" if scenario == "argument" else ""
    text = input_text if input_text is not None else entry["command"] + argument
    if event_type == "group":
        event = make_event(text, uid, number)
    else:
        event = make_event(text, uid, number, event_type=event_type)
    bot = Bot(Adapter(nonebot.get_driver()), "900000")
    replies, errors, logs, blocked = [], [], [], []

    async def call_api(api, **data):
        if api.startswith("send_"):
            replies.append(str(data.get("message", data)))
            return {"message_id": number}
        if api in {"get_group_info", "get_group_member_info", "get_stranger_info"}:
            return {"group_id": 900100, "user_id": int(uid), "nickname": "诊断道友", "card": "", "role": "owner", "group_name": "诊断群"}
        blocked.append(f"Bot API fixture missing: {api}")
        raise ProbeBlocked(blocked[-1])

    def capture(message):
        record = message.record
        if record["level"].no >= 30:
            logs.append({"message": record["message"], "exception": str(record["exception"] or "")})
        if record["exception"]:
            exc = record["exception"].value
            if isinstance(exc, ProbeBlocked):
                blocked.append(str(exc))
            elif isinstance(exc, Exception):
                errors.append("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
        elif "offline boundary:" in record["message"]:
            blocked.append(record["message"])
        elif record["level"].no >= 40 or "name '" in record["message"] and "is not defined" in record["message"]:
            errors.append("error log without traceback: " + record["message"])

    sink = logger.add(capture, level="WARNING")
    state = {}
    token = _CURRENT_EVENT.set(event)
    boundary_token = _boundary_denials.set(blocked)
    matched = False
    prior_tasks = asyncio.all_tasks()
    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    created_tasks = []

    def track_task(loop, coroutine, **kwargs):
        task = previous_factory(loop, coroutine, **kwargs) if previous_factory else asyncio.Task(coroutine, loop=loop, **kwargs)
        created_tasks.append(task)
        return task

    loop.set_task_factory(track_task)

    async def transport(self, api, **data):
        return await call_api(api, **data)

    gateway_send = MessageGatewayAdapter.send

    async def checked_gateway(self, context, reply):
        result = await gateway_send(self, context, reply)
        if not result.ok:
            errors.append(f"message gateway rejected delivery: {result.error_code}; actor={uid}; command={entry['command']}")
        return result

    try:
        TrieRule.get_value(bot, event, state)
        candidates = matchers[entry["matcher"].priority]
        if entry["matcher"] not in candidates:
            provider = getattr(matchers, "provider", None)
            raw_matchers = getattr(provider, "_matchers", {}).get(entry["matcher"].priority, [])
            route = _route_event(event)
            priority = entry["matcher"].priority
            route_command = route[0] if route is not None else None
            return {
                "scenario": scenario, "status": "blocked",
                "reason": "route provider did not select matcher", "input": text,
                "route_diagnostics": {
                    "provider": type(provider).__name__,
                    "raw_priority_count": len(raw_matchers),
                    "matcher_registered": entry["matcher"] in raw_matchers,
                    "matcher_indexed": entry["matcher"] in getattr(provider, "_routed_by_priority", {}).get(priority, set()),
                    "route": route,
                    "route_command_match": entry["matcher"] in getattr(provider, "_command_index", {}).get(priority, {}).get(route_command, set()),
                    "priority_modules": sorted({str(getattr(matcher, "module_name", "")) for matcher in raw_matchers}),
                },
            }
        async with AsyncExitStack() as stack:
            # Keep the real permission, rule, dependencies, matcher and handler path.
            with patch.object(type(bot), "call_api", transport), patch.object(MessageGatewayAdapter, "send", checked_gateway):
                from nonebot.message import _check_matcher
                matched = await _check_matcher(entry["matcher"], bot, event, state, stack, {})
                if matched:
                    try:
                        await asyncio.wait_for(check_and_run_matcher(entry["matcher"], bot, event, state, stack, {}), timeout=timeout)
                    except StopPropagation:
                        pass
                pending = asyncio.all_tasks() - prior_tasks
                if pending:
                    _, unfinished = await asyncio.wait(pending, timeout=0.5)
                    if unfinished:
                        blocked.append("background dependency did not finish within 0.5 seconds")
                        for task in unfinished:
                            task.cancel()
                        await asyncio.gather(*unfinished, return_exceptions=True)
    except StopPropagation:
        pass
    except ProbeBlocked as exc:
        blocked.append(str(exc))
    except Exception as exc:
        errors.append("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
    finally:
        loop.set_task_factory(previous_factory)
        for task in created_tasks:
            # asyncio clears this flag when an awaiter retrieves the exception.
            # Keep task references until here so detached failures cannot escape
            # this case through delayed garbage collection and lose attribution.
            if task.done() and not task.cancelled() and getattr(task, "_log_traceback", False):
                exc = task.exception()
                if isinstance(exc, ProbeBlocked):
                    blocked.append(str(exc))
                elif exc is not None:
                    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import report_exception

                    report_exception(entry["command"], exc, phase="未捕获后台异常", event=event)
        _CURRENT_EVENT.reset(token)
        _boundary_denials.reset(boundary_token)
        logger.remove(sink)
    status = "exception" if errors else "blocked" if blocked or not matched or not replies else "pass"
    return {"scenario": scenario, "input": text, "actor": uid, "status": status,
            "reason": "permission/rule rejected" if not matched else "no outgoing reply" if not replies else "",
            "replies": replies, "errors": errors, "blocked": blocked, "logs": logs}


def command_key(entry):
    return entry["module"], entry["command"]


async def check_routes(entries):
    import nonebot
    from nonebot.adapters.onebot.v11 import Adapter, Bot
    from nonebot.matcher import matchers
    from nonebot.message import _check_matcher
    from nonebot.rule import TrieRule
    from nonebot_plugin_xiuxian_2.adapters.nonebot.matchers import _CURRENT_EVENT

    bot = Bot(Adapter(nonebot.get_driver()), "900000")
    rows = []
    for entry in entries:
        for name in [entry["command"], *entry["aliases"]]:
            if entry["patterns"]:
                continue  # Regex metadata is not a valid example input.
            event = make_event(name, "900003", 800001)
            token = _CURRENT_EVENT.set(event)
            try:
                state = {}
                TrieRule.get_value(bot, event, state)
                selected = entry["matcher"] in matchers[entry["matcher"].priority]
                rows.append({"module": entry["module"], "command": entry["command"], "input": name, "selected": selected})
            finally:
                _CURRENT_EVENT.reset(token)
    event = make_event("__xiuxian_unregistered_command_900099__", "900001", 800002)
    token = _CURRENT_EVENT.set(event)
    unknown = []
    try:
        state = {}
        TrieRule.get_value(bot, event, state)
        async with AsyncExitStack() as stack:
            for entry in entries:
                if entry["matcher"] in matchers[entry["matcher"].priority] and await _check_matcher(entry["matcher"], bot, event, state, stack, {}):
                    unknown.append({"module": entry["module"], "command": entry["command"]})
    finally:
        _CURRENT_EVENT.reset(token)
    return {"routes": rows, "unknown_command_matches": unknown}


async def probe(args, checkpoint):
    root = tests._data_dir.resolve()
    # The report lives inside this fixture until the process boundary is removed.
    context, managers = await prepare()
    entries = inventory()
    if args.routes_only:
        routes = await check_routes(entries)
        failures = sum(not row["selected"] for row in routes["routes"]) + len(routes["unknown_command_matches"])
        return {"commands": len(entries), "summary": {"exception": failures}, **routes}
    retries = {}
    if args.retry_from:
        previous = json.loads(args.retry_from.read_text(encoding="utf-8"))
        retries = {
            command_key(row): [case["scenario"] for case in row["cases"] if case["status"] == "exception" or case.get("blocked")]
            for row in previous["results"]
        }
        entries = [entry for entry in entries if retries.get(command_key(entry))]
    if args.command:
        entries = [entry for entry in entries if entry["command"] in args.command]
        if not entries:
            raise AssertionError("requested commands are absent from live registry")
    snapshot = FixtureSnapshot(root, managers)
    results = []
    for entry in entries:
        row = {key: value for key, value in entry.items() if key != "matcher"}
        row["cases"] = []
        if not args.inventory_only:
            for scenario in args.scenario or retries.get(command_key(entry)) or ("missing", "unregistered_player", "argument", "admin_missing"):
                snapshot.restore()
                row["cases"].append(await run_case(
                    entry,
                    scenario,
                    len(results) * 10 + len(row["cases"]) + 1,
                    actor=args.actor,
                ))
        results.append(row)
        checkpoint({"scope": "live registration/provider/permission/rule/DI/handler; mock OneBot transport; no driver jobs or event preprocessors", "commands": len(entries), "completed": len(results), "summary": dict(Counter(case["status"] for item in results for case in item["cases"])), "results": results})
        if len(results) % 25 == 0:
            print(f"completed {len(results)}/{len(entries)}", flush=True)
    summary = Counter(case["status"] for row in results for case in row["cases"])
    return {"scope": "live registration/provider/permission/rule/DI/handler; mock OneBot transport; no driver jobs or event preprocessors", "commands": len(results), "summary": dict(summary), "results": results}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--inventory-only", action="store_true")
    parser.add_argument("--routes-only", action="store_true")
    parser.add_argument("--command", action="append")
    parser.add_argument("--actor", help="override fixture event user ID for permission boundary checks")
    parser.add_argument("--retry-from", type=Path)
    parser.add_argument("--scenario", action="append", choices=("missing", "unregistered_player", "argument", "admin_missing"))
    return parser.parse_args(argv)


def main():
    args = parse_args()
    # Deny transports/processes before plugin import. Report output is opened first.
    with args.report.open("w", encoding="utf-8") as report:
        isolate_source()
        install_boundary(tests._data_dir)

        def checkpoint(value):
            report.seek(0)
            json.dump(value, report, ensure_ascii=False, indent=2)
            report.write("\n")
            report.truncate()
            report.flush()

        result = asyncio.run(probe(args, checkpoint))
        checkpoint(result)
        print(json.dumps({key: value for key, value in result.items() if key not in {"results", "routes"}}, ensure_ascii=False))
        return 1 if result["summary"].get("exception") else 0


if __name__ == "__main__":
    raise SystemExit(main())

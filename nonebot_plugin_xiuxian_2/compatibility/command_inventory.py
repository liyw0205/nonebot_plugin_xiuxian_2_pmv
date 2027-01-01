"""Read feature command declarations without importing matcher modules.

Compatibility manifests retain their historical command identities while the
implementations move from feature presentation packages to adapter entrypoints.
"""

from __future__ import annotations

import ast
from functools import lru_cache
from pathlib import Path

from ..bootstrap.registry import CommandSpec
from ..bootstrap.entrypoints import ADAPTER_COMMAND_FEATURES


_ROOT = Path(__file__).resolve().parents[1] / "features"

# New vertical slices own these command names already.  Leaving them out of
# the legacy manifest avoids declaring two owners during the release cycle.
_MIGRATED_NAMES = {
    "活动领取",
    "活动一键领取",
    "领取活动奖励",
    "今日运势",
    "运势",
    "炼体结算",
    "炼体收获",
    "灵石炼体",
    "炼体药浴",
    "药浴",
    "炼体突破",
    "冲窍",
    "神秘力量",
    "管理员灵石",
    "今日修行",
    "修行领取",
    "修行追回",
    "确认修行追回",
    "取消修行追回",
    "修行领取记录",
    "修行帮助",
    "赛季奖励",
    "领取赛季奖励",
    "赛季记录",
    "赛季历史",
    "仙途共闯",
    "退出共闯",
    "仙途共闯帮助",
    "查看队伍",
    "队伍帮助",
    "副本信息",
    "副本商店",
    "我的副本状态",
    "我的副本记录",
    "副本帮助",
    "我的ID",
    "修仙绑定QQ号",
    "身外化身",
    "我的修仙信息",
    "我的修仙信息图片版",
    "更新日志",
    "活动帮助", "活动管理", "活动", "活动中心", "活动奖励", "活动任务", "活动战令",
    "活动玩法", "活动排行", "活动背包", "活动积分", "活动商店", "活动首领", "活动首领排行",
    "活动阶段", "活动共建",
}


def legacy_package_root(feature: str) -> Path:
    """Resolve the command source while keeping the compatibility API stable."""
    return _ROOT / str(feature) / "presentation"


def _literal(value: ast.AST, default):
    try:
        return ast.literal_eval(value)
    except (ValueError, TypeError, SyntaxError):
        return default


@lru_cache(maxsize=None)
def _read_source(path: Path) -> str | None:
    """Read each legacy source file once per process.

    Registry construction and architecture checks ask for the same historical
    command surface repeatedly.  The source tree is immutable for the life of
    a process, so sharing the read also avoids parsing helper files that cannot
    contain a matcher declaration.
    """
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return None


@lru_cache(maxsize=None)
def legacy_command_candidates(
    feature: str,
    *,
    include_migrated: bool = False,
) -> tuple[tuple[str, tuple[str, ...], str], ...]:
    """Parse historical ``on_command`` declarations for guardrails/tests."""
    root = legacy_package_root(feature)
    if not root.is_dir():
        return ()
    candidates: list[tuple[str, tuple[str, ...], str]] = []
    paths = sorted(root.rglob("*.py"))
    paths.extend(
        _ROOT.parent / "adapters" / "nonebot" / f"{module}.py"
        for module, owner in ADAPTER_COMMAND_FEATURES.items()
        if owner == feature
    )
    for path in paths:
        source = _read_source(path)
        if source is None or "on_command" not in source:
            continue
        try:
            tree = ast.parse(source, filename=str(path))
        except SyntaxError:
            continue
        # Matcher declarations are evaluated by the legacy loader while the
        # module is imported.  Skip function/lambda bodies: they cannot add a
        # registration at import time and dominate the AST node count in the
        # larger legacy modules.  Class bodies stay traversable because they
        # execute while the class is created.
        pending = list(tree.body)
        while pending:
            node = pending.pop()
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                continue
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                pending.extend(ast.iter_child_nodes(node))
                continue
            if node.func.id == "on_command" and node.args:
                name = _literal(node.args[0], "")
                if isinstance(name, str) and name.strip() and (include_migrated or name not in _MIGRATED_NAMES):
                    aliases: tuple[str, ...] = ()
                    permission = "user"
                    for keyword in node.keywords:
                        if keyword.arg == "aliases":
                            raw_aliases = _literal(keyword.value, ())
                            if isinstance(raw_aliases, (set, list, tuple)):
                                aliases = tuple(sorted(str(alias) for alias in raw_aliases if str(alias).strip()))
                        elif keyword.arg == "permission":
                            text = ast.unparse(keyword.value)
                            permission = "superuser" if "SUPERUSER" in text else text
                    candidates.append((name, aliases, permission))
            pending.extend(ast.iter_child_nodes(node))
    return tuple(candidates)


def commands_for(feature: str) -> tuple[CommandSpec, ...]:
    candidates = legacy_command_candidates(feature)

    # A few historical mini-games reuse one command as another handler's
    # alias.  Keep the first declaration and remove duplicate aliases so the
    # registry has one unambiguous owner.
    result: list[CommandSpec] = []
    claimed: set[str] = set()
    for name, aliases, permission in sorted(set(candidates)):
        normalized = name.casefold()
        if normalized in claimed:
            continue
        local_aliases: set[str] = set()
        clean_aliases_list: list[str] = []
        for alias in aliases:
            alias_key = alias.casefold()
            if alias_key in claimed or alias_key == normalized or alias_key in local_aliases:
                continue
            local_aliases.add(alias_key)
            clean_aliases_list.append(alias)
        clean_aliases = tuple(clean_aliases_list)
        result.append(CommandSpec(name, aliases=clean_aliases, permission=permission))
        claimed.add(normalized)
        claimed.update(alias.casefold() for alias in clean_aliases)
    return tuple(result)


def legacy_command_names(feature: str) -> frozenset[str]:
    """Return primary command names found in the legacy AST."""
    return frozenset(name for name, _, _ in legacy_command_candidates(feature))


def legacy_migrated_command_names(feature: str) -> frozenset[str]:
    """Return old names/aliases now owned by a new vertical slice."""
    names: set[str] = set()
    for name, aliases, _ in legacy_command_candidates(feature, include_migrated=True):
        if name in _MIGRATED_NAMES:
            names.add(name)
            names.update(aliases)
    return frozenset(names)


__all__ = [
    "commands_for",
    "legacy_command_candidates",
    "legacy_command_names",
    "legacy_migrated_command_names",
    "legacy_package_root",
]

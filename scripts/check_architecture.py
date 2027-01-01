"""Read-only architecture guardrails for CI and local pre-commit checks."""

from __future__ import annotations

import ast
from contextlib import redirect_stdout
from importlib.util import resolve_name
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Iterator


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
    return names


def check_no_bare_except_or_absolute_package_imports() -> list[str]:
    """Keep exception handling explicit and preserve relative-import package relocation."""
    errors: list[str] = []
    for path in PACKAGE.rglob("*.py"):
        if "vendor" in path.parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler) and node.type is None:
                errors.append(f"{path.relative_to(ROOT)}:{node.lineno} uses bare except")
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("nonebot_plugin_xiuxian_2"):
                errors.append(f"{path.relative_to(ROOT)}:{node.lineno} imports absolute package module")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("nonebot_plugin_xiuxian_2"):
                        errors.append(f"{path.relative_to(ROOT)}:{node.lineno} imports absolute package module")
    return errors


def check_data_dir_paths_are_centralized() -> list[str]:
    """Gameplay code must resolve data/xiuxian through paths.py rather than hardcoded cwd paths."""
    errors: list[str] = []
    for path in PACKAGE.rglob("*.py"):
        if path.name == "paths.py" or "vendor" in path.parts:
            continue
        source = path.read_text(encoding="utf-8")
        if 'Path() / "data" / "xiuxian"' in source or "Path() / 'data' / 'xiuxian'" in source:
            errors.append(f"{path.relative_to(ROOT)} builds hardcoded data/xiuxian path")
    return errors


_USER_XIUXIAN_UPDATE_RE = re.compile(
    r'\bUPDATE\s+(?:[A-Za-z_][\w]*\.)?"?user_xiuxian"?\b', re.IGNORECASE
)
_SQL_SET_CLAUSE_RE = re.compile(r"\bSET\b(.*?)(?:\bWHERE\b|$)", re.IGNORECASE | re.DOTALL)
_EXP_ASSIGN_RE = re.compile(r'(?:^|,)\s*"?exp"?\s*=\s*', re.IGNORECASE)


def _sql_string_literals(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.value
        elif isinstance(node, ast.JoinedStr):
            parts = []
            for value in node.values:
                if isinstance(value, ast.Constant) and isinstance(value.value, str):
                    parts.append(value.value)
                else:
                    parts.append(",{}")
            yield "".join(parts)


def _sql_split_assignments(set_body: str) -> list[tuple[str, str]]:
    """Split SET a=expr,b=expr on top-level commas (ignoring commas inside parens)."""
    items: list[str] = []
    depth = 0
    quote = ""
    start = 0
    for index, ch in enumerate(set_body):
        if quote:
            if ch == quote:
                quote = ""
            continue
        if ch in ("'", '"'):
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            items.append(set_body[start:index])
            start = index + 1
    items.append(set_body[start:])
    assignments: list[tuple[str, str]] = []
    for item in items:
        match = re.match(r'^\s*"?([A-Za-z_][\w]*)"?\s*=\s*(.*)$', item, re.DOTALL)
        if match:
            assignments.append((match.group(1).lower(), match.group(2).strip()))
    return assignments


def check_exp_integer_store_sql() -> list[str]:
    """user_xiuxian.exp writes must use xiuxian_int_store/add/sub (no REAL / bare arithmetic)."""
    errors: list[str] = []
    for path in sorted(PACKAGE.rglob("*.py")):
        if "vendor" in path.parts:
            continue
        source = path.read_text(encoding="utf-8")
        if "user_xiuxian" not in source:
            continue
        tree = ast.parse(source, filename=str(path))
        for literal in _sql_string_literals(tree):
            for statement in re.split(r";", literal):
                if not _USER_XIUXIAN_UPDATE_RE.search(statement):
                    continue
                set_match = _SQL_SET_CLAUSE_RE.search(statement)
                if not set_match:
                    continue
                for column, expr in _sql_split_assignments(set_match.group(1)):
                    if column != "exp":
                        continue
                    compact = re.sub(r"\s+", "", expr)
                    allowed = (
                        compact.startswith(("xiuxian_int_store(", "xiuxian_int_nonneg(", "xiuxian_int_add(", "xiuxian_int_sub("))
                        or compact in {"0", "100", "exp", "old.exp", "excluded.exp"}
                        or "excluded.exp" == compact.lower()
                        or re.fullmatch(r"\{[A-Za-z_][\w]*\}=\?", compact) is not None
                    )
                    if not allowed:
                        errors.append(
                            f"{path.relative_to(ROOT)} writes user_xiuxian.exp without xiuxian_int_*: {expr[:80]}"
                        )
    return errors


def check_core_imports() -> list[str]:
    errors: list[str] = []
    for path in (PACKAGE / "core").rglob("*.py"):
        forbidden = {name for name in _imports(path) if name.split(".", 1)[0] in {"nonebot", "flask", "sqlite3", "requests"}}
        if forbidden:
            errors.append(f"{path.relative_to(ROOT)} imports {sorted(forbidden)}")
    return errors


def _module_name_for_path(path: Path, package_root: Path) -> str:
    rel = path.relative_to(package_root)
    parts = list(rel.parts[:-1]) if rel.name == "__init__.py" else [*rel.parts[:-1], rel.stem]
    return ".".join(parts)


def _is_code_module(module_name: str, all_modules: set[str]) -> bool:
    return module_name in all_modules and module_name not in _CURRENT_PACKAGE_INITS


_CURRENT_PACKAGE_INITS: set[str] = set()


def _top_level_module_edges(path: Path, package_root: Path, all_modules: set[str], package_inits: set[str]) -> set[str]:
    """Resolve module-level imports (incl. relative) to concrete non-__init__ modules."""
    own_mod = _module_name_for_path(path, package_root)
    rel_parent = list(path.relative_to(package_root).parts[:-1])
    pkg_root_name = package_root.name
    edges: set[str] = set()
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    def strip_pkg_root(target: str) -> str:
        parts = target.split(".")
        if parts and parts[0] == pkg_root_name:
            parts = parts[1:]
        return ".".join(parts)

    def add_candidate(target: str) -> bool:
        cur = strip_pkg_root(target)
        while cur:
            if cur in all_modules and cur not in package_inits and cur != own_mod:
                edges.add(cur)
                return True
            if "." not in cur:
                return False
            cur = cur.rsplit(".", 1)[0]
        return False

    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            if node.level:
                base = rel_parent[: max(0, len(rel_parent) - (node.level - 1))]
                base_str = ".".join(base)
                target = f"{base_str}.{node.module}" if node.module else base_str
            else:
                target = node.module or ""
            if not target:
                continue
            matched_submodule = False
            for alias in node.names:
                if alias.name == "*":
                    continue
                if add_candidate(f"{target}.{alias.name}"):
                    matched_submodule = True
            if not matched_submodule:
                add_candidate(target)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                add_candidate(alias.name)
    return edges


def check_no_top_level_import_cycles() -> list[str]:
    """Module-level imports must be acyclic (zero top-level import cycles)."""
    paths = [
        p for p in sorted(PACKAGE.rglob("*.py"))
        if "vendor" not in p.parts and "__pycache__" not in p.parts
    ]
    all_modules = {_module_name_for_path(p, PACKAGE) for p in paths}
    package_inits = {_module_name_for_path(p, PACKAGE) for p in paths if p.name == "__init__.py"}
    graph = {_module_name_for_path(p, PACKAGE): _top_level_module_edges(p, PACKAGE, all_modules, package_inits) for p in paths}

    index = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    errors: list[str] = []

    def visit(v: str) -> None:
        nonlocal index
        indices[v] = lowlink[v] = index
        index += 1
        stack.append(v)
        on_stack.add(v)
        for w in graph.get(v, ()):
            if w not in indices:
                visit(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in on_stack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            component: list[str] = []
            while True:
                w = stack.pop()
                on_stack.discard(w)
                component.append(w)
                if w == v:
                    break
            if len(component) > 1 or v in graph.get(v, ()):
                errors.append("top-level import cycle: " + " <-> ".join(sorted(component)[:6]))

    import sys as _sys
    limit = _sys.getrecursionlimit()
    try:
        _sys.setrecursionlimit(max(limit, 50000))
        for node in sorted(graph):
            if node not in indices:
                visit(node)
    finally:
        _sys.setrecursionlimit(limit)
    return errors


_GAME_STORAGE_ALLOWED_FEATURE_IMPORTS = frozenset({
    ("features.impart.config", "config_impart"),
    ("features.base.cultivation_rules", "OtherSet"),
    ("features.base.cultivation_rules", "XiuxianJsonDate"),
    ("features.back.item_info_messages", "get_armor_info_msg"),
    ("features.back.item_info_messages", "get_effect_info_msg"),
    ("features.back.item_info_messages", "get_main_info_msg"),
    ("features.back.item_info_messages", "get_sec_msg"),
    ("features.back.item_info_messages", "get_sub_info_msg"),
    ("features.back.item_info_messages", "get_weapon_info_msg"),
    ("features.back.item_info_messages", "readf"),
    ("features.buff.buff_catalog", "BuffJsonDate"),
    ("features.buff.buff_catalog", "UserBuffDate"),
})


def check_game_storage_no_top_level_features() -> list[str]:
    """game_storage.py must not add new top-level imports from features/."""
    path = PACKAGE / "infrastructure" / "database" / "game_storage.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    errors: list[str] = []
    pkg_root_name = PACKAGE.name
    rel_parent = list(path.relative_to(PACKAGE).parts[:-1])
    for node in tree.body:
        pairs: list[tuple[str, str]] = []
        if isinstance(node, ast.ImportFrom):
            if node.level:
                base = rel_parent[: max(0, len(rel_parent) - (node.level - 1))]
                resolved = ".".join([*base, *(node.module.split(".") if node.module else [])])
            else:
                resolved = node.module or ""
            parts = resolved.split(".")
            if parts and parts[0] == pkg_root_name:
                resolved = ".".join(parts[1:])
            for alias in node.names:
                pairs.append((resolved, alias.name))
        for mod, name in pairs:
            if mod.startswith("features."):
                if (mod, name) not in _GAME_STORAGE_ALLOWED_FEATURE_IMPORTS:
                    errors.append(
                        f"game_storage.py adds non-whitelisted top-level feature import {mod}.{name} "
                        "(import locally inside functions instead)"
                    )
    return errors


def _collect_feature_compat_edges(path: Path) -> set[str]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except SyntaxError:
        return set()
    # Compute package path relative to nonebot_plugin_xiuxian_2 root
    rel_pkg = path.relative_to(PACKAGE)
    pkg_parts = list(rel_pkg.parts[:-1])
    mods: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level:
                parts = list(pkg_parts)
                for _ in range(node.level - 1):
                    if parts:
                        parts.pop()
                full = ".".join([*parts, *([node.module] if node.module else [])])
            else:
                full = node.module or ""
            if full == "compatibility":
                for alias in node.names:
                    mods.add(alias.name)
            elif full.startswith("compatibility."):
                mods.add(full[len("compatibility."):])
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "compatibility" or alias.name.startswith("compatibility."):
                    mods.add(alias.name.split(".", 1)[1] if "." in alias.name else "*")
    return mods


def check_feature_compat_imports_frozen() -> list[str]:
    """Freeze existing features -> compatibility imports; new edges must not be added."""
    baseline_path = ROOT / "tests" / "fixtures" / "feature_compat_import_baseline.json"
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    baseline_sets = {k: set(v) for k, v in baseline.items()}
    errors: list[str] = []
    for path in sorted((PACKAGE / "features").rglob("*.py")):
        rel = path.relative_to(PACKAGE / "features").as_posix()
        current = _collect_feature_compat_edges(path)
        allowed = baseline_sets.get(rel, set())
        extra = sorted(current - allowed)
        if extra:
            errors.append(
                f"features/{rel} adds new compatibility imports: {extra} "
                "(boundary is frozen; depend on core/infrastructure or migrate compat code first)"
            )
    return errors


def check_no_flask_or_nonebot_import_in_core() -> list[str]:
    return check_core_imports()


def check_framework_import_boundaries() -> list[str]:
    """Keep concrete bot-framework imports out of gameplay and infrastructure layers."""
    errors: list[str] = []
    for layer in ("core", "features", "infrastructure", "bootstrap"):
        for path in (PACKAGE / layer).rglob("*.py"):
            if "tests" in path.parts:
                continue
            forbidden = {
                name
                for name in _imports(path)
                if name.split(".", 1)[0] in {"nonebot", "flask"}
            }
            if forbidden:
                errors.append(
                    f"{path.relative_to(ROOT)} imports framework APIs outside adapters/compatibility: "
                    f"{sorted(forbidden)}"
                )
    return errors


_FRAMEWORK_ROOTS = {"nonebot", "flask"}
# Repositories consume UOW handles or backend-managed connection contexts.
# Their existing explicit transactions keep their own commit/rollback order;
# raw driver creation and connection cleanup belong to infrastructure.
def _opens_raw_connection(tree: ast.AST) -> bool:
    drivers = {"sqlite3", "db_backend"}
    functions: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "sqlite3" or alias.name.endswith(".backend"):
                    drivers.add(alias.asname or alias.name)
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name in {"backend", "db_backend"}:
                    drivers.add(alias.asname or alias.name)
                if alias.name == "connect" and (
                    node.module == "sqlite3" or str(node.module).endswith(".backend")
                ):
                    functions.add(alias.asname or alias.name)
    return any(
        isinstance(node, ast.Call) and (
            isinstance(node.func, ast.Name) and node.func.id in functions
            or isinstance(node.func, ast.Attribute) and node.func.attr == "connect"
            and ast.unparse(node.func.value) in drivers
        )
        for node in ast.walk(tree)
    )


def check_feature_connections() -> list[str]:
    errors: list[str] = []
    for path in (PACKAGE / "features").rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        framework_imports = "presentation" not in path.parts and any(
            name.split(".", 1)[0] in _FRAMEWORK_ROOTS for name in _imports(path)
        )
        if not _opens_raw_connection(tree) and not framework_imports:
            continue
        errors.append(f"{path.relative_to(ROOT)} imports a framework/database driver")
    return errors


def check_no_direct_db_connect_in_features() -> list[str]:
    return check_feature_connections()


def check_feature_lifecycle_hooks() -> list[str]:
    errors: list[str] = []
    for path in (PACKAGE / "features").rglob("*.py"):
        if "tests" in path.parts:
            continue
        errors.extend(_direct_lifecycle_hook_errors(path))
    return errors


def _direct_lifecycle_hook_errors(path: Path) -> list[str]:
    errors: list[str] = []
    try:
        source = path.read_text(encoding="utf-8")
        if "on_startup" not in source and "on_shutdown" not in source:
            return errors
        tree = ast.parse(source, filename=str(path))
    except (OSError, SyntaxError) as exc:
        return [f"{path.relative_to(ROOT)} cannot be parsed: {exc}"]
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in {"on_startup", "on_shutdown"}:
                errors.append(f"{path.relative_to(ROOT)} registers {node.func.attr} outside bootstrap")
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for decorator in node.decorator_list:
                if isinstance(decorator, ast.Attribute) and decorator.attr in {"on_startup", "on_shutdown"}:
                    errors.append(f"{path.relative_to(ROOT)} decorates {node.name} with {decorator.attr}")
    return errors


def check_no_startup_decorator_outside_bootstrap() -> list[str]:
    return check_no_lifecycle_hooks_outside_bootstrap()


def check_no_lifecycle_hooks_outside_bootstrap() -> list[str]:
    """Reject direct driver lifecycle registration outside the composition root.

    Adapter vendor code owns its transport shutdown hooks and is intentionally
    excluded.  Legacy gameplay modules must use ``bootstrap.legacy`` so the
    root can order and drain them as one lifecycle.
    """
    errors: list[str] = []
    excluded_parts = {"bootstrap", "__pycache__", "vendor"}
    for path in PACKAGE.rglob("*.py"):
        if excluded_parts.intersection(path.parts):
            continue
        if path.name == "plugin.py":
            continue
        errors.extend(_direct_lifecycle_hook_errors(path))
    return errors


def check_all_web_endpoints_have_permission() -> list[str]:
    """Ensure every concrete Flask route is present in a permission manifest."""
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry
        from nonebot_plugin_xiuxian_2.adapters.web.app import create_app
        from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context

        registry = build_registry()
        route_index = registry.route_index()
        with tempfile.TemporaryDirectory(prefix="xiuxian-web-guard-") as directory:
            app = create_app(context=build_runtime_context(data_dir=directory), registry=registry)
            errors: list[str] = []
            for rule in app.url_map.iter_rules():
                methods = {method for method in rule.methods if method not in {"HEAD", "OPTIONS"}}
                for method in methods:
                    declared = route_index.get((rule.rule, method))
                    if declared is None or not declared[1].strip():
                        errors.append(f"missing permission: {method} {rule.rule}")
            return errors
    except Exception as exc:
        return [f"web permission check failed: {type(exc).__name__}: {exc}"]


def check_manifest_ids_are_unique() -> list[str]:
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry

        build_registry().validate()
        return []
    except Exception as exc:
        return [f"manifest uniqueness failed: {type(exc).__name__}: {exc}"]


def _ensure_nonebot_initialized() -> None:
    """Make standalone architecture/audit invocations deterministic."""
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()


def check_legacy_scheduler_manifest_alignment() -> list[str]:
    """Ensure every legacy scheduler declaration has a stable manifest ID."""
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.compatibility.legacy_manifest import FEATURE

        declared = {job.id for job in FEATURE.jobs}
        source_ids: set[str] = set()
        for path in PACKAGE.rglob("*.py"):
            if "vendor" in path.parts or "__pycache__" in path.parts:
                continue
            try:
                source = path.read_text(encoding="utf-8")
            except OSError as exc:
                return [f"cannot inspect scheduler source {path}: {exc}"]
            if "scheduled_job" not in source and "add_job" not in source:
                continue
            try:
                tree = ast.parse(source, filename=str(path))
            except SyntaxError as exc:
                return [f"invalid scheduler source {path}: {exc}"]
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                    continue
                if node.func.attr not in {"scheduled_job", "add_job"}:
                    continue
                for keyword in node.keywords:
                    if keyword.arg != "id" or not isinstance(keyword.value, ast.Constant):
                        continue
                    if isinstance(keyword.value.value, str):
                        source_ids.add(keyword.value.value)
        missing = sorted(source_ids - declared)
        if not source_ids:
            return ["no scheduler declarations found in package source"]
        return [f"legacy scheduler IDs missing from manifest: {missing}"] if missing else []
    except Exception as exc:
        return [f"legacy scheduler manifest check failed: {type(exc).__name__}: {exc}"]


def check_migration_versions_are_monotonic() -> list[str]:
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry

        versions = [feature.migration_version for feature in build_registry().features if feature.migration_version]
        if versions != sorted(versions):
            return [f"migration versions are not monotonic: {versions}"]
        return []
    except Exception as exc:
        return [f"migration monotonicity check failed: {type(exc).__name__}: {exc}"]


_WRITE_SQL_PATTERN = re.compile(
    r"\b(INSERT\s+INTO|REPLACE\s+INTO|UPDATE\s+\S+\s+SET|DELETE\s+FROM|ALTER\s+TABLE|"
    r"CREATE\s+(?:TABLE|INDEX|TRIGGER)|DROP\s+(?:TABLE|INDEX|TRIGGER)|TRUNCATE)\b",
    re.IGNORECASE,
)
_WRITE_CALL_NAMES = frozenset({"begin", "finish", "record_failure", "commit", "executescript", "connect"})
_MUTATING_NAME_TOKENS = ("claim", "purchase", "grant", "settle", "transfer", "withdraw", "deposit")
_READ_ONLY_NAME_PREFIXES = ("get_", "has_", "is_", "read_", "list_")


def _call_name(node: ast.Call) -> str:
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    if isinstance(node.func, ast.Name):
        return node.func.id
    return ""


def _mutating_evidence(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    """Structural proof that a method really stays read-only."""
    evidence: set[str] = set()
    documentation = ast.get_docstring(node)
    for child in ast.walk(node):
        if isinstance(child, ast.Constant) and isinstance(child.value, str) and child.value != documentation:
            if _WRITE_SQL_PATTERN.search(child.value):
                evidence.add("write sql")
        elif isinstance(child, ast.Call):
            name = _call_name(child)
            if name in _WRITE_CALL_NAMES:
                evidence.add(f"call {name}")
            for keyword in child.keywords:
                if keyword.arg == "immediate" and getattr(keyword.value, "value", None) is True:
                    evidence.add("immediate unit of work")
    return sorted(evidence)


def _read_only_declarations(tree: ast.AST) -> set[str]:
    """Collect explicit READ_ONLY_METHODS declarations in one application module."""
    declared: set[str] = set()
    for node in ast.walk(tree):
        targets: list[ast.expr] = []
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets = [node.target]
        for target in targets:
            if isinstance(target, ast.Name) and target.id == "READ_ONLY_METHODS" and node.value is not None:
                try:
                    declared.update(str(item) for item in ast.literal_eval(node.value))
                except ValueError:
                    continue
    return declared


def check_operation_id_on_asset_writes() -> list[str]:
    """Flag application services that expose mutating methods without an operation ID."""
    errors: list[str] = []
    for path in (PACKAGE / "features").rglob("application.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        declared = _read_only_declarations(tree)
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name.startswith("_"):
                continue
            names = {argument.arg for argument in node.args.args + node.args.kwonlyargs}
            if not any(token in node.name.casefold() for token in _MUTATING_NAME_TOKENS):
                continue
            if "operation_id" in names or node.name.startswith(_READ_ONLY_NAME_PREFIXES):
                continue
            if node.name in declared:
                evidence = _mutating_evidence(node)
                if evidence:
                    errors.append(
                        f"{path.relative_to(ROOT)}:{node.lineno} {node.name} declares READ_ONLY_METHODS "
                        f"but contains {', '.join(evidence)}"
                    )
                continue
            errors.append(f"{path.relative_to(ROOT)}:{node.lineno} mutating method lacks operation_id: {node.name}")
    return errors


def _legacy_migrated_features():
    _ensure_nonebot_initialized()
    from nonebot_plugin_xiuxian_2.features._legacy_migrated import FEATURES

    return FEATURES


def check_migrated_command_inventory() -> list[str]:
    """Every legacy slice must expose its historical command surface."""
    errors: list[str] = []
    for feature in _legacy_migrated_features():
        if feature.key == "simulator":
            # The simulator package is an intentionally empty compatibility
            # shell and has no historical matcher declarations.
            continue
        if not feature.commands:
            errors.append(f"{feature.key} has no legacy command inventory")
    return errors


def check_legacy_command_manifest_alignment() -> list[str]:
    """Compare primary ``on_command`` names with each migrated manifest."""
    _ensure_nonebot_initialized()
    from nonebot_plugin_xiuxian_2.compatibility.command_inventory import (
        legacy_command_names,
        legacy_migrated_command_names,
    )

    errors: list[str] = []
    for feature in _legacy_migrated_features():
        expected = set(legacy_command_names(feature.key))
        migrated = set(legacy_migrated_command_names(feature.key))
        declared = {command.name for command in feature.commands}
        # Adapter-owned commands remain in their owning feature manifest even
        # though ``legacy_command_names`` excludes them from the legacy view.
        missing = sorted(expected - declared)
        extra = sorted(declared - expected - migrated)
        if missing or extra:
            errors.append(
                f"{feature.key} command inventory mismatch: missing={missing}, extra={extra}"
            )
    return errors


def check_migrated_command_aliases() -> list[str]:
    """Ensure aliases of migrated commands remain registered by new slices."""
    _ensure_nonebot_initialized()
    from nonebot_plugin_xiuxian_2.compatibility.command_inventory import legacy_migrated_command_names
    from nonebot_plugin_xiuxian_2.plugin import build_registry

    command_index = build_registry().command_index()
    errors: list[str] = []
    for feature in _legacy_migrated_features():
        missing = sorted(
            name
            for name in legacy_migrated_command_names(feature.key)
            if name.casefold() not in command_index
        )
        if missing:
            errors.append(f"{feature.key} migrated command aliases missing: {missing}")
    return errors


def check_legacy_repository_placeholders() -> list[str]:
    """Reject the old ``pending`` result placeholder in migrated repositories."""
    errors: list[str] = []
    for feature in _legacy_migrated_features():
        path = PACKAGE / "features" / feature.key / "repository.py"
        if not path.is_file():
            errors.append(f"{path.relative_to(ROOT)} is missing")
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except SyntaxError as exc:
            errors.append(f"{path.relative_to(ROOT)} has syntax error: {exc}")
            continue
        if any(isinstance(node, ast.Constant) and node.value == "pending" for node in ast.walk(tree)):
            errors.append(f"{path.relative_to(ROOT)} contains pending placeholder")
    return errors


def check_migrated_legacy_entrypoints() -> list[str]:
    """Ensure the known mutating legacy entrypoints cross application facades."""
    package_names = {
        "activity": ("xiuxian_activity", "features.activity.application"),
        "interactive": ("xiuxian_Interactive", "features.interactive.application"),
        # beg keeps its command facade in features.beg.command_application.
        "beg": ("xiuxian_beg", ("features.beg.application", "features.beg.command_application")),
        "tasks": ("xiuxian_tasks", "features.tasks.application"),
        "training": ("xiuxian_training", "features.training.application"),
        "title": ("xiuxian_title", "features.title.application"),
        "lunhui": ("xiuxian_lunhui", "features.lunhui.application"),
        "illusion": ("xiuxian_Illusion", "features.illusion.application"),
        "admin": ("xiuxian_admin", ("features.admin_asset.application",)),
        "compensation": ("xiuxian_compensation", "features.compensation.application"),
        "dongfu": ("xiuxian_dongfu", "features.dongfu.application"),
        "dufang": ("xiuxian_dufang", "features.dufang.application"),
        "entertainment": ("xiuxian_entertainment", "features.entertainment.application"),
        "fusion": ("xiuxian_fusion", "features.fusion.application"),
        "impart": ("xiuxian_impart", "features.impart.application"),
        "impart_pk": ("xiuxian_impart_pk", "features.impart_pk.application"),
        # info writes live in the profile/avatar applications, not one facade module.
        "info": (
            "xiuxian_info",
            ("features.info.application", "features.info.avatar_application", "features.info.profile_application"),
        ),
        "past_life": ("xiuxian_past_life", "features.past_life.application"),
        "status": ("xiuxian_status", "features.status.application"),
        "tianti": (
            "xiuxian_tianti",
            ("features.tianti.application", "features.tianti_settlement.application", "features.tianti_training.application"),
        ),
    }
    errors: list[str] = []
    for feature, (_, application_imports) in package_names.items():
        if isinstance(application_imports, str):
            application_imports = (application_imports,)
        package_path = PACKAGE / "features" / feature / "presentation"
        path = package_path / f"{feature}_commands.py"
        if not path.is_file():
            errors.append(f"missing feature entrypoint: {path.relative_to(ROOT)}")
            continue
        sources: list[str] = []
        imports: set[str] = set()
        source_paths = list(package_path.rglob("*.py"))
        # TaskManager owns the claim facade; presentation only parses messages.
        if feature == "tasks":
            source_paths.append(package_path.parent / "task_data.py")
        if feature == "activity":
            adapter = PACKAGE / "adapters" / "nonebot" / "activity_mutations.py"
            service = package_path.parent / "mutation_command_service.py"
            for candidate, dispatch in (
                (path, "adapters.nonebot.activity_mutations"),
                (adapter, "ActivityMutationCommandService(activity_application)"),
                (service, "self.application.execute"),
            ):
                nodes = ast.walk(ast.parse(candidate.read_text(encoding="utf-8"))) if candidate.is_file() else ()
                if candidate == path:
                    linked = any(isinstance(node, ast.ImportFrom) and node.module == dispatch for node in nodes)
                elif candidate == adapter:
                    linked = any(isinstance(node, ast.Call) and ast.unparse(node) == dispatch for node in nodes)
                else:
                    linked = any(isinstance(node, ast.Call) and ast.unparse(node.func) == dispatch for node in nodes)
                if not linked:
                    errors.append(f"{candidate.relative_to(ROOT)} is missing activity mutation dispatch: {dispatch}")
            source_paths.extend(candidate for candidate in (adapter, service) if candidate.is_file())
        for candidate in source_paths:
            source = candidate.read_text(encoding="utf-8")
            sources.append(source)
            parent = ".".join((PACKAGE.name, *candidate.parent.relative_to(PACKAGE).parts))
            for node in ast.walk(ast.parse(source, filename=str(candidate))):
                if isinstance(node, ast.ImportFrom):
                    name = resolve_name("." * node.level + (node.module or ""), parent) if node.level else node.module or ""
                    imports.add(name.removeprefix(PACKAGE.name + "."))
                    imports.update((name + "." + alias.name).removeprefix(PACKAGE.name + ".") for alias in node.names)
                elif isinstance(node, ast.Import):
                    imports.update(alias.name.removeprefix(PACKAGE.name + ".") for alias in node.names)
        if not imports.intersection(application_imports):
            errors.append(f"{path.relative_to(ROOT)} does not import one of {application_imports}")
        # Lazy factory helpers (``_compensation_application().grant_stone(...)``) are the
        # documented compatibility pattern, so they count as application dispatch too.
        if not re.search(
            r"\b\w*_application(?:\(\))?\.(?:execute|execute_legacy_call|[a-z_]+)\s*\(", "\n".join(sources)
        ):
            errors.append(f"{path.relative_to(ROOT)} does not dispatch mutations through application")

    # No historical simulator package is checked in.  The new simulator
    # feature remains an explicit empty compatibility shell, so there is no
    # legacy entrypoint to inspect here.
    return errors


def check_no_secrets_or_runtime_data_in_git() -> list[str]:
    return check_runtime_files()


def check_refactored_web_templates_modular() -> list[str]:
    """Reject page-level executable scripts in the refactored templates.

    The legacy Jinja templates remain compatibility assets for one release
    cycle; this guard applies only to the new adapter-owned pages.
    """
    errors: list[str] = []
    template_root = PACKAGE / "adapters" / "web" / "templates"
    for path in template_root.rglob("*.html"):
        source = path.read_text(encoding="utf-8")
        for match in re.finditer(r"<script\b([^>]*)>", source, flags=re.IGNORECASE):
            attributes = match.group(1).casefold()
            if "src=" not in attributes and "application/json" not in attributes:
                errors.append(f"{path.relative_to(ROOT)} contains inline executable script")
    return errors


def check_feature_contracts() -> list[str]:
    """Check slice structure and the public user/API documentation contract."""
    errors: list[str] = []
    required = (
        "manifest.py",
        "application.py",
        "repository.py",
        "schemas.py",
        "migrations.py",
        "commands.py",
        "web.py",
        "jobs.py",
    )
    for path in PACKAGE.rglob("tests"):
        if path.is_dir():
            errors.append(f"production test directory must move to root tests: {path.relative_to(ROOT)}")
    for path in PACKAGE.rglob("test_*.py"):
        errors.append(f"production test module must move to root tests: {path.relative_to(ROOT)}")
    headings = (
        "## 用户流程",
        "## 命令与别名",
        "## Web API",
        "## 定时任务",
        "## 配置项",
    )
    for directory in sorted((PACKAGE / "features").iterdir()):
        if not directory.is_dir() or directory.name.startswith("_") or directory.name == "__pycache__":
            continue
        for name in required:
            if not (directory / name).is_file():
                errors.append(f"{directory.relative_to(ROOT)} is missing {name}")
        tests = tuple((ROOT / "tests").glob(f"test_{directory.name}_*.py"))
        if not tests:
            errors.append(f"tests has no test_{directory.name}_*.py for {directory.relative_to(ROOT)}")
        if (directory / "tests").exists():
            errors.append(f"{directory.relative_to(ROOT)}/tests must be centralized in root tests")
        # These owners expose no user command, HTTP API or operator setting.
        if directory.name in {"player_state", "game_events"}:
            continue
        documentation = ROOT / "docs" / "features" / f"{directory.name}.md"
        if not documentation.is_file():
            errors.append(f"missing feature documentation: {documentation.relative_to(ROOT)}")
            continue
        source = documentation.read_text(encoding="utf-8")
        for heading in headings:
            if heading not in source:
                errors.append(f"{documentation.relative_to(ROOT)} is missing {heading}")
    return errors


def check_manifest_documentation() -> list[str]:
    """Ensure every public manifest identifier is named in its feature doc.

    The feature document is the operator-facing contract for a slice.  Checking
    only migration/config names lets command aliases, routes, and jobs silently
    drift from the registry, so all transport and scheduling identifiers are
    required here as well.

    Naming the route is not enough on its own: the operator also reads the
    documented permission level to decide who may call it, so any route or
    command whose doc states a different level than the manifest is an error.
    ``activity_reward`` shipped with ``权限 user`` documented against an
    ``admin`` manifest route because only presence was checked.
    """
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry
    except Exception as exc:
        return [f"manifest documentation check failed: {type(exc).__name__}: {exc}"]
    errors: list[str] = []
    feature_dirs = {path.name for path in (PACKAGE / "features").iterdir() if path.is_dir()}
    for feature in build_registry().features:
        if feature.key not in feature_dirs:
            continue
        documentation = ROOT / "docs" / "features" / f"{feature.key}.md"
        if not documentation.is_file():
            continue
        source = documentation.read_text(encoding="utf-8")
        identifiers: list[str] = []
        for command in feature.commands:
            identifiers.extend((command.name, *command.aliases))
        for route in feature.routes:
            identifiers.extend(f"{method.upper()} {route.path}" for method in route.methods)
        identifiers.extend(job.id for job in feature.jobs)
        identifiers.extend(config.name for config in feature.config)
        for identifier in identifiers:
            if identifier not in source:
                errors.append(f"{documentation.relative_to(ROOT)} does not name {identifier}")
        errors.extend(_documented_permission_drift(documentation, feature))
    return errors


_PERMISSION_TOKEN = re.compile(r"(`?)/api/v1/[^\s`]*`?[^\n]{0,120}?权限(?:为)?\s*`?([a-z]+)`?")
_PERMISSION_ONLY = re.compile(r"权限(?:为)?\s*`?([a-z]+)`?")


def _documented_permission_drift(documentation: Path, feature) -> list[str]:
    """Compare documented route/command permission levels against the manifest.

    Both transports are documented the same way in the feature cards: the
    command or route name, then ``权限 `level```. A documented level that
    contradicts the manifest is reported, because the operator reads the doc to
    decide who may call the entry point.
    """

    source = documentation.read_text(encoding="utf-8")
    expected: dict[str, tuple[str, str]] = {}
    for route in feature.routes:
        expected[route.path] = ("route", route.permission or "")
    for command in feature.commands:
        expected[command.name] = ("command", command.permission or "")
    label = (
        documentation.relative_to(ROOT)
        if documentation.is_relative_to(ROOT)
        else documentation
    )
    errors: list[str] = []
    for line in source.splitlines():
        match = _PERMISSION_TOKEN.search(line)
        documented = match.group(2) if match else ""
        if not documented:
            only = _PERMISSION_ONLY.search(line)
            documented = only.group(1) if only else ""
        if not documented:
            continue
        named = next(
            (name for name in expected if name and name in line),
            "",
        )
        if not named:
            continue
        kind, actual = expected[named]
        if not actual or documented == actual:
            continue
        errors.append(
            f"{label} documents {kind} {named} permission "
            f"{documented!r} but the manifest declares {actual!r}"
        )
    return errors


def check_documented_permission_levels() -> list[str]:
    """Every documented route permission must match the manifest declaration."""

    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry
    except Exception as exc:
        return [f"documented permission check failed: {type(exc).__name__}: {exc}"]
    errors: list[str] = []
    for feature in build_registry().features:
        documentation = ROOT / "docs" / "features" / f"{feature.key}.md"
        if not documentation.is_file() or not feature.routes:
            continue
        errors.extend(_documented_permission_drift(documentation, feature))
    return errors


def check_remote_smoke_contract() -> list[str]:
    path = ROOT / "scripts" / "remote_smoke.sh"
    if not path.is_file():
        return ["scripts/remote_smoke.sh is missing"]
    source = path.read_text(encoding="utf-8")
    required = (
        "REMOTE_PROJECT_DIR",
        "REMOTE_DATA_DIR",
        "REMOTE_STOP_COMMAND",
        "REMOTE_START_COMMAND",
        "REMOTE_WRITE_COMMAND",
        "REMOTE_ROLLBACK_COMMAND",
        "REMOTE_STOP_NEW_COMMAND",
        "health/ready",
        "migrate --dry-run",
        "lmm-server.sh",
    )
    errors = [f"remote smoke script is missing {token}" for token in required if token not in source]

    # The operator hooks are what actually prove the deployment can be isolated,
    # exercised and rolled back.  They must exist, stay executable, and each keep
    # the safety property it is responsible for.
    hooks = ROOT / "scripts" / "remote_smoke_hooks"
    expectations = {
        "ssh_wrapper.sh": ("docker exec",),
        "start.sh": ("</dev/null", "instance.pid"),
        "stop.sh": ("kill", "instance.pid"),
        "rollback.sh": ("restore --backup", "remote-smoke-marker.json", "instance.pid"),
        "run.sh": ("remote_smoke.sh",),
        "provision.sh": ("health/ready",),
    }
    for name, tokens in expectations.items():
        hook = hooks / name
        if not hook.is_file():
            errors.append(f"remote smoke hook is missing: scripts/remote_smoke_hooks/{name}")
            continue
        if not hook.stat().st_mode & 0o111:
            errors.append(f"remote smoke hook is not executable: {name}")
        body = hook.read_text(encoding="utf-8")
        errors.extend(f"{name} is missing {token}" for token in tokens if token not in body)
    return errors


def check_browser_smoke_contract() -> list[str]:
    """Ensure the P6 browser smoke stays a real, two-viewport exercise.

    The Definition of Done requires desktop *and* mobile browser smoke.  A
    script that only loads one viewport, or that no longer asserts the page
    fits its viewport, would silently stop proving that requirement.
    """
    path = ROOT / "scripts" / "browser_smoke.py"
    if not path.is_file():
        return ["scripts/browser_smoke.py is missing"]
    source = path.read_text(encoding="utf-8")
    required = (
        "playwright",
        "1440",
        "390",
        "scrollWidth",
        "innerWidth",
        "screenshot",
        "health/ready",
    )
    return [f"browser smoke script is missing {token}" for token in required if token not in source]


def check_compatibility_gate_contract() -> list[str]:
    """Ensure P7 has an executable evidence gate instead of a prose-only flag."""
    gate = PACKAGE / "compatibility" / "release_gate.py"
    script = ROOT / "scripts" / "check_compatibility_release.py"
    recovery = ROOT / "scripts" / "recovery_smoke.py"
    errors: list[str] = []
    if not gate.is_file():
        errors.append("compatibility release gate is missing")
    else:
        source = gate.read_text(encoding="utf-8")
        for token in ("baseline_hits", "legacy_logs", "historical_migrations", "backup_restore", "backup_manifest_sha256", "completed_release", "RELEASE_RE", "_release_version"):
            if token not in source:
                errors.append(f"compatibility release gate is missing {token}")
    generic_boundary = PACKAGE / "features" / "_legacy_feature.py"
    legacy_jobs = PACKAGE / "compatibility" / "legacy_jobs.py"
    if not generic_boundary.is_file() or "DeprecationWarning" not in generic_boundary.read_text(encoding="utf-8"):
        errors.append("generic legacy feature boundary is missing deprecation telemetry")
    if not legacy_jobs.is_file() or "record_compatibility_hit" not in legacy_jobs.read_text(encoding="utf-8"):
        errors.append("legacy job bridge is missing compatibility hit telemetry")
    if not script.is_file():
        errors.append("scripts/check_compatibility_release.py is missing")
    if not recovery.is_file() or "--evidence" not in recovery.read_text(encoding="utf-8"):
        errors.append("recovery smoke does not emit compatibility evidence")
    return errors


def check_dependency_lock() -> list[str]:
    """Keep the P0 lock installable for both runtime and test tooling.

    ``requirements.lock`` is what CI and the documented baseline install into a
    clean environment.  When it only pinned the runtime packages, ``pytest`` and
    the NoneBot FastAPI driver's ``uvicorn`` were resolved from the network and
    the suite failed on a clean checkout.  This guard keeps those pins explicit
    and sorted so the lock stays reproducible.
    """
    lock = ROOT / "requirements.lock"
    if not lock.is_file():
        return ["requirements.lock is missing"]
    errors: list[str] = []
    entries: list[str] = []
    for raw in lock.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "==" not in line:
            errors.append(f"requirements.lock has an unpinned requirement: {line}")
            continue
        entries.append(line)
    lowered = {entry.split("==", 1)[0].lower() for entry in entries}
    for required in ("pytest", "uvicorn", "nonebot2", "flask"):
        if required not in lowered:
            errors.append(f"requirements.lock is missing {required}")
    ordered = sorted(entries, key=lambda entry: entry.split("==", 1)[0].lower())
    if entries != ordered:
        errors.append("requirements.lock is not sorted by package name")
    return errors


def check_documented_migration_count() -> list[str]:
    """Reject docs that hardcode a stale ``build_migrations()`` count.

    The architecture doc previously claimed a fixed "52 项清单" while the real
    registry had grown to 53 migrations, so readers could not trust the count.
    Any hardcoded total next to ``build_migrations`` must match reality.
    """
    import re

    docs = sorted((ROOT / "docs").rglob("*.md"))
    pattern = re.compile(r"(\d+)\s*项(?:迁移)?(?:dry-run|清单)")
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_migrations

        actual = len(build_migrations())
    except Exception:  # pragma: no cover - surfaced by other checks
        return []
    errors: list[str] = []
    for path in docs:
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        for match in pattern.finditer(text):
            if int(match.group(1)) != actual:
                line = text[: match.start()].count("\n") + 1
                errors.append(
                    f"{path.relative_to(ROOT)}:{line} claims {match.group(1)} migrations "
                    f"but build_migrations() has {actual}"
                )
    return errors


def check_completion_audit_contract() -> list[str]:
    path = ROOT / "scripts" / "refactor_completion_audit.py"
    if not path.is_file():
        return ["scripts/refactor_completion_audit.py is missing"]
    source = path.read_text(encoding="utf-8")
    required = ("P0", "P7", "CompatibilityReleaseGate", "real release-cycle evidence")
    return [f"completion audit is missing {token}" for token in required if token not in source]


def check_refactor_inventory() -> list[str]:
    """Ensure the P0 command/data inventory is present and reproducible."""
    path = ROOT / "tests" / "fixtures" / "refactor_inventory.json"
    if not path.is_file():
        return ["tests/fixtures/refactor_inventory.json is missing"]
    try:
        # The exporter reads live manifests, so a standalone audit run has to
        # initialize the framework before the first plugin import.
        _ensure_nonebot_initialized()
        actual = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(actual, dict) or actual.get("schema") != 1:
            return ["refactor inventory has an unsupported schema"]
        required = {
            "features",
            "commands",
            "routes",
            "jobs",
            "legacy_routes",
            "legacy_jobs",
            "database_tables",
            "json_files",
            "database_files",
        }
        missing = sorted(required - set(actual))
        if missing:
            return [f"refactor inventory is missing sections: {missing}"]
        from scripts.export_refactor_inventory import build_inventory

        expected = build_inventory()
        return [] if actual == expected else ["refactor inventory is stale; run export_refactor_inventory.py"]
    except Exception as exc:
        return [f"refactor inventory check failed: {type(exc).__name__}: {exc}"]


def check_manifest() -> list[str]:
    try:
        _ensure_nonebot_initialized()
        from nonebot_plugin_xiuxian_2.plugin import build_registry

        registry = build_registry()
        registry.validate()
        route_index = registry.route_index()
        # Compare concrete adapter routes against the declared route inventory.
        from nonebot_plugin_xiuxian_2.adapters.web.app import create_app
        from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context

        with tempfile.TemporaryDirectory(prefix="xiuxian-architecture-") as directory:
            app = create_app(context=build_runtime_context(data_dir=directory), registry=registry)
            errors: list[str] = []
            for rule in app.url_map.iter_rules():
                methods = {method for method in rule.methods if method not in {"HEAD", "OPTIONS"}}
                for method in methods:
                    if (rule.rule, method) not in route_index:
                        errors.append(f"undeclared route: {method} {rule.rule}")
            return errors
    except Exception as exc:
        return [f"manifest check failed: {type(exc).__name__}: {exc}"]


def check_runtime_files() -> list[str]:
    errors: list[str] = []
    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, text=True, capture_output=True, check=False).stdout.splitlines()
    forbidden_suffixes = (".db", ".db-wal", ".db-shm", ".sqlite", ".sqlite3")
    for name in tracked:
        if name.endswith(forbidden_suffixes) or Path(name).name in {"config.json", ".env", ".env.prod", ".env.dev"}:
            errors.append(f"runtime data tracked: {name}")
    return errors


def main() -> int:
    # Importing the compatibility package may emit transport diagnostics;
    # keep the machine-readable report on stdout and diagnostics on stderr.
    with redirect_stdout(sys.stderr):
        checks = {
            "core_imports": check_core_imports(),
            "no_top_level_import_cycles": check_no_top_level_import_cycles(),
            "game_storage_no_top_level_features": check_game_storage_no_top_level_features(),
            "feature_compat_imports_frozen": check_feature_compat_imports_frozen(),
            "source_hygiene": check_no_bare_except_or_absolute_package_imports(),
            "exp_integer_store_sql": check_exp_integer_store_sql(),
            "centralized_data_paths": check_data_dir_paths_are_centralized(),
            "framework_import_boundaries": check_framework_import_boundaries(),
            "feature_connections": check_feature_connections(),
            "feature_lifecycle_hooks": check_feature_lifecycle_hooks(),
            "lifecycle_hooks": check_no_lifecycle_hooks_outside_bootstrap(),
            "manifest_routes": check_manifest(),
            "runtime_files": check_runtime_files(),
            "refactored_web_templates": check_refactored_web_templates_modular(),
            "feature_contracts": check_feature_contracts(),
            "manifest_documentation": check_manifest_documentation(),
            "remote_smoke_contract": check_remote_smoke_contract(),
            "browser_smoke_contract": check_browser_smoke_contract(),
            "compatibility_gate_contract": check_compatibility_gate_contract(),
            "completion_audit_contract": check_completion_audit_contract(),
            "dependency_lock": check_dependency_lock(),
            "documented_migration_count": check_documented_migration_count(),
            "refactor_inventory": check_refactor_inventory(),
            "web_permissions": check_all_web_endpoints_have_permission(),
            "manifest_ids": check_manifest_ids_are_unique(),
            "legacy_scheduler_manifest": check_legacy_scheduler_manifest_alignment(),
            "migration_versions": check_migration_versions_are_monotonic(),
            "operation_ids": check_operation_id_on_asset_writes(),
            "migrated_command_inventory": check_migrated_command_inventory(),
            "legacy_command_manifest": check_legacy_command_manifest_alignment(),
            "migrated_command_aliases": check_migrated_command_aliases(),
            "legacy_repository_placeholders": check_legacy_repository_placeholders(),
            "migrated_legacy_entrypoints": check_migrated_legacy_entrypoints(),
        }
    errors = [error for values in checks.values() for error in values]
    print(json.dumps({"ok": not errors, "errors": errors, "checks": checks}, ensure_ascii=False, indent=2))
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())

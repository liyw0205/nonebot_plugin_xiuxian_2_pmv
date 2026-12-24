import ast
import re
from bisect import bisect_left
from functools import lru_cache
from itertools import chain
from pathlib import Path
from typing import Any, Iterator
from unicodedata import normalize
from urllib.parse import quote

from nonebot.log import logger


def generate_command(msg, status=None, command=None, msg2=None):
    """
    根据状态生成不同的命令字符串。

    :param status: 字符串，表示状态，可以是 'start', 'end' 或 None
    :param msg: 字符串，表示消息内容
    :param command: 字符串，表示命令
    :param msg2: 字符串，表示附加消息内容
    :return: 生成的命令字符串
    """
    if status == 'start':
        encoded_command = quote(str(command if command is not None else msg), safe="")
        return f"{msg}](mqqapi://aio/inlinecmd?command={encoded_command}&enter=false&reply=false){msg2}["
    elif status == 'end':
        encoded_command = quote(str(command if command is not None else msg), safe="")
        return f"{msg}](mqqapi://aio/inlinecmd?command={encoded_command}&enter=false&reply=false){msg2}"
    else:
        return f"[{msg}"


def build_md_command_link(text, command=None):
    """生成 QQ 原生 Markdown 蓝字命令链接。"""
    display = str(text) if text is not None else " "
    display = display.replace("[", "").replace("]", "")
    display = display.replace("\r", " ").replace("\n", " ")
    command = str(command if command is not None else text)
    command = quote(command, safe="")
    return f"[{display}](mqqapi://aio/inlinecmd?command={command}&enter=false&reply=false)"


def escape_markdown_text(value: Any) -> str:
    """转义原生 Markdown 文本字段，避免用户内容破坏展示结构。"""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("*", "\\*")
        .replace("_", "\\_")
        .replace("`", "\\`")
        .replace("[", "\\[")
        .replace("]", "\\]")
        .replace("(", "\\(")
        .replace(")", "\\)")
        .replace("#", "\\#")
    )


def strip_md_command_links(msg: str) -> str:
    """原生 Markdown 不可用时，将常见展示语法降级为纯文本。

    图片语法 ``![图1](https://...)`` 降级为「图1 + URL」，避免只剩 alt 文本。
    """
    text = str(msg or " ")
    text = text.replace("\r", "\n")
    # 图片：保留 alt 与直链，便于无 MD 时仍可点开
    def _img_fallback(m: re.Match) -> str:
        alt = (m.group(1) or "").strip() or "图片"
        url = (m.group(2) or "").strip()
        return f"{alt}\n{url}" if url else alt

    text = re.sub(r"!\[([^\]]*)\]\(([^)]+)\)", _img_fallback, text)
    text = re.sub(r"\[([^\]]+)\]\(mqqapi://aio/inlinecmd\?[^)]+\)", r"\1", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)

    lines = []
    in_code = False
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("```"):
            in_code = not in_code
            continue

        line = raw_line.rstrip()
        if not in_code:
            if stripped == "---":
                line = "----------"
            line = re.sub(r"^\s{0,3}#{1,6}\s+", "", line)
            line = re.sub(r"^\s{0,3}>\s?", "  ", line)
            line = re.sub(r"\*\*([^*\n]+)\*\*", r"\1", line)
            line = re.sub(r"__([^_\n]+)__", r"\1", line)
            line = re.sub(r"`([^`\n]+)`", r"\1", line)
        lines.append(line)

    return "\n".join(lines).strip() or " "


_BRACKET_LINE_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<title>【[^】\r\n]+】)(?P<rest>\s*\S.*)$"
)


def enhance_markdown_display(msg: str) -> str:
    """整理 Markdown 引用层级：标题与关键数值正常显示，说明/长正文适度缩小。

    不会往没有引用的普通段落乱加 `>`；代码块内原样保留。关 MD 时仍由
    strip_md_command_links 清理引用符。
    """
    return refine_markdown_quotes(msg)


# 兼容旧名
enhance_markdown_bracket_lines = enhance_markdown_display


_MD_TITLE_RE = re.compile(r"^(?:\*\*[^*\n]{1,28}\*\*|【[^】\n]{1,24}】|#{1,6}\s+.+)$")
_LINK_ROW_RE = re.compile(
    r"^\s*\[[^\]]+\]\([^)]+\)(?:\s*\|\s*\[[^\]]+\]\([^)]+\))*\s*$"
)


def _is_short_value(text: str) -> bool:
    """Whether a quoted value is short/key data that should be normal-sized."""
    t = text.strip()
    if not t:
        return True
    if any(k in t for k in ("请发送", "说明：", "注意：", "提示：")):
        return False
    return len(t) <= 26


def refine_markdown_quotes(msg: str) -> str:
    """Normalize `>` quote usage so font sizes follow semantics, not habit.

    QQ default font is large, so long lists and panel values read better slightly smaller.

    Rules (never touch fenced code blocks):
    1. Headings (`**...**`, `【...】`, `# ...`) and `---` never carry `>`.
    2. Short result cards (<=4 content lines): unquote values so the key result stands out.
    3. Label->value panels (>=3 label/value pairs): labels stay normal, only the first 1-2
       hero values stay normal-sized for emphasis, remaining values are quoted -> "部分缩小".
    4. Long prose/help blocks: heading normal, body quoted -> "标题正常，其余缩小".
    5. Command help lines `- cmd` + `> desc`: leave untouched.
    """
    text = str(msg or "").replace("\r", "\n")
    # Split out fenced code blocks and process only outside segments
    segments: list[tuple[bool, list[str]]] = []
    buf: list[str] = []
    in_code = False
    for line in text.split("\n"):
        if line.strip().startswith("```"):
            segments.append((in_code, buf))
            buf = [line]
            in_code = not in_code
            continue
        buf.append(line)
    segments.append((in_code, buf))

    out_parts: list[str] = []
    for is_code_seg, lines in segments:
        if is_code_seg:
            out_parts.append("\n".join(lines))
            continue

        # Separate trailing pure-link button row(s) so they don't skew line ratios
        non_btn_lines = [l for l in lines if not _LINK_ROW_RE.match(l)]
        btn_lines = [l for l in lines if _LINK_ROW_RE.match(l)]

        # Strip leading empty lines for classification, remember indentation structure
        clean_nonempty = [l.strip() for l in non_btn_lines if l.strip()]
        # Ignore `---` separators in density counting
        body_lines = [l for l in clean_nonempty if l != "---"]
        if not body_lines:
            out_parts.append("\n".join(lines))
            continue

        has_heading = bool(_MD_TITLE_RE.match(body_lines[0]))
        # Command help pattern (- cmd \n > desc): do not touch
        cmd_help_pairs = sum(
            1 for i in range(len(body_lines) - 1)
            if body_lines[i].startswith("- ") and body_lines[i + 1].startswith(">")
        )
        q_count = sum(1 for l in body_lines if l.startswith(">"))
        # Label -> quoted value pairs: non-quoted line followed by `> ` line
        label_value_pairs = sum(
            1 for i in range(len(body_lines) - 1)
            if not body_lines[i].startswith(">") and body_lines[i + 1].startswith("> ")
        )

        # Rule 5: help list pattern -> keep as is (only ensure heading has no >)
        if cmd_help_pairs >= 2:
            processed = []
            for l in non_btn_lines:
                s = l.strip()
                if s.startswith(">") and _MD_TITLE_RE.match(s.lstrip("> ").strip()):
                    processed.append(s.lstrip("> ").strip())
                else:
                    processed.append(l)
            out_parts.append("\n".join(processed + btn_lines))
            continue

        # Count effective body lines excluding heading, `---` and trailing link rows
        eff_body = [l for l in body_lines if not _MD_TITLE_RE.match(l) and l != "---"]
        if len(eff_body) <= 4:
            # Rule 2: short result card -> unquote non-heading lines
            processed = []
            for l in non_btn_lines:
                s = l.strip()
                if s.startswith(">") and not _LINK_ROW_RE.match(s):
                    content = s.lstrip("> ").strip()
                    processed.append(content if content else l)
                elif s.startswith(">") and _MD_TITLE_RE.match(s.lstrip("> ").strip()):
                    processed.append(s.lstrip("> ").strip())
                else:
                    processed.append(l)
            out_parts.append("\n".join(processed + btn_lines))
            continue

        # Rule 3: label/value panel -> partial quote:
        # Top 1-2 hero values normal-sized for emphasis, remaining values quoted (smaller & compact).
        if label_value_pairs >= 3:
            # Identify positions of label->value blocks in non_btn_lines
            pair_indices: list[int] = []
            for idx, l in enumerate(non_btn_lines):
                if not l.strip().startswith(">") and not _MD_TITLE_RE.match(l.strip()) and l.strip() != "---":
                    if idx + 1 < len(non_btn_lines) and non_btn_lines[idx + 1].strip().startswith("> "):
                        pair_indices.append(idx + 1)
            # Keep up to first 2 non-empty short values normal-sized as visual anchors; quote the rest
            hero_count = 0
            processed = []
            for i, l in enumerate(non_btn_lines):
                s = l.strip()
                if s.startswith(">"):
                    content = s.lstrip("> ").strip()
                    if not content or content == "---":
                        processed.append(l)
                    elif _MD_TITLE_RE.match(content):
                        processed.append(content)
                    elif content.startswith("http") or _LINK_ROW_RE.match(s):
                        processed.append(l)
                    elif i in pair_indices and hero_count < 2 and len(content) <= 24:
                        hero_count += 1
                        processed.append(content)
                    else:
                        processed.append("> " + content)
                else:
                    processed.append(l)
            out_parts.append("\n".join(processed + btn_lines))
            continue

        # Rule 4 / default: preserve majority-quoted long blocks, just unquote heading
        processed = []
        for l in non_btn_lines:
            s = l.strip()
            if s.startswith(">"):
                content = s.lstrip("> ").strip()
                if _MD_TITLE_RE.match(content) or content == "---":
                    processed.append(content)
                else:
                    processed.append(l)
            else:
                processed.append(l)
        out_parts.append("\n".join(processed + btn_lines))

    joined = "\n".join(out_parts)
    return joined.replace("\n", "\r") if "\r" in str(msg or "") else joined


def warmup_help_command_cache() -> int:
    """启动预热：扫描命令表，避免首次帮助极慢。"""
    commands = _get_known_help_commands()
    return len(commands)


_EXTRA_HELP_COMMANDS = {
    "灵庄帮助", "灵庄存灵石", "灵庄取灵石", "灵庄升级会员", "灵庄信息", "灵庄结算",
    "悬赏令帮助", "悬赏令查看", "悬赏令刷新", "悬赏令确认刷新", "悬赏令接取",
    "悬赏令结算", "悬赏令确认结算", "悬赏令终止", "悬赏令重置",
    "我的赠送流水",
}


def _const_str(node) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value.strip()
    return None


def _collect_str_constants(node) -> set[str]:
    values = set()
    if isinstance(node, (ast.Set, ast.List, ast.Tuple)):
        for item in node.elts:
            value = _const_str(item)
            if value:
                values.add(value)
    else:
        value = _const_str(node)
        if value:
            values.add(value)
    return values


def _help_command_calls(tree: ast.AST, lines: list[int]) -> Iterator[ast.Call]:
    pending = [tree]
    while pending:
        node = pending.pop()
        start, end = getattr(node, "lineno", None), getattr(node, "end_lineno", None)
        if start is not None and end is not None:
            decorators = getattr(node, "decorator_list", ())
            if decorators:
                start = min(start, decorators[0].lineno)
            index = bisect_left(lines, start)
            if index == len(lines) or lines[index] > end:
                continue
        if isinstance(node, ast.Call):
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name == "on_command":
                yield node
        pending.extend(ast.iter_child_nodes(node))


@lru_cache(maxsize=1)
def _get_known_help_commands() -> frozenset[str]:
    """收集项目里真实注册过或明确作为按钮发送的命令。"""
    from ...bootstrap.entrypoints import ADAPTER_COMMAND_FEATURES

    commands = set(_EXTRA_HELP_COMMANDS)
    root = Path(__file__).resolve().parents[2]
    sources = chain(
        root.glob("features/*/presentation/**/*.py"),
        (root / "adapters" / "nonebot" / "commands.py",),
        (root / "adapters" / "nonebot" / f"{name}.py" for name in ADAPTER_COMMAND_FEATURES),
    )
    for py_file in sources:
        if "__pycache__" in py_file.parts:
            continue
        try:
            source = py_file.read_text(encoding="utf-8")
            # Python normalizes identifiers; line filtering only prunes unrelated AST branches.
            lines = [number for number, line in enumerate(normalize("NFKC", source).split("\n"), 1)
                     if "on_command" in line]
            if not lines:
                continue
            tree = ast.parse(source, filename=str(py_file))
        except Exception as e:
            logger.warning(f"收集帮助命令失败: {py_file}: {e}")
            continue

        for node in _help_command_calls(tree, lines):
            if node.args:
                commands.update(_collect_str_constants(node.args[0]))
                for kw in node.keywords:
                    if kw.arg == "aliases":
                        commands.update(_collect_str_constants(kw.value))

    return frozenset(cmd.strip() for cmd in commands if cmd and cmd.strip() and cmd.strip() != " ")


def _looks_like_help_command(text: str) -> bool:
    text = str(text or "").strip()
    if not text:
        return False
    if any(ch in text for ch in "。！？；;"):
        return False
    heading_text = text.strip("：:")
    if heading_text in {
        "基础功能", "成长功能", "分解功能", "基础指令", "用户命令", "管理员命令",
        "管理操作", "道纹详情", "战斗机制", "查看信息", "核心功能", "使用示例",
        "规则说明", "温馨提示", "系统规则", "资源管理", "境界管理", "系统管理",
        "交易管理", "功能管理", "广播管理", "其他信息",
    }:
        return False
    if any(word in text for word in ("指令", "说明", "小贴士", "注意", "规则", "系统", "列表：", "如下", "示例", "例如", "格式", "可用", "支持", "安全")):
        return False
    cleaned = re.sub(r"[\s\[\]【】()（）<>《》]", "", text)
    cleaned = re.sub(r"[^\w\u4e00-\u9fff]", "", cleaned)
    return 1 < len(cleaned) <= 18


def _command_candidates_from_help_text(text: str) -> list[str]:
    command = str(text or "").strip()
    command = command.strip("[]【】<>《》")
    candidates = [command]
    no_param = re.sub(r"\s*[\[【<（(].*$", "", command).strip()
    if no_param:
        candidates.append(no_param)
    no_plus = re.sub(r"\s*[+＋].*$", "", no_param or command).strip()
    if no_plus:
        candidates.append(no_plus)

    result = []
    for item in candidates:
        if item and item not in result:
            result.append(item)
    return result


def _match_known_help_command(text: str, known_commands: set[str] | frozenset[str]) -> str | None:
    for command in _command_candidates_from_help_text(text):
        if command in known_commands:
            return command
    return None


def _link_single_help_command(text: str, known_commands: set[str] | frozenset[str]) -> str:
    leading = text[:len(text) - len(text.lstrip())]
    trailing = text[len(text.rstrip()):]
    core = text.strip()
    if not _looks_like_help_command(core):
        return text

    command = _match_known_help_command(core, known_commands)
    if not command:
        return text

    normalized = core.strip("[]【】<>《》")
    if normalized.startswith(command):
        suffix = normalized[len(command):].replace("[", "【").replace("]", "】")
        linked = f"{build_md_command_link(command, command)}{suffix}"
    else:
        linked = build_md_command_link(command, command)
    return f"{leading}{linked}{trailing}"


def _link_help_command_part(text: str, known_commands: set[str] | frozenset[str]) -> str:
    parts = re.split(r"(\s*(?:/|\||、|或)\s*)", text)
    linked_parts = []
    for part in parts:
        if part.strip() in {"/", "|", "、", "或"}:
            linked_parts.append(part)
            continue
        if not part.strip():
            linked_parts.append(part)
            continue
        linked_parts.append(_link_single_help_command(part, known_commands))
    return "".join(linked_parts)


def build_help_native_markdown(
    msg: str,
    buttons: list[tuple[str, str]] | None = None,
    append_buttons: bool = True,
) -> str:
    """将普通帮助文本转换为带蓝字命令的原生 Markdown 文本。"""
    text = str(msg or " ")
    known_commands = set(_get_known_help_commands())
    known_commands.update(str(command).strip() for _, command in buttons or [] if command)
    if "mqqapi://aio/inlinecmd" in text:
        md_text = text
    else:
        lines = []
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith(("【", "※", "---", "***", ">")):
                lines.append(line)
                continue

            match = re.match(r"^(\s*(?:[-*•→·]|[0-9]+[.、)]|[一二三四五六七八九十]+[.、])\s*)?(.*)$", line)
            prefix = match.group(1) or ""
            body = match.group(2) if match else line
            if not body.strip():
                lines.append(line)
                continue

            desc_match = re.match(r"^(.+?)(\s+-\s+|：|:\s*)(.*)$", body)
            if desc_match:
                command_part, separator, desc = desc_match.groups()
                if desc.strip():
                    if command_part.strip() in {"发送", "命令", "指令", "例如", "示例", "格式", "用法"}:
                        lines.append(f"{prefix}{command_part}{separator}{_link_help_command_part(desc, known_commands)}")
                    else:
                        lines.append(f"{prefix}{_link_help_command_part(command_part, known_commands)}{separator}{desc}")
                else:
                    lines.append(line)
                continue

            if prefix or re.search(r"\s*(?:/|\||、|或)\s*", body):
                lines.append(f"{prefix}{_link_help_command_part(body, known_commands)}")
            else:
                lines.append(line)
        md_text = "\n".join(lines)

    if append_buttons:
        button_links = []
        for label, command in buttons or []:
            if label and command:
                button_links.append(build_md_command_link(label, command))
        if button_links:
            md_text = f"{md_text.rstrip()}\n\n---\n" + " | ".join(button_links)
    # 帮助条目统一展示优化
    return enhance_markdown_display(md_text)

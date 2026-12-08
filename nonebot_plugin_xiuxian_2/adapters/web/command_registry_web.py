from nonebot.log import logger

from .core import (
    api_error,
    api_success,
    app,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

from ...features.admin.command_control_application import AdminCommandControlApplication
from ...core.command_categories import CATEGORY_LABELS, group_command_rows as _command_list_groups


@app.route("/command_registry")
def command_registry():
    if "admin_id" not in session:
        return redirect(url_for("login"))

    q = (request.args.get("q") or "").strip()
    only_disabled = request.args.get("only_disabled") in ("1", "true", "yes")
    application = AdminCommandControlApplication()
    categories = _command_list_groups(application.collect_command_list_rows())
    category_order = {key: index for index, key in enumerate(CATEGORY_LABELS)}
    categories.sort(key=lambda group: category_order.get(group["category"], len(category_order)))
    category = (request.args.get("category") or "").strip()
    rows = application.collect_command_list_rows(q, only_disabled=only_disabled)
    matched_groups = _command_list_groups(rows)
    matched_by_category = {group["category"]: group for group in matched_groups}
    groups = [matched_by_category.get(group["category"], {
        "category": group["category"], "label": group["label"],
        "commands": [], "total": 0, "disabled_count": 0,
    }) for group in categories]
    if category not in {group["category"] for group in groups}:
        category = ""
    active_category = category or next(
        (group["category"] for group in groups if group["total"]),
        groups[0]["category"] if groups else "",
    )
    total = len(rows)
    disabled_n = sum(1 for _, _, s in rows if s == "禁用")

    return render_template(
        "command_registry.html",
        groups=groups,
        active_category=active_category,
        filters={"q": q, "category": category, "only_disabled": only_disabled},
        stats={"total": total, "disabled": disabled_n, "categories": len(matched_groups)},
    )


def _set_explicit_commands(names, disabled):
    try:
        changed, errors = AdminCommandControlApplication().set_commands_disabled(names, disabled=disabled)
    except Exception as exc:
        logger.opt(exception=exc).error("command registry persistence failed")
        return api_error("指令状态无法读取或保存，请检查服务日志", status=500)
    if errors:
        return api_error("；".join(errors), status=400, errors=errors)
    return api_success(names=changed, disabled=disabled, count=len(changed))


@app.route("/api/command_registry/toggle", methods=["POST"])
def api_command_registry_toggle():
    if "admin_id" not in session:
        return api_error("未登录", status=401)

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return api_error("JSON 必须是对象", status=400)
    if set(data) - {"name", "enabled", "disabled"}:
        return api_error("不支持的参数", status=400)
    if not isinstance(data.get("name"), str) or not data["name"].strip():
        return api_error("指令名必须是非空字符串", status=400)
    flags = [key for key in ("enabled", "disabled") if key in data]
    if len(flags) != 1:
        return api_error("请指定 enabled 或 disabled 中的一项", status=400)
    flag = flags[0]
    if not isinstance(data[flag], bool):
        return api_error(flag + " 必须是布尔值", status=400)
    disabled = data[flag] if flag == "disabled" else not data[flag]
    return _set_explicit_commands([data["name"].strip()], disabled)


@app.route("/api/command_registry/bulk_toggle", methods=["POST"])
def api_command_registry_bulk_toggle():
    if "admin_id" not in session:
        return api_error("未登录", status=401)

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return api_error("JSON 必须是对象", status=400)
    if set(data) - {"names", "disabled"}:
        return api_error("批量操作仅接受具体 names 列表和 disabled", status=400)
    names = data.get("names")
    if not isinstance(names, list) or not names or any(not isinstance(name, str) or not name.strip() for name in names):
        return api_error("指令名列表必须为非空字符串数组", status=400)
    if not isinstance(data.get("disabled"), bool):
        return api_error("disabled 必须是布尔值", status=400)
    return _set_explicit_commands(names, data["disabled"])

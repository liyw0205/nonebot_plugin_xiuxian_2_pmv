"""Render the panel shell once and return content-only navigation responses."""

from flask import current_app, render_template as flask_render_template, request


def render_template(template, **context):
    fragment = template != "login.html" and request.method == "GET" and (
        context.get("panel_fragment") or request.headers.get("X-Xiuxian-Fragment") == "1"
    )
    context["panel_fragment"] = bool(fragment)
    context["panel_fresh"] = request.headers.get("X-Xiuxian-Fresh") == "1"
    content = flask_render_template(template, **context)
    if not fragment:
        return content

    from .core import get_csrf_token

    body_class = "app-shell"
    if request.endpoint == "messages_page":
        body_class += " messages-layout"
    response = current_app.response_class(
        current_app.json.dumps({
            "success": True, "title": "修仙管理面板", "bodyClass": body_class,
            "content": content, "csrfToken": get_csrf_token(),
        }, ensure_ascii=False),
        mimetype="application/json",
    )
    response.headers["Cache-Control"] = "private, no-store"
    response.vary.add("X-Xiuxian-Fragment")
    return response

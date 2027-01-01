import base64
import time
from pathlib import Path
from urllib.parse import quote

from .core import (
    Response,
    runtime_clock,
    XiuConfig,
    abort,
    app,
    ast,
    build_web_message_segment,
    datetime,
    extract_result_message_id,
    get_bot_by_adapter,
    get_bot_id,
    get_bots,
    get_driver,
    get_message_db_connection,
    get_qq_reply_valid_seconds,
    is_message_within_seconds,
    is_ob11_adapter_name,
    json,
    jsonify,
    logger,
    re,
    record_web_send_message,
    redirect,
    render_template,
    request,
    run_async,
    save_uploaded_media,
    send_file,
    session,
    url_for,
)
from ..nonebot.broadcast import format_broadcast_status, start_broadcast
from ...infrastructure.messaging.delivery_exports import delivery_service
from ...infrastructure.http.proxy import http_client
from ...features.admin.config_application import AdminConfigApplication
from ...features.logs.history_repository import (
    MessageHistoryRepository,
    _canonical_private_target,
)
from ...features.logs.message_recall_application import MessageRecallApplication
from ...features.logs.message_recall_repository import MessageRecallRepository
from ...features.logs.message_reply_repository import MessageReplyRepository
from ...features.messages import WebMessageSendApplication
from .media_proxy import (
    MediaProxyTooLarge,
    download_media_bytes,
    is_allowed_media_proxy_url,
)
from ...paths import get_paths
from .markdown_preview import render_markdown_preview
from ...features.stickers.runtime import sticker_application


def _parse_message_config_int(data, key: str, minimum: int, maximum: int) -> int:
    try:
        return min(maximum, max(minimum, int(data.get(key))))
    except Exception:
        raise ValueError(f"{key} 必须是 {minimum} 到 {maximum} 的整数")


def _message_history_repository() -> MessageHistoryRepository:
    return MessageHistoryRepository(get_paths().message_db)


def _bound_alias_session_rows(rows: list[dict]) -> list[dict]:
    """Merge private sessions belonging to the same QQ binding by canonical active_user_id."""
    merged: dict[tuple[str, str, str], dict] = {}
    order: list[tuple[str, str, str]] = []
    for row in rows:
        scene = str(row.get("scene") or "")
        if scene not in ("private", "channel_private"):
            order.append((str(row.get("adapter") or ""), scene, str(row.get("target_id") or "")))
            merged[order[-1]] = row
            continue
        raw_target = str(row.get("target_id") or "").strip()
        bot_id = str(row.get("bot_id") or "").strip()
        canonical = _canonical_private_target(raw_target, bot_id=bot_id)
        key = (str(row.get("adapter") or ""), scene, canonical)
        if key not in merged:
            item = dict(row)
            item["target_id"] = canonical
            merged[key] = item
            order.append(key)
        else:
            existing = merged[key]
            if int(row.get("last_row_id") or 0) > int(existing.get("last_row_id") or 0):
                last_row_id = existing.get("last_row_id")
                existing.update(row)
                existing["target_id"] = canonical
                existing["last_row_id"] = row.get("last_row_id")
    return [merged[k] for k in order]


def _message_reply_repository() -> MessageReplyRepository:
    return MessageReplyRepository(get_paths().message_db, now=runtime_clock.now)


def _save_persistent_web_media(media_input, media_type: str) -> str:
    """Persist an uploaded Web media file into data/cache/message_media by SHA-256 for permanent chat history display."""
    import hashlib
    src = Path(str(media_input))
    if not src.is_file():
        return ""
    digest = hashlib.sha256(src.read_bytes()).hexdigest()[:20]
    suffix = src.suffix.lower() if src.suffix else ""
    if not suffix and isinstance(media_type, str):
        suffix = {"image": ".jpg", "audio": ".mp3", "video": ".mp4"}.get(media_type, ".bin")
    target_dir = Path(str(get_paths().cache)) / "message_media"
    target_dir.mkdir(parents=True, exist_ok=True)
    dest = target_dir / f"{digest}{suffix}"
    if not dest.exists():
        import shutil
        shutil.copy2(src, dest)
    return f"/api/messages/uploaded_media/{dest.name}"


def _message_send_application() -> WebMessageSendApplication:
    return WebMessageSendApplication(
        bot_resolver=get_bot_by_adapter,
        bot_id_resolver=get_bot_id,
        is_ob11_adapter=is_ob11_adapter_name,
        message_builder=build_web_message_segment,
        reply_repository_factory=lambda: _message_reply_repository(),
        sticker_application=sticker_application,
        upload_saver=save_uploaded_media,
        persistent_media_saver=_save_persistent_web_media,
        transport=delivery_service,
        message_id_extractor=extract_result_message_id,
        web_send_recorder=record_web_send_message,
        logger=logger,
    )


def _admin_config_application() -> AdminConfigApplication:
    return AdminConfigApplication()


def _prepare_message_rows(rows: list[dict], conn=None) -> list[dict]:
    rows = fill_private_username_from_group(rows, conn=conn)
    rows = fill_message_display_profiles(rows)

    mention_ids = set()

    # Enrich send rows quoting a player message: match by reference_id to the recv row's own msg_idx.
    for r in rows:
        raw_for_ref = str(r.get("content") or "")
        m_ref = re.search(r"<reference:([^>]+)>", raw_for_ref)
        r["has_reference_token"] = bool(m_ref)
        if m_ref and not r.get("reference_id"):
            r["reference_id"] = m_ref.group(1)
    # recv 行的 reference_id 是“本条可被引用”的官方 token，不代表引用了别人；
    # 只有面板/主动发送的 send 行才用它反查被引用的玩家消息。
    ref_lookup_ids = {
        str(r.get("reference_id") or "") for r in rows
        if r.get("direction") == "send" and r.get("reference_id") and not r.get("quote_content")
    }
    owns_quote_conn = False
    if ref_lookup_ids and conn is None:
        try:
            conn = get_message_db_connection()
            owns_quote_conn = True
        except Exception:
            conn = None
    if ref_lookup_ids and conn is not None:
        try:
            placeholders = ",".join("?" for _ in ref_lookup_ids)
            cur = conn.cursor()
            cur.execute(
                f"SELECT reference_id, username, content FROM messages "
                f"WHERE direction='recv' AND reference_id IN ({placeholders}) ORDER BY id DESC",
                tuple(ref_lookup_ids),
            )
            ref_quotes = {}
            for qr in cur.fetchall():
                ref_id = str(qr["reference_id"] or "")
                if ref_id and ref_id not in ref_quotes:
                    ref_quotes[ref_id] = (str(qr["content"] or "")[:500], str(qr["username"] or ""))
            for r in rows:
                if r.get("direction") != "send":
                    continue
                if not r.get("quote_content") and not r.get("quote_user"):
                    hit = ref_quotes.get(str(r.get("reference_id") or ""))
                    if hit:
                        r["quote_content"], r["quote_user"] = hit
        except Exception:
            pass
        finally:
            if owns_quote_conn:
                try:
                    conn.close()
                except Exception:
                    pass

    for r in rows:
        raw_content = r.get("content") or ""
        display_content, content_format = extract_markdown_content_from_repr(raw_content)
        display_content = normalize_message_display_content(display_content)

        r["display_content"] = display_content
        r["content_format"] = content_format
        mention_ids.update(extract_mention_user_ids_from_text(display_content))
        r["can_revoke"] = bool(
            r.get("direction") == "send"
            and r.get("message_id")
        )

        # msg_id 回复窗口和 reference_id 引用回复是两种能力，前端分别展示。
        r["can_reply"] = False
        r["can_reply_msg_id"] = False
        r["can_quote_reference"] = False
        r["can_quote"] = False
        r["reply_expired"] = True
        r["reply_count_limited"] = False

        if r.get("adapter") == "QQ" and r.get("direction") == "recv":
            scene = r.get("scene", "")
            message_id = str(r.get("message_id") or "")
            reference_id = str(r.get("reference_id") or "")
            valid_seconds = get_qq_reply_valid_seconds(r.get("scene", ""))
            can_time = is_message_within_seconds(r.get("created_at", ""), valid_seconds)
            can_count = int(r.get("reply_used_count") or 0) < 5
            can_reply_msg_id = bool(message_id and can_time and can_count)
            can_quote_reference = bool(reference_id or (scene in ("channel_group", "channel_private") and message_id))

            r["can_reply_msg_id"] = can_reply_msg_id
            r["can_quote_reference"] = can_quote_reference
            r["can_quote"] = bool(can_reply_msg_id or can_quote_reference)
            r["can_reply"] = r["can_quote"]
            r["reply_expired"] = not can_time
            r["reply_count_limited"] = not can_count

    for r in rows:
        group_title = r.get("group_name") or r.get("group_id") or ""
        user_title = r.get("username") or r.get("nickname") or r.get("user_id") or ""

        r["group_avatar_text"] = group_title[:1] if group_title else "群"
        r["user_avatar_text"] = user_title[:1] if user_title else "人"

    mention_name_map = get_latest_human_names_by_user_ids(conn, mention_ids)
    for r in rows:
        ids = extract_mention_user_ids_from_text(r.get("display_content") or "")
        r["mention_names"] = {
            user_id: mention_name_map[user_id]
            for user_id in ids
            if mention_name_map.get(user_id)
        }

    return rows


GROUP_PROFILE_TTL_OK_SECONDS = 24 * 3600
GROUP_PROFILE_TTL_FAIL_SECONDS = 300
GROUP_PROFILE_REFRESH_LIMIT_PER_REQUEST = 2
_group_profile_cache: dict[str, tuple[float, str]] = {}


def _lookup_group_names(group_openids: list[str]) -> dict[str, str]:
    """用官方群基本信息接口反查群名（白名单能力）。

    成功缓存 24 小时、失败缓存 5 分钟；单次面板请求最多反查 2 个群，
    避免阻塞消息轮询。返回 {group_openid: 群名}，仅包含已知名称。
    """
    now = time.time()
    names: dict[str, str] = {}
    pending: list[str] = []
    seen: set[str] = set()
    for gid in group_openids:
        if gid in seen:
            continue
        seen.add(gid)
        cached = _group_profile_cache.get(gid)
        if cached is not None and cached[0] > now:
            if cached[1]:
                names[gid] = cached[1]
        else:
            pending.append(gid)
    if not pending:
        return names

    bot = get_bot_by_adapter("QQ")
    if bot is None or not hasattr(bot, "get_group_info"):
        return names

    for gid in pending[:GROUP_PROFILE_REFRESH_LIMIT_PER_REQUEST]:
        name = ""
        try:
            info = run_async(bot.get_group_info(group_openid=gid))
            name = str(getattr(info, "group_name", "") or "").strip()
        except Exception:
            name = ""
        expires_at = time.time() + (GROUP_PROFILE_TTL_OK_SECONDS if name else GROUP_PROFILE_TTL_FAIL_SECONDS)
        _group_profile_cache[gid] = (expires_at, name)
        if name:
            names[gid] = name
    return names


def _prepare_session_rows(rows: list[dict], conn=None) -> list[dict]:
    group_names = _lookup_group_names([
        str(r.get("target_id") or "").strip()
        for r in rows
        if str(r.get("scene") or "") in ("group", "channel_group")
        and str(r.get("target_id") or "").strip()
    ])
    lookup_ids = {
        str(row.get("target_id") or "").strip()
        for row in rows
        if row.get("scene") in ("private", "channel_private")
        and str(row.get("target_id") or "").strip()
    }
    for row in rows:
        raw_content = row.get("last_content") or ""
        display_content, _ = extract_markdown_content_from_repr(raw_content)
        lookup_ids.update(
            extract_mention_user_ids_from_text(normalize_message_display_content(display_content))
        )
    human_names = get_latest_human_names_by_user_ids(conn, lookup_ids) if conn is not None else {}
    for row in rows:
        if row.get("scene") not in ("private", "channel_private"):
            continue
        target_id = str(row.get("target_id") or "").strip()
        human_name = human_names.get(target_id, "")
        if human_name:
            if is_placeholder_user_name(row.get("title"), target_id):
                row["title"] = human_name
            if is_placeholder_user_name(row.get("username"), target_id):
                row["username"] = human_name
            if is_placeholder_user_name(row.get("nickname"), target_id):
                row["nickname"] = human_name

    rows = fill_session_display_profiles(rows, human_names=human_names)

    full_groups: set[str] = set()
    remarks: dict[str, str] = {}
    pinned_keys: set[str] = set()
    try:
        preferences = _admin_config_application().get_message_session_preferences()
        full_groups = set(preferences["full_message_groups"])
        remarks = dict(preferences["group_remarks"])
        pinned_keys = set(preferences["pinned_sessions"])
    except Exception:
        full_groups = set()
        remarks = {}
        pinned_keys = set()

    for r in rows:
        # 修复私聊标题显示成 Bot 的问题
        if r.get("scene") in ("private", "channel_private"):
            title = str(r.get("title") or "").strip()
            if not title or title.lower() == "bot":
                r["title"] = str(r.get("target_id") or "未知会话")

        target_id = str(r.get("target_id") or "").strip()
        scene = str(r.get("scene") or "").strip()
        is_group_scene = scene in ("group", "channel_group")
        r["is_full_message"] = bool(is_group_scene and target_id and target_id in full_groups)
        remark = remarks.get(target_id, "") if is_group_scene else ""
        r["group_remark"] = remark
        if is_group_scene and remark:
            # 显示备注，原始 title 保留
            r["raw_title"] = r.get("title") or target_id
            r["title"] = remark
        elif is_group_scene and group_names.get(target_id):
            # 官方群信息接口反查到的群名，优先于加密的 group_openid
            r["raw_title"] = r.get("title") or target_id
            r["title"] = group_names[target_id]
        pin_key = f"{scene}:{target_id}"
        r["is_pinned"] = bool(pin_key in pinned_keys)
        r["pin_key"] = pin_key

        preview_source = {
            "scene": r.get("scene"),
            "direction": r.get("direction"),
            "content": r.get("last_content"),
            "username": r.get("username"),
            "nickname": r.get("nickname"),
            "user_id": r.get("user_id"),
        }
        r["last_preview"] = build_session_preview(preview_source, mention_names=human_names)

        title = r.get("title") or r.get("target_id") or ""
        r["avatar_text"] = str(title)[:1] if title else "?"

    return rows


@app.route('/messages')
def messages_page():
    if 'admin_id' not in session:
        return redirect(url_for('login'))
    return render_template('messages.html')


@app.route('/api/messages/group_remark', methods=['POST'])
def api_messages_group_remark():
    """群备注：长按/右键会话标题时设置，解决长 openid 显示难看。"""
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        data = request.get_json(silent=True) or {}
        group_id = str(data.get("group_id") or data.get("target_id") or "").strip()
        remark = str(data.get("remark") or "").strip()
        config = _admin_config_application()
        ok, msg = config.set_group_remark(group_id, remark)
        return jsonify({
            "success": bool(ok),
            "message": msg,
            "group_id": group_id,
            "remark": config.get_group_remark(group_id) if ok else remark,
        })
    except Exception as e:
        return jsonify({"success": False, "error": f"设置群备注失败: {e}"})


@app.route('/api/messages/session_pin', methods=['POST'])
def api_messages_session_pin():
    """会话置顶/取消置顶。"""
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        data = request.get_json(silent=True) or {}
        scene = str(data.get("scene") or "").strip()
        target_id = str(data.get("target_id") or data.get("group_id") or "").strip()
        config = _admin_config_application()
        if "pinned" in data:
            pinned = bool(data.get("pinned"))
        else:
            # 未传则切换
            pinned = not config.is_session_pinned(scene, target_id)
        ok, msg = config.set_session_pinned(scene, target_id, pinned)
        return jsonify({
            "success": bool(ok),
            "message": msg,
            "scene": scene,
            "target_id": target_id,
            "is_pinned": config.is_session_pinned(scene, target_id),
        })
    except Exception as e:
        return jsonify({"success": False, "error": f"设置置顶失败: {e}"})


@app.route('/api/messages/config', methods=['GET'])
def api_messages_config():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    config = _admin_config_application()
    return jsonify({
        "success": True,
        "config": config.get_message_db_config(),
        "record_enabled": config.is_message_record_enabled(),
    })

@app.route('/api/messages/config', methods=['POST'])
def api_messages_config_save():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        data = request.get_json(silent=True) or {}
        config = {
            "message_db_max_size_mb": _parse_message_config_int(data, "message_db_max_size_mb", 0, 10000),
            "message_group_keep_days": _parse_message_config_int(data, "message_group_keep_days", 0, 36500),
            "message_private_keep_days": _parse_message_config_int(data, "message_private_keep_days", 0, 36500),
        }
        owner = _admin_config_application()
        config = owner.update_message_db_config(config)
        return jsonify({
            "success": True,
            "config": config,
            "record_enabled": owner.is_message_record_enabled(),
        })
    except ValueError as e:
        return jsonify({"success": False, "error": str(e)})
    except Exception as e:
        return jsonify({"success": False, "error": f"保存消息配置失败: {e}"})

@app.route('/api/messages/list')
def api_messages_list():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        args = request.args
        scene = args.get("scene", "ALL").strip()
        direction = args.get("direction", "ALL").strip()
        keyword = args.get("keyword", "").strip()
        group_id = args.get("group_id", "").strip()
        user_id = args.get("user_id", "").strip()
        adapter = args.get("adapter", "").strip()
        start = args.get("start", "").strip()
        end = args.get("end", "").strip()
        date = args.get("date", "").strip()
        page = max(1, int(request.args.get("page", 1)))
        page_size = min(max(int(request.args.get("page_size", 50)), 10), 300)
        include_total = str(request.args.get("include_total", "1")).strip().lower() not in ("0", "false", "no")
        bot_id = args.get("bot_id", "").strip()
        result = _message_history_repository().list_messages(
            scene=scene,
            direction=direction,
            keyword=keyword,
            group_id=group_id,
            user_id=user_id,
            adapter=adapter,
            start=start,
            end=end,
            date=date,
            page=page,
            page_size=page_size,
            include_total=include_total,
            presenter=_prepare_message_rows,
            merge_bound_aliases=True,
            bot_id=bot_id,
        )
        return jsonify(result)

    except Exception as e:
        return jsonify({"success": False, "error": f"获取消息列表失败: {e}"})

@app.route('/api/messages/dates')
def api_messages_dates():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        scene = request.args.get("scene", "").strip()
        adapter = request.args.get("adapter", "").strip()
        target_id = request.args.get("target_id", "").strip()
        include_counts = str(request.args.get("include_counts", "1")).strip().lower() not in ("0", "false", "no")
        bot_id = request.args.get("bot_id", "").strip()
        result = _message_history_repository().dates(
            scene=scene,
            target_id=target_id,
            adapter=adapter,
            include_counts=include_counts,
            merge_bound_aliases=True,
            bot_id=bot_id,
        )
        today = runtime_clock.now().strftime("%Y-%m-%d")
        for row in result.get("rows", []):
            if row.get("date") == today:
                row["label"] = "今天"
            else:
                try:
                    row["label"] = datetime.strptime(row["date"], "%Y-%m-%d").strftime("%m月%d日")
                except Exception:
                    pass
        return jsonify(result)

    except Exception as e:
        return jsonify({"success": False, "error": f"获取日期失败: {e}"})

@app.route('/api/messages/sessions')
def api_messages_sessions():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        scene = request.args.get("scene", "group").strip()
        result = _message_history_repository().sessions(
            scene=scene,
            adapter=request.args.get("adapter", "").strip(),
            presenter=_prepare_session_rows,
        )
        if scene in ("private", "channel_private") and isinstance(result.get("rows"), list):
            result["rows"] = _bound_alias_session_rows(result["rows"])
        return jsonify(result)

    except Exception as e:
        return jsonify({"success": False, "error": f"获取会话失败: {e}"})


@app.route('/api/messages/sessions_since')
def api_messages_sessions_since():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        scene = request.args.get("scene", "group").strip()
        adapter = request.args.get("adapter", "").strip()
        try:
            after_id = max(0, int(request.args.get("after_id", 0)))
        except Exception:
            after_id = 0
        result = _message_history_repository().sessions_since(
            scene=scene,
            adapter=adapter,
            after_id=after_id,
            presenter=_prepare_session_rows,
        )
        if scene in ("private", "channel_private") and isinstance(result.get("rows"), list):
            result["rows"] = _bound_alias_session_rows(result["rows"])
        return jsonify(result)

    except Exception as e:
        return jsonify({"success": False, "error": f"获取会话增量失败: {e}"})


@app.route('/api/messages/list_since')
def api_messages_list_since():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        scene = request.args.get("scene", "").strip()
        target_id = request.args.get("target_id", "").strip()
        adapter = request.args.get("adapter", "").strip()
        date = request.args.get("date", "").strip()
        try:
            last_row_id = int(request.args.get("last_row_id", 0))
        except Exception:
            last_row_id = 0
        result = _message_history_repository().list_since(
            scene=scene,
            target_id=target_id,
            adapter=adapter,
            date=date,
            last_row_id=last_row_id,
            presenter=_prepare_message_rows,
            merge_bound_aliases=True,
            bot_id=request.args.get("bot_id", "").strip(),
        )
        return jsonify(result)

    except Exception as e:
        return jsonify({"success": False, "error": f"获取增量消息失败: {e}"})


@app.route('/api/messages/list_before')
def api_messages_list_before():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})
    try:
        scene = request.args.get("scene", "").strip()
        target_id = request.args.get("target_id", "").strip()
        adapter = request.args.get("adapter", "").strip()
        keyword = request.args.get("keyword", "").strip()
        date = request.args.get("date", "").strip()
        try:
            before_row_id = max(0, int(request.args.get("before_row_id", 0)))
        except Exception:
            before_row_id = 0
        try:
            page_size = min(max(int(request.args.get("page_size", 300)), 50), 300)
        except Exception:
            page_size = 300
        return jsonify(_message_history_repository().list_before(
            scene=scene,
            target_id=target_id,
            adapter=adapter,
            keyword=keyword,
            date=date,
            before_row_id=before_row_id,
            page_size=page_size,
            presenter=_prepare_message_rows,
            merge_bound_aliases=True,
            bot_id=request.args.get("bot_id", "").strip(),
        ))

    except Exception as e:
        return jsonify({"success": False, "error": f"获取历史消息失败: {e}"})

@app.route('/api/messages/send', methods=['POST'])
def api_messages_send():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        # 兼容 JSON 和 multipart/form-data
        if request.content_type and request.content_type.startswith("multipart/form-data"):
            data = request.form
            upload_file = request.files.get("file")
        else:
            data = request.get_json() or {}
            upload_file = None

        result = run_async(
            _message_send_application().send(data, upload_file=upload_file)
        )
        return jsonify(result.to_dict())
    except Exception as e:
        logger.error(f"Web 消息发送失败: {e}")
        return jsonify({
            "success": False,
            "error": f"发送失败: {e}",
        })

@app.route('/api/messages/broadcast', methods=['POST'])
def api_messages_broadcast():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        data = request.get_json() or {}

        adapter = str(data.get("adapter", "") or "").strip()
        kind = str(data.get("kind", "") or "").strip()
        content = str(data.get("content", "") or "").strip()
        duration_minutes = str(data.get("duration_minutes", "1440") or "1440").strip()

        if not adapter:
            return jsonify({"success": False, "error": "请选择适配器"})

        if kind not in ("group", "private", "global"):
            return jsonify({"success": False, "error": "无效广播类型"})

        if not content:
            return jsonify({"success": False, "error": "广播内容不能为空"})

        try:
            duration_minutes_int = int(duration_minutes)
        except Exception:
            duration_minutes_int = 1440

        if duration_minutes_int <= 0:
            duration_minutes_int = 1440

        bot = get_bot_by_adapter(adapter)
        if not bot:
            return jsonify({"success": False, "error": f"未找到在线 {adapter} Bot"})

        message = run_async(
            start_broadcast(
                bot=bot,
                kind=kind,
                content=content,
                duration_minutes=duration_minutes_int,
            )
        )

        return jsonify({
            "success": True,
            "message": message,
        })

    except Exception as e:
        logger.error(f"Web 创建广播失败: {e}")
        return jsonify({
            "success": False,
            "error": f"创建广播失败: {e}",
        })

@app.route('/api/messages/broadcast/status')
def api_messages_broadcast_status():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        return jsonify({
            "success": True,
            "message": format_broadcast_status(),
        })

    except Exception as e:
        logger.error(f"Web 查看广播失败: {e}")
        return jsonify({
            "success": False,
            "error": f"查看广播失败: {e}",
        })

@app.route('/api/messages/revoke', methods=['POST'])
def api_messages_revoke():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        data = request.get_json() or {}

        adapter = str(data.get("adapter", "") or "").strip()
        scene = str(data.get("scene", "") or "").strip()
        message_id = str(data.get("message_id", "") or "").strip()
        group_id = str(data.get("group_id", "") or "").strip()
        user_id = str(data.get("user_id", "") or "").strip()
        row_id = str(data.get("row_id", "") or "").strip()

        if not adapter:
            return jsonify({"success": False, "error": "缺少 adapter"})
        if not scene:
            return jsonify({"success": False, "error": "缺少 scene"})
        if not message_id:
            return jsonify({"success": False, "error": "缺少 message_id"})

        bot = get_bot_by_adapter(adapter)
        if not bot:
            return jsonify({"success": False, "error": f"未找到在线 {adapter} Bot"})

        result = run_async(
            MessageRecallApplication(
                delivery_service,
                MessageRecallRepository(get_paths().message_db),
            ).revoke(
                bot,
                adapter=adapter,
                scene=scene,
                message_id=message_id,
                group_id=group_id,
                user_id=user_id,
                row_id=row_id,
            )
        )
        if not result.get("log_updated"):
            logger.warning(f"更新撤回消息记录失败: {result.get('log_error') or 'unknown'}")

        return jsonify({
            "success": True,
            "message": "撤回成功"
        })

    except Exception as e:
        logger.error(f"Web 撤回消息失败: {e}")
        return jsonify({
            "success": False,
            "error": f"撤回失败: {e}"
        })

@app.route('/api/messages/bots')
def api_messages_bots():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        bots = []
        for bot_id, bot in get_bots().items():
            adapter = ""
            try:
                adapter = bot.adapter.get_name()
            except Exception:
                adapter = "未知"

            display_bot_id = get_bot_id(bot) or str(bot_id)

            bots.append({
                "bot_id": str(bot_id),
                "adapter": adapter,
                "nickname": get_web_bot_nickname(),
                "avatar": build_bot_avatar_url(adapter, display_bot_id, bot),
            })

        return jsonify({
            "success": True,
            "bots": bots
        })

    except Exception as e:
        return jsonify({
            "success": False,
            "error": str(e)
        })


def guess_image_mimetype(data: bytes, fallback: str = "") -> str:
    fallback = str(fallback or "").split(";", 1)[0].strip().lower()
    if fallback.startswith("image/"):
        return fallback

    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return "image/webp"

    return "application/octet-stream"


def _download_media_bytes(url: str):
    return download_media_bytes(
        url,
        http=http_client,
        headers={
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0 Safari/537.36"
            ),
            "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
            "Referer": "https://im.qq.com/",
        },
        timeout=15,
    )



@app.route('/api/messages/uploaded_media/<filename>')
def api_messages_uploaded_media(filename):
    if 'admin_id' not in session:
        abort(403)
    import re as _re
    if not _re.fullmatch(r"[0-9a-f]{20}\.[A-Za-z0-9]{1,10}", str(filename or "")):
        abort(400)
    base_dir = (Path(str(get_paths().cache)) / "message_media").resolve()
    target = (base_dir / filename).resolve()
    if base_dir not in target.parents or not target.is_file():
        abort(404)
    resp = send_file(str(target))
    resp.headers['Cache-Control'] = 'private, max-age=86400'
    return resp


@app.route('/api/messages/media_proxy')
def api_messages_media_proxy():
    if 'admin_id' not in session:
        abort(403)

    url = str(request.args.get("url", "") or "").strip()
    if not is_allowed_media_proxy_url(url):
        abort(400)

    from .qq_rkey import (
        apply_day_rkey,
        is_multimedia_url,
        learn_rkey_from_message_db,
        remember_rkey_from_url,
        replace_rkey,
        get_day_rkey,
    )

    # 渲染时优先用当天 rkey
    candidate = apply_day_rkey(url)
    tried: list[str] = []
    last_err: Exception | None = None
    data = None

    for attempt_url in (candidate, url):
        if not attempt_url or attempt_url in tried:
            continue
        tried.append(attempt_url)
        try:
            data = _download_media_bytes(attempt_url)
            # 成功：记住该 rkey
            if is_multimedia_url(attempt_url):
                remember_rkey_from_url(attempt_url, source="media_proxy_ok")
            break
        except MediaProxyTooLarge:
            abort(413)
        except Exception as e:
            last_err = e
            data = None

    # 失败且是 multimedia：从消息库学最新 rkey 再试一次
    if data is None and is_multimedia_url(url):
        fresh = learn_rkey_from_message_db()
        if fresh:
            retry_url = replace_rkey(url, fresh)
            if retry_url not in tried:
                try:
                    data = _download_media_bytes(retry_url)
                    remember_rkey_from_url(retry_url, source="media_proxy_db_rkey")
                except MediaProxyTooLarge:
                    abort(413)
                except Exception as e:
                    last_err = e
                    data = None

    if data is None:
        logger.warning(f"[web.message] 代理下载媒体失败: {url} {last_err}")
        abort(502)

    content_type = guess_image_mimetype(data)
    proxy_resp = Response(data, mimetype=content_type)
    proxy_resp.headers["Cache-Control"] = "private, max-age=300"
    # 暴露当天缓存标识，便于定位媒体代理是否命中缓存
    day_rkey = get_day_rkey()
    if day_rkey:
        proxy_resp.headers["X-QQ-RKey-Day"] = day_rkey[:16]
    return proxy_resp


def get_web_bot_nickname() -> str:
    try:
        nicknames = getattr(get_driver().config, "nickname", None)

        if isinstance(nicknames, str):
            nickname = nicknames.strip()
            if nickname:
                return nickname

        for nickname in nicknames or []:
            nickname = str(nickname or "").strip()
            if nickname:
                return nickname
    except Exception:
        pass

    return "Bot"


def strip_qq_face_markup(text: str) -> str:
    text = str(text or "")

    def replace_face(match):
        ext = str(match.group("ext1") or match.group("ext2") or match.group("ext3") or "").strip()
        label = ""

        if ext:
            try:
                padded = ext + ("=" * (-len(ext) % 4))
                raw = base64.b64decode(padded).decode("utf-8", errors="ignore")
                data = json.loads(raw)
                label = str(data.get("text") or "").strip() if isinstance(data, dict) else ""
            except Exception:
                label = ""

        return f"[表情:{label}]" if label else ""

    text = re.sub(
        r"<faceType=\d+,\s*faceId=(?:\"[^\"]*\"|'[^']*'|[^,>]+),\s*ext=(?:\"(?P<ext1>[^\"]*)\"|'(?P<ext2>[^']*)'|(?P<ext3>[^>]+))>\s*",
        replace_face,
        text,
    )
    return text.replace("\ufffc", "").strip()


def normalize_logged_http_url(url: str) -> str:
    return re.sub(r"\s+", "", str(url or "").strip())


def normalize_attachment_type(media_type: str) -> str:
    media_type = str(media_type or "").strip().lower()
    if media_type in ("record", "voice"):
        return "audio"
    return media_type or "attachment"


def get_attachment_label(media_type: str) -> str:
    media_type = normalize_attachment_type(media_type)
    label_map = {
        "image": "图片消息",
        "file": "文件消息",
        "audio": "语音消息",
        "video": "视频消息",
        "attachment": "附件消息",
    }
    return label_map.get(media_type, f"{media_type}附件")


def extract_http_url_from_repr_data(data_body: str) -> str:
    data_body = str(data_body or "")

    try:
        data_obj = ast.literal_eval(data_body)
        if isinstance(data_obj, dict):
            for key in ("url", "file", "path", "src"):
                value = data_obj.get(key)
                if isinstance(value, str) and value.startswith(("http://", "https://")):
                    return normalize_logged_http_url(value)
    except Exception:
        pass

    m = re.search(
        r"['\"](?:url|file|path|src)['\"]\s*:\s*(['\"])(?P<url>https?://[\s\S]*?)\1",
        data_body,
        re.S,
    )
    if m:
        return normalize_logged_http_url(m.group("url"))

    return ""


def normalize_text_segment_repr(text: str) -> str:
    def replace_text_segment(match):
        data_body = match.group("data")
        try:
            data_obj = ast.literal_eval(data_body)
            if isinstance(data_obj, dict):
                return str(data_obj.get("text") or "")
        except Exception:
            pass

        m = re.search(
            r"['\"]text['\"]\s*:\s*(['\"])(?P<text>[\s\S]*?)\1",
            data_body,
            re.S,
        )
        return m.group("text") if m else ""

    return re.sub(
        r"Text\(\s*type=['\"]text['\"]\s*,\s*data=(?P<data>\{[\s\S]*?\})\s*\)",
        replace_text_segment,
        str(text or ""),
        flags=re.S,
    )


def normalize_attachment_repr(text: str) -> str:
    def replace_attachment(match):
        media_type = normalize_attachment_type(match.group("type"))
        url = extract_http_url_from_repr_data(match.group("data"))
        if not url:
            return ""
        return f"<attachment[{media_type}]:{url}>"

    s = re.sub(
        r"Attachment\(\s*type=['\"](?P<type>[^'\"]+)['\"]\s*,\s*data=(?P<data>\{[\s\S]*?\})\s*\)",
        replace_attachment,
        str(text or ""),
        flags=re.S,
    )

    def replace_labeled_attachment(match):
        label = match.group("label")
        url = normalize_logged_http_url(match.group("url"))
        type_map = {
            "图片消息": "image",
            "语音消息": "audio",
            "视频消息": "video",
            "文件消息": "file",
            "附件消息": "attachment",
        }
        return f"<attachment[{type_map.get(label, 'attachment')}]:{url}>"

    return re.sub(
        r"\[(?P<label>图片消息|语音消息|视频消息|文件消息|附件消息)\]\s*(?P<url>https?://[^\s<>'\"]+)",
        replace_labeled_attachment,
        s,
    )


def cleanup_message_segment_repr(text: str) -> str:
    s = str(text or "").strip()

    if s.startswith("[") and s.endswith("]"):
        s = s[1:-1].strip()

    s = re.sub(r"^\s*,\s*", "", s)
    s = re.sub(r"\s*,\s*$", "", s)
    s = re.sub(r"\s*,\s*(?=<attachment\[)", "\n", s)
    s = re.sub(r"(<attachment\[[^\]]+\]:https?://[^>]+>)\s*,\s*", r"\1\n", s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def normalize_message_display_content(text: str) -> str:
    raw = str(text or "")
    # Strip internal reference tokens that were persisted as text (e.g. <reference:REFIDX_...>说话)
    raw = re.sub(r"<reference:[^>]+>", "", raw)
    # Convert legacy <local_attachment[file_audio]> placeholders into readable labels
    _kind_labels = {"file_image": "图片", "file_audio": "语音", "file_video": "视频", "file_file": "文件"}
    def _local_att_sub(m):
        kind = m.group(1)
        return f"[{ _kind_labels.get(kind, '附件') }]"
    raw = re.sub(r"<local_attachment\[([a-z_]+)\]>", _local_att_sub, raw)
    had_segment_repr = bool(re.search(r"\b(?:Text|Attachment)\(", raw))

    display = normalize_text_segment_repr(raw)
    display = normalize_attachment_repr(display)
    display = strip_qq_face_markup(display)

    if had_segment_repr:
        display = cleanup_message_segment_repr(display)

    return display


def extract_mention_user_ids_from_text(text: str) -> set[str]:
    return {
        m.group("user_id").strip()
        for m in re.finditer(r"<@(?P<user_id>[^>\s]+)>", str(text or ""))
        if m.group("user_id").strip()
    }


def get_latest_human_names_by_user_ids(conn, user_ids, *, include_private: bool = True) -> dict[str, str]:
    ids = [str(user_id or "").strip() for user_id in (user_ids or [])]
    ids = sorted({user_id for user_id in ids if user_id})
    if not ids:
        return {}

    owns_conn = conn is None
    if owns_conn:
        conn = get_message_db_connection()

    try:
        result: dict[str, str] = {}
        history: dict[str, dict[int, str]] = {}
        for start in range(0, len(ids), 200):
            chunk = ids[start : start + 200]
            placeholders = ",".join("?" for _ in chunk)
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='user_nicknames'")
            if cur.fetchone():
                cur.execute(
                    f"SELECT user_id,username FROM user_nicknames WHERE user_id IN ({placeholders})",
                    chunk,
                )
                for row in cur.fetchall():
                    user_id = str(row["user_id"] or "")
                    name = pick_human_display_name(row["username"], user_id=user_id)
                    if name:
                        result[user_id] = name

            scenes = "'group','channel_group','private','channel_private'" if include_private else "'group','channel_group'"
            cur.execute(
                f"SELECT user_id,scene,username,nickname FROM ("
                f"SELECT user_id,scene,username,nickname,"
                f"CASE WHEN scene IN ('group','channel_group') THEN 0 ELSE 1 END AS scene_rank,"
                f"ROW_NUMBER() OVER(PARTITION BY user_id,"
                f"CASE WHEN scene IN ('group','channel_group') THEN 0 ELSE 1 END "
                f"ORDER BY created_at DESC,id DESC) AS rn "
                f"FROM messages WHERE user_id IN ({placeholders}) AND direction='recv' "
                f"AND scene IN ({scenes}) AND ("
                f"(TRIM(COALESCE(username,''))!='' AND username!='Bot' AND username!=user_id) OR "
                f"(TRIM(COALESCE(nickname,''))!='' AND nickname!='Bot' AND nickname!=user_id))) "
                "WHERE rn=1 ORDER BY user_id,scene_rank",
                chunk,
            )
            for row in cur.fetchall():
                user_id = str(row["user_id"] or "")
                rank = 0 if row["scene"] in ("group", "channel_group") else 1
                name = pick_human_display_name(row["username"], row["nickname"], user_id)
                if name:
                    history.setdefault(user_id, {}).setdefault(rank, name)

        for user_id in ids:
            if user_id in result:
                continue
            choices = history.get(user_id, {})
            name = choices.get(0) or choices.get(1)
            if name:
                result[user_id] = name
        return result
    finally:
        if owns_conn and conn is not None:
            conn.close()


def replace_mention_tokens_for_preview(
    text: str, conn=None, *, name_map: dict[str, str] | None = None
) -> str:
    user_ids = extract_mention_user_ids_from_text(text)
    if not user_ids:
        return str(text or "")

    if name_map is None:
        name_map = get_latest_human_names_by_user_ids(conn, user_ids)

    def replace_mention(match):
        user_id = match.group("user_id").strip()
        return "@" + (name_map.get(user_id) or user_id)

    return re.sub(r"<@(?P<user_id>[^>\s]+)>", replace_mention, str(text or ""))


def attachment_tokens_to_preview(text: str) -> str:
    return re.sub(
        r"<attachment\[([^\]]+)\]:(?:https?://|/api/)[^>]+>",
        lambda m: f"[{get_attachment_label(m.group(1))}]",
        str(text or ""),
    )


def is_qq_adapter_name(adapter: str) -> bool:
    return str(adapter or "").strip().lower() == "qq"


def q_number_avatar_url(qq: str) -> str:
    qq = str(qq or "").strip()
    if not qq:
        return ""

    return f"https://q1.qlogo.cn/g?b=qq&nk={quote(qq, safe='')}&s=640"


def qq_openid_avatar_url(appid: str, openid: str) -> str:
    appid = str(appid or "").strip()
    openid = str(openid or "").strip()
    if not appid or not openid:
        return ""

    return f"https://q.qlogo.cn/qqapp/{quote(appid, safe='')}/{quote(openid, safe='')}/0"


def is_http_url(value: str) -> bool:
    value = str(value or "").strip()
    return value.startswith("http://") or value.startswith("https://")


def get_bot_for_message_row(row: dict):
    row_bot_id = str(row.get("bot_id") or "").strip()

    if row_bot_id:
        for key, bot in get_bots().items():
            try:
                if str(key) == row_bot_id or str(get_bot_id(bot) or "") == row_bot_id:
                    return bot
            except Exception:
                continue

    return get_bot_by_adapter(str(row.get("adapter") or ""))


def get_configured_qq_appid() -> str:
    try:
        qq_bots = getattr(get_driver().config, "qq_bots", None)

        if isinstance(qq_bots, str):
            try:
                qq_bots = json.loads(qq_bots)
            except Exception:
                qq_bots = []

        if isinstance(qq_bots, dict):
            qq_bots = [qq_bots]

        for item in qq_bots or []:
            if isinstance(item, dict):
                value = item.get("id") or item.get("appid") or item.get("app_id")
            else:
                value = getattr(item, "id", None) or getattr(item, "appid", None) or getattr(item, "app_id", None)

            if value:
                return str(value)
    except Exception:
        pass

    return ""


_QQ_APPID_CACHE = {"value": "", "ts": 0.0}


def get_cached_configured_qq_appid() -> str:
    now_ts = time.time()
    if _QQ_APPID_CACHE["value"] and now_ts - _QQ_APPID_CACHE["ts"] < 300:
        return _QQ_APPID_CACHE["value"]
    val = get_configured_qq_appid()
    if val:
        _QQ_APPID_CACHE["value"] = val
        _QQ_APPID_CACHE["ts"] = now_ts
    return val


def get_qq_appid(row: dict, bot=None) -> str:
    for value in (
        row.get("bot_id"),
        get_bot_id(bot) if bot is not None else "",
        get_cached_configured_qq_appid(),
    ):
        value = str(value or "").strip()
        if value:
            return value

    return ""


def get_qq_bot_uin(bot=None) -> str:
    candidates = []

    for obj in (
        bot,
        getattr(bot, "self", None) if bot is not None else None,
        getattr(bot, "bot_info", None) if bot is not None else None,
        getattr(bot, "self_info", None) if bot is not None else None,
    ):
        if obj is None:
            continue

        for attr in ("bot_uin", "uin", "qq", "qq_number"):
            candidates.append(getattr(obj, attr, None))

    try:
        candidates.append(getattr(XiuConfig(), "bot_uin", None))
    except Exception:
        pass

    try:
        candidates.append(getattr(get_driver().config, "bot_uin", None))
    except Exception:
        pass

    for value in candidates:
        value = str(value or "").strip()
        if value and value != "0":
            return value

    return ""


def build_user_avatar_url(adapter: str, bot_id: str, user_id: str, existing: str = "", bot=None) -> str:
    existing = str(existing or "").strip()
    if is_http_url(existing):
        return existing

    user_id = str(user_id or "").strip()
    if not user_id:
        return ""

    if is_qq_adapter_name(adapter):
        appid = get_qq_appid({"bot_id": bot_id}, bot)
        return qq_openid_avatar_url(appid, user_id)

    if is_ob11_adapter_name(adapter):
        return q_number_avatar_url(user_id)

    return ""


def build_bot_avatar_url(adapter: str, bot_id: str = "", bot=None) -> str:
    if is_qq_adapter_name(adapter):
        bot_uin = get_qq_bot_uin(bot)
        return q_number_avatar_url(bot_uin)

    if is_ob11_adapter_name(adapter):
        return q_number_avatar_url(bot_id or (get_bot_id(bot) if bot is not None else ""))

    return ""


def is_placeholder_user_name(name, user_id: str = "") -> bool:
    name = str(name or "").strip()
    user_id = str(user_id or "").strip()

    if not name:
        return True

    if name.lower() == "bot":
        return True

    return bool(user_id and name == user_id)


def pick_human_display_name(username, nickname="", user_id: str = "") -> str:
    for value in (username, nickname):
        value = str(value or "").strip()
        if not is_placeholder_user_name(value, user_id):
            return value

    return ""


def fill_message_display_profiles(rows: list[dict]) -> list[dict]:
    if not rows:
        return rows

    bot_nickname = get_web_bot_nickname()

    for r in rows:
        adapter = str(r.get("adapter") or "")
        bot_id = str(r.get("bot_id") or "")

        if r.get("direction") == "send":
            bot = get_bot_for_message_row(r)
            display_name = bot_nickname or r.get("username") or r.get("nickname") or "Bot"
            r["username"] = display_name
            r["nickname"] = display_name
            r["avatar"] = build_bot_avatar_url(adapter, bot_id, bot) or str(r.get("avatar") or "")
        else:
            user_id = str(r.get("user_id") or "")
            existing = str(r.get("avatar") or "").strip()
            r["avatar"] = build_user_avatar_url(adapter, bot_id, user_id, existing)
            if r.get("scene") == "group" and is_qq_adapter_name(adapter) and is_http_url(existing):
                fallback = build_user_avatar_url(adapter, bot_id, user_id)
                if fallback and fallback != existing:
                    r["avatar_fallback"] = fallback

    return rows


def fill_session_display_profiles(
    rows: list[dict], *, human_names: dict[str, str] | None = None
) -> list[dict]:
    if not rows:
        return rows

    human_names = human_names or {}
    for r in rows:
        scene = str(r.get("scene") or "")
        if scene in ("group", "channel_group"):
            # The latest message carries its author's avatar, not a group icon.
            r["avatar"] = ""
        if scene not in ("private", "channel_private"):
            continue

        adapter = str(r.get("adapter") or "")
        bot_id = str(r.get("bot_id") or "")
        target_id = str(r.get("target_id") or "")
        human_name = human_names.get(target_id, "")
        if human_name:
            if is_placeholder_user_name(r.get("title"), target_id):
                r["title"] = human_name
            if is_placeholder_user_name(r.get("username"), target_id):
                r["username"] = human_name
            if is_placeholder_user_name(r.get("nickname"), target_id):
                r["nickname"] = human_name

        r["avatar"] = build_user_avatar_url(
            adapter,
            bot_id,
            target_id,
            str(r.get("avatar") or ""),
        )

    return rows

@app.route('/api/messages/markdown_preview', methods=['POST'])
def api_messages_markdown_preview():
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "未登录"})

    try:
        data = request.get_json() or {}
        text = str(data.get("text", "") or "")
        html = render_markdown_preview(text)

        return jsonify({
            "success": True,
            "html": html
        })

    except Exception as e:
        return jsonify({
            "success": False,
            "error": f"Markdown 预览失败: {e}"
        })


def fill_private_username_from_group(rows: list[dict], conn=None) -> list[dict]:
    """
    私聊消息 username 为空时：
    1. 优先从 user_nicknames 表读取缓存昵称
    2. 找不到再从同 user_id 的群聊记录中找最近 username
    3. 仍找不到则回退 nickname/user_id
    """
    if not rows:
        return rows

    user_ids = {
        str(r.get("user_id") or "")
        for r in rows
        if r.get("scene") in ("private", "channel_private")
        and str(r.get("user_id") or "")
    }

    if not user_ids:
        return rows

    owns_conn = conn is None
    if owns_conn:
        conn = get_message_db_connection()
    try:
        name_map = get_latest_human_names_by_user_ids(conn, user_ids, include_private=False)

        for r in rows:
            if r.get("scene") in ("private", "channel_private"):
                uid = str(r.get("user_id") or "")
                fallback_name = name_map.get(uid) or r.get("nickname") or uid
                if is_placeholder_user_name(r.get("username"), uid):
                    r["username"] = fallback_name
                if is_placeholder_user_name(r.get("nickname"), uid):
                    r["nickname"] = r["username"]

        return rows

    finally:
        if owns_conn:
            conn.close()


def extract_markdown_content_from_repr(text: str) -> tuple[str, str]:
    """
    提取 Markdown 消息内容。

    支持：
    1. QQ 适配器格式：
       <markdown:MessageMarkdown(..., content='xxx')>

    2. OneBot V11 CQ markdown 格式：
       [CQ:markdown,data={'markdown': {'content': 'xxx'}}]
       [CQ:markdown,data={"markdown": {"content": "xxx"}}]

    返回:
    - display_content
    - content_format: plain / markdown
    """
    if not text:
        return "", "plain"

    s = str(text)

    # =========================================================
    # 1) OneBot V11 CQ Markdown:
    #    [CQ:markdown,data={'markdown': {'content': '666'}}]
    # =========================================================
    if "[CQ:markdown" in s:
        try:
            # 提取 data= 后面的内容
            m = re.search(
                r"\[CQ:markdown\s*,\s*data=(?P<data>.+?)\]",
                s,
                re.S,
            )

            if m:
                raw_data = m.group("data").strip()

                # 有些实现可能会在结尾多带空格
                raw_data = raw_data.rstrip()

                # 尝试 Python 字面量解析：支持单引号 dict
                try:
                    data_obj = ast.literal_eval(raw_data)
                except Exception:
                    # 再尝试 JSON：支持双引号 dict
                    data_obj = json.loads(raw_data)

                if isinstance(data_obj, dict):
                    markdown_obj = data_obj.get("markdown") or {}

                    if isinstance(markdown_obj, dict):
                        content = markdown_obj.get("content")

                        if content is not None:
                            return str(content), "markdown"

                    # 兼容某些实现直接 data={'content':'xxx'}
                    content = data_obj.get("content")
                    if content is not None:
                        return str(content), "markdown"

                # 如果解析不到 content，但确认是 markdown，仍标记 markdown
                return s, "markdown"

        except Exception:
            # fallback：正则硬提 content
            try:
                m2 = re.search(
                    r"['\"]content['\"]\s*:\s*(?P<val>'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\")",
                    s,
                    re.S,
                )
                if m2:
                    raw_literal = m2.group("val")
                    content = ast.literal_eval(raw_literal)
                    return str(content), "markdown"
            except Exception:
                pass

            return s, "markdown"

    # =========================================================
    # 2) QQ Markdown:
    #    <markdown:MessageMarkdown(..., content='xxx')>
    # =========================================================
    if "<markdown:MessageMarkdown" not in s:
        return s, "plain"

    m = re.search(
        r"content=(?P<val>'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\")",
        s,
        re.S,
    )

    if not m:
        return s, "markdown"

    raw_literal = m.group("val")

    try:
        content = ast.literal_eval(raw_literal)
        return "" if content is None else str(content), "markdown"
    except Exception:
        # fallback：去掉外层引号，手动反转义
        quote = raw_literal[0]
        body = raw_literal[1:-1]

        body = body.replace("\\\\", "\0BACKSLASH\0")
        body = body.replace("\\r", "\r")
        body = body.replace("\\n", "\n")
        body = body.replace("\\t", "\t")

        if quote == "'":
            body = body.replace("\\'", "'")
        else:
            body = body.replace('\\"', '"')

        body = body.replace("\0BACKSLASH\0", "\\")

        return body, "markdown"

def get_latest_human_name_by_user_id(conn, user_id: str) -> str:
    """
    获取某个 user_id 最近一次可用的人类昵称：
    优先取群聊/频道群聊中的昵称，其次取私聊中的昵称。
    排除 Bot。
    """
    if not user_id:
        return ""

    cur = conn.cursor()
    # 优先从昵称缓存表查
    cur.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='user_nicknames'")
    if cur.fetchone():
        cur.execute(
            "SELECT username FROM user_nicknames WHERE user_id = ? LIMIT 1",
            (str(user_id),),
        )
        row = cur.fetchone()
        if row:
            name = pick_human_display_name(row["username"], user_id=user_id)
            if name:
                return name

    # 从群聊消息里找昵称
    cur.execute("""
        SELECT
            username,
            nickname
        FROM messages
        WHERE user_id = ?
          AND direction = 'recv'
          AND scene IN ('group', 'channel_group')
          AND (
                (username IS NOT NULL AND username != '' AND username != ? AND username != 'Bot')
             OR (nickname IS NOT NULL AND nickname != '' AND nickname != ? AND nickname != 'Bot')
          )
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    """, (str(user_id), str(user_id), str(user_id)))
    row = cur.fetchone()
    if row:
        name = pick_human_display_name(row["username"], row["nickname"], user_id)
        if name:
            return name

    # 再从私聊消息里找
    cur.execute("""
        SELECT
            username,
            nickname
        FROM messages
        WHERE user_id = ?
          AND direction = 'recv'
          AND scene IN ('private', 'channel_private')
          AND (
                (username IS NOT NULL AND username != '' AND username != ? AND username != 'Bot')
             OR (nickname IS NOT NULL AND nickname != '' AND nickname != ? AND nickname != 'Bot')
          )
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    """, (str(user_id), str(user_id), str(user_id)))
    row = cur.fetchone()
    if row:
        name = pick_human_display_name(row["username"], row["nickname"], user_id)
        if name:
            return name

    return ""


def build_session_preview(
    row: dict, conn=None, *, mention_names: dict[str, str] | None = None
) -> str:
    raw = row.get("content") or ""
    display_content, _ = extract_markdown_content_from_repr(raw)

    text = normalize_message_display_content(display_content)
    text = replace_mention_tokens_for_preview(text, conn=conn, name_map=mention_names)
    text = attachment_tokens_to_preview(text).replace("\r", " ").replace("\n", " ").strip()
    if not text:
        text = "[空消息]"
    if len(text) > 60:
        text = text[:60] + "..."

    scene = row.get("scene", "")
    direction = row.get("direction", "")

    # Bot 自己发的，不加前缀
    if direction == "send":
        return text

    if scene in ("group", "channel_group"):
        sender = row.get("username") or row.get("nickname") or row.get("user_id") or "未知用户"
        if sender and str(sender).strip().lower() != "bot":
            return f"{sender}：{text}"

    return text

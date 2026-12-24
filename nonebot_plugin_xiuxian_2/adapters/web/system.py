from .core import (
    DATABASE,
    IS_WINDOWS,
    MessageSegment,
    Response,
    abort,
    api_error,
    api_success,
    app,
    datetime,
    format_time,
    get_bots,
    get_paths,
    is_local_web_request,
    jsonify,
    logger,
    nb_version,
    os,
    psutil,
    psutil_available,
    redirect,
    render_template,
    request,
    run_async,
    select,
    send_file,
    session,
    time,
    url_for,
    web_auth_is_enabled,
)
from ...features.cache_files.application import CacheFileApplication
from ...features.cache_files.repository import (
    CacheFileNotFound,
    CacheFileNotRegular,
    CacheFileOutsideRoot,
)
from ...features.qq_image_upload.application import QqImageUploadApplication
from ...features.status.application import StatusApplication
from ...bootstrap.legacy import register_legacy_shutdown
from ..nonebot.player_checks import search_users as search_users_application
from ...infrastructure.cache.shared_read_cache import ProcessReadCache


status_application = StatusApplication(
    DATABASE,
    message_database=get_paths().message_db,
)
dashboard_cache = ProcessReadCache(max_entries=8, max_bytes=512 * 1024, max_inflight=3)
cache_file_application = CacheFileApplication()
qq_image_upload_application = QqImageUploadApplication(
    MessageSegment.upload_image_and_get_url
)


def _collect_dashboard_stats():
    """Build the legacy dashboard response from feature-owned counters."""
    stats = status_application.dashboard_stats(now=datetime.now())

    bot_info_list = []
    for bid, bot in get_bots().items():
        adapter = "未知"
        try:
            adapter = bot.adapter.get_name()
        except Exception:
            pass
        bot_info_list.append({"bot_id": bid, "adapter": adapter})

    bot_uptime = "未知"
    if psutil_available:
        try:
            process_create_time = psutil.Process(os.getpid()).create_time()
            bot_uptime = format_time(time.time() - process_create_time)
        except Exception:
            pass

    return {
        **stats,
        "bot_count": len(bot_info_list),
        "bots": bot_info_list,
        "bot_uptime": bot_uptime,
        "nb_version": nb_version,
    }


def _collect_system_snapshot():
    sections = dict(status_application.system_info().sections)
    return {
        "system_info": dict(sections["系统信息"]),
        "cpu_info": dict(sections["CPU信息"]),
        "mem_info": dict(sections["内存信息"]),
        "disk_info": dict(sections["磁盘信息"]),
        "system_uptime": dict(sections["运行时间"]),
    }


def _collect_process_snapshot(limit=5):
    rows = status_application.process_info(limit=limit)
    current_pid = os.getpid()
    seen_current = False
    enriched = []
    for row in rows:
        item = dict(row)
        is_self = int(item.get("pid") or 0) == current_pid
        item["is_current_plugin"] = is_self
        if is_self:
            seen_current = True
        enriched.append(item)
    # Ensure the bot process itself is visible in the dashboard list even when outside top-N memory leaders
    if not seen_current:
        item = {"pid": current_pid, "name": "python", "memory": "--", "memory_mb": 0.0,
                "is_current_plugin": True, "command": ""}
        try:
            if psutil is not None:
                proc = psutil.Process(current_pid)
                mem_mb = proc.memory_info().rss / 1024 / 1024
                item["name"] = proc.name()
                item["memory"] = f"{mem_mb:.1f}MB"
                item["memory_mb"] = round(mem_mb, 1)
                item["command"] = " ".join(proc.cmdline() or [])
        except Exception:
            pass
        enriched.append(item)
    return enriched


@app.route('/get_stats')
def get_stats():
    if 'admin_id' not in session:
        return api_error("未登录")

    try:
        return api_success(**_collect_dashboard_stats())

    except Exception as e:
        logger.exception("统计信息获取失败")
        return api_error(str(e) or e.__class__.__name__)

@app.route('/get_system_info_extended')
def get_system_info_extended():
    """获取详细系统信息，对psutil是否可用进行适配"""
    if 'admin_id' not in session:
        return api_error("未登录")

    return api_success(**_collect_system_snapshot())
        
@app.route('/get_process_info')
def get_process_info():
    """获取进程信息，对psutil是否可用进行适配"""
    if 'admin_id' not in session:
        return api_error("未登录")
    
    if not status_application.process_info_available:
        return api_error("psutil未安装，无法获取进程信息", processes=[])

    try:
        return api_success(processes=_collect_process_snapshot(5))
    except Exception as e:
        return api_error(f"获取进程信息失败: {str(e)}")


@app.route('/api/dashboard/summary')
def api_dashboard_summary():
    if 'admin_id' not in session:
        return api_error("未登录")

    try:
        sections = {
            "stats": (30, _collect_dashboard_stats),
            "system": (5, _collect_system_snapshot),
            "processes": (5, lambda: _collect_process_snapshot(5)),
        }
        selected = request.args.get("section")
        if selected and selected not in sections:
            return api_error("无效的概览分区", status=400)
        if request.args.get("fresh") == "1":
            dashboard_cache.invalidate_snapshot_database(get_paths().game_db)
        payload = {}
        for name in ([selected] if selected else sections):
            ttl, loader = sections[name]
            payload[name] = dashboard_cache.get_or_load(
                ("web_dashboard", id(status_application), name),
                database_path=get_paths().game_db,
                dependency_databases=(get_paths().message_db,),
                ttl=ttl,
                loader=loader,
                snapshot=True,
            )
        return api_success(generated_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), **payload)
    except Exception as e:
        logger.exception("仪表盘聚合信息获取失败")
        return api_error(str(e) or e.__class__.__name__)

@app.route('/search_users')
def search_users():
    if 'admin_id' not in session:
        return jsonify([])

    query = request.args.get('query', '')
    try:
        results = search_users_application(query)
    except ValueError:
        # Preserve the legacy response shape for invalidly long queries.
        return jsonify([])
    return jsonify(results)

@app.route('/download/<path:filepath>')
def download_file(filepath):
    cache_dir = get_paths().cache
    try:
        full_path = cache_file_application.resolve_download(cache_dir, filepath)
    except (CacheFileOutsideRoot, CacheFileNotRegular):
        abort(403)
    except CacheFileNotFound:
        abort(404)

    return send_file(str(full_path))

@app.route('/upload_image', methods=['POST'])
def upload_api_image():
    """
    供外部/其他插件调用的图片上传接口
    """
    local_upload_allowed = is_local_web_request()
    if 'admin_id' not in session and not local_upload_allowed:
        return jsonify({"success": False, "error": "Unauthorized"}), 403

    channel_id = request.form.get('channel_id')
    file = request.files.get('image')
    
    if not file or not channel_id:
        return jsonify({"success": False, "error": "缺少参数 image 或 channel_id"}), 400

    image_bytes = file.read()

    # 获取在线的 QQBot 实例
    bots = get_bots()
    target_bot = qq_image_upload_application.select_qq_bot(bots)
    
    if not target_bot:
        return jsonify({"success": False, "error": "未找到在线的 QQBot 实例"}), 500

    try:
        url = run_async(
            qq_image_upload_application.upload_image(
                bot=target_bot,
                channel_id=channel_id,
                image=image_bytes,
            )
        )
        
        if url:
            return jsonify({"success": True, "url": url})
        else:
            return jsonify({"success": False, "error": "上传失败，无法生成URL"})
            
    except Exception as e:
        logger.error(f"接口上传图片异常: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

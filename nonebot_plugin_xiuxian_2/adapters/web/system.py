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
    terminal_authorization_is_valid,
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
from ...features.terminal.application import TerminalApplication, TerminalUnavailable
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
    return status_application.process_info(limit=limit)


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

terminal_application = TerminalApplication(
    secret_provider=lambda: os.environ.get("XIUXIAN_WEB_TERMINAL_PASSWORD"),
)


@register_legacy_shutdown
def shutdown_terminal_application() -> None:
    terminal_application.close_all()


@app.route('/terminal/confirm', methods=['GET', 'POST'])
def terminal_confirm():
    if not web_auth_is_enabled():
        return redirect(url_for('terminal'))
    if terminal_authorization_is_valid():
        return redirect(url_for('terminal'))
    if request.method == 'GET':
        return render_template('terminal_confirm.html')
    if not terminal_application.password_configured():
        return render_template(
            'terminal_confirm.html',
            error="终端密码尚未配置，请设置 XIUXIAN_WEB_TERMINAL_PASSWORD。",
        ), 503
    if terminal_application.authorize(session, request.form.get('password', '')):
        return redirect(url_for('terminal'))
    return render_template('terminal_confirm.html', error="密码错误。"), 401


@app.route('/terminal')
def terminal():
    if 'admin_id' not in session:
        return redirect(url_for('login'))
    if IS_WINDOWS:
        return "Web终端功能仅支持 Linux/Unix，Windows 暂不支持", 400
    return render_template('terminal.html', admin_id=session['admin_id'])


@app.route('/terminal/output')
def terminal_output():
    """流式读取 feature-owned 终端会话输出。"""
    if 'admin_id' not in session:
        return "Unauthorized", 401
    if IS_WINDOWS:
        return "Windows 不支持该功能", 400
    admin_id = session['admin_id']
    try:
        return Response(terminal_application.output(admin_id), mimetype='text/plain')
    except TerminalUnavailable as exc:
        return str(exc), 400


@app.route('/terminal/write', methods=['POST'])
def terminal_write():
    """向终端写入数据（支持多字符组合键）"""
    if 'admin_id' not in session:
        return jsonify({"success": False, "error": "Not logged in"})
    if IS_WINDOWS:
        return jsonify({"success": False, "error": "Windows 不支持该功能"})
    admin_id = session['admin_id']
    data = request.get_json() or {}
    input_str = data.get('input', '')
    try:
        terminal_application.write(admin_id, input_str)
        return jsonify({"success": True})
    except (TerminalUnavailable, ValueError) as exc:
        return jsonify({"success": False, "error": str(exc)})


@app.route('/terminal/pwd')
def terminal_pwd():
    if 'admin_id' not in session:
        return jsonify({"cwd": "/"})
    if IS_WINDOWS:
        return jsonify({"cwd": "Windows not supported"})
    admin_id = session['admin_id']
    return jsonify({"cwd": terminal_application.cwd(admin_id)})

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

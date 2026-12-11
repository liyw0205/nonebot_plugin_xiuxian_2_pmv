import datetime
import json
import os
from ...compatibility.framework import logger
from ...paths import get_paths
from pathlib import Path
from datetime import datetime
from ...features.admin.impersonation_state import (get_impersonating_target)


PLAYERSDATA = get_paths().players

def log_message(user_id: str, msg: str):
    """
    记录用户日志

    参数:
        user_id: 用户ID
        msg: 要记录的日志消息
    """
    clean_old_logs()
    try:
        original_user_id = user_id
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id}")
        # 确保用户文件夹存在
        user_dir = PLAYERSDATA / str(user_id)
        if not user_dir.exists():
            os.makedirs(user_dir)

        # 创建logs文件夹
        logs_dir = user_dir / "logs"
        if not logs_dir.exists():
            os.makedirs(logs_dir)

        # 获取当前日期(格式: 年月日，如250820)
        today = datetime.now().strftime("%y%m%d")
        log_file = logs_dir / f"{today}.log"

        # 准备日志数据
        log_data = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "message": msg
        }

        # 如果文件不存在，创建新文件并写入第一条日志
        if not log_file.exists():
            logs = [log_data]
            with open(log_file, "w", encoding="utf-8") as f:
                json.dump(logs, f, ensure_ascii=False, indent=4)
        else:
            # 读取现有日志，将新日志添加到开头
            with open(log_file, "r", encoding="utf-8") as f:
                existing_logs = json.load(f)

            existing_logs.insert(0, log_data)

            # 写入更新后的日志
            with open(log_file, "w", encoding="utf-8") as f:
                json.dump(existing_logs, f, ensure_ascii=False, indent=4)

    except Exception as e:
        logger.error(f"记录日志失败: {e}")

def get_logs(user_id: str, date_str: str = None, page: int = 1, per_page: int = 10) -> dict:
    """
    获取用户日志（增强版）- 支持自动查找最近日志和智能分页

    参数:
        user_id: 用户ID
        date_str: 日期字符串(格式: 年月日，如250820)，不传则自动查找最近有日志的日期
        page: 当前页码，默认为1，超出范围自动调整为最后一页
        per_page: 每页显示的日志数量，默认为10

    返回:
        增强后的日志信息字典
    """
    def find_recent_log_date(user_id_for_log):
        """查找用户最近有日志记录的日期"""
        try:
            logs_dir = PLAYERSDATA / str(user_id_for_log) / "logs"
            if not logs_dir.exists():
                return None

            # 获取所有日志文件并按日期排序（最新的在前）
            log_files = sorted(logs_dir.glob("*.log"), key=lambda x: x.stem, reverse=True)
            return log_files[0].stem if log_files else None
        except Exception:
            return None

    try:
        original_user_id = user_id
        user_id_for_log_query = original_user_id
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_for_log_query = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_for_log_query}")

        # 确定日期：优先使用指定日期，否则查找最近有日志的日期
        target_date = date_str
        if target_date is None:
            target_date = find_recent_log_date(user_id_for_log_query)
            if target_date is None:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": 1,
                    "message": "暂无任何日志记录",
                    "available_dates": []
                }

        # 验证日期格式
        if target_date:
            try:
                datetime.strptime(target_date, "%y%m%d")
            except ValueError:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": page,
                    "error": "日期格式错误，请使用6位数字格式(yymmdd)，例如250822表示2025年8月22日"
                }

        # 构建日志文件路径
        log_file = PLAYERSDATA / str(user_id_for_log_query) / "logs" / f"{target_date}.log"

        # 如果指定日期的文件不存在，尝试查找可用的日志日期
        if not log_file.exists():
            available_dates = []
            logs_dir = PLAYERSDATA / str(user_id_for_log_query) / "logs"
            if logs_dir.exists():
                available_dates = sorted([f.stem for f in logs_dir.glob("*.log")], reverse=True)

            if available_dates:
                # 自动使用最近的可用日期
                recent_date = available_dates[0]
                log_file = PLAYERSDATA / str(user_id_for_log_query) / "logs" / f"{recent_date}.log"
                if log_file.exists():
                    target_date = recent_date
                    date_str = None
                else:
                    return {
                        "logs": [],
                        "total": 0,
                        "total_pages": 0,
                        "current_page": 1,
                        "message": f"指定日期{target_date}无日志，发现以下可用日期：{', '.join(available_dates[:5])}",
                        "available_dates": available_dates
                    }
            else:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": 1,
                    "message": "暂无任何日志记录",
                    "available_dates": []
                }

        # 读取日志文件
        with open(log_file, "r", encoding="utf-8") as f:
            all_logs = json.load(f)

        total_logs = len(all_logs)
        total_pages = max(1, (total_logs + per_page - 1) // per_page)

        # 智能页码调整：超出范围自动跳到最后一页
        adjusted_page = page
        if page < 1:
            adjusted_page = 1
        elif page > total_pages:
            adjusted_page = total_pages

        # 计算分页范围
        start_index = (adjusted_page - 1) * per_page
        end_index = start_index + per_page
        paged_logs = all_logs[start_index:end_index]

        # 获取所有可用日期（用于前端显示）
        available_dates = []
        logs_dir = PLAYERSDATA / str(user_id_for_log_query) / "logs"
        if logs_dir.exists():
            available_dates = sorted([f.stem for f in logs_dir.glob("*.log")], reverse=True)

        result = {
            "logs": paged_logs,
            "total": total_logs,
            "total_pages": total_pages,
            "current_page": adjusted_page,
            "date": target_date,
            "available_dates": available_dates
        }

        # 添加提示信息
        if adjusted_page != page:
            result["page_adjusted"] = f"页码已从{page}自动调整为{adjusted_page}"

        if date_str is None and target_date != datetime.now().strftime("%y%m%d"):
            result["date_auto_selected"] = f"已自动选择最近日志日期：{target_date}"

        return result

    except Exception as e:
        logger.error(f"获取日志失败: {e}")
        return {
            "logs": [],
            "total": 0,
            "total_pages": 0,
            "current_page": page,
            "error": f"获取日志失败: {str(e)}"
        }

def clean_old_logs(keep_days=10, *, players_dir=None):
    """
    清理旧日志文件，保留指定天数内的日志
    """
    try:
        current_time = datetime.now()
        log_root = Path(players_dir) if players_dir is not None else PLAYERSDATA
        log_dirs = log_root.rglob("*/logs")

        for log_dir in log_dirs:
            log_files = list(log_dir.glob("*.log"))
            for log_file in log_files:
                try:
                    # 从文件名中提取日期
                    date_str = log_file.stem
                    if len(date_str) != 6:
                        logger.warning(f"日志文件名格式不正确，跳过: {log_file.name}")
                        continue
                    file_date = datetime.strptime(date_str, "%y%m%d")

                    # 计算文件的年龄
                    age_days = (current_time - file_date).days
                    if age_days > keep_days:
                        log_file.unlink()
                        logger.info(f"清理旧日志: {log_file.name} (已保存 {age_days} 天)")
                except ValueError:
                    # 如果文件名格式不匹配，跳过这个文件
                    logger.warning(f"日志文件名格式不正确，跳过: {log_file.name}")
                except Exception as e:
                    logger.error(f"删除日志文件 {log_file.name} 时出错: {e}")
    except Exception as e:
        logger.error(f"清理旧日志时出错: {e}")

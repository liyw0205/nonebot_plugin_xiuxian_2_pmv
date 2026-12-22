"""纯宗门目录状态投影。

宗门人数上限和加入状态只依赖显式的宗门快照与成员数；独立放置后，
目标端可以复用同一份规则而不导入旧的 NoneBot 辅助模块。
"""

from __future__ import annotations


def get_sect_member_limit(sect_scale):
    """获取宗门人数上限。"""
    base_member_limit = 20
    additional_members = sect_scale // 50000000
    return min(base_member_limit + additional_members, 100)


def sect_join_display_status(sect_info, current_members):
    """返回宗门目录中的可加入状态及兼容旧文案。"""
    if not sect_info:
        return False, "宗门不存在"

    if sect_info['closed']:
        return False, "宗门已封闭"

    if not sect_info['join_open']:
        return False, "宗门关闭加入"

    max_members = get_sect_member_limit(sect_info['sect_scale'])
    if current_members >= max_members:
        return False, f"人数已满 ({current_members}/{max_members})"

    return True, f"可加入 ({current_members}/{max_members})"


__all__ = ["get_sect_member_limit", "sect_join_display_status"]

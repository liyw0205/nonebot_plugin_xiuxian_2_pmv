from .impersonation_application import AdminImpersonationApplication


impersonation_application = AdminImpersonationApplication()

_impersonating_users = impersonation_application.mapping

def get_impersonating_target(user_id: str) -> str | None:
    """
    获取管理员当前伪装目标ID
    :param user_id: 管理员真实ID
    :return: 被伪装ID，若未伪装则返回None
    """
    return impersonation_application.get_target(str(user_id))

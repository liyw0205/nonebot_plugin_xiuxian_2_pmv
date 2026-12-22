from ...features.activity.messages import ActivityMessage
from .markdown import build_md_command_link


def render_activity_message(message: ActivityMessage) -> str:
    return message.render(build_md_command_link)

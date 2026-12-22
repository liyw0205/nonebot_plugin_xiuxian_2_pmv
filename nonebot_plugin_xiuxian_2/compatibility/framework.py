"""Framework bindings used by the legacy presentation boundary.

Keep imports of NoneBot's injection markers, runtime types, and exceptions in
this module. Framework-neutral applications must not import this facade.
"""

from nonebot import Bot, __version__, get_bot, get_bots, get_driver, require
from nonebot.adapters import Event
from nonebot.compat import model_dump
from nonebot.exception import FinishedException, MatcherException, ProcessException
from nonebot.log import logger
from nonebot.matcher import Matcher
from nonebot.params import Command, CommandArg, EventPlainText, RegexGroup
from nonebot.permission import SUPERUSER
from nonebot.rule import Rule
from nonebot.typing import T_State

__all__ = [
    "Bot",
    "Command",
    "CommandArg",
    "Event",
    "EventPlainText",
    "FinishedException",
    "Matcher",
    "MatcherException",
    "ProcessException",
    "RegexGroup",
    "Rule",
    "SUPERUSER",
    "T_State",
    "__version__",
    "get_bot",
    "get_bots",
    "get_driver",
    "logger",
    "model_dump",
    "require",
]

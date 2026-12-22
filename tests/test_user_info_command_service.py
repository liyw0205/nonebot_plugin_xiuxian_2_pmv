import asyncio
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.info.user_info_command_service import UserInfoCommandService, UserInfoView
from nonebot_plugin_xiuxian_2.features.info.user_info_projection import UserInfoReaders, get_user_xiuxian_info


def context(user_id="active"):
    return CommandContext("fake", "group", user_id=user_id, group_id="group", account_id="account",
                          message_id="message-real", reply_to_message_id="reference-real", event_id="event-real")


def test_service_reuses_effective_profile_title_and_impart_provider_once():
    profile = {"user_id": "active"}
    details = {"ID": "active", "称号": "title"}
    projection = AsyncMock(return_value=(details, "text"))
    title = Mock(return_value="title-id")
    impart = Mock()
    service = UserInfoCommandService(projection=projection, equipped_title=title, impart_provider=impart)
    result = asyncio.run(service.execute(context(), profile=profile))
    assert result.content == UserInfoView("active", details, "text", "title-id")
    title.assert_called_once_with("active")
    projection.assert_awaited_once_with("active", user_info=profile, equipped_title_id="title-id", impart_provider=impart)
    assert projection.await_args.kwargs["user_info"] is profile


@pytest.mark.parametrize("user_id,profile", [(None, {"user_id": "active"}), ("active", {}), ("active", {"user_id": "other"})])
def test_service_refuses_mismatched_or_missing_effective_profile_before_reads(user_id, profile):
    projection, title, impart = AsyncMock(), Mock(), Mock()
    service = UserInfoCommandService(projection=projection, equipped_title=title, impart_provider=impart)
    result = asyncio.run(service.execute(context(user_id), profile=profile))
    assert (result.content.reason, result.content.subject) == ("user_missing", "actor")
    projection.assert_not_awaited()
    title.assert_not_called()


@pytest.mark.parametrize("reason,subject,phrase", [
    ("profile_read_failed", "player_profile", "玩家档案读取失败"),
    ("profile_impart_read_failed", "player_impart", "玩家传承属性读取失败"),
    ("natal_treasure_read_failed", "player_natal_treasure", "本命法宝档案读取失败"),
])
def test_service_preserves_specific_rejections(reason, subject, phrase):
    error = DomainError("rejected", "fixture", {"reason": reason, "subject": subject})
    service = UserInfoCommandService(projection=AsyncMock(side_effect=error), equipped_title=Mock(return_value=None), impart_provider=Mock())
    result = asyncio.run(service.execute(context(), profile={"user_id": "active"}))
    assert (result.content.reason, result.content.subject) == (reason, subject)
    assert phrase in result.content.plain


@pytest.mark.parametrize("error", [RuntimeError("fixture"), DomainError("unmapped", "fixture")])
def test_unknown_projection_failures_remain_raising_for_host_logging(error):
    service = UserInfoCommandService(projection=AsyncMock(side_effect=error), equipped_title=Mock(return_value=None), impart_provider=Mock())
    with pytest.raises(type(error)):
        asyncio.run(service.execute(context(), profile={"user_id": "active"}))


def profile(**changes):
    value = dict(user_id="active", user_name="道友", id=7, level="初境", exp=100, stone=200,
                 hp=30, mp=40, atk=50, root="金", root_type="天灵根", root_level=2,
                 sect_id=0, level_up_rate=3, atkpractice=1, hppractice=2, mppractice=3)
    value.update(changes)
    return value


def readers(**changes):
    empty_buff = SimpleNamespace(**{name: Mock(return_value=None) for name in (
        "get_user_main_buff_data", "get_user_sub_buff_data", "get_user_sec_buff_data",
        "get_user_effect1_buff_data", "get_user_effect2_buff_data", "get_user_weapon_data", "get_user_armor_buff_data",
    )})
    storage = Mock()
    storage.get_root_rate.return_value = 1.5
    storage.get_level_power.return_value = 150
    values = dict(
        profile=Mock(return_value=profile()), rank=AsyncMock(return_value=(2, 3)),
        buff=Mock(return_value=empty_buff), attributes=Mock(return_value={"final_atk": 456}),
        storage=Mock(return_value=storage),
        catalog=SimpleNamespace(level_data=lambda: {"初境": {"spend": 2}},
                                level_rate_data=lambda: {"初境": 50}, sect_config_data=lambda: {}),
        levels=lambda: ["初境", "次境"], sect_name=Mock(return_value=None),
        partner=Mock(return_value={}), mentor=Mock(return_value={}), apprentices=Mock(return_value=[]),
        natal=Mock(return_value=None), title_display=Mock(return_value=""), record_view=Mock(return_value=1),
    )
    values.update(changes)
    return UserInfoReaders(**values)


def test_projection_preserves_details_text_attributes_and_last_activity_order():
    calls = []
    ports = readers(title_display=Mock(side_effect=lambda *a, **kw: calls.append("title") or "称号"),
                    record_view=Mock(side_effect=lambda user: calls.append("view") or 1))
    value = profile()
    details, text = asyncio.run(get_user_xiuxian_info("active", readers=ports, user_info=value, equipped_title_id="t"))
    assert details["ID"] == "active" and details["攻击力"] == "456" and details["称号"] == "称号"
    assert "攻击力: 456" in text and "称号: 称号" in text and "修为排行: 第2位" in text
    assert details["突破状态"] == "还需50修为可突破！概率：53%"
    assert calls == ["title", "view"]
    ports.profile.assert_not_called()
    ports.rank.assert_awaited_once_with("active")
    ports.title_display.assert_called_once_with("active", title_id="t")
    kwargs = ports.attributes.call_args.kwargs
    assert kwargs["buff_data_provider"] is ports.buff.return_value
    assert kwargs["base_provider"]("active")["base_atk"] == 50


def test_projection_fallback_snapshot_titles_relations_and_missing_sect_remain_compatible():
    ports = readers(partner=Mock(return_value={"partner_id": "partner", "affection": 10001}),
                    mentor=Mock(return_value={"mentor_id": "mentor"}),
                    apprentices=Mock(return_value=["a", "b", "c", "d"]),
                    natal=Mock(return_value={"name": "法宝", "level": 3}))
    ports.profile.return_value = profile(sect_id=1, sect_position=99)
    ports.storage().get_user_names_by_ids.return_value = {
        "partner": "伴侣", "mentor": "师父", "a": "甲", "b": "乙", "c": "丙", "d": "丁",
    }
    details, text = asyncio.run(get_user_xiuxian_info("active", readers=ports, user_info={"user_id": "wrong"}))
    ports.profile.assert_called_once_with("active")
    ports.title_display.assert_called_once_with("active")
    assert details["所在宗门"] == "宗门记录不存在" and details["宗门职位"] == "宗门职位未登记"
    assert details["徒弟"] == "甲、乙、丙等4人" and details["本命法宝"] == "法宝 (Lv.3)"
    assert "关系：道侣：伴侣" in text
    ports.storage().get_user_names_by_ids.assert_called_once_with(["partner", "mentor", "a", "b", "c", "d"])


@pytest.mark.parametrize("failing", ["rank", "attributes", "partner", "natal", "title_display"])
def test_projection_failure_before_record_view_does_not_update_activity(failing):
    ports = readers()
    error = RuntimeError("fixture failure")
    getattr(ports, failing).side_effect = error
    with pytest.raises(RuntimeError, match="fixture failure"):
        asyncio.run(get_user_xiuxian_info("active", readers=ports, user_info=profile()))
    ports.record_view.assert_not_called()


def test_projection_keeps_legacy_best_effort_activity_update():
    ports = readers(record_view=Mock(return_value=0))
    details, text = asyncio.run(get_user_xiuxian_info("active", readers=ports, user_info=profile()))
    assert details["ID"] == "active" and "道号: 道友" in text
    ports.record_view.assert_called_once_with("active")


def test_fresh_neutral_service_and_projection_import_without_host_or_database():
    script = r'''
import asyncio
import importlib.abc
from pathlib import Path
import sqlite3
import sys
import types
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package
class RejectHost(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith((
            "nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
        )):
            raise AssertionError(fullname)
sys.meta_path.insert(0, RejectHost())
sqlite3.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError("database opened"))
from nonebot_plugin_xiuxian_2.features.info.user_info_projection import UserInfoReaders, get_user_xiuxian_info
from nonebot_plugin_xiuxian_2.features.info.user_info_command_service import UserInfoCommandService
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
async def projection(user_id, **kw):
    assert user_id == "active" and kw["user_info"]["user_id"] == "active"
    return {"ID": user_id}, "text"
service = UserInfoCommandService(projection=projection, equipped_title=lambda u: None, impart_provider=lambda u: {})
value = asyncio.run(service.execute(CommandContext("fake", "private", user_id="active", message_id="real"),
                                    profile={"user_id": "active"})).content
assert value.user_id == "active" and value.text == "text"
from types import SimpleNamespace
profile = dict(user_id="active", user_name="Fixture", id=1, level="realm", exp=100, stone=200,
               hp=30, mp=40, atk=50, root="root", root_type="root", root_level=0,
               sect_id=0, level_up_rate=0, atkpractice=0, hppractice=0, mppractice=0)
async def rank(user_id):
    return 1, 2
buff = SimpleNamespace(**{name: lambda: None for name in (
    "get_user_main_buff_data", "get_user_sub_buff_data", "get_user_sec_buff_data",
    "get_user_effect1_buff_data", "get_user_effect2_buff_data", "get_user_weapon_data", "get_user_armor_buff_data",
)})
views = []
ports = UserInfoReaders(
    profile=lambda u: profile, rank=rank, buff=lambda u: buff,
    attributes=lambda u, **kw: {"final_atk": 50},
    storage=lambda: SimpleNamespace(get_root_rate=lambda *a, **kw: 1),
    catalog=SimpleNamespace(level_data=lambda: {"realm": {"spend": 1}},
                            level_rate_data=lambda: {"realm": 10}),
    levels=lambda: ["realm"], sect_name=lambda u: None, partner=lambda u: {}, mentor=lambda u: {},
    apprentices=lambda *a: [], natal=lambda u: None, title_display=lambda *a, **kw: "",
    record_view=lambda u: views.append(u) or 1,
)
details, text = asyncio.run(get_user_xiuxian_info("active", readers=ports, user_info=profile))
assert details["ID"] == "active" and details["攻击力"] == "50" and views == ["active"]
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr

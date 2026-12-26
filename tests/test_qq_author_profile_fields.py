from __future__ import annotations

import json
from pathlib import Path

from nonebot.adapters.qq.event import (
    C2CMessageCreateEvent,
    GroupAtMessageCreateEvent,
    GroupMessageCreateEvent,
)

from nonebot_plugin_xiuxian_2.adapters.nonebot.transport.early_inject import (
    force_author_profile_fields,
)


def _group_payload() -> dict:
    payload = json.loads(
        (Path(__file__).parent / "fixtures" / "qq_adapter_contract_events.json").read_text(
            encoding="utf-8"
        )
    )["group"]
    payload["author"]["avatar"] = "https://q.qlogo.cn/official-user-avatar"
    return payload


def test_official_qq_author_avatar_survives_group_event_validation():
    assert force_author_profile_fields()
    payload = _group_payload()

    for event_type in (GroupMessageCreateEvent, GroupAtMessageCreateEvent):
        event = event_type.model_validate(payload)
        assert event.author.avatar == payload["author"]["avatar"]


def test_official_qq_author_avatar_survives_c2c_event_validation():
    assert force_author_profile_fields()
    payload = _group_payload()
    payload.pop("group_id")
    payload.pop("group_openid")
    payload["author"] = {
        "id": "raw-c2c-user",
        "user_openid": "user-1",
        "username": "c2c-user",
        "avatar": "https://q.qlogo.cn/official-c2c-avatar",
    }

    event = C2CMessageCreateEvent.model_validate(payload)
    assert event.author.avatar == payload["author"]["avatar"]

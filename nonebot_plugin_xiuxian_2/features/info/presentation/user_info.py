from ....adapters.nonebot.player_checks import (
    get_user_profile, get_player_attributes, update_last_check_info_time,
)
from ....infrastructure.database.game_storage import XiuxianDateManage, OtherSet, UserBuffDate
from ....infrastructure.database.exact_rank_reader import run_exact_rank_read
from ....core.errors import DomainError
from ...impart.application import ImpartApplication
from ...sect.sect_info_repository import SectInfoSqlRepository
from ....paths import get_paths
from ....infrastructure.config.game_catalog import jsondata
from ..draw_user_info import draw_user_info_img, draw_user_info_img_with_default_bg
from ....infrastructure.config.main import XiuConfig
from ...buff.presentation.buff_commands import load_mentor, load_partner
from ...buff.partner_storage import get_display_apprentice_ids
from ....adapters.nonebot.framework import logger
from ...natal_treasure.natal_data import NatalTreasure
from ...title.title_data import get_equipped_title_display, get_user_equipped_title, get_title_by_id
from ..user_info_projection import (
    UserInfoReaders, _TITLE_ID_UNSET, _base_attributes_from_profile,
    get_user_xiuxian_info as project_user_info,
)
from ....adapters.nonebot.user_info import (
    xiuxian_message, xiuxian_message_, xiuxian_message_img, xiuxian_message_img_,
    _send_user_info_image,
)


_sql_message_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _profile_impart_data(user_id):
    paths = get_paths()
    application = ImpartApplication(
        paths.game_db,
        impart_database=paths.impart_db,
        player_database=paths.player_db,
    )
    try:
        return application.state(str(user_id), ensure=False)
    except Exception as exc:
        logger.opt(exception=exc).error(
            "传承属性读取失败 subject=player_impart user_id={}", user_id
        )
        raise DomainError(
            "profile_impart_read_failed",
            "player impart attributes could not be read",
            {"reason": "profile_impart_read_failed", "subject": "player_impart"},
        ) from exc


def _projection_readers():
    return UserInfoReaders(
        profile=get_user_profile,
        rank=lambda user_id: run_exact_rank_read(_sql_message(), user_id),
        buff=lambda user_id: UserBuffDate(user_id, initialize_missing=False),
        attributes=get_player_attributes,
        storage=_sql_message,
        catalog=jsondata,
        levels=lambda: OtherSet().level,
        sect_name=lambda sect_id: SectInfoSqlRepository(get_paths().game_db).get_name_by_id(sect_id),
        partner=load_partner, mentor=load_mentor, apprentices=get_display_apprentice_ids,
        natal=NatalTreasure.read_existing_data, title_display=get_equipped_title_display,
        record_view=update_last_check_info_time,
    )


async def get_user_xiuxian_info(
    user_id, *, user_info=None, equipped_title_id=_TITLE_ID_UNSET, impart_provider=None,
):
    return await project_user_info(
        user_id, readers=_projection_readers(), user_info=user_info,
        equipped_title_id=equipped_title_id, impart_provider=impart_provider,
    )

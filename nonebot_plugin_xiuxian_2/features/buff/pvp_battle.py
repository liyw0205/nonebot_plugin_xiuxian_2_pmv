"""Pure normal-PvP battle calculation adapter.

Persistence and asset mutation live in ``pvp_repository``.  This module keeps
the existing battle engine inputs isolated while that engine is migrated.
"""

from __future__ import annotations

from ..combat_settlement.scheduling import run_battle_compute
from ...core.domain.combat.fight_models import Entity
from ..combat_settlement.engine import (
    BattleSystem,
    apply_player_buffs,
    copy_battle_attributes,
    get_players_attributes,
    scoped_battle_random,
)


async def calculate_battle(challenger_id, opponent_id, bot_id=0, random_source=None, *, player_data_by_id=None):
    if player_data_by_id is not None:
        players = [player_data_by_id[str(challenger_id)], player_data_by_id[str(opponent_id)]]
    else:
        players = [get_players_attributes(challenger_id), get_players_attributes(opponent_id)]
    with scoped_battle_random(random_source):
        entities = []
        for team_id, player in enumerate(players):
            attributes = copy_battle_attributes(player["属性"])
            attributes["natal_data"] = player.get("本命法宝")
            entity = Entity(attributes, team_id=team_id)
            apply_player_buffs(entity, player)
            entities.append(entity)
        battle = BattleSystem([entities[0]], [entities[1]], bot_id)
        messages, winner, statuses = await run_battle_compute(
            battle.run_battle, actors=(challenger_id, opponent_id),
        )
    final = {}
    for item in statuses:
        for attributes in item.values():
            hp_multiplier = float(attributes.get("hp_multiplier", 1) or 1)
            mp_multiplier = float(attributes.get("mp_multiplier", 1) or 1)
            final[str(attributes["user_id"])] = (
                max(1, int(float(attributes.get("hp", 1)) / hp_multiplier)),
                max(1, int(float(attributes.get("mp", 1)) / mp_multiplier)),
            )
    winner_id = "" if winner == 2 else str((challenger_id, opponent_id)[winner])
    winner_name = "没有人" if winner == 2 else str(players[winner]["属性"]["nickname"])
    return messages, winner_id, winner_name, final


__all__ = ["calculate_battle"]

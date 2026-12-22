from __future__ import annotations

from functools import partial
import sys

from ..core.numeric import compute_fate_root_rate as _compute_fate_root_rate
from ..features.base.direct_breakthrough_effects import DirectBreakthroughEffects
from ..features.base.direct_breakthrough_inputs import direct_breakthrough_root_rate as _root_rate
from ..features.base.direct_breakthrough_rewards import (
    cap_for as _explicit_cap_for,
    mentor_breakthrough_reward_rate,
    percent_exp_reward as _explicit_percent_exp_reward,
    power_for as _explicit_power_for,
)
from ..infrastructure.random_source import SystemRandom


_PACKAGE_ROOT = __package__.rsplit(".compatibility", 1)[0]
_PARTNER_MODULE = _PACKAGE_ROOT + ".features.buff.presentation.partner"
_NUMERIC_MODULE = _PACKAGE_ROOT + ".infrastructure.database.number_binding"
_UTILS_MODULE = _PACKAGE_ROOT + ".adapters.nonebot.message_helpers"
_DEFAULT_MENTOR_BREAKTHROUGH_REWARD_LIMIT = 27
_DEFAULT_MENTOR_HISTORY_LIMIT = 50


def _pure_mentor_breakthrough_reward_rate(apprentice_level, config):
    return mentor_breakthrough_reward_rate(apprentice_level, legacy_rank_fallback=True, **config)


def _loaded_partner_rules(defaults):
    """Read already-loaded test/runtime hooks without importing legacy partner."""
    module = sys.modules.get(_PARTNER_MODULE)
    if module is None:
        return defaults
    return {
        "reward_limit": getattr(module, "MENTOR_BREAKTHROUGH_REWARD_LIMIT", defaults["reward_limit"]),
        "history_limit": getattr(module, "MENTOR_HISTORY_LIMIT", defaults["history_limit"]),
        "reward_rate": getattr(module, "_mentor_breakthrough_reward_rate", defaults["reward_rate"]),
        "runtime_random": getattr(module, "runtime_random", defaults["runtime_random"]),
    }


def direct_breakthrough_root_rate(row, roots=None, *, compute_fate_root_rate=None):
    if roots is None:
        roots = row.get("_direct_breakthrough_roots")
    if roots is None:
        from ..infrastructure.config.game_catalog import jsondata

        roots = jsondata.root_data()
    if compute_fate_root_rate is None:
        numeric = sys.modules.get(_NUMERIC_MODULE)
        compute_fate_root_rate = getattr(numeric, "compute_fate_root_rate", _compute_fate_root_rate)
    return _root_rate(row, roots, fate_root_calculator=compute_fate_root_rate)


def _power_for(row, exp, *, level_data=None, roots=None, compute_fate_root_rate=None):
    if level_data is None:
        from ..infrastructure.config.game_catalog import jsondata

        level_data = jsondata.level_data()

    if roots is None:
        roots = row.get("_direct_breakthrough_roots")
    if roots is None:
        from ..infrastructure.config.game_catalog import jsondata

        roots = jsondata.root_data()
    if compute_fate_root_rate is None:
        numeric = sys.modules.get(_NUMERIC_MODULE)
        compute_fate_root_rate = getattr(numeric, "compute_fate_root_rate", _compute_fate_root_rate)
    return _explicit_power_for(
        row, exp, level_data=level_data, root_data=roots,
        fate_root_calculator=compute_fate_root_rate,
    )


def _cap_for(row, *, level_data=None, levels=None, closing_exp_upper_limit=None):
    if levels is None or closing_exp_upper_limit is None:
        from ..infrastructure.config.main import XiuConfig

        config = XiuConfig()
        levels = config.level
        closing_exp_upper_limit = config.closing_exp_upper_limit
    if level_data is None:
        from ..infrastructure.config.game_catalog import jsondata

        level_data = jsondata.level_data()
    return _explicit_cap_for(
        row, level_data=level_data, levels=levels, closing_exp_upper_limit=closing_exp_upper_limit,
    )


def _refresh_titles(user_id):
    from ..features.title.title_data import check_and_unlock_titles

    check_and_unlock_titles(user_id)


def _percent_exp_reward(*args, level_data, rank_map, **kwargs):
    return _explicit_percent_exp_reward(
        *args, level_data=level_data, rank_resolver=rank_map.get, **kwargs,
    )


def _loaded_percent_reward(default):
    numeric = sys.modules.get(_NUMERIC_MODULE)
    return getattr(numeric, "percent_exp_reward", default)


class LegacyDirectBreakthroughEffects(DirectBreakthroughEffects):
    def __init__(self, game_database, player_database, *, players_dir=None, power_for=None, cap_for=None, refresh_titles=None):
        if players_dir is None:
            from ..paths import get_paths

            players_dir = get_paths().players
        self.cap_for = cap_for or _cap_for
        self.power_for = power_for or _power_for
        rank_map = {}
        level_data = {}
        config = None
        try:
            from ..infrastructure.config.main import XiuConfig, convert_rank
            from ..infrastructure.config.game_catalog import jsondata

            config = XiuConfig()
            level_data = jsondata.level_data()
            levels = convert_rank("江湖好手")[1]
            rank_map = {
                level: len(levels) - index - 1
                for index, level in enumerate(levels)
            }
            if cap_for is None:
                self.cap_for = partial(
                    _cap_for, level_data=level_data, levels=tuple(config.level),
                    closing_exp_upper_limit=config.closing_exp_upper_limit,
                )
            if power_for is None:
                numeric = sys.modules.get(_NUMERIC_MODULE)
                self.power_for = partial(
                    _power_for, level_data=level_data, roots=jsondata.root_data(),
                    compute_fate_root_rate=getattr(numeric, "compute_fate_root_rate", _compute_fate_root_rate),
                )
        except (ImportError, KeyError, OSError, RuntimeError, ValueError):
            # Compatibility harnesses may construct this before host startup.
            config = None
        utils = sys.modules.get(_UTILS_MODULE)
        percent_exp_reward = _loaded_percent_reward(partial(
            _percent_exp_reward, level_data=level_data, rank_map=rank_map,
        ))
        number_to = getattr(utils, "number_to", str) if utils else str
        config = config or type("_BreakthroughConfig", (), {})()
        relation_rules = {
            "reward_limit": _DEFAULT_MENTOR_BREAKTHROUGH_REWARD_LIMIT,
            "history_limit": getattr(config, "mentor_history_limit", _DEFAULT_MENTOR_HISTORY_LIMIT),
            "reward_rate": partial(
                _pure_mentor_breakthrough_reward_rate,
                config={
                    "base_rate": getattr(config, "mentor_breakthrough_reward_base_rate", 0.005),
                    "min_rate": getattr(config, "mentor_breakthrough_reward_min_rate", 0.001),
                    "max_rate": getattr(config, "mentor_breakthrough_reward_max_rate", 0.01),
                    "rank_map": rank_map,
                },
            ),
            "runtime_random": SystemRandom(),
        }
        super().__init__(
            game_database, player_database, players_dir=players_dir,
            power_for=self.power_for, cap_for=self.cap_for, percent_exp_reward=percent_exp_reward,
            relation_rules=relation_rules, format_number=number_to,
            refresh_titles=refresh_titles or _refresh_titles,
        )

    def _planning_dependencies(self):
        rules = _loaded_partner_rules(self._relation_defaults)
        percent_exp_reward = _loaded_percent_reward(self._percent_exp_reward)
        utils = sys.modules.get(_UTILS_MODULE)
        number_to = getattr(utils, "number_to", self._number_to) if utils else self._number_to
        return rules, percent_exp_reward, number_to

    def _invalidate(self, category, fields):
        legacy = sys.modules.get(_PACKAGE_ROOT + ".infrastructure.database.player_data_access")
        invalidate = getattr(legacy, "invalidate_player_data_cache", None)
        if callable(invalidate):
            invalidate(category, fields)


__all__ = ["LegacyDirectBreakthroughEffects"]

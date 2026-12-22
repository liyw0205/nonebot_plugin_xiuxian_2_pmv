"""Explicit production projections for an already committed direct breakthrough."""

from __future__ import annotations

from collections.abc import Mapping
import json
from math import isfinite
from pathlib import Path

from ...core.errors import DomainError
from ...core.numeric import as_int_like
from ...infrastructure.database import DatabaseUnitOfWork
from ..buff.closing_log import log_closing_event_once
from ..game_events.statistics import GameEventStatisticsRepository
from .breakthrough_relations import DirectBreakthroughRelations


class DirectBreakthroughEffects:
    """Keep statistics, logs, relation rewards and title refresh replayable.

    Callers supply loaded rules and calculators. No host configuration, global
    paths, presentation module or default title callback is resolved here.
    """

    def __init__(
        self, game_database, player_database, *, players_dir, power_for, cap_for,
        percent_exp_reward, relation_rules, format_number, refresh_titles,
        cache_invalidator=None,
    ):
        for name, function in (
            ("power_for", power_for), ("cap_for", cap_for),
            ("percent_exp_reward", percent_exp_reward), ("format_number", format_number),
            ("refresh_titles", refresh_titles),
        ):
            if not callable(function):
                self._config_error(name)
        if cache_invalidator is not None and not callable(cache_invalidator):
            self._config_error("cache_invalidator")
        self._validate_rules(relation_rules)
        self.game_database = Path(game_database)
        self.player_database = Path(player_database)
        self.players_dir = Path(players_dir)
        self.power_for, self.cap_for = power_for, cap_for
        self._percent_exp_reward = percent_exp_reward
        self._number_to = format_number
        self._relation_defaults = dict(relation_rules)
        self.refresh_titles = refresh_titles
        self.cache_invalidator = cache_invalidator
        self.statistics = GameEventStatisticsRepository(self.player_database)
        self.relations = DirectBreakthroughRelations(
            self.game_database, self.player_database, power_for=power_for, cap_for=cap_for,
        )

    @staticmethod
    def _config_error(subject):
        raise DomainError(
            "breakthrough_effects_config_invalid", "direct breakthrough effects configuration is invalid",
            {"reason": "breakthrough_effects_config_invalid", "subject": str(subject)},
        )

    @classmethod
    def _validate_rules(cls, rules):
        if not isinstance(rules, Mapping):
            cls._config_error("relation_rules")
        for name in ("reward_limit", "history_limit"):
            try:
                if int(rules[name]) <= 0:
                    cls._config_error(name)
            except (KeyError, TypeError, ValueError, OverflowError):
                cls._config_error(name)
        if not callable(rules.get("reward_rate")):
            cls._config_error("reward_rate")
        if not callable(getattr(rules.get("runtime_random"), "randint", None)):
            cls._config_error("runtime_random")

    def _planning_dependencies(self):
        return self._relation_defaults, self._percent_exp_reward, self._number_to

    def _require_player_database(self):
        if not self.player_database.is_file():
            raise DomainError(
                "breakthrough_relation_database_unavailable", "direct breakthrough player database unavailable",
                {"reason": "breakthrough_relation_database_unavailable", "subject": "player"},
            )

    def plan_relations(self, game, user, new_level, occurred_at):
        self._require_player_database()
        rules, percent_exp_reward, number_to = self._planning_dependencies()
        self._validate_rules(rules)
        if not callable(percent_exp_reward):
            self._config_error("percent_exp_reward")
        if not callable(number_to):
            self._config_error("format_number")
        source_id = str(user["user_id"])
        plans = []
        with DatabaseUnitOfWork(self.player_database, read_only=True) as player:
            pair = player.query_one("SELECT * FROM partner WHERE user_id=?", (source_id,)) or {}
            target_id = str(pair.get("partner_id") or "")
            reciprocal = player.query_one("SELECT * FROM partner WHERE user_id=?", (target_id,)) or {}
            target = game.query_one("SELECT * FROM user_xiuxian WHERE user_id=? ORDER BY rowid LIMIT 1", (target_id,))
            if target and target_id != source_id and str(reciprocal.get("partner_id")) == source_id:
                amount = min(
                    percent_exp_reward(as_int_like(user["exp"]), 0.01, new_level, apply_rank_suppress=False, anchor="gap"),
                    int(as_int_like(target["exp"]) * 0.1),
                )
                if amount > 0 and rules["runtime_random"].randint(1, 100) <= min(40 + as_int_like(pair.get("affection")) // 1000, 50):
                    plans.append({
                        "kind": "partner", "source_id": source_id, "target_id": target_id,
                        "bind_time": str(pair.get("bind_time") or ""),
                        "target_bind_time": str(reciprocal.get("bind_time") or ""),
                        "reward_exp": amount, "occurred_at": occurred_at,
                        "source_description": f"突破{new_level}，道侣共享修为：{number_to(amount)}",
                        "target_description": f"道侣突破{new_level}，获得共享修为：{number_to(amount)}",
                        "message": f"\n道侣{target['user_name']}感受到你的突破，获得{number_to(amount)}修为！",
                    })
            apprentice = player.query_one("SELECT * FROM mentor WHERE user_id=?", (source_id,)) or {}
            mentor_id = str(apprentice.get("mentor_id") or "")
            mentor = player.query_one("SELECT * FROM mentor WHERE user_id=?", (mentor_id,)) or {}
            target = game.query_one("SELECT * FROM user_xiuxian WHERE user_id=? ORDER BY rowid LIMIT 1", (mentor_id,))
            children = json.loads(mentor.get("apprentice_ids") or "[]")
            count = as_int_like(apprentice.get("breakthrough_reward_count"))
            if target and mentor_id != source_id and source_id in [str(v) for v in children] and 0 <= count < int(rules["reward_limit"]):
                depends_on_partner = bool(plans and plans[0]["target_id"] == mentor_id)
                exp = as_int_like(target["exp"])
                if depends_on_partner:
                    exp += plans[0]["reward_exp"]
                cap = int(self.cap_for(target))
                try:
                    reward_rate = float(rules["reward_rate"](new_level))
                    if not isfinite(reward_rate) or reward_rate < 0:
                        self._config_error("reward_rate")
                except (TypeError, ValueError, OverflowError):
                    self._config_error("reward_rate")
                amount = min(int(exp * reward_rate), cap - exp)
                if amount > 0:
                    plans.append({
                        "kind": "mentor", "source_id": source_id, "target_id": mentor_id,
                        "bind_time": str(apprentice.get("bind_time") or ""),
                        "reward_exp": amount, "max_exp": cap, "occurred_at": occurred_at,
                        "reward_limit": rules["reward_limit"], "history_limit": rules["history_limit"],
                        "depends_on_partner": depends_on_partner,
                        "source_description": f"突破{new_level}，师父{target['user_name']}获得返修{number_to(amount)}",
                        "target_description": f"徒弟{user['user_name']}突破{new_level}，获得返修{number_to(amount)}",
                        "message": f"\n师父{target['user_name']}因徒弟突破{new_level}，获得{number_to(amount)}修为返修！",
                    })
        return plans

    def _log(self, user_id, message, event_id, occurred_at):
        log_closing_event_once(
            user_id=user_id, message=message, event_id=event_id, occurred_at=occurred_at,
            player_database=self.player_database, players_dir=self.players_dir,
            resolve_impersonation=False,
        )

    def _invalidate(self, category, fields):
        if self.cache_invalidator is not None:
            self.cache_invalidator(category, fields)

    def on_settled(self, *, payload, event_id):
        user_id, occurred_at = str(payload["user_id"]), payload["occurred_at"]
        self._require_player_database()
        self.statistics.record(
            event_id=event_id, user_id=user_id, increments=payload["statistics"], occurred_at=occurred_at,
        )
        self._invalidate("statistics", payload["statistics"])
        self._log(user_id, payload["log_message"], f"{event_id}:log", occurred_at)
        partner_applied = False
        messages = []
        for intent in payload["relations"]:
            kind = intent["kind"]
            relation_id = f"{event_id}:{kind}"
            reward = self.relations.settle(
                payload["operation_id"], relation_id, intent,
                skip=bool(intent.get("depends_on_partner") and not partner_applied),
            )
            if reward is None:
                continue
            if kind == "partner":
                partner_applied = True
            else:
                self._invalidate("statistics", ("师父突破返修", "徒弟突破回馈"))
                self._invalidate("mentor", ("breakthrough_reward_count", "mentor_history"))
            suffix = f"（{reward['reward_count']}/{reward['reward_limit']}）" if kind == "mentor" else ""
            prefix = "[师徒] " if kind == "mentor" else ""
            for side in ("source", "target"):
                self._log(reward[f"{side}_id"], prefix + reward[f"{side}_description"] + suffix, f"{relation_id}:{side}:log", occurred_at)
            messages.append(reward["message"])
        self.refresh_titles(user_id)
        return "".join(messages)


__all__ = ["DirectBreakthroughEffects"]

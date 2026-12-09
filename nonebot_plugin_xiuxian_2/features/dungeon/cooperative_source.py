import json
import random
from copy import deepcopy
from contextlib import contextmanager, ExitStack

from ...infrastructure.database import DatabaseUnitOfWork
from .cooperative_domain import integer, reject
from .explore_encounters import JINJIE_LIST, boss_info, minion_info
from .team_application import DungeonTeamApplication


class CooperativeSource:
    def __init__(self, game_database, player_database, data_dir):
        self.player_database = player_database
        self.data_dir = data_dir
        self.teams = DungeonTeamApplication(player_database, game_database=game_database)

    @contextmanager
    def lock(self):
        # Reserve the player writer briefly while game already has its writer.
        # No player rows are written; both live sources are stable during freeze.
        with ExitStack() as stack:
            stack.enter_context(DatabaseUnitOfWork(self.player_database, immediate=True, timeout=2, require_exists=True))
            impart = self.data_dir / "xiuxian_impart.db"
            if impart.is_file():
                stack.enter_context(DatabaseUnitOfWork(impart, immediate=True, timeout=2, require_exists=True))
            yield

    def team(self, uid):
        team_id = self.teams.team_id_for_user(uid)
        return self.teams.team_info(team_id) if team_id else None

    def profiles(self, uow, team):
        realms = json.loads((self.data_dir / "境界.json").read_text(encoding="utf-8"))
        result = {}
        for uid in team["members"]:
            rows = uow.query_all("SELECT user_id,user_name,level,exp FROM user_xiuxian WHERE user_id=?", (uid,))
            if len(rows) != 1 or rows[0]["level"] not in realms:
                reject("profile_missing", uid)
            profile = rows[0]
            main = next((value for value in sorted(JINJIE_LIST, key=len, reverse=True) if profile["level"].startswith(value)), None)
            if main is None:
                reject("profile_missing", uid)
            profile["realm_index"] = JINJIE_LIST.index(main)
            profile["realm"] = main
            profile["realm_exp"] = integer(realms[profile["level"]]["exp"], "exp", uid)
            result[uid] = profile
        if max(row["realm_index"] for row in result.values()) - min(row["realm_index"] for row in result.values()) > 1:
            reject("realm_gap")
        return result

    def freeze(self, uow, team, seed):
        from ..combat_settlement.engine import get_players_attributes
        from ...infrastructure.database.game_storage import get_base_attributes, get_final_attributes
        from ..natal_treasure.natal_data import NatalTreasure
        from ..pet.storage import get_user_pet_for_battle

        profiles = self.profiles(uow, team)
        players = {}
        with ExitStack() as stack:
            player_uow = stack.enter_context(DatabaseUnitOfWork(self.player_database, read_only=True, require_exists=True))
            impart_path = self.data_dir / "xiuxian_impart.db"
            impart_uow = stack.enter_context(DatabaseUnitOfWork(impart_path, read_only=True, require_exists=True)) if impart_path.is_file() else None
            for uid in team["members"]:
                base = get_base_attributes(uid, user_info=uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (uid,)))
                buff = self.existing(uow, "BuffInfo", uid)
                for field in ("main_buff", "sub_buff", "sec_buff", "effect1_buff", "effect2_buff", "faqi_buff", "armor_buff", "atk_buff"):
                    buff[field] = integer(buff.get(field) or 0, field, uid)
                impart = self.impart(impart_uow, uid)
                accessory = self.existing(player_uow, "player_accessory", uid)
                if accessory:
                    accessory["equipped"] = json.loads(accessory["equipped"]) if isinstance(accessory.get("equipped"), str) else accessory.get("equipped", {})
                    if not isinstance(accessory["equipped"], dict):
                        reject("profile_missing", uid)
                tianti = self.existing(player_uow, "tianti_info", uid)
                tianti["tianti_hp"] = integer(tianti.get("tianti_hp") or 0, "tianti_hp", uid)
                natal = self.existing(player_uow, "natal_treasure", uid)
                natal = NatalTreasure(uid)._decode_data(natal) if natal.get("form") not in (None, "", 0, "0") else None
                pet = self.pet(player_uow, uid)
                final = get_final_attributes(uid, include_current=False, base_provider=lambda _: base,
                                             buff_info_provider=lambda _: buff, impart_provider=lambda _: impart,
                                             accessory_provider=lambda _: accessory, tianti_provider=lambda _: tianti)
                player = deepcopy(get_players_attributes(uid, attribute_provider=lambda *args, **kwargs: final,
                                  buff_info_provider=lambda _: buff, natal_provider=lambda _: natal,
                                  pet_provider=lambda _: get_user_pet_for_battle(uid, pet_provider=lambda _: pet)))
                attributes = player.get("属性", {})
                if str(attributes.get("user_id")) != uid:
                    reject("profile_missing", uid)
                for key in ("max_hp", "max_mp", "attack"):
                    attributes[key] = integer(attributes.get(key), key, uid)
                if not attributes["max_hp"] or not attributes["attack"]:
                    reject("profile_missing", uid)
                attributes["current_hp"], attributes["current_mp"] = attributes["max_hp"], attributes["max_mp"]
                players[uid] = player
        return {"players": players, "enemies": self.enemies(profiles, seed), "levels": {uid: row["level"] for uid, row in profiles.items()}}

    @staticmethod
    def existing(uow, table, uid):
        if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)) is None:
            return {}
        rows = uow.query_all(f'SELECT * FROM "{table}" WHERE user_id=?', (uid,))
        if len(rows) > 1:
            reject("profile_missing", uid)
        return rows[0] if rows else {}

    @staticmethod
    def impart(uow, uid):
        from ..impart.legacy_state import effective_state_row

        if uow is None or uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='xiuxian_impart'") is None:
            return {}
        row = effective_state_row(uow, uid) or {}
        return {key: value or 0 for key, value in row.items() if key in ("impart_hp_per", "impart_mp_per", "impart_atk_per", "impart_know_per", "impart_burst_per", "boss_atk", "crit_damage_reduction")}

    def pet(self, uow, uid):
        from ..pet.storage import _row_to_pet

        meta = self.existing(uow, "player_pet", uid)
        legacy = meta.get("active")
        if isinstance(legacy, str):
            try:
                decoded = json.loads(legacy)
            except json.JSONDecodeError:
                decoded = None
            if isinstance(decoded, dict):
                legacy = decoded
        if isinstance(legacy, dict):
            return legacy
        if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='player_pet_item'") is None:
            if meta.get("active_uid") or legacy:
                reject("profile_missing", uid)
            return None
        rows = uow.query_all("SELECT * FROM player_pet_item WHERE user_id=? AND (is_active=1 OR uid=?)", (uid, meta.get("active_uid") or legacy or ""))
        if len(rows) > 1 or (not rows and (meta.get("active_uid") or legacy)):
            reject("profile_missing", uid)
        return _row_to_pet(rows[0]) if rows else None

    def enemies(self, profiles, seed):
        from ..combat_settlement.engine import get_boss_attributes

        pool = json.loads((self.data_dir / "副本" / "副本.json").read_text(encoding="utf-8"))
        skills = json.loads((self.data_dir / "功法" / "boss神通.json").read_text(encoding="utf-8"))
        def legal_template(row):
            ids = [key for entry in row.get("monster_templates", {}).values() for key in entry.get("skill_pool", [])]
            ids.extend(row.get("boss", {}).get("skills", []))
            for key in ids:
                data = skills.get(str(key))
                if not data:
                    return False
                if data.get("skill_type") in (101, 102, 104) and type(data.get("atkvalue")) not in (int, float):
                    return False
            return True
        pool = [row for row in pool if row.get("monster_templates", {}).get("common") and row.get("monster_templates", {}).get("elite") and row.get("boss", {}).get("name")]
        pool = [row for row in pool if legal_template(row)]
        if not pool:
            reject("template_missing")
        rng = random.Random(seed)
        template = rng.choice(pool)
        profile = max(profiles.values(), key=lambda row: (row["realm_index"], row["realm_exp"]))
        result = []
        for kind in ("common", "elite", "boss"):
            info = boss_info(template, rng) if kind == "boss" else minion_info(template, kind, rng)
            if not info.get("name") or not info.get("skills"):
                reject("template_missing", kind)
            # Catalog health ranges are percentages of the realm anchor here;
            # this trial has its own scaling, not ordinary dungeon scaling.
            base = profile["realm_exp"]
            hp = max(1, int(base * info["hp_base_multiplier"] / 100))
            enemy = {"name": info["name"], "jj": profile["realm"], "气血": hp, "总血量": hp,
                           "真元": max(1, int(base * info["mp_base_multiplier"])),
                           "攻击": max(1, int(base * info["attack_base_multiplier"])),
                           "skills": info["skills"], "monster_type": "boss" if kind == "boss" else "minion"}
            enemy["battle_data"] = {"属性": get_boss_attributes(enemy, 0)["属性"],
                                    "技能": {str(key): deepcopy(skills[str(key)]) for key in info["skills"]}, "增益": []}
            result.append(enemy)
        return result

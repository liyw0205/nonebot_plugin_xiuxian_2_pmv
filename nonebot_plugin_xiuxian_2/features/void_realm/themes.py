"""Stable route affinities, independent of the legacy four-theme pools."""

from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType


@dataclass(frozen=True)
class RouteTheme:
    name: str
    weights: tuple[int, ...]
    neighbors: tuple[str, ...]
    normals: tuple[str, ...]
    elites: tuple[str, ...]
    boss: str
    events: tuple[str, ...]
    skill_tags: tuple[str, ...]
    equipment_tags: tuple[str, ...]
    item_tags: tuple[str, ...]


NODE_KINDS = ("normal", "elite", "fortune", "encounter", "shop", "accident")
PREVIOUS_ROUND_WEIGHT = 5
NEW_ROUND_WEIGHT = 10
ROUTE_THEMES = MappingProxyType({key: RouteTheme(*row) for key, *row in (
    ("thorn", "蚀棘幽林", (3, 3, 5, 5, 1, 5), ("herb", "dream"),
     ("vr_m_spore", "vr_m_vine"), ("vr_e_venom",), "vr_b_thorn", ("vr_ev_thorn_path", "vr_ev_spring"),
     ("毒", "净化"), ("poison", "cleanse"), ("antidote", "cleanse")),
    ("ember", "赤焰熔谷", (5, 3, 3, 3, 3, 5), ("lightning", "star"),
     ("vr_m_spark", "vr_m_lava"), ("vr_e_ember",), "vr_b_ash", ("vr_ev_lava_flow", "vr_ev_anvil"),
     ("火", "引爆"), ("fire", "energy"), ("energy", "antidote")),
    ("mirror", "寒渊镜湖", (3, 3, 5, 5, 3, 3), ("dream", "herb"),
     ("vr_m_frost", "vr_m_ice_mirror"), ("vr_e_frost",), "vr_b_lake", ("vr_ev_frozen_lake", "vr_ev_spring", "vr_ev_mirror_chest"),
     ("冰", "迟缓", "净化"), ("slow", "cleanse"), ("swift", "cleanse")),
    ("lightning", "天雷绝岭", (5, 5, 3, 3, 1, 3), ("ember", "star"),
     ("vr_m_thunder",), ("vr_e_reaver",), "vr_b_thunder", ("vr_ev_thunder_ledge", "vr_ev_echo"),
     ("蓄力", "打断", "穿甲"), ("charge", "energy"), ("focus", "ward")),
    ("sword", "万剑古冢", (5, 3, 3, 3, 1, 3), ("bastion", "void"),
     ("vr_m_blade", "vr_m_sword_wisp"), ("vr_e_mirror",), "vr_b_sword", ("vr_ev_sword_array", "vr_ev_anvil"),
     ("双击", "穿甲", "直伤"), ("double", "crit"), ("attack", "fury")),
    ("bastion", "玄甲古城", (3, 5, 3, 3, 3, 1), ("sword", "herb"),
     ("vr_m_stone", "vr_m_clockwork"), ("vr_e_armor",), "vr_b_city", ("vr_ev_city_workshop", "vr_ev_anvil", "vr_ev_sealed_gate"),
     ("护盾", "反伤", "反击"), ("shield", "riposte"), ("ward", "iron")),
    ("dream", "幻梦迷城", (3, 3, 5, 5, 1, 5), ("thorn", "mirror", "void"),
     ("vr_m_bat", "vr_m_dream_eater"), ("vr_e_mirror",), "vr_b_gate", ("vr_ev_dream_door", "vr_ev_camp"),
     ("迷", "净化", "清明"), ("miss", "cleanse"), ("clear_eye", "cleanse")),
    ("herb", "灵药百谷", (1, 3, 5, 5, 5, 1), ("thorn", "mirror", "bastion"),
     ("vr_m_herb",), ("vr_e_herb",), "vr_b_garden", ("vr_ev_herb_garden", "vr_ev_spring", "vr_ev_vials"),
     ("治疗", "回能", "净化"), ("heal", "energy"), ("hp", "energy", "vital")),
    ("star", "星陨荒原", (5, 5, 3, 3, 1, 3), ("ember", "lightning", "void"),
     ("vr_m_acolyte", "vr_m_meteor"), ("vr_e_star",), "vr_b_star", ("vr_ev_star_crater", "vr_ev_echo"),
     ("蓄力", "暴击", "追击"), ("charge", "crit"), ("focus", "attack")),
    ("void", "虚空裂隙", (5, 5, 3, 3, 1, 5), ("sword", "dream", "star"),
     ("vr_m_rat", "vr_m_phase"), ("vr_e_reaver",), "vr_b_void", ("vr_ev_void_trade", "vr_ev_echo", "vr_ev_tax_shadow"),
     ("跨系", "标记", "穿甲"), ("mixed", "double"), ("spirit", "focus")),
)})
EQUIPMENT_THEMES = MappingProxyType({"vr_eq_" + key: tags for key, tags in (
    ("venom_fang", ("thorn",)), ("molten_edge", ("ember",)),
    ("ice_string", ("mirror",)), ("thunder_pike", ("lightning",)),
    ("tomb_sword", ("sword", "dream")), ("iron_fist", ("bastion",)),
    ("dream_edge", ("dream", "thorn")), ("meteor_bow", ("star", "sword")),
    ("vine_armor", ("thorn", "herb")), ("lava_robe", ("ember", "bastion")),
    ("lake_robe", ("mirror", "bastion")), ("thunder_armor", ("lightning", "star")),
    ("dream_robe", ("dream",)), ("city_armor", ("bastion",)),
    ("clear_bead", ("herb", "dream", "general")), ("purge_bell", ("dream", "sword")),
    ("herb_knot", ("herb", "general")), ("overflow_vial", ("herb", "general")),
    ("star_compass", ("star", "void")), ("hunt_token", ("void", "bastion")),
    ("stun_chime", ("lightning", "mirror")), ("thunder_seed", ("lightning", "ember")),
    ("mixed_prism", ("void", "thorn", "ember")), ("supply_seal", ("herb", "general")),
    ("shield_flow", ("bastion", "herb")),
)})


def theme_name(theme, content_version):
    if content_version in ("vr_3", "vr_4") and theme in ROUTE_THEMES:
        return ROUTE_THEMES[theme].name
    from .content import themes_for
    return themes_for(content_version).get(theme, ("未知主题",))[0]


@lru_cache(maxsize=4096)
def content_tags(kind, definition):
    """An item can match several themes, but its highest tier wins only once."""
    from .content import ENEMIES, EQUIPMENT, ITEMS, SKILLS
    if kind == "equipment" and definition in EQUIPMENT_THEMES:
        return EQUIPMENT_THEMES[definition]
    if kind == "item" and definition in ("vr_it_disrupt", "vr_it_shield_sunder"):
        return ("lightning", "sword") if definition == "vr_it_disrupt" else ("sword", "bastion")
    result = []
    for key, theme in ROUTE_THEMES.items():
        if kind == "enemy":
            matches = definition in (*theme.normals, *theme.elites, theme.boss)
        elif kind == "event":
            matches = definition in theme.events
        elif kind == "skill":
            matches = bool(set(SKILLS[definition].tags).intersection(theme.skill_tags))
        elif kind == "equipment":
            mechanic = EQUIPMENT[definition].mechanic
            matches = any(tag in mechanic for tag in theme.equipment_tags)
        elif kind == "item":
            item = ITEMS[definition]
            matches = any(tag in definition for tag in theme.item_tags)
            if item.op == "recover" or item.op == "permanent" and item.params.get("stat") == "max_hp":
                # Recovery remains in the public pool on every route.
                matches = key == "herb"
        else:
            raise ValueError("route_content_kind_invalid")
        if matches:
            result.append(key)
    if (kind == "event" and definition in ("vr_ev_spring", "vr_ev_anvil", "vr_ev_camp", "vr_ev_echo")
            or kind == "item" and ITEMS[definition].op in ("recover", "cleanse", "antidote")):
        result.append("general")
    return tuple(result) or ("general",)


def affinity_weight(theme, tags):
    if theme not in ROUTE_THEMES:
        raise ValueError("route_theme_invalid")
    return max((8 if tag == theme else 4 if tag in ROUTE_THEMES[theme].neighbors else
                2 if tag == "general" else 1 for tag in tags), default=2)


def themed_pick(rng, key, values, theme, kind, *, exclude=(), general=()):
    pool = tuple(value for value in values if value not in exclude)
    if not pool:
        pool = tuple(value for value in general if value not in exclude) or tuple(general) or tuple(values)
    if not pool:
        raise ValueError("route_content_pool_empty")
    return rng.weighted(key, pool, [affinity_weight(theme, content_tags(kind, value)) for value in pool])

from nonebot_plugin_xiuxian_2.features.buff.normal_training_planner import plan_normal_training


class FixedRandom:
    def __init__(self, *, rate=1.0, mining=10000):
        self.rate = rate
        self.mining = mining
        self.calls = []

    def uniform(self, low, high):
        self.calls.append(("uniform", low, high))
        return self.rate

    def randint(self, low, high):
        self.calls.append(("randint", low, high))
        return self.mining


def test_cultivation_keeps_cap_rounding_and_spirit_vein_snapshot():
    random_source = FixedRandom(rate=1.3)
    plan = plan_normal_training(
        level="realm", current_exp=145, root_type="root", root_level=0,
        realm_order=("realm", "next"),
        realm_data={"realm": {"spend": 1.5}, "next": {"power": 101.9}},
        root_data={"root": {"type_speeds": 2}},
        closing_exp=100, closing_exp_upper_limit=1.5,
        main_rate=0.2, closing_rate=0.1, blessed_rate=0.5,
        spirit_vein_multiplier=1.2, spirit_vein_message="vein active",
        random_source=random_source,
    )

    assert (plan.kind, plan.exp_cap, plan.reward, plan.spirit_vein_message) == (
        "cultivation", 151, 6, "vein active",
    )
    assert random_source.calls == [("uniform", 0.9, 1.3)]


def test_reward_preserves_legacy_float_evaluation_order():
    plan = plan_normal_training(
        level="realm", current_exp=0, root_type="root", root_level=0,
        realm_order=("realm", "next"),
        realm_data={"realm": {"spend": 0.1}, "next": {"power": 1000}},
        root_data={"root": {"type_speeds": 0.1}},
        closing_exp=1007.0355163116865, closing_exp_upper_limit=1,
        main_rate=0.01, closing_rate=0.03, blessed_rate=0.05,
        spirit_vein_multiplier=1, spirit_vein_message="",
        random_source=FixedRandom(),
    )

    assert plan.reward == 11


def test_fate_root_uses_root_level_tiers_and_mining_keeps_separate_reward():
    fate = plan_normal_training(
        level="realm", current_exp=0, root_type="命运道果", root_level=6,
        realm_order=("realm", "next"),
        realm_data={"realm": {"spend": 2}, "next": {"power": 1000}},
        root_data={
            "永恒道果": {"type_speeds": 2},
            "命运道果": {"type_speeds": 0.6},
        },
        closing_exp=10, closing_exp_upper_limit=1,
        main_rate=0, closing_rate=0, blessed_rate=0,
        spirit_vein_multiplier=1, spirit_vein_message="",
        random_source=FixedRandom(),
    )
    mining_random = FixedRandom(rate=1.2, mining=10001)
    mining = plan_normal_training(
        level="realm", current_exp=0, root_type="伪灵根", root_level=0,
        realm_order=("realm", "next"),
        realm_data={"realm": {"spend": 1}, "next": {"power": 1000}},
        root_data={"伪灵根": {"type_speeds": 0.1}},
        closing_exp=10, closing_exp_upper_limit=1,
        main_rate=0, closing_rate=0, blessed_rate=0,
        spirit_vein_multiplier=9, spirit_vein_message="must not apply to mining",
        random_source=mining_random,
    )

    assert (fate.root_rate, fate.power_multiplier, fate.reward) == (5.5, 11.0, 110)
    assert (mining.kind, mining.reward, mining.spirit_vein_message) == ("mining", 12001, "")
    assert mining_random.calls == [("uniform", 0.9, 1.3), ("randint", 10000, 300000)]

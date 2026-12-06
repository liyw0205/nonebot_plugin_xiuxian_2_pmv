import json
import os
import unittest
from collections import Counter
from copy import deepcopy
from itertools import product
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from PIL import Image

from nonebot_plugin_xiuxian_2.features.void_realm.content import (
    ENEMIES, EQUIPMENT, EVENTS, ITEMS, SKILLS, enemy_ids, equipment_ids, events_for, skill_ids,
)
from nonebot_plugin_xiuxian_2.features.void_realm.map import (
    LEGACY_MAP_PROFILE, MAP_PROFILE, make_map, reward_offer, selected_node, validate_themed_round,
)
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.route_image import (
    HEIGHT, WIDTH, SLOT_CENTERS, RouteImageRenderer, edge_points, positions,
)
from nonebot_plugin_xiuxian_2.features.void_realm.route_map import project_route_map, route_text
from nonebot_plugin_xiuxian_2.features.void_realm.run import Run, new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.screens import run_screen
from nonebot_plugin_xiuxian_2.features.void_realm.themes import (
    NEW_ROUND_WEIGHT, PREVIOUS_ROUND_WEIGHT, ROUTE_THEMES, affinity_weight, content_tags, themed_pick,
)


class ThemedMapTests(unittest.TestCase):
    def test_fixed_seeds_cover_combinations_and_every_branch_path(self):
        combinations, frequencies, shapes, repeated = set(), Counter(), set(), 0
        combats = Counter()
        content_counts = {theme: {kind: Counter() for kind in ("enemy", "event")} for theme in ROUTE_THEMES}
        for seed in range(800):
            rng = RandomStreams(f"themed-properties-{seed}")
            maps = make_map(rng, "vr_3")
            previous = set()
            for stage, nodes in maps.items():
                self.assertEqual(len(nodes), 36)
                themes = [next(n["theme"] for n in nodes if n["route"] == route) for route in "ABC"]
                self.assertEqual(len(set(themes)), 3)
                combinations.add(tuple(sorted(themes)))
                frequencies.update(themes)
                repeated += len(previous.intersection(themes))
                previous = set(themes)
                for node in nodes:
                    for kind in ("enemy", "event"):
                        if kind in node:
                            weight = affinity_weight(node["theme"], content_tags(kind, node[kind]))
                            content_counts[node["theme"]][kind][weight] += 1
                for route in "ABC":
                    groups = [[n for n in nodes if n["route"] == route and n["depth"] == depth]
                              for depth in range(1, 11)]
                    forks = [index + 1 for index, group in enumerate(groups) if len(group) == 2]
                    self.assertEqual(len(forks), 2)
                    self.assertTrue(2 <= forks[0] < forks[1] <= 8)
                    self.assertGreater(forks[1] - forks[0], 1)
                    self.assertEqual(groups[-1][0]["kind"], "stage_boss")
                    shapes.add(tuple(group[0]["kind"] for group in groups))
                    combats[groups[0][0]["theme"]] += sum(group[0]["kind"] in ("normal", "elite") for group in groups[:-1])
                    for depth in forks:
                        left, right = groups[depth - 1]
                        self.assertEqual({left["side"], right["side"]}, {"left", "right"})
                        self.assertNotEqual(left["reward_theme"], right["reward_theme"])
                        self.assertNotEqual(tuple(left.get(field) for field in ("kind", "enemy", "event")),
                                            tuple(right.get(field) for field in ("kind", "enemy", "event")))
                        for field in ("enemy", "event"):
                            if field in left and field in right:
                                self.assertNotEqual(left[field], right[field])
                    for path in product(*groups[:-1]):
                        kinds = [n["kind"] for n in path]
                        classes = ["battle" if k in ("normal", "elite") else
                                   "supply" if k in ("fortune", "encounter") else k for k in kinds]
                        self.assertTrue(3 <= classes.count("battle") <= 5)
                        self.assertTrue(1 <= kinds.count("elite") <= 2)
                        self.assertIn("supply", classes)
                        self.assertIn("accident", kinds)
                        self.assertLessEqual(kinds.count("shop"), 1)
                        self.assertFalse(any(len(set(classes[i:i + 3])) == 1 for i in range(7)))
                        for node in path:
                            if node["kind"] in ("normal", "elite"):
                                self.assertIn(node["enemy"], ENEMIES)
                            if node["kind"] in ("encounter", "accident"):
                                self.assertIn(node["event"], EVENTS)
        self.assertEqual(len(combinations), 120)
        self.assertEqual(set(frequencies), set(ROUTE_THEMES))
        self.assertGreater(len(shapes), 200)
        self.assertGreater(repeated, 0)
        self.assertGreater(combats["lightning"] / frequencies["lightning"], combats["herb"] / frequencies["herb"])
        print("THEMED_MAP_DISTRIBUTION", json.dumps({"seeds": 800, "rounds": 2400,
              "combinations": len(combinations), "themes": dict(frequencies),
              "cross_round_repeats": repeated, "structures": len(shapes),
              "mean_combats": {t: combats[t] / frequencies[t] for t in frequencies},
              "affinity_content_counts": content_counts}, sort_keys=True))

    def test_previous_themes_have_half_weight_without_becoming_unavailable(self):
        self.assertEqual(PREVIOUS_ROUND_WEIGHT * 2, NEW_ROUND_WEIGHT)
        for theme, definition in ROUTE_THEMES.items():
            self.assertTrue(definition.normals and definition.elites and definition.boss)
            self.assertGreaterEqual(len(definition.events), 2)
            self.assertGreaterEqual(len(definition.skill_tags), 2)
            self.assertGreaterEqual(len(definition.equipment_tags), 2)
            self.assertGreaterEqual(len(definition.item_tags), 2)
            for neighbor in definition.neighbors:
                self.assertIn(theme, ROUTE_THEMES[neighbor].neighbors)

    def test_seed_snapshot_topology_and_random_cursors_are_reproducible(self):
        one = RandomStreams("reproducible")
        two = RandomStreams("reproducible")
        self.assertEqual(make_map(one, "vr_3"), make_map(two, "vr_3"))
        self.assertEqual(one.cursors, two.cursors)
        run, _ = new_run("new", "owner", "snapshot", content_version="vr_3")
        self.assertEqual(run.map_profile, MAP_PROFILE)
        saved = json.loads(json.dumps(run.to_dict()))
        restored = Run.from_dict(saved)
        for _ in range(3):
            view = project_route_map(restored)
            text = route_text(view)
            run_screen(restored, 1, 1)
            self.assertEqual(restored.to_dict(), saved)
        self.assertEqual(view, project_route_map(run))
        hidden_names = [e.name for e in ENEMIES.values()] + [e.name for e in EVENTS.values()]
        for name in hidden_names:
            self.assertNotIn(name, "\n".join(text))
        self.assertFalse(any("enemy" in n or "event" in n or "reward_theme" in n or "name" in n for n in view["nodes"]))

    def test_topology_edges_and_label_boxes_stay_inside_three_slots(self):
        self.assertEqual((WIDTH, HEIGHT), (1000, 1800))
        self.assertEqual([SLOT_CENTERS[r] for r in "ABC"], [200, 500, 800])
        for seed in range(40):
            run, _ = new_run("geometry", "owner", str(seed), content_version="vr_3")
            view = project_route_map(run)
            coords = positions(view)
            self.assertEqual(len(coords), len(set(coords.values())))
            edges = set(map(tuple, view["edges"]))
            for route in "ABC":
                slot_left = SLOT_CENTERS[route] - 150
                slot_right = slot_left + 300
                groups = [[n for n in view["nodes"] if n["route"] == route and n["depth"] == depth]
                          for depth in range(1, 11)]
                reachable = {"start/" + route}
                for group in groups:
                    for node in group:
                        x, y = coords[node["id"]]
                        half_width = 58 if node["side"] else 130
                        self.assertGreaterEqual(x - half_width, slot_left)
                        self.assertLessEqual(x + half_width, slot_right)
                        self.assertGreater(y - 25, 0)
                        self.assertLess(y + 94, HEIGHT)
                        self.assertTrue(any((prior, node["id"]) in edges for prior in reachable))
                    reachable = {n["id"] for n in group}
                for a, b in edges:
                    if b not in {n["id"] for group in groups for n in group}:
                        continue
                    for x, y in edge_points(coords[a], coords[b]):
                        self.assertGreaterEqual(x, slot_left)
                        self.assertLessEqual(x, slot_right)
                        self.assertTrue(0 <= y < HEIGHT)

    def test_forks_are_read_from_saved_nodes_and_rejections_do_not_reroll(self):
        run, _ = new_run("fork", "owner", "fork-depth", content_version="vr_3")
        run, _ = transition(run, "route", {"route": "C"})
        fork = next(n["depth"] for n in run.map["1"] if n["route"] == "C" and n["side"])
        run.depth, run.phase = fork - 1, "event"
        run, _ = transition(run, "leave")
        self.assertEqual((run.depth, run.phase), (fork, "branch"))
        before = run.to_dict()
        with self.assertRaises(Rejection) as caught:
            transition(run, "branch", {"side": "elsewhere"})
        self.assertEqual(caught.exception.reason, "branch_choice_invalid")
        self.assertEqual(run.to_dict(), before)
        for side in ("left", "right"):
            selected, _ = transition(run, "branch", {"side": side})
            self.assertEqual(selected.node["side"], side)
            self.assertEqual(selected.rng.cursors, run.rng.cursors)
            self.assertEqual(selected.node, selected_node(run.map, 1, "C", fork, side))

    def test_invalid_new_topology_cannot_be_projected_or_invented(self):
        run, _ = new_run("invalid", "owner", "map", content_version="vr_3")
        for mutation in ("missing", "duplicate", "theme_repeat", "wrong_boss", "bad_fork"):
            broken = deepcopy(run)
            nodes = broken.map["1"]
            if mutation == "missing":
                nodes.pop()
            elif mutation == "duplicate":
                nodes[1]["id"] = nodes[0]["id"]
            elif mutation == "theme_repeat":
                for node in nodes:
                    if node["route"] == "B":
                        node["theme"] = nodes[0]["theme"]
            elif mutation == "wrong_boss":
                nodes[-1]["kind"] = "normal"
            else:
                next(n for n in nodes if n["side"])["side"] = ""
            with self.assertRaises(Rejection) as caught:
                project_route_map(broken)
            self.assertEqual(caught.exception.reason, "route_map_invalid")

    def test_legacy_version_keeps_old_topology_and_versioned_candidate_pools(self):
        for version in ("vr_1", "vr_2"):
            run, _ = new_run("legacy", "owner", "saved-old", content_version=version)
            self.assertEqual(run.map_profile, LEGACY_MAP_PROFILE)
            self.assertEqual([len(nodes) for nodes in run.map.values()], [28] * 3)
            saved = json.loads(json.dumps(run.to_dict()))
            restored = Run.from_dict(saved)
            project_route_map(restored)
            self.assertEqual(restored.to_dict(), saved)
            self.assertEqual(len(skill_ids(version)), 31)
            self.assertEqual(len(equipment_ids(version)), 24 if version == "vr_1" else 27)
            self.assertEqual(len(enemy_ids(version)), 14 if version == "vr_1" else 15)
            self.assertEqual(len(events_for(version)), 12)


class AffinityTests(unittest.TestCase):
    def test_highest_affinity_only_and_empty_pool_bounded_fallback(self):
        self.assertEqual(affinity_weight("thorn", ("thorn", "thorn", "herb", "general")), 8)
        self.assertEqual(affinity_weight("thorn", ("herb", "general")), 4)
        self.assertEqual(affinity_weight("thorn", ("general", "sword")), 2)
        self.assertEqual(affinity_weight("thorn", ("sword",)), 1)
        rng = RandomStreams("fallback")
        self.assertEqual(themed_pick(rng, "event", (), "thorn", "event", general=("vr_ev_spring",)), "vr_ev_spring")
        self.assertEqual(rng.cursors["event"], 1)
        with self.assertRaisesRegex(ValueError, "route_content_pool_empty"):
            themed_pick(rng, "empty", (), "thorn", "event")

    def test_theme_sampling_repeats_and_public_recovery_remains_available(self):
        for theme in ROUTE_THEMES:
            rng = RandomStreams("affinity-" + theme)
            counts = Counter(themed_pick(rng, "probe", tuple(ITEMS), theme, "item") for _ in range(1200))
            self.assertTrue(any(counts[item] for item in ITEMS if ITEMS[item].op == "recover"))
            for item, definition in ITEMS.items():
                if definition.op == "recover":
                    self.assertIn("general", content_tags("item", item))
            replay = RandomStreams("affinity-" + theme)
            self.assertEqual(counts, Counter(themed_pick(replay, "probe", tuple(ITEMS), theme, "item") for _ in range(1200)))
        rng = RandomStreams("weighted-tiers")
        values = ("vr_it_antidote", "vr_it_vital_seed", "vr_it_defense_crystal", "vr_it_focus")
        counts = Counter(themed_pick(rng, "tier", values, "thorn", "item") for _ in range(5000))
        self.assertGreater(counts[values[0]], counts[values[1]])
        self.assertGreater(counts[values[1]], counts[values[2]])
        self.assertGreater(counts[values[2]], counts[values[3]])
        print("THEMED_AFFINITY_DISTRIBUTION", json.dumps(dict(counts), sort_keys=True))

    def test_rewards_keep_slots_grades_and_currency_supply_structure(self):
        for theme in ROUTE_THEMES:
            for stage in (1, 2, 3):
                rng = RandomStreams("offers-" + theme)
                before = dict(rng.cursors)
                offers = reward_offer(rng, "offer", stage, 3, "normal", theme, True, "vr_3")
                self.assertEqual([o["kind"] for o in offers[:2]], ["book", "equipment"])
                self.assertEqual(len(offers), 3)
                self.assertIn(offers[0]["definition"], SKILLS)
                self.assertIn(offers[1]["instance"]["definition"], EQUIPMENT)
                self.assertIn(offers[2]["kind"], ("coin", "item"))
                if offers[2]["kind"] == "coin":
                    self.assertEqual(offers[2]["amount"], 16)
                if stage == 1:
                    self.assertIn(offers[1]["instance"]["grade"], ("fan", "ling"))
                again = reward_offer(RandomStreams(rng.seed, before), "offer", stage, 3, "normal", theme, True, "vr_3")
                self.assertEqual(offers, again)

    def test_actual_reward_candidates_have_theme_bias_without_guaranteed_sets(self):
        reports = {}
        for theme in ROUTE_THEMES:
            rng = RandomStreams("actual-rewards-" + theme)
            counts = {kind: Counter() for kind in ("skill", "equipment", "item")}
            seen = {kind: set() for kind in counts}
            for index in range(500):
                offers = reward_offer(rng, f"offer/{index}", 2, 5, "elite", theme, False, "vr_3")
                values = (("skill", offers[0]["definition"]), ("equipment", offers[1]["instance"]["definition"]))
                if offers[2]["kind"] == "item":
                    values += (("item", offers[2]["definition"]),)
                for kind, value in values:
                    counts[kind][affinity_weight(theme, content_tags(kind, value))] += 1
                    seen[kind].add(value)
            for kind, pool in (("skill", SKILLS), ("equipment", EQUIPMENT)):
                tiers = Counter(affinity_weight(theme, content_tags(kind, key)) for key in pool)
                self.assertGreater(len(seen[kind]), 8)
                if tiers[8] and tiers[1]:
                    self.assertGreater(counts[kind][8] / tiers[8], counts[kind][1] / tiers[1])
            self.assertTrue(any(ITEMS[item].op == "recover" for item in seen["item"]))
            reports[theme] = {kind: dict(rows) for kind, rows in counts.items()}
        print("THEMED_REWARD_DISTRIBUTION", json.dumps({"offers_per_theme": 500, "counts_by_affinity": reports}, sort_keys=True))


class ThemedImageTests(unittest.TestCase):
    def test_real_images_and_all_text_boxes_fit_without_hidden_content(self):
        font = os.environ.get("VOID_ROUTE_TEST_FONT")
        if not font or not Path(font).is_file():
            self.skipTest("run the font-enabled bounded image group")
        from nonebot_plugin_xiuxian_2.features.void_realm import route_image
        renderer = RouteImageRenderer(max_entries=2, max_bytes=16 * 1024 * 1024)
        centered = route_image.centered
        for index, phase in enumerate(("route", "branch", "boss_regroup")):
            run, _ = new_run("real-image-" + phase, "owner", "image-" + phase, content_version="vr_3")
            if phase != "route":
                run, _ = transition(run, "route", {"route": "A"})
                run.depth = (next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["side"])
                             if phase == "branch" else 10)
                run.phase = phase
            before = run.to_dict()
            view = project_route_map(run)
            boxes, texts = [], []
            def inspect(draw, x, y, text, font, color="#242424"):
                box = draw.textbbox((x, y), text, font=font, anchor="mt")
                boxes.append(box)
                texts.append(text)
                self.assertTrue(0 <= box[0] < box[2] <= WIDTH, (text, box))
                self.assertTrue(0 <= box[1] < box[3] <= HEIGHT, (text, box))
                if y >= 117:
                    route = min("ABC", key=lambda r: abs(SLOT_CENTERS[r] - x))
                    self.assertGreaterEqual(box[0], SLOT_CENTERS[route] - 150, (text, box))
                    self.assertLessEqual(box[2], SLOT_CENTERS[route] + 150, (text, box))
                centered(draw, x, y, text, font, color)
            with patch.object(route_image, "centered", side_effect=inspect):
                content, extension = renderer.render(view, font, "webp" if index == 1 else "jpeg")
            for i, a in enumerate(boxes):
                for b in boxes[i + 1:]:
                    self.assertFalse(max(a[0], b[0]) < min(a[2], b[2]) and max(a[1], b[1]) < min(a[3], b[3]), (a, b))
            for name in [e.name for e in ENEMIES.values()] + [e.name for e in EVENTS.values()]:
                self.assertNotIn(name, texts)
            self.assertFalse(any("左" in text or "右" in text or text in "ABC" for text in texts))
            picture = Image.open(BytesIO(content))
            self.assertEqual(picture.size, (1000, 1800))
            self.assertLess(len(content), 2 * 1024 * 1024)
            self.assertLessEqual(renderer.cache_bytes, renderer.max_bytes)
            self.assertLessEqual(len(renderer.cache), 2)
            self.assertGreater(sum(pixel < 180 for pixel in picture.convert("L").getdata()), 10000)
            self.assertEqual(run.to_dict(), before)
            artifacts = os.environ.get("VOID_ROUTE_ARTIFACT_DIR")
            if artifacts:
                target = Path(artifacts)
                picture.save(target / f"themed-{phase}.png")
                picture.resize((390, 702)).save(target / f"themed-{phase}-mobile.jpeg")
            print("THEMED_IMAGE", json.dumps({"phase": phase, "size": picture.size,
                                              "bytes": len(content), "format": extension, "text_boxes": len(boxes)}))


if __name__ == "__main__":
    unittest.main()

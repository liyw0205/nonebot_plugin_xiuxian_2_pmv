"""Read-only topology and evidence projection of the persisted current round."""

from copy import deepcopy

from .content import ENEMIES, EVENTS, THEMES
from .schemas import Rejection
from .screens import KINDS, PHASES

ROUTE_NAMES = {"A": "蚀棘道", "B": "镜影道", "C": "星陨险路", "common": "交汇后共行"}
STATE_NAMES = {"current": "当前", "done": "已走", "entered": "已进入", "skipped": "已跳过",
               "unreachable": "不可达", "future": "未走", "unknown": "状态未确认"}


def project_route_map(run):
    if run.phase == "terminal":
        raise Rejection("active_run_missing")
    nodes = deepcopy(run.map.get(str(run.stage), []))
    if not nodes or len(nodes) > 40:
        raise Rejection("route_map_invalid")
    by_id = {}
    groups = {}
    for node in nodes:
        if (node.get("route") not in ROUTE_NAMES or type(node.get("depth")) is not int
                or not 1 <= node["depth"] <= 10 or node.get("side", "") not in ("", "left", "right")
                or not isinstance(node.get("id"), str) or node["id"] in by_id):
            raise Rejection("route_map_invalid")
        by_id[node["id"]] = node
        groups.setdefault((node["route"], node["depth"]), []).append(node)
    expected = {(route, depth): {"left", "right"} if route in ("A", "B") and depth in (2, 6) else {""}
                for route in ("A", "B", "C") for depth in range(1, 8)}
    expected.update({("common", depth): {""} for depth in (8, 9, 10)})
    if set(groups) != set(expected) or any(len(groups[key]) != len(sides) or
            {node.get("side", "") for node in groups[key]} != sides for key, sides in expected.items()):
        raise Rejection("route_map_invalid")
    edges = []
    for route in ("A", "B", "C"):
        prior = ["start"]
        for depth in range(1, 8):
            current = [n["id"] for n in groups.get((route, depth), [])]
            if not current:
                raise Rejection("route_map_invalid")
            edges.extend((a, b) for a in prior for b in current)
            prior = current
        common = groups.get(("common", 8), [])
        if len(common) != 1:
            raise Rejection("route_map_invalid")
        edges.extend((a, common[0]["id"]) for a in prior)
    for depth in (8, 9):
        left, right = groups.get(("common", depth), []), groups.get(("common", depth + 1), [])
        if len(left) != 1 or len(right) != 1:
            raise Rejection("route_map_invalid")
        edges.append((left[0]["id"], right[0]["id"]))

    anchor, fork = "start", []
    if run.phase == "branch":
        fork = [n["id"] for n in groups.get((run.route, run.depth), [])]
    elif run.phase != "route":
        anchor = run.node["id"]
    history = {h["node"]: h for h in run.history if h.get("stage") == run.stage}
    for node in nodes:
        node_id = node["id"]
        branch = run.branches.get(f"{run.stage}/{node['route']}/{node['depth']}", "")
        excluded = (run.route and node["route"] not in (run.route, "common")) or (branch and node.get("side") and node["side"] != branch)
        if node_id == anchor:
            state = "current"
        elif node_id in history:
            state = "skipped" if history[node_id]["outcome"] == "skipped" else "done"
        elif excluded:
            state = "unreachable"
        elif node_id in run.nodes and run.nodes[node_id]:
            state = "entered"
        elif run.phase == "route" or node["depth"] >= run.depth:
            state = "future"
        else:
            state = "unknown"
        node["state"] = state
        node["theme_name"] = THEMES.get(node.get("theme"), ("未知主题",))[0]
        node["kind_name"] = KINDS.get(node.get("kind"), "未识别节点")
        node["name"] = (ENEMIES[node["enemy"]].name if node.get("enemy") in ENEMIES else
                        EVENTS[node["event"]].name if node.get("event") in EVENTS else node["theme_name"])
    position = "起点 · 待选路线" if run.phase == "route" else f"第{run.depth}/10处 · " + ("待选分支" if fork else PHASES[run.phase])
    return {"run_id": run.id, "stage": run.stage, "depth": run.depth, "position": position,
            "anchor": anchor, "fork": fork, "nodes": nodes, "edges": edges}


def route_text(view):
    lines = [f"虚空幻境路线 · 第{view['stage']}/3轮", view["position"]]
    for route in ("A", "B", "C", "common"):
        lines.append(ROUTE_NAMES[route])
        selected = sorted((n for n in view["nodes"] if n["route"] == route), key=lambda n: (n["depth"], n.get("side", "")))
        for node in selected:
            side = {"left": "左", "right": "右"}.get(node.get("side"), "")
            lines.append(f"第{node['depth']}处{side} · {node['kind_name']} · {node['name']} · {STATE_NAMES[node['state']]}")
    lines.append("左右分支二选一后回本线；三线第8处交汇，第10处为同一轮末首领。")
    return lines

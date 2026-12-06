"""Read-only topology and evidence projection of the persisted current round."""

from copy import deepcopy

from .map import MAP_PROFILE, LEGACY_MAP_PROFILE, validate_themed_round
from .schemas import Rejection
from .screens import KINDS, PHASES
from .themes import theme_name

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
    if run.map_profile == MAP_PROFILE:
        validate_themed_round(nodes)
        edges = []
        for route in ("A", "B", "C"):
            prior = ["start/" + route]
            for depth in range(1, 11):
                current = [n["id"] for n in groups[(route, depth)]]
                edges.extend((a, b) for a in prior for b in current)
                prior = current
    elif run.map_profile == LEGACY_MAP_PROFILE:
        edges = _legacy_edges(groups)
    else:
        raise Rejection("route_map_invalid")

    anchor, fork = "start", []
    if run.phase == "branch":
        fork = [n["id"] for n in groups.get((run.route, run.depth), [])]
    elif run.phase != "route":
        anchor = run.node["id"]
    history = {h["node"]: h for h in run.history if h.get("stage") == run.stage}
    projected = []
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
        # Do not pass encounter definitions or hidden reward fields to renderers.
        projected.append({**{key: node[key] for key in ("id", "route", "depth", "side", "kind")},
                          "state": state, "theme_name": theme_name(node.get("theme"), run.content_version),
                          "kind_name": KINDS.get(node.get("kind"), "未识别节点")})
    names = ({route: next(n["theme_name"] for n in projected if n["route"] == route)
              for route in ("A", "B", "C")} if run.map_profile == MAP_PROFILE else dict(ROUTE_NAMES))
    position = "起点 · 待选路线" if run.phase == "route" else f"第{run.depth}/10处 · " + ("待选分支" if fork else PHASES[run.phase])
    return {"run_id": run.id, "stage": run.stage, "depth": run.depth, "position": position,
            "profile": run.map_profile, "route_names": names,
            "anchor": anchor, "fork": fork, "nodes": projected, "edges": edges}


def _legacy_edges(groups):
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

    return edges


def route_text(view):
    lines = [f"虚空幻境路线 · 第{view['stage']}/3轮", view["position"]]
    for route, name in view["route_names"].items():
        lines.append(name)
        selected = sorted((n for n in view["nodes"] if n["route"] == route), key=lambda n: (n["depth"], n.get("side", "")))
        for depth in sorted({n["depth"] for n in selected}):
            lines.append(" / ".join(n["kind_name"] + " · " + STATE_NAMES[n["state"]]
                                    for n in selected if n["depth"] == depth))
    return lines

"""Pillow route images with bounded, in-memory static topology caching."""

import hashlib
import json
import math
import time
from collections import OrderedDict
from io import BytesIO
from pathlib import Path
from threading import RLock

from PIL import Image, ImageDraw, ImageFont

from .route_map import ROUTE_NAMES, STATE_NAMES

WIDTH, HEIGHT = 1200, 1840
RENDER_VERSION = "route-image-2"
COLORS = {"current": "#aa2546", "done": "#237053", "entered": "#237053", "skipped": "#91610d",
          "unreachable": "#858585", "future": "#424242", "unknown": "#646464"}


def positions(view):
    result = {"start": (600, 200)}
    for node in view["nodes"]:
        route, side = node["route"], node.get("side", "")
        x = {"A": 210, "B": 600, "C": 990, "common": 600}[route]
        x += -98 if side == "left" else 98 if side == "right" else 0
        result[node["id"]] = (x, 288 + (node["depth"] - 1) * 132)
    return result


def symbol(draw, center, kind, color, width=2):
    x, y = center
    radius = 19
    box = (x - radius, y - radius, x + radius, y + radius)
    if kind in ("elite", "risk_elite"):
        draw.polygon([(x, y - radius), (x + radius, y), (x, y + radius), (x - radius, y)], fill="white", outline=color, width=width)
    elif kind in ("route_boss", "stage_boss"):
        draw.ellipse(box, fill="white", outline=color, width=width)
        draw.ellipse((x - 13, y - 13, x + 13, y + 13), outline=color, width=2)
    elif kind == "shop":
        draw.rectangle(box, fill="white", outline=color, width=width)
    elif kind == "encounter":
        draw.polygon([(x, y - radius), (x + radius, y + radius), (x - radius, y + radius)], fill="white", outline=color, width=width)
    elif kind == "fortune":
        points = [(x + math.sin(i * math.pi / 5) * (radius if i % 2 == 0 else 8),
                   y - math.cos(i * math.pi / 5) * (radius if i % 2 == 0 else 8)) for i in range(10)]
        draw.polygon(points, fill="white", outline=color, width=width)
    elif kind == "accident":
        draw.line((x - 15, y - 15, x + 15, y + 15), fill=color, width=width + 1)
        draw.line((x - 15, y + 15, x + 15, y - 15), fill=color, width=width + 1)
    else:
        draw.ellipse(box, fill="white", outline=color, width=width)


def centered(draw, x, y, text, font, color="#242424"):
    draw.text((x, y), text, font=font, fill=color, anchor="mt")


def fitted_font(font_path, text, size, width, load_font=None):
    load_font = load_font or (lambda size: ImageFont.truetype(str(font_path), size))
    font = load_font(size)
    while font.getlength(text) > width and size > 16:
        size -= 1
        font = load_font(size)
    return font


def dashed(draw, points, fill):
    for a, b in zip(points, points[1:]):
        length = math.dist(a, b)
        for offset in range(0, max(1, int(length)), 14):
            start = offset / max(1, length)
            end = min(1, (offset + 7) / max(1, length))
            draw.line((a[0] + (b[0] - a[0]) * start, a[1] + (b[1] - a[1]) * start,
                       a[0] + (b[0] - a[0]) * end, a[1] + (b[1] - a[1]) * end), fill=fill, width=2)


def edge_points(a, b):
    if a[1] == 200:
        return [(a[0], a[1] + 20), (b[0], b[1] - 25)]
    return [(a[0], a[1] + 102), (b[0], b[1] - 25)]


class RouteImageRenderer:
    def __init__(self, *, max_entries=3, max_bytes=24 * 1024 * 1024, ttl=900, clock=None):
        self.max_entries, self.max_bytes, self.ttl = max_entries, max_bytes, ttl
        self.clock = clock or time.monotonic
        self.cache = OrderedDict()
        self._fonts = {}
        self._font_identity = None
        self.lock = RLock()

    def _font(self, size):
        if size not in self._fonts:
            self._fonts[size] = ImageFont.truetype(self._font_identity[0], size)
        return self._fonts[size]

    @property
    def cache_bytes(self):
        return sum(value[2] for value in self.cache.values())

    def evict_run(self, run_id):
        with self.lock:
            for key in list(self.cache):
                if key[0] == run_id:
                    del self.cache[key]

    def _base(self, view, font_path):
        static = [{k: v for k, v in node.items() if k != "state"} for node in view["nodes"]]
        digest = hashlib.sha256(json.dumps([static, view["edges"]], sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        font_stat = Path(font_path).stat()
        identity = (str(font_path), font_stat.st_dev, font_stat.st_ino, font_stat.st_size, font_stat.st_mtime_ns, font_stat.st_ctime_ns)
        if identity != self._font_identity:
            self._fonts.clear()
            self._font_identity = identity
        key = (view["run_id"], view["stage"], digest, RENDER_VERSION, identity)
        now = self.clock()
        for old in list(self.cache):
            if now - self.cache[old][0] > self.ttl or old[0] == key[0] and old[1] != key[1]:
                del self.cache[old]
        if key in self.cache:
            self.cache.move_to_end(key)
            return self.cache[key][1].copy()
        canvas = Image.new("RGB", (WIDTH, HEIGHT), "white")
        draw = ImageDraw.Draw(canvas)
        font = self._font(23)
        title_font = self._font(32)
        centered(draw, 600, 27, f"虚空幻境路线图 · 第{view['stage']}/3轮", title_font)
        for route, x in (("A", 210), ("B", 600), ("C", 990)):
            centered(draw, x, 145, route + " · " + ROUTE_NAMES[route], font)
        coords = positions(view)
        for source, target in view["edges"]:
            draw.line(edge_points(coords[source], coords[target]), fill="#b4b4b4", width=2)
        centered(draw, 600, 184, "起点", font)
        for node in view["nodes"]:
            x, y = coords[node["id"]]
            label = str(node["depth"]) + " · " + node["kind_name"]
            if node.get("side"):
                label = ("左" if node["side"] == "left" else "右") + " · " + node["kind_name"]
            centered(draw, x, y + 27, label, fitted_font(font_path, label, 23, 188, self._font))
            centered(draw, x, y + 53, node["name"], fitted_font(font_path, node["name"], 22, 188, self._font))
        draw.line((60, 1614, 1140, 1614), fill="#cccccc", width=1)
        for index, (kind, label) in enumerate((("normal", "普通战"), ("elite", "精英战"), ("stage_boss", "首领"),
                                                ("fortune", "福缘"), ("encounter", "奇遇"), ("shop", "商店"), ("accident", "事故"))):
            x = 83 + index * 161
            symbol(draw, (x, 1655), kind, "#424242")
            centered(draw, x, 1682, label, font)
        centered(draw, 600, 1720, "粗框当前 · 勾记已走 · 斜杠跳过 · 虚线叉记不可达", font)
        centered(draw, 600, 1752, "空心未走；缺少进入记录时标状态未确认，不推测过去路径", font)
        centered(draw, 600, 1784, "左右二选一后回本线；第8处交汇，第10处同一轮末首领", font)
        size = WIDTH * HEIGHT * 3
        if self.max_entries > 0 and size <= self.max_bytes:
            self.cache[key] = (now, canvas, size)
            while len(self.cache) > self.max_entries or self.cache_bytes > self.max_bytes:
                self.cache.popitem(last=False)
        return canvas.copy()

    def render(self, view, font_path, img_type="webp"):
        # Serialize compositions too, so simultaneous requests cannot create an
        # unbounded number of full-size copies outside the cache budget.
        with self.lock:
            canvas = self._base(view, font_path)
            draw = ImageDraw.Draw(canvas)
            font = self._font(22)
            centered(draw, 600, 78, view["position"], font)
            coords = positions(view)
            states = {n["id"]: n["state"] for n in view["nodes"]}
            for source, target in view["edges"]:
                if states.get(target) == "unreachable" or states.get(source) == "unreachable":
                    draw.line(edge_points(coords[source], coords[target]), fill="white", width=4)
                    dashed(draw, edge_points(coords[source], coords[target]), "#858585")
            if view["anchor"] == "start" and not view["fork"]:
                draw.ellipse((570, 177, 630, 224), outline=COLORS["current"], width=4)
                centered(draw, 682, 184, "当前", font, COLORS["current"])
            for node in view["nodes"]:
                x, y = coords[node["id"]]
                state, color = node["state"], COLORS[node["state"]]
                symbol(draw, (x, y), node["kind"], color, 4 if state == "current" else 2)
                label = STATE_NAMES[state]
                if node["id"] in view["fork"]:
                    label = "当前分叉 · 待选"
                    draw.rectangle((x - 25, y - 24, x + 25, y + 24), outline=COLORS["current"], width=3)
                if state in ("done", "entered"):
                    draw.line((x - 9, y, x - 2, y + 7, x + 11, y - 9), fill=color, width=3)
                elif state == "skipped":
                    draw.line((x - 15, y + 15, x + 15, y - 15), fill=color, width=3)
                elif state == "unreachable":
                    draw.line((x - 8, y - 8, x + 8, y + 8), fill=color, width=2)
                    draw.line((x + 8, y - 8, x - 8, y + 8), fill=color, width=2)
                centered(draw, x, y + 79, label, fitted_font(font_path, label, 21, 188, self._font), color)
            buffer = BytesIO()
            image_format = "WEBP" if str(img_type).lower() == "webp" else "JPEG"
            try:
                canvas.save(buffer, format=image_format, quality=85)
            except (OSError, ValueError):
                if image_format != "WEBP":
                    raise
                buffer = BytesIO()
                image_format = "JPEG"
                canvas.save(buffer, format=image_format, quality=85)
            content = buffer.getvalue()
            if len(content) > 2 * 1024 * 1024:
                raise ValueError("route image exceeds delivery budget")
            return content, "webp" if image_format == "WEBP" else "jpeg"


route_image_renderer = RouteImageRenderer()

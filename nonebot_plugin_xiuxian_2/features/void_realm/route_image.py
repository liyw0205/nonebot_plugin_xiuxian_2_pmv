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

from .route_map import STATE_NAMES
from .map import MAP_PROFILE

WIDTH, HEIGHT = 1000, 1800
RENDER_VERSION = "route-image-3"
SLOT_CENTERS = {"A": 200, "B": 500, "C": 800, "common": 500}
START_Y, NODE_Y, DEPTH_STEP = 165, 240, 144
COLORS = {"current": "#aa2546", "done": "#237053", "entered": "#237053", "skipped": "#91610d",
          "unreachable": "#858585", "future": "#424242", "unknown": "#646464"}


def positions(view):
    result = {"start": (500, START_Y)}
    if view.get("profile") == MAP_PROFILE:
        result = {"start/" + route: (x, START_Y) for route, x in SLOT_CENTERS.items() if route != "common"}
    for node in view["nodes"]:
        route, side = node["route"], node.get("side", "")
        x = SLOT_CENTERS[route]
        x += -70 if side == "left" else 70 if side == "right" else 0
        result[node["id"]] = (x, NODE_Y + (node["depth"] - 1) * DEPTH_STEP)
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
    if a[1] == START_Y:
        return [(a[0], a[1] + 20), (b[0], b[1] - 25)]
    return [(a[0], a[1] + 94), (b[0], b[1] - 25)]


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
        digest = hashlib.sha256(json.dumps([static, view["edges"], view["route_names"]], sort_keys=True, ensure_ascii=False).encode()).hexdigest()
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
        centered(draw, 500, 27, f"虚空幻境路线图 · 第{view['stage']}/3轮", title_font)
        for route, x in SLOT_CENTERS.items():
            if route == "common":
                continue
            label = view["route_names"][route]
            centered(draw, x, 117, label, fitted_font(font_path, label, 27, 280, self._font))
        coords = positions(view)
        for source, target in view["edges"]:
            draw.line(edge_points(coords[source], coords[target]), fill="#b4b4b4", width=2)
        for source_id, (x, y) in coords.items():
            if source_id.startswith("start"):
                centered(draw, x, y - 5, "起点", font)
        for node in view["nodes"]:
            x, y = coords[node["id"]]
            label = node["kind_name"]
            width = 116 if node.get("side") else 260
            centered(draw, x, y + 29, label, fitted_font(font_path, label, 23, width, self._font))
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
            centered(draw, 500, 78, view["position"], font)
            coords = positions(view)
            states = {n["id"]: n["state"] for n in view["nodes"]}
            for source, target in view["edges"]:
                if states.get(target) == "unreachable" or states.get(source) == "unreachable":
                    draw.line(edge_points(coords[source], coords[target]), fill="white", width=4)
                    dashed(draw, edge_points(coords[source], coords[target]), "#858585")
            if view["anchor"] == "start" and not view["fork"]:
                for key, (x, y) in coords.items():
                    if key.startswith("start"):
                        draw.ellipse((x - 34, y - 10, x + 34, y + 26), outline=COLORS["current"], width=4)
            for node in view["nodes"]:
                x, y = coords[node["id"]]
                state, color = node["state"], COLORS[node["state"]]
                symbol(draw, (x, y), node["kind"], color, 4 if state == "current" else 2)
                label = STATE_NAMES[state]
                if node["id"] in view["fork"]:
                    label = "待选"
                    draw.rectangle((x - 25, y - 24, x + 25, y + 24), outline=COLORS["current"], width=3)
                if state in ("done", "entered"):
                    draw.line((x - 9, y, x - 2, y + 7, x + 11, y - 9), fill=color, width=3)
                elif state == "skipped":
                    draw.line((x - 15, y + 15, x + 15, y - 15), fill=color, width=3)
                elif state == "unreachable":
                    draw.line((x - 8, y - 8, x + 8, y + 8), fill=color, width=2)
                    draw.line((x + 8, y - 8, x - 8, y + 8), fill=color, width=2)
                width = 116 if node.get("side") else 260
                centered(draw, x, y + 62, label, fitted_font(font_path, label, 21, width, self._font), color)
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

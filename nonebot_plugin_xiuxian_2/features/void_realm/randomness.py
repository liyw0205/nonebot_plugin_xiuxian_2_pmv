"""Serializable independent random streams, not Python's process-global RNG."""

from dataclasses import dataclass, field
from hashlib import sha256


@dataclass
class RandomStreams:
    seed: str
    cursors: dict[str, int] = field(default_factory=dict)
    scope: str = ""

    def to_dict(self):
        return {"seed": self.seed, "cursors": dict(self.cursors), **({"scope": self.scope} if self.scope else {})}

    def below(self, key: str, upper: int) -> int:
        if upper <= 0:
            raise ValueError("random_range_invalid")
        cursor = self.cursors.get(key, 0)
        attempt = 0
        ceiling = (1 << 256) - ((1 << 256) % upper)
        sample_key = f"{self.scope}/{key}" if self.scope else key
        while True:
            value = int.from_bytes(sha256(
                f"{self.seed}|{len(sample_key)}:{sample_key}|{cursor}|{attempt}".encode("utf-8")
            ).digest(), "big")
            if value < ceiling:
                self.cursors[key] = cursor + 1
                return value % upper
            attempt += 1

    def choose(self, key, values):
        return values[self.below(key, len(values))]

    def weighted(self, key, values, weights):
        if len(values) != len(weights) or any(w < 0 for w in weights):
            raise ValueError("random_weights_invalid")
        roll = self.below(key, sum(weights))
        for value, weight in zip(values, weights, strict=True):
            if roll < weight:
                return value
            roll -= weight
        raise AssertionError("random_weight_selection_failed")

"""Frozen daily starting conditions, independent of the player or message."""

import json
from dataclasses import asdict, dataclass
from datetime import datetime, time, timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo

from .content import CONTENT_VERSION, RULES_VERSION
from .map import map_profile_for
from .repository import encode
from .run import Run, new_run
from .schemas import Rejection


CHALLENGE_VERSION = "daily_v1"
BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")


def namespace_for(owner):
    if not isinstance(owner, str) or ":" not in owner or not owner.rsplit(":", 1)[1]:
        raise Rejection("challenge_owner_invalid")
    return owner.rsplit(":", 1)[0] + ":"


def finish_grace_minutes(value):
    from ..daily.configuration import exact_integer
    value = exact_integer(value)
    if value > 1440:
        raise ValueError("daily challenge grace minutes must be between 0 and 1440")
    return value


def day_window(now, grace_minutes=120):
    if type(grace_minutes) is not int or grace_minutes < 0 or grace_minutes > 1440:
        raise Rejection("challenge_configuration_invalid")
    moment = datetime.fromtimestamp(now, BUSINESS_ZONE)
    start = datetime.combine(moment.date(), time(), BUSINESS_ZONE)
    close = start + timedelta(days=1)
    return start.date().isoformat(), int(start.timestamp()), int(close.timestamp()), int((close + timedelta(minutes=grace_minutes)).timestamp())


def definition_id(namespace, day_key):
    return sha256(encode([namespace, day_key]).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ChallengeDefinition:
    namespace: str
    day_key: str
    challenge_id: str
    challenge_version: str
    seed: str
    identity: str
    content_version: str
    rules_version: str
    map_profile: str
    initial_json: str
    start_at: int
    close_at: int
    finish_deadline: int
    definition_hash: str

    def hash_payload(self):
        values = asdict(self)
        values.pop("definition_hash")
        return sha256(encode(values).encode("utf-8")).hexdigest()

    def initial(self):
        try:
            run = Run.from_dict(json.loads(self.initial_json))
        except (ValueError, TypeError, KeyError, Rejection) as exc:
            raise Rejection("challenge_definition_corrupt") from exc
        if (self.challenge_version != CHALLENGE_VERSION or self.definition_hash != self.hash_payload()
                or not self.seed or not self.start_at < self.close_at <= self.finish_deadline
                or run.owner != self.namespace or run.id != self.challenge_id
                or run.challenge_id != self.challenge_id or run.challenge_day != self.day_key
                or run.mode != "daily" or run.rng.seed != self.seed or run.rng.scope != self.challenge_id
                or (run.content_version, run.rules_version, run.map_profile) !=
                   (self.content_version, self.rules_version, self.map_profile)
                or run.phase != "route" or run.stage != 1 or run.depth != 1 or run.history
                or run.battle is not None or run.actor.identity != self.identity):
            raise Rejection("challenge_definition_corrupt")
        return run.to_dict()


def build_definition(namespace, now, seed, *, content_version=CONTENT_VERSION, grace_minutes=120):
    if not isinstance(namespace, str) or not namespace.endswith(":") or not isinstance(seed, str) or not seed.strip():
        raise Rejection("challenge_definition_invalid")
    day, start, close, deadline = day_window(now, grace_minutes)
    challenge_id = definition_id(namespace, day)
    run, _ = new_run(challenge_id, namespace, seed, content_version=content_version,
                     challenge_id=challenge_id, challenge_day=day)
    definition = ChallengeDefinition(namespace, day, challenge_id, CHALLENGE_VERSION, seed, run.actor.identity,
                                     content_version, RULES_VERSION, map_profile_for(content_version), encode(run.to_dict()),
                                     start, close, deadline, "")
    return ChallengeDefinition(**{**asdict(definition), "definition_hash": definition.hash_payload()})

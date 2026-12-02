"""Claim rank keeps legacy SQLite ordering and reads live transaction state."""
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.activity_reward.boss_rank_claim_repository import ActivityBossRankClaimRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture(params=[True, False], ids=["primary-key", "legacy-rows"])
def ranks(tmp_path, request):
    path = tmp_path / "activity.db"
    with DatabaseUnitOfWork(path) as db:
        key = ",PRIMARY KEY(activity_key,user_id)" if request.param else ""
        db.execute("CREATE TABLE activity_boss_damage(activity_key TEXT,user_id TEXT,total_damage INTEGER" + key + ")")
        db.execute("CREATE TABLE activity_boss_rank_claim(activity_key TEXT,user_id TEXT,tier_key TEXT)")
        values = [("event", user, damage) for user, damage in (
            ("z-tie", 20), ("a-tie", 20), ("large", 2**62 + 1), ("near", 2**62),
            ("zero", 0), ("negative", -1), ("text-large", "999999999999999999999999999999999999"),
            ("text", "legacy-text"), ("null", None),
        )]
        if not request.param:
            values.extend([("event", "a-tie", 25), ("event", "0", 5)])
        values.append(("other", "absent", 2**62 + 5))
        db.executemany("INSERT INTO activity_boss_damage VALUES(?,?,?)", values)
    return path


def claim_request(user, tiers=None):
    return dict(user_id=user, activity_key="event", max_goods_num=100, tiers=tiers if tiers is not None else [
        dict(rank_min=1, rank_max=100, name="rank", reward="stone", reward_items=[dict(type="stone", quantity=2**62 + 7)]),
    ])


@pytest.mark.parametrize("user", ["z-tie", "a-tie", "large", "near", "zero", "negative", "text-large", "text", "null", "absent", "0"])
def test_rank_snapshot_preserves_full_legacy_order_and_snapshot(ranks, user):
    with DatabaseUnitOfWork(ranks, read_only=True) as db:
        ordered = [str(row["user_id"]) for row in db.query_all(
            "SELECT user_id FROM activity_boss_damage WHERE activity_key=? ORDER BY total_damage DESC", ("event",),
        )]
        request = claim_request(user)
        before = ranks.read_bytes()
        result = ActivityBossRankClaimRepository._rank_snapshot(db, request)
        if user not in ordered:
            assert result == (0, "not_participant", None)
        else:
            rank = ordered.index(user) + 1
            assert result == (rank, "", dict(user_id=user, activity_key="event", rank=rank,
                tier_key="1-100", name="rank", reward="stone", reward_items=request["tiers"][0]["reward_items"], max_goods_num=100))
    assert ranks.read_bytes() == before


def test_rank_and_rejection_are_live_within_transaction(ranks):
    with DatabaseUnitOfWork(ranks) as db:
        request = claim_request("zero")
        old_rank = ActivityBossRankClaimRepository._rank_snapshot(db, request)[0]
        db.execute("UPDATE activity_boss_damage SET total_damage=100 WHERE user_id='zero'")
        rank, reason, snapshot = ActivityBossRankClaimRepository._rank_snapshot(db, request)
        assert rank < old_rank and not reason
        assert ActivityBossRankClaimRepository._rank_snapshot(db, claim_request("zero", [])) == (rank, "not_eligible", None)
        db.execute("INSERT INTO activity_boss_rank_claim VALUES('event','zero','1-100')")
        assert ActivityBossRankClaimRepository._rank_snapshot(db, request) == (rank, "already_claimed", None)
        repository = ActivityBossRankClaimRepository(ranks, ranks)
        assert repository._legacy_rank_still_claimable(db, {**request, **snapshot}) == "already_claimed"
        db.execute("DELETE FROM activity_boss_rank_claim")
        db.execute("UPDATE activity_boss_damage SET total_damage=-100 WHERE user_id='zero'")
        assert repository._legacy_rank_still_claimable(db, {**request, **snapshot}) == "boss_reward_rank_changed"


def test_rank_cursor_stops_at_first_match_and_closes(ranks):
    with DatabaseUnitOfWork(ranks, read_only=True) as db:
        first = db.query_one("SELECT user_id FROM activity_boss_damage WHERE activity_key='event' ORDER BY total_damage DESC")["user_id"]
        execute = db.execute
        observed = dict(rows=0, closed=False)

        class Cursor:
            def __init__(self, cursor):
                self.cursor = cursor

            def __iter__(self):
                for row in self.cursor:
                    observed["rows"] += 1
                    assert observed["rows"] == 1, "rank should stop at the first match"
                    yield row

            def close(self):
                observed["closed"] = True
                self.cursor.close()

        def bounded(sql, params=()):
            cursor = execute(sql, params)
            return Cursor(cursor) if "FROM activity_boss_damage " in sql else cursor

        with patch.object(db, "execute", bounded):
            assert ActivityBossRankClaimRepository._rank_snapshot(db, claim_request(first))[0] == 1
        assert observed == dict(rows=1, closed=True)

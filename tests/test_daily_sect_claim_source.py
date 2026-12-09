import pytest

from . import test_sect_weekly_reward_repository as fixture
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.features.daily.sect_source import SectWeeklyClaimSource
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def sect_claims():
    case = fixture.SectWeeklyRewardRepositoryTests(methodName="runTest")
    case.setUp()
    with DatabaseUnitOfWork(case.game) as uow:
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
    sect = SectApplication(case.game, player_database=case.player, clock=fixture._Clock())
    source = SectWeeklyClaimSource(sect, lambda: case.goals, lambda: "2026-W29",
                                  lambda item: {"name": "item", "type": "item"}, lambda: 100)
    repo = DailyClaimRepository(case.game)
    app = DailyClaimApplication(repo, {"sect_weekly": source})
    try:
        yield case, sect, source, repo, app, DailyActor("bot", "u")
    finally:
        case.tearDown()


def test_weekly_preparation_is_readonly_and_rewards_use_existing_application(sect_claims):
    case, _, source, _, app, actor = sect_claims
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        before = list(uow.connection.iterdump())
    plans = source.prepare(actor)
    assert len(plans) == 2
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert list(uow.connection.iterdump()) == before
    assert app.claim(actor, "batch").status == "completed"
    assert case.claim("manual").status == "already_claimed"
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT stone FROM user_xiuxian")["stone"] == 26
        assert uow.query_one("SELECT goods_num FROM back")["goods_num"] == 5


def test_manual_weekly_claim_between_prepare_and_execution_does_not_block_other_goal(sect_claims):
    case, _, source, repo, app, actor = sect_claims
    repo.create(actor, "frozen", "all", source.prepare(actor), 1)
    assert case.claim("manual", goals=case.goals[:1]).status == "applied"
    batch, _ = app.resume(actor, "frozen", "all")
    assert [step["status"] for step in batch.steps] == ["already_claimed", "applied"]
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT stone FROM user_xiuxian")["stone"] == 26


@pytest.mark.parametrize("claimed", ["{}", "broken", "[true]"])
def test_corrupt_claimed_users_do_not_become_unclaimed_rewards(sect_claims, claimed):
    case, _, _, _, app, actor = sect_claims
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("UPDATE sect_weekly_goal SET claimed_users=? WHERE goal_key='g1'", (claimed,))
    batch = app.claim(actor, "bad-json")
    assert batch.status == "partial"
    assert batch.prepare_failures[0].source_key == "sect_weekly"
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT stone FROM user_xiuxian")["stone"] == 10


def test_missing_week_rows_are_not_created_on_read(sect_claims):
    case, sect, source, _, _, actor = sect_claims
    source.week_key = lambda: "2026-W30"
    assert source.prepare(actor) == ()
    assert sect.read_weekly_goal_rows(1, "2026-W30") == []
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM sect_weekly_goal")["n"] == 3

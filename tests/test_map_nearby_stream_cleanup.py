import asyncio
from contextlib import contextmanager

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.map.nearby_display_repository import (
    MapNearbyDisplayReadError, MapNearbyDisplaySqlQueryRepository,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_map_named_target_query import POSITION, nearby
from tests.test_map_nearby_display_query import add_users
from tests.test_map_random_target_query import assert_closed, track_connections


@contextmanager
def stream(nearby, for_user):
    repository = MapNearbyDisplaySqlQueryRepository(nearby[1], nearby[2])
    if for_user:
        with repository.candidates_for_user("me", "me", lambda status: status == POSITION) as snapshot:
            assert snapshot is not None
            yield snapshot[1]
    else:
        with repository.candidates(repository.upper_rowids(), tuple(POSITION.values()), "me") as rows:
            yield rows


@pytest.mark.parametrize("for_user", (False, True))
def test_precision_failure_is_not_masked_by_detach_of_unfinished_cursor(nearby, monkeypatch, for_user):
    add_users(nearby, 600)
    with DatabaseUnitOfWork(nearby[2]) as uow:
        uow.execute("UPDATE user_xiuxian SET power=? WHERE user_id='first'", (1e20,))
        assert uow.query_one("SELECT typeof(power) AS storage FROM user_xiuxian WHERE user_id='first'")["storage"] == "real"
    connections = track_connections(monkeypatch)
    with pytest.raises(MapNearbyDisplayReadError) as error:
        with stream(nearby, for_user) as rows:
            next(rows)
    cause = error.value.__cause__
    assert isinstance(cause, DomainError)
    assert cause.details["reason"] == "power_precision_lost_real"
    assert cause.details["subject"] == "target"
    assert error.value.subject == "nearby_candidates"
    assert_closed(connections)


@pytest.mark.parametrize("for_user", (False, True))
def test_consumer_failure_keeps_original_cause_and_closes_unfinished_cursor(nearby, monkeypatch, for_user):
    add_users(nearby, 600)
    connections = track_connections(monkeypatch)
    failure = RuntimeError("consumer failed after first row")
    with pytest.raises(MapNearbyDisplayReadError) as error:
        with stream(nearby, for_user) as rows:
            next(rows)
            raise failure
    assert error.value.__cause__ is failure
    assert_closed(connections)


@pytest.mark.parametrize("for_user", (False, True))
def test_consumer_cancellation_propagates_and_closes_unfinished_cursor(nearby, monkeypatch, for_user):
    add_users(nearby, 600)
    connections = track_connections(monkeypatch)
    cancelled = asyncio.CancelledError("consumer cancelled after first row")
    with pytest.raises(asyncio.CancelledError) as error:
        with stream(nearby, for_user) as rows:
            next(rows)
            raise cancelled
    assert error.value is cancelled
    assert_closed(connections)


@pytest.mark.parametrize("for_user", (False, True))
def test_early_success_closes_cursor_and_does_not_keep_buffered_candidates(nearby, monkeypatch, for_user):
    add_users(nearby, 600)
    connections = track_connections(monkeypatch)
    with stream(nearby, for_user) as rows:
        assert next(rows)["user_id"] == "first"
    with pytest.raises(StopIteration):
        next(rows)
    assert_closed(connections)

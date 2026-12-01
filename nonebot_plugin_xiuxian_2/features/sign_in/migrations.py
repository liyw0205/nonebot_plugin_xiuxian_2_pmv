from __future__ import annotations

from ...infrastructure.database import DatabaseUnitOfWork
from .repository import SignInRepository
from .statistics import SignInStatisticsRepository


def apply_sign_in(uow: DatabaseUnitOfWork) -> None:
    SignInRepository().ensure_schema(uow)


def apply_sign_in_statistics(uow: DatabaseUnitOfWork) -> None:
    # The repository is also responsible for the projection shape; this
    # migration only creates tables and never backfills legacy JSON counts.
    SignInStatisticsRepository.ensure_schema(uow)


def apply_sign_in_tasks(uow: DatabaseUnitOfWork) -> None:
    from .tasks import SignInTaskRepository

    SignInTaskRepository.ensure_schema(uow)


def apply_sign_in_daily(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sign_in_daily ("
        "user_id TEXT NOT NULL,"
        "business_date TEXT NOT NULL,"
        "stone INTEGER NOT NULL,"
        "operation_id TEXT NOT NULL,"
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "PRIMARY KEY(user_id,business_date))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS sign_in_daily_date ON sign_in_daily(business_date)"
    )


def apply_sign_in_makeup_source(uow: DatabaseUnitOfWork) -> None:
    """Tag daily receipts with their origin so makeup days stay distinguishable.

    The column is added in place: the receipt table is the business-date
    uniqueness boundary for both claim and makeup, so rebuilding it would risk
    the player's existing calendar.  Old rows default to ``claim``.
    """

    uow.execute(
        "CREATE TABLE IF NOT EXISTS sign_in_daily ("
        "user_id TEXT NOT NULL,"
        "business_date TEXT NOT NULL,"
        "stone INTEGER NOT NULL,"
        "operation_id TEXT NOT NULL,"
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "source TEXT NOT NULL DEFAULT 'claim',"
        "PRIMARY KEY(user_id,business_date))"
    )
    columns = {
        str(row["name"])
        for row in uow.query_all("PRAGMA table_info(sign_in_daily)")
    }
    if "source" not in columns:
        uow.execute(
            "ALTER TABLE sign_in_daily ADD COLUMN source TEXT NOT NULL DEFAULT 'claim'"
        )


def apply_lottery(uow: DatabaseUnitOfWork) -> None:
    from .lottery_repository import LotteryRepository

    LotteryRepository.ensure_schema(uow)


def apply_lottery_audit(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS economy_log(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id TEXT,source TEXT NOT NULL,action TEXT NOT NULL,stone_delta INTEGER NOT NULL DEFAULT 0,item_delta TEXT NOT NULL DEFAULT '[]',detail TEXT NOT NULL DEFAULT '{}',trace_id TEXT,created_at TEXT NOT NULL)")


def apply_sign_in_query_indexes(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE INDEX IF NOT EXISTS sign_in_flagged_rows ON user_xiuxian(is_sign) WHERE is_sign IS NOT 0")
    uow.execute("CREATE INDEX IF NOT EXISTS sign_in_statistics_user_events ON sign_in_statistics_events(user_id,event_key,created_at)")


__all__ = [
    "apply_lottery",
    "apply_lottery_audit",
    "apply_sign_in",
    "apply_sign_in_daily",
    "apply_sign_in_makeup_source",
    "apply_sign_in_query_indexes",
    "apply_sign_in_statistics",
    "apply_sign_in_tasks",
]

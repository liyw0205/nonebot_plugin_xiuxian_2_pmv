from ...infrastructure.database import DatabaseUnitOfWork


def apply_beg(uow: DatabaseUnitOfWork) -> None:
    from .repository import BegRepository

    BegRepository().ensure_schema(uow)
    uow.execute("CREATE TABLE IF NOT EXISTS beg_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO beg_feature_migrations(version) VALUES ('beg.001')")
    # Keep the historical marker visible for installations upgraded during
    # the compatibility release.
    uow.execute("INSERT OR IGNORE INTO beg_feature_migrations(version) VALUES ('legacy.beg.001')")


def apply_beg_claimed_flag_index(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE INDEX IF NOT EXISTS beg_claimed_flag_rows "
        "ON user_xiuxian(is_beg) WHERE is_beg IS NOT 0"
    )


__all__ = ["apply_beg", "apply_beg_claimed_flag_index"]

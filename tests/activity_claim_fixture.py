from nonebot_plugin_xiuxian_2.features.activity_reward.migrations import apply_activity_fixed_claims
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def seed_claim_assets(database, stone=0):
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_activity_fixed_claims(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
                    "goods_num INTEGER,bind_num INTEGER,create_time TEXT,update_time TEXT,UNIQUE(user_id,goods_id))")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1',?)", (stone,))


def claim_balance(database):
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        return uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id='u1'")["stone"]

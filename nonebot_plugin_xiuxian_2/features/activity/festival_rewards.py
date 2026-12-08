"""Award configured assets within the participation owner's transaction."""

from ...core.numeric import bind_sqlite_param, require_exact_integer
from .point_shop_purchase_repository import ActivityPointShopPurchaseSqlRepository
from .redemption import ActivityRedemptionRejected, require_redemption_write


def grant_festival_rewards(uow, user_id, rewards, max_goods_num, timestamp):
    stone, items = ActivityPointShopPurchaseSqlRepository._reward_rows(rewards)
    wallets = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))
    if not wallets:
        raise ActivityRedemptionRejected("user_missing")
    balances = {require_exact_integer(row["stone"], field="stone", subject=user_id) for row in wallets} if stone else {0}
    if len(balances) != 1:
        raise ActivityRedemptionRejected("festival_wallet_inconsistent")
    for item_id, _, _, count in items:
        inventory = uow.query_all("SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
        if len(inventory) > 1:
            raise ActivityRedemptionRejected("festival_inventory_duplicate")
        current = require_exact_integer(inventory[0]["goods_num"], field="goods_num", subject=user_id) if inventory else 0
        if current < 0 or current + count > max_goods_num:
            raise ActivityRedemptionRejected("inventory_full")
    if stone:
        current = balances.pop()
        changed = uow.execute(
            "UPDATE user_xiuxian SET stone=xiuxian_int_store(?,'stone','actor') "
            "WHERE user_id=? AND xiuxian_int_cmp(COALESCE(stone,0),?,1,'stone','actor')=0",
            (bind_sqlite_param(current + stone, exact=True), user_id, bind_sqlite_param(current, exact=True)),
        )
        require_redemption_write(changed, "festival_reward_stone_write_rejected", expected=len(wallets))
        if any(require_exact_integer(row["stone"], field="stone", subject=user_id) != current + stone
               for row in uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))):
            raise ActivityRedemptionRejected("festival_reward_stone_write_rejected")
    for item_id, name, kind, count in items:
        changed = uow.execute(
            "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) "
            "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET "
            "goods_num=back.goods_num+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,update_time=excluded.update_time",
            (user_id, item_id, name, kind, count, timestamp, timestamp, count),
        )
        require_redemption_write(changed, "festival_reward_item_write_rejected")

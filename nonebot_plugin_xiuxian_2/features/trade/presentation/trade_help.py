import re

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from .. import auction_config
from .trade_quantity import AUTO_LIST_MAX_QUANTITY, GUISHI_MAX_QUANTITY, MAX_QUANTITY


trade_help = on_command("交易帮助", aliases={"仙肆帮助", "鬼市帮助", "拍卖帮助"}, priority=8, block=True)


@trade_help.handle(parameterless=[Cooldown(cd_time=0)])
async def trade_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """交易系统帮助"""
    bot, _ = await assign_bot(bot=bot, event=event)
    message = str(event.message)

    rank_msg = r"[\u4e00-\u9fa5]+"
    message_keywords = re.findall(rank_msg, message)

    help_sections = {
        "仙肆": f"""
**仙肆帮助（全服交易）**

**查看与购买**
- 仙肆查看 类型 [关键词] [页码]：查看全服仙肆，可按物品名筛选（类型：技能、装备、丹药、药材）
- 仙肆购买 编号 [数量]：购买物品，单次最多 {MAX_QUANTITY} 件
- 仙肆快速购买 物品名1,物品名2 [数量1,数量2]：按低价优先购买，最多 5 项，合计最多 {MAX_QUANTITY} 件，省略数量默认 1 件

**上架与管理**
- 仙肆上架 物品 金额 [数量]：最多 {MAX_QUANTITY} 件（最低 60 万灵石，手续费 10% 至 30%）
- 仙肆快速上架 物品 [金额]：快速上架 10 个物品（或全部），自动匹配最低价
- 仙肆自动上架 类型 品阶 [数量]：每种最多 {AUTO_LIST_MAX_QUANTITY} 件，例如：仙肆自动上架 装备 通天
- 仙肆下架 物品名 [数量]：下架自己的物品（默认 1 个，最多 {MAX_QUANTITY} 件；同名多档按单价从低到高）
- 我的仙肆 [页码|关键词]：查看自己上架的物品（可按物品名筛选）；我的仙肆 记录：查看最近成交与收支汇总
- 仙肆行情 物品名：查看该物品近 7 天成交（笔数/件数/最低/最高/加权均价）与当前在售
- 仙肆关注 [物品名|取消 物品名]：关注某件物品（最多 10 个）；不带参数查看关注列表与行情
""".strip(),
        "鬼市": f"""
**鬼市帮助**

求购和摆摊每单 1 至 {GUISHI_MAX_QUANTITY} 件，省略数量默认 1 件。

- 鬼市存灵石 数量：存入灵石到鬼市账户
- 鬼市取灵石 数量：取出灵石（收取动态暂存费）
- 鬼市信息：查看鬼市账户、求购与摆摊订单（含到期时间与剩余时长）
- 鬼市求购 物品 价格 [数量]：发布求购订单（冻结对应灵石）
- 鬼市取消求购 订单ID：取消求购并退回未成交的冻结灵石
- 鬼市摆摊 物品 价格 [数量]：摆摊出售物品（发布时立即撮合已有求购）
- 鬼市收摊：收摊并退还物品
- 鬼市取物品 物品名：取出鬼市暂存物品（周六、周日开放）

求购订单在**次日 8 点**自动取消，未成交的冻结灵石退回鬼市账户；
摆摊订单在本轮 8 点结束时把未售出的物品退回背包；凌晨摆摊也是当天 8 点截止。成交按摆摊价结算，
求购出价高于摆摊价的差价同时退回买家鬼市账户。
""".strip(),
        "拍卖": f"""
**拍卖帮助**

**查看**
- 拍卖查看 [ID]：查看拍卖品；无参数查看列表，加 ID 查看详情

**竞拍**
- 拍卖竞拍 ID 价格：参与竞拍（每次加价不少于 {number_to(auction_config.get_auction_rules()['min_bid_increment'])} 灵石）
  示例：拍卖竞拍 123456 5000000

**上架**
- 拍卖上架 物品名 底价：提交拍卖品（最低底价 {number_to(auction_config.get_auction_rules()['min_price'])} 灵石）
  每人最多上架 {auction_config.get_auction_rules()['max_user_items']} 件（仅限非拍卖期间）
- 拍卖下架 物品名：撤回拍卖品（仅非拍卖期间）
- 我的拍卖：查看等待区物品、本场拍品（当前价/出价/剩余时间）、待领取物品、自己正在参与的竞价（领先/已被超价），以及最近拍卖成交记录（成交/流拍）
- 我的拍卖 领取 [拍卖ID]：领取待领取的拍卖物品（不带 ID 领取全部可领取项）
  结算时背包已满的物品不会丢失，会留在待领取，腾出空间后再领取

**状态**
- 拍卖活动：查看当前拍卖规则和限时交易状态
- 拍卖信息：查看开启时间、当前状态

**规则**
- 自动拍卖时间：每日 {auction_config.get_auction_schedule()['start_hour']} 点 {auction_config.get_auction_schedule()['start_minute']} 分
- 持续时间：{auction_config.get_auction_schedule()['duration_hours']} 小时
- 手续费：{int(auction_config.get_auction_rules()['fee_rate'] * 100)}%
""".strip(),
        "交易": """
**交易帮助**

**分类**
- 仙肆帮助：全服交易市场
- 鬼市帮助：鬼市功能
- 拍卖帮助：拍卖行功能

**规则**
- 仙肆手续费：500 万以下 10%，500 万至 1000 万 15%，1000 万至 2000 万 20%，2000 万以上 30%。
""".strip(),
    }

    if not message_keywords:
        msg = help_sections["交易"]
    else:
        keyword = message_keywords[0]

        if "仙肆" in keyword:
            msg = help_sections["仙肆"]
        elif "鬼市" in keyword:
            msg = help_sections["鬼市"]
        elif "拍卖" in keyword or "拍卖会" in keyword:
            msg = help_sections["拍卖"]
        elif "全部" in keyword:
            msg = (
                help_sections["仙肆"] + "\n\n" +
                help_sections["鬼市"] + "\n\n" +
                help_sections["拍卖"]
            )
        elif "交易" in keyword:
            msg = help_sections["交易"]
        else:
            msg = "可用分类：\n"
            msg += "仙肆帮助 | 鬼市帮助 | 拍卖帮助 | 交易帮助\n"
            msg += "完整列表：交易帮助全部"

    await send_help_message(
        bot,
        event,
        msg,
        k1="仙肆",
        v1="仙肆帮助",
        k2="鬼市",
        v2="鬼市帮助",
        k3="拍卖",
        v3="拍卖帮助",
    )
    await trade_help.finish()

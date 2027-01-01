"""Compact event counters and atomic settlement for two festival gameplays."""

from datetime import datetime
import json
from pathlib import Path
import random

from ...core.numeric import require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork
from .festival_rules import FESTIVAL_TYPES
from .festival_rewards import grant_festival_rewards
from .redemption import ActivityRedemptionRejected, require_redemption_write


def rejected(reason, message):
    return {"status": "rejected", "reason": reason, "subject": "actor", "message": message}


def record_festival_progress(cur, activity, user_id, event, amount, date, timestamp):
    rule = next((row for row in activity["event_rules"] if row["event"] == event), None)
    if rule is None:
        return None
    key = activity["key"]
    daily = cur.execute(
        "SELECT amount FROM activity_festival_daily WHERE activity_key=%s AND user_id=%s AND event_key=%s AND record_date=%s",
        (key, user_id, event, date),
    ).fetchone()
    earned = int(daily["amount"]) if daily else 0
    gained = min(rule["daily_limit"] - earned, amount * rule["amount"])
    if gained <= 0:
        return None
    changed = cur.execute(
        "INSERT INTO activity_festival_daily(activity_key,user_id,event_key,record_date,amount) VALUES(%s,%s,%s,%s,%s) "
        "ON CONFLICT(activity_key,user_id,event_key,record_date) DO UPDATE SET amount=excluded.amount",
        (key, user_id, event, date, earned + gained),
    )
    require_redemption_write(changed, "festival_progress_write_rejected")
    changed = cur.execute(
        "INSERT INTO activity_festival_progress(activity_key,user_id,total,balance,update_time) VALUES(%s,%s,%s,%s,%s) "
        "ON CONFLICT(activity_key,user_id) DO UPDATE SET "
        "total=xiuxian_int_add(activity_festival_progress.total,excluded.total),"
        "balance=xiuxian_int_add(activity_festival_progress.balance,excluded.balance),update_time=excluded.update_time",
        (key, user_id, str(gained), str(gained), timestamp),
    )
    require_redemption_write(changed, "festival_progress_write_rejected")
    if activity["type"] == "community_goal":
        changed = cur.execute(
            "INSERT INTO activity_community_progress(activity_key,total,update_time) VALUES(%s,%s,%s) "
            "ON CONFLICT(activity_key) DO UPDATE SET total=xiuxian_int_add(activity_community_progress.total,excluded.total),update_time=excluded.update_time",
            (key, str(gained), timestamp),
        )
        require_redemption_write(changed, "festival_progress_write_rejected")
    unit = activity.get("ticket_name", activity.get("contribution_name", "贡献"))
    return f"{activity['name']}：获得 {gained} {unit}"


class FestivalGameplayRepository:
    def __init__(self, database, *, config_loader=None, reward_parser=None, max_goods_num=None, rng=None, clock=None):
        self.database = Path(database)
        self.config_loader = config_loader
        self.reward_parser = reward_parser
        self.max_goods_num = max_goods_num
        self.rng = rng or random.SystemRandom()
        self.clock = clock or datetime.now

    def _config(self):
        from .presentation.activity_config import load_config
        return (self.config_loader or load_config)()

    @staticmethod
    def _identity(user_id, action, query):
        return json.dumps([str(user_id), action, query.strip()], ensure_ascii=True, separators=(",", ":"))

    @staticmethod
    def _replay(uow, operation_id, identity):
        previous = uow.query_one("SELECT payload,result_json FROM activity_festival_operations WHERE operation_id=?", (operation_id,))
        if not previous:
            return None
        if previous["payload"] != identity:
            return rejected("operation_conflict", "这条操作记录属于另一项请求，请重新发送指令。")
        try:
            data = json.loads(previous["result_json"])
            if not isinstance(data, dict) or data.get("status") != "applied" or not data.get("message"):
                raise ValueError("invalid festival receipt")
        except (TypeError, ValueError) as exc:
            raise ActivityRedemptionRejected("receipt_corrupt") from exc
        return {**data, "status": "duplicate"}

    def _select(self, kind, query, now, *, claiming=False):
        from .activity_rules import get_gameplay_activities
        from .presentation.activity_config import activity_runtime_state, activity_state, parse_time
        config = self._config()
        runtime = activity_runtime_state(config, at_time=now)
        feature = "claim" if claiming else "lottery"
        if not runtime.get("ok") or feature not in runtime.get("features", []):
            return None, rejected("festival_stage_closed", runtime.get("reason") or f"当前阶段不开放{FESTIVAL_TYPES[kind]}{'领奖' if claiming else ''}。")
        rows = [row for row in get_gameplay_activities(config) if row["type"] == kind]
        if query:
            rows = [row for row in rows if query in {row["key"], row["name"], row["template_key"]}]
        else:
            rows = [row for row in rows if row["enabled"] and (claiming or activity_state(row, at_time=now)[0])]
        if not rows:
            return None, rejected("festival_not_found", f"没有匹配的{FESTIVAL_TYPES[kind]}活动，请查看活动玩法。")
        if len(rows) != 1:
            return None, rejected("festival_target_required", "请在指令后填写活动名称：" + "、".join(row["name"] for row in rows))
        row = rows[0]
        start = parse_time(row["start_time"], is_start=True)
        if not row["enabled"] or (start and now < start):
            return None, rejected("festival_unavailable", "该活动尚未开启。")
        if not claiming:
            ok, message = activity_state(row, at_time=now)
            if not ok:
                return None, rejected("festival_unavailable", message)
        return row, None

    def settle(self, operation_id, user_id, action, query=""):
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            result = self.settle_in_uow(uow, operation_id, user_id, action, query)
        if result.get("status") == "applied" or result.get("status") == "duplicate":
            return result
        return result

    def settle_in_uow(self, uow, operation_id, user_id, action, query=""):
        if action not in {"draw", "claim"} or not operation_id or not user_id:
            raise ValueError("valid festival settlement request required")
        identity = self._identity(user_id, action, query)
        now = self.clock()
        replay = self._replay(uow, operation_id, identity)
        if replay:
            return replay
        activity, refusal = self._select("festival_lottery" if action == "draw" else "community_goal", query.strip(), now, claiming=action == "claim")
        if refusal:
            return refusal
        if not uow.query_one("SELECT 1 FROM user_xiuxian WHERE user_id=? LIMIT 1", (user_id,)):
            from ...core.player_reasons import reason_text
            return rejected("user_missing", reason_text("user_missing"))
        state = uow.query_one("SELECT total,balance FROM activity_festival_progress WHERE activity_key=? AND user_id=?", (activity["key"], user_id)) or {"total": "0", "balance": "0"}
        total = require_exact_integer(state["total"], field="festival_progress", subject=user_id)
        balance = require_exact_integer(state["balance"], field="festival_tickets", subject=user_id)
        if min(total, balance) < 0:
            return rejected("festival_progress_invalid", "活动参与记录存在负数，请管理员核对。")
        if action == "draw":
            if balance < activity["draw_cost"]:
                return rejected("festival_tickets_insufficient", f"需要 {activity['draw_cost']} {activity['ticket_name']}，当前 {balance}。完成活动玩法可获得抽奖券。")
            daily = uow.query_one("SELECT draw_count FROM activity_lottery_daily WHERE activity_key=? AND user_id=? AND record_date=?", (activity["key"], user_id, now.strftime("%Y-%m-%d")))
            count = int(daily["draw_count"]) if daily else 0
            if count >= activity["daily_draw_limit"]:
                return rejected("festival_draw_limit", f"今日已抽奖 {count} 次，明日再来。")
            prizes = activity["prizes"]
            pick = self.rng.randrange(sum(row["weight"] for row in prizes))
            for prize in prizes:
                pick -= prize["weight"]
                if pick < 0:
                    chosen = prize
                    break
            rewards = [chosen]
            message = f"【{activity['name']}】抽中了{chosen['name']}：{chosen['reward']}\n剩余 {balance - activity['draw_cost']} {activity['ticket_name']}"
        else:
            if total < activity["min_contribution"]:
                return rejected("community_not_participant", f"个人贡献需达到 {activity['min_contribution']}，当前 {total}；请先参与活动玩法。")
            global_row = uow.query_one("SELECT total FROM activity_community_progress WHERE activity_key=?", (activity["key"],)) or {"total": "0"}
            global_total = require_exact_integer(global_row["total"], field="community_progress", subject=user_id)
            claimed = {row["milestone_key"] for row in uow.query_all("SELECT milestone_key FROM activity_community_claim WHERE activity_key=? AND user_id=?", (activity["key"], user_id))}
            unlocked = [row for row in activity["milestones"] if row["target"] <= global_total]
            rewards = [row for row in unlocked if row["key"] not in claimed]
            if not rewards:
                return rejected("community_rewards_claimed" if unlocked else "community_goal_unreached", "已解锁的共建奖励均已领取。" if unlocked else f"全服贡献 {global_total}，尚未达到首档目标 {activity['milestones'][0]['target']}。")
            message = f"【{activity['name']}】共建奖励领取成功：\n" + "\n".join(f"{row['name']}：{row['reward']}" for row in rewards)
        from .service import parse_reward
        from ...infrastructure.config.main import XiuConfig
        parser = self.reward_parser or parse_reward
        assets = []
        for row in rewards:
            try:
                parsed = parser(row["reward"])
            except ValueError as exc:
                return rejected("festival_reward_invalid", f"奖励【{row['name']}】无法识别：{exc}。请管理员修正配置。")
            if not parsed:
                return rejected("festival_reward_invalid", f"奖励【{row['name']}】无法识别，请管理员修正配置。")
            assets.extend(parsed)
        stamp = now.strftime("%Y-%m-%d %H:%M:%S")
        grant_festival_rewards(uow, user_id, assets, self.max_goods_num if self.max_goods_num is not None else XiuConfig().max_goods_num, stamp)
        key = activity["key"]
        if action == "draw":
            changed = uow.execute("UPDATE activity_festival_progress SET balance=?,update_time=? WHERE activity_key=? AND user_id=?", (str(balance - activity["draw_cost"]), stamp, key, user_id))
            require_redemption_write(changed, "festival_progress_write_rejected")
            changed = uow.execute("INSERT INTO activity_lottery_daily(activity_key,user_id,record_date,draw_count) VALUES(?,?,?,?) ON CONFLICT(activity_key,user_id,record_date) DO UPDATE SET draw_count=excluded.draw_count", (key, user_id, now.strftime("%Y-%m-%d"), count + 1))
            require_redemption_write(changed, "festival_progress_write_rejected")
        else:
            for row in rewards:
                changed = uow.execute("INSERT INTO activity_community_claim(activity_key,user_id,milestone_key,create_time) VALUES(?,?,?,?)", (key, user_id, row["key"], stamp))
                require_redemption_write(changed, "festival_progress_write_rejected")
        result = {"status": "applied", "message": message, "activity_key": key,
                  "rewards": [{"key": row["key"], "name": row["name"], "reward": row["reward"]} for row in rewards]}
        changed = uow.execute("INSERT INTO activity_festival_operations(operation_id,payload,result_json,created_at) VALUES(?,?,?,?)", (operation_id, identity, json.dumps(result, ensure_ascii=True), stamp))
        require_redemption_write(changed, "festival_receipt_write_rejected")
        return result

    def progress_text(self, user_id=None, kind=None, query=""):
        return self.progress_message(user_id, kind, query).plain

    def progress_message(self, user_id=None, kind=None, query=""):
        from .activity_rules import get_gameplay_activities
        from .presentation.activity_config import activity_runtime_state, activity_state, parse_time
        from .messages import ActivityCommandLink, ActivityMessage
        from .activity_views import ACTIVITY_EVENT_LABELS
        config = self._config()
        now = self.clock()
        runtime = activity_runtime_state(config, at_time=now)
        activities = [row for row in get_gameplay_activities(config) if row["type"] in FESTIVAL_TYPES and (not kind or row["type"] == kind)]
        if query:
            activities = [row for row in activities if query.strip() in {row["key"], row["name"], row["template_key"]}]
        lines = []
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            for row in activities:
                key = row["key"]
                ok, message = activity_state(row, at_time=now)
                feature = "lottery" if row["type"] == "festival_lottery" else "community"
                if not runtime.get("ok"):
                    ok, message = False, runtime["reason"]
                elif feature not in runtime["features"]:
                    ok, message = False, f"当前阶段不开放{FESTIVAL_TYPES[row['type']]}参与"
                lines.append(f"【{row['name']}】{'进行中' if ok else message}")
                rules = "、".join(f"{ACTIVITY_EVENT_LABELS[rule['event']]} +{rule['amount']}（每日最多 {rule['daily_limit']}）" for rule in row["event_rules"])
                lines.append(f"参与方式：{rules}")
                state = uow.query_one("SELECT total,balance FROM activity_festival_progress WHERE activity_key=? AND user_id=?", (key, str(user_id))) if user_id else None
                if row["type"] == "festival_lottery":
                    lines.append(f"每次消耗 {row['draw_cost']} {row['ticket_name']}，每日最多 {row['daily_draw_limit']} 次")
                    if user_id:
                        lines.append(f"我的{row['ticket_name']}：{(state or {}).get('balance', '0')}")
                    lines.extend(f"{prize['name']}：{prize['reward']}" for prize in row["prizes"])
                    if ok:
                        lines.append(ActivityCommandLink("抽奖", f"活动抽奖 {row['name']}"))
                else:
                    global_row = uow.query_one("SELECT total FROM activity_community_progress WHERE activity_key=?", (key,)) or {"total": "0"}
                    current = require_exact_integer(global_row["total"], field="community_progress", subject="actor")
                    claimed = {item["milestone_key"] for item in uow.query_all("SELECT milestone_key FROM activity_community_claim WHERE activity_key=? AND user_id=?", (key, str(user_id)))} if user_id else set()
                    lines.append(f"全服{row['contribution_name']}：{current}；个人领奖需贡献 {row['min_contribution']}")
                    if user_id:
                        lines.append(f"我的贡献：{(state or {}).get('total', '0')}")
                    for milestone in row["milestones"]:
                        status = "已领取" if milestone["key"] in claimed else "已解锁" if current >= milestone["target"] else "未达成"
                        lines.append(f"{milestone['name']} · {milestone['target']} 贡献 · {status}：{milestone['reward']}")
                    start = parse_time(row["start_time"], is_start=True)
                    if runtime.get("ok") and "claim" in runtime["features"] and row["enabled"] and (not start or now >= start):
                        lines.append(ActivityCommandLink("领取共建奖励", f"共建领奖 {row['name']}"))
                lines.append("")
        return ActivityMessage.from_lines(lines, trim=True) if lines else ActivityMessage.from_lines(("当前没有配置对应的活动。",))

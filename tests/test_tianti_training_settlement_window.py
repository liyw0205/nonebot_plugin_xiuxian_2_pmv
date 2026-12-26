import unittest
from datetime import datetime, timedelta, timezone

from nonebot_plugin_xiuxian_2.features.tianti_training.domain import decide_tianti_settlement_window


class SettlementWindowTests(unittest.TestCase):
    def test_mixed_clocks_use_beijing_time_across_midnight(self):
        start = datetime(2026, 9, 14, 23, 58)
        end = datetime(2026, 9, 15, 0, 3, 59)
        for last, now in (
            (start, datetime(2026, 9, 14, 16, 3, 59, tzinfo=timezone.utc)),
            (datetime(2026, 9, 14, 15, 58, tzinfo=timezone.utc), end),
        ):
            with self.subTest(last=last, now=now):
                window = decide_tianti_settlement_window(last_settlement=last, now=now)
                self.assertEqual((window.status, window.minutes, window.next_settlement_time), ("settle", 5, end))

    def test_aware_initialization_and_future_marker_keep_local_time(self):
        stamp = datetime(2026, 9, 14, 2, tzinfo=timezone.utc)
        local = datetime(2026, 9, 14, 10)
        initial = decide_tianti_settlement_window(last_settlement=None, now=stamp)
        self.assertEqual(initial.next_settlement_time, local)
        early = decide_tianti_settlement_window(last_settlement=stamp, now=local - timedelta(minutes=1))
        self.assertEqual((early.status, early.minutes, early.next_settlement_time), ("empty", 0, local))

    def test_missing_last_time_initializes_without_gain(self):
        now = datetime(2026, 9, 14, 10)
        result = decide_tianti_settlement_window(last_settlement=None, now=now)
        self.assertEqual((result.status, result.minutes, result.next_settlement_time), ("init", 0, now))

    def test_same_minute_is_empty(self):
        now = datetime(2026, 9, 14, 10)
        result = decide_tianti_settlement_window(last_settlement=now - timedelta(seconds=59), now=now)
        self.assertEqual((result.status, result.minutes), ("empty", 0))

    def test_elapsed_minutes_are_floor_divided(self):
        now = datetime(2026, 9, 14, 10, 5, 59)
        result = decide_tianti_settlement_window(last_settlement=datetime(2026, 9, 14, 10), now=now)
        self.assertEqual((result.status, result.minutes, result.next_settlement_time), ("settle", 5, now))


    def test_aware_utc_now_with_beijing_naive_last_settlement_does_not_raise(self):
        last_bj = datetime(2026, 12, 25, 18, 54, 0)
        now_utc = datetime(2026, 12, 25, 11, 4, 56, tzinfo=timezone.utc)
        window = decide_tianti_settlement_window(last_settlement=last_bj, now=now_utc)
        self.assertEqual(window.status, "settle")
        self.assertEqual(window.minutes, 10)
        self.assertEqual(window.next_settlement_time, datetime(2026, 12, 25, 19, 4, 56))


if __name__ == "__main__":
    unittest.main()

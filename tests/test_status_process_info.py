from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
import unittest

from nonebot_plugin_xiuxian_2.features.status.application import StatusApplication
from nonebot_plugin_xiuxian_2.features.status.process_info import ProcessInfoProvider


class FakeProcess:
    def __init__(self, pid: int, name: str, memory_bytes: int, created_at: float) -> None:
        self.pid = pid
        self._name = name
        self._memory_bytes = memory_bytes
        self._created_at = created_at

    def memory_info(self):
        class Memory:
            pass

        result = Memory()
        result.rss = self._memory_bytes
        return result

    def create_time(self) -> float:
        return self._created_at

    def name(self) -> str:
        return self._name


class ProcessInfoTests(unittest.TestCase):
    def test_processes_are_sorted_limited_and_vanished_processes_are_skipped(self) -> None:
        now = datetime(2026, 10, 8, 12, 0)
        timestamp = now.timestamp()

        class GoneProcess:
            pid = 1

            def memory_info(self):
                raise RuntimeError("process vanished")

        class FakePsutil:
            @staticmethod
            def process_iter(_attrs):
                return [
                    GoneProcess(),
                    FakeProcess(2, "small", 1024 * 1024, timestamp - 60),
                    FakeProcess(3, "large", 8 * 1024 * 1024, timestamp - 120),
                ]

        provider = ProcessInfoProvider(
            psutil_module=FakePsutil,
            now=lambda: now,
            from_timestamp=datetime.fromtimestamp,
        )
        app = StatusApplication(":memory:", process_info_provider=provider)

        self.assertTrue(app.process_info_available)
        self.assertEqual(
            app.process_info(limit=1),
            [
                {
                    "pid": 3,
                    "name": "large",
                    "memory": "8.0MB",
                    "memory_mb": 8.0,
                    "time": "0:02:00",
                    "started_at": "2026-10-08T11:58:00",
                    "runtime_seconds": 120,
                    "cpu_percent": None,
                    "command": None,
                }
            ],
        )

    def test_psutil_unavailable_returns_no_rows(self) -> None:
        app = StatusApplication(
            ":memory:",
            process_info_provider=ProcessInfoProvider(psutil_module=None),
        )

        self.assertFalse(app.process_info_available)
        self.assertEqual(app.process_info(), [])

    def test_cpu_sampling_is_nonblocking_bounded_and_handles_pid_reuse(self) -> None:
        process = FakeProcess(3, "python", 8 * 1024 * 1024, 1000)
        process.cpu_times = lambda: SimpleNamespace(user=4, system=1)
        process.cmdline = lambda: ["python", "bot.py", "--token", "hidden", "--api-key=hidden", "PASSWORD=hidden", "--port", "8080"]
        clock = [10.0]
        provider = ProcessInfoProvider(
            psutil_module=SimpleNamespace(process_iter=lambda _: [process]), clock=lambda: clock[0],
        )
        first = provider.snapshot()[0]
        self.assertIsNone(first["cpu_percent"])
        self.assertNotIn("hidden", first["command"])
        self.assertIn("--port 8080", first["command"])
        process.cpu_times = lambda: SimpleNamespace(user=5, system=1)
        clock[0] = 12.0
        self.assertEqual(provider.snapshot()[0]["cpu_percent"], 50.0)
        process._created_at = 1100
        self.assertIsNone(provider.snapshot()[0]["cpu_percent"])
        self.assertEqual(len(provider._samples), 1)

    def test_command_and_cpu_access_denied_do_not_hide_process(self) -> None:
        process = FakeProcess(1, "restricted", 1024 * 1024, 1000)

        def denied():
            raise PermissionError("denied")

        process.cmdline = denied
        process.cpu_times = denied
        provider = ProcessInfoProvider(psutil_module=SimpleNamespace(process_iter=lambda _: [process]))
        row = provider.snapshot()[0]
        self.assertEqual(row["name"], "restricted")
        self.assertIsNotNone(row["started_at"])
        self.assertIsNone(row["command"])
        self.assertIsNone(row["cpu_percent"])

    def test_extra_details_are_only_read_for_memory_leaders(self) -> None:
        small = FakeProcess(1, "small", 1024, 1000)
        large = FakeProcess(2, "large", 2048, 1000)
        small.cmdline = lambda: self.fail("read details of unlisted process")
        provider = ProcessInfoProvider(psutil_module=SimpleNamespace(process_iter=lambda _: [small, large]))
        self.assertEqual(provider.snapshot(limit=1)[0]["pid"], 2)


if __name__ == "__main__":
    unittest.main()

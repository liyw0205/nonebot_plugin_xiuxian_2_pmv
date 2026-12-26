import unittest
import subprocess
import sys
from pathlib import Path
import tempfile
from types import SimpleNamespace

from tests.parameter_exception_watch import watch_handler_catches


def swallowed():
    try:
        raise ValueError("injected hidden failure")
    except Exception:
        return "fallback"


def handled_finish():
    from nonebot.exception import FinishedException
    try:
        raise FinishedException
    except Exception:
        return "normal flow"


class ParameterExceptionWatchTests(unittest.TestCase):
    def entry(self, function):
        return {"module": __name__, "command": "fixture", "matcher": SimpleNamespace(handlers=[SimpleNamespace(call=function)])}

    def test_swallowed_error_retains_context_and_traceback(self):
        with watch_handler_catches(self.entry(swallowed)) as caught:
            self.assertEqual(swallowed(), "fallback")
        self.assertEqual(len(caught), 1)
        self.assertEqual(caught[0]["command"], "fixture")
        self.assertIn("ValueError: injected hidden failure", caught[0]["traceback"])

    def test_nonebot_finish_is_normal_control_flow(self):
        with watch_handler_catches(self.entry(handled_finish)) as caught:
            handled_finish()
        self.assertEqual(caught, [])


class ParameterNumberDisplayTests(unittest.TestCase):
    def test_normal_and_oversized_asset_display(self):
        import nonebot
        nonebot.init()
        from nonebot_plugin_xiuxian_2.core.number_format import number_to
        for value, expected in ((0, "0"), (9999, "9999"), (10000, "1万"),
                                (12345, "1.23万"), (-100000000, "-1亿")):
            with self.subTest(value=value):
                self.assertEqual(number_to(value), expected)
        positive = number_to(10 ** 350 + 123)
        self.assertTrue(positive.startswith("1") and ("e+" in positive or "亿" in positive or "极" in positive), positive)
        self.assertEqual(number_to(-(10 ** 350 + 123)), "-" + positive)
        self.assertEqual(number_to("inf"), "0")


class ParameterProbeEntrypointTests(unittest.TestCase):
    def test_command_probe_actor_override_is_parseable(self):
        from tests.command_probe import parse_args

        args = parse_args([
            "--report", "/tmp/report.json", "--command", "小黑屋",
            "--scenario", "missing", "--actor", "900099",
        ])
        self.assertEqual(args.actor, "900099")
        self.assertEqual(args.command, ["小黑屋"])

    def test_direct_script_entrypoint_bootstraps_repository_root(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "inventory.json"
            completed = subprocess.run(
                [sys.executable, str(root / "tests" / "parameter_probe.py"),
                 "--inventory-only", "--report", str(report)],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
            self.assertTrue(report.exists())
            self.assertGreater(len(report.read_text(encoding="utf-8")), 100)


if __name__ == "__main__":
    unittest.main()

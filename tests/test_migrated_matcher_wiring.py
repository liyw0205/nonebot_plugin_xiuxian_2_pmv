from __future__ import annotations

import unittest
from unittest.mock import patch

import nonebot


class MigratedMatcherWiringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            nonebot.get_driver()
        except ValueError:
            nonebot.init()

    def test_matchers_are_installed_once_and_have_transport_dependencies(self) -> None:
        from nonebot.adapters import Bot, Event, Message
        from nonebot.dependencies.utils import get_typed_signature
        from nonebot_plugin_xiuxian_2.adapters.nonebot.commands import register_migrated_matchers

        driver = type("Driver", (), {})()
        with patch("nonebot.dependencies.utils.logger") as dependency_log:
            first = register_migrated_matchers(driver, {"context": None})
            signatures = [get_typed_signature(matcher.handlers[0].call) for matcher in first]
        second = register_migrated_matchers(driver, {"context": None})
        self.assertIs(first, second)
        self.assertEqual([matcher.priority for matcher in first], [1, 1, 1, 1, 7])
        self.assertTrue(all(matcher.handlers for matcher in first))
        for signature in signatures:
            with self.subTest(parameters=signature):
                self.assertIs(signature.parameters["bot"].annotation, Bot)
                self.assertIs(signature.parameters["event"].annotation, Event)
                if "args" in signature.parameters:
                    self.assertIs(signature.parameters["args"].annotation, Message)
                    self.assertIsNotNone(signature.parameters["args"].default)
        dependency_log.opt.assert_not_called()


if __name__ == "__main__":
    unittest.main()

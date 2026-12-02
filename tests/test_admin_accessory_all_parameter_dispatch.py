"""Real permissions, background work and replay for full-roster accessory commands."""

import unittest
from tests import test_guishi_parameter_dispatch as dispatch


class AdminAccessoryAllParameterDispatchTests(unittest.TestCase):
    check_group = dispatch.GuishiParameterDispatchTests.check_group

    def test_grant_destroy_empty_roster_and_replay(self):
        self.check_group("admin-accessory-ingress", 2, {"success": 2})

    def test_crystal_whole_roster_large_positive_negative_and_replay(self):
        self.check_group("admin-crystal-ingress", 1, {"success": 1})

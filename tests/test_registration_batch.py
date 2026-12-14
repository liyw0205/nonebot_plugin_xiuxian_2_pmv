from __future__ import annotations

import asyncio
import unittest
from unittest.mock import Mock

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.base.registration_batch import (
    RegistrationBatcher,
    RegistrationRequest,
)


class FakeRegistrationManager:
    def __init__(self) -> None:
        self.calls = []

    def create_users_batch_fast(self, rows):
        rows = list(rows)
        self.calls.append(rows)
        return {
            row["request_id"]: (True, f"created:{row['user_id']}")
            for row in rows
        }


class RegistrationBatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_lazy_resolver_coalesces_requests_and_preserves_each_result(self) -> None:
        manager = FakeRegistrationManager()
        resolver = Mock(return_value=manager)
        batcher = RegistrationBatcher(resolver, max_batch_size=20, flush_delay=0.02)
        resolver.assert_not_called()

        async def submit(index: int):
            return await batcher.submit(
                RegistrationRequest(
                    str(index), "金", "极品", 100, "now", f"道友{index}"
                )
            )

        results = await asyncio.gather(*(submit(index) for index in range(10)))

        self.assertEqual(len(manager.calls), 1)
        self.assertEqual(len(manager.calls[0]), 10)
        self.assertEqual(results, [(True, f"created:{index}") for index in range(10)])


if __name__ == "__main__":
    unittest.main()

"""Selected-read consumers keep live repository snapshots and rejection paths."""
import inspect
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.pet import storage
from nonebot_plugin_xiuxian_2.features.pet.presentation import pet_commands as commands
from tests import test_pet_document_normalization as fixture


class PetSelectedReadConsumerTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    async def invoke(self, matcher, text=None):
        handler = inspect.unwrap(matcher.handlers[0].call)
        event = SimpleNamespace(message_id=94)
        with patch.object(commands, "check_user", return_value=(True, {"user_id": "actor"}, "")):
            if text is None:
                return await handler(None, event)
            return await handler(None, event, SimpleNamespace(extract_plain_text=lambda: text))

    async def test_release_default_active_owned_bag_and_missing_keep_active_flag(self):
        self.seed(storage.PET_BAG_LIMIT)
        doc = storage.get_pet_doc("actor")
        outcome = SimpleNamespace(status="denied", succeeded=False)
        with patch.object(commands.pet_application, "release", return_value=outcome) as release, \
                patch.object(commands, "handle_send", new_callable=AsyncMock), \
                patch.object(commands, "result_failure", return_value="denied"):
            for token, pet, active in (("", doc["active"], True), ("p-0000", doc["active"], True),
                                       (" p-0999 ", doc["bag"][-1], False), ("absent", None, False)):
                with self.subTest(token=token):
                    release.reset_mock()
                    before = list(self.manager.conn._raw.iterdump())
                    with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
                        await self.invoke(commands.pet_release, token)
                    self.assertEqual(normalize.call_count, int(pet is not None))
                    if pet is None:
                        release.assert_not_called()
                    else:
                        self.assertEqual(release.call_args.kwargs["uid"], pet["uid"])
                        self.assertEqual(release.call_args.kwargs["expected_exp"], pet["total_exp"])
                        self.assertEqual(release.call_args.kwargs["expected_is_active"], active)
                    self.assertEqual(list(self.manager.conn._raw.iterdump()), before)

    async def test_fusion_second_read_remains_live_after_preparation(self):
        self.seed(storage.PET_BAG_LIMIT)
        original = storage.get_active_pet("actor")

        def prepare(*args):
            self.manager.conn.execute("UPDATE player_pet_item SET exp=%s WHERE uid=%s", (1234, "p-0000"))
            self.manager.conn.commit()
            return True, "planned", dict(original, stars=5), None, []

        outcome = SimpleNamespace(succeeded=False)
        with patch.object(commands, "prepare_pet_fusion", side_effect=prepare), \
                patch.object(commands.pet_application, "fusion_breakthrough", return_value=outcome) as fusion, \
                patch.object(commands, "handle_send", new_callable=AsyncMock), \
                patch.object(commands, "result_failure", return_value="denied"), \
                patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            await self.invoke(commands.pet_fusion, "p-0001")
        self.assertEqual(normalize.call_count, 1)
        expected = commands._pet_transaction_snapshot(storage.get_active_pet("actor"), True)
        self.assertEqual(fusion.call_args.kwargs["expected_main"], expected)
        self.assertNotEqual(expected, commands._pet_transaction_snapshot(original, True))

    async def test_skill_offer_selects_exact_uid_and_preserves_missing_snapshot(self):
        self.seed(storage.PET_BAG_LIMIT)
        outcome = SimpleNamespace(succeeded=False)
        with patch.object(commands, "handle_send", new_callable=AsyncMock), \
                patch.object(commands, "result_failure", return_value="denied"), \
                patch.object(commands.pet_application, "skill_replace", return_value=outcome) as replace, \
                patch.object(commands, "PET_SKILL_REPLACE_CACHE", {}):
            for uid in ("p-0000", "p-0999", "absent"):
                with self.subTest(uid=uid), \
                        patch.object(commands, "_pop_skill_offer", return_value={"uid": uid, "skill": {"skill_id": "new"}}), \
                        patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
                    before = list(self.manager.conn._raw.iterdump())
                    await self.invoke(commands.pet_replace_skill)
                    self.assertEqual(normalize.call_count, int(uid != "absent"))
                    self.assertEqual(replace.call_args.kwargs["uid"], uid)
                    self.assertEqual(replace.call_args.kwargs["expected_skill_id"],
                                     self.skill["skill_id"] if uid != "absent" else "")
                    self.assertEqual(list(self.manager.conn._raw.iterdump()), before)

    async def test_read_failure_is_not_converted_to_missing_pet(self):
        self.seed()
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")), \
                patch.object(commands.pet_application, "release", new=Mock()) as release:
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                await self.invoke(commands.pet_release, "p-0001")
            release.assert_not_called()

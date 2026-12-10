"""A settled approval card and its notice disappear on any owner reaction."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from starling.bot import Bridge
from test_routing import RoutingTests


class Bot:
    def __init__(self) -> None:
        self.deleted: list[int] = []

    async def delete_message(self, chat_id: int, message_id: int) -> bool:
        self.deleted.append(message_id)
        return True


def reaction(user: int, message_id: int, emoji: list[str]):
    chat = SimpleNamespace(id=100, type="private")
    value = SimpleNamespace(chat=chat, message_id=message_id, user=SimpleNamespace(id=user),
                            new_reaction=[SimpleNamespace(emoji=e) for e in emoji])
    return SimpleNamespace(update_id=1, message_reaction=value, effective_user=value.user,
                           effective_chat=chat, effective_message=None, message=None, callback_query=None)


class DismissOnReactionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.bridge = Bridge(RoutingTests.config(Path(self.temp.name)))
        self.bot = Bot()
        self.context = SimpleNamespace(bot=self.bot)
        card = SimpleNamespace(effective_chat=SimpleNamespace(id=100, type="private"),
                               effective_message=SimpleNamespace(message_id=10))
        self.bridge._mark_dismissable(card, SimpleNamespace(message_id=11))

    async def asyncTearDown(self) -> None:
        self.bridge.state.close()
        self.temp.cleanup()

    async def test_settled_card_and_notice_leave_by_themselves(self) -> None:
        # Owner 09.12: a settled card should disappear a few seconds after it worked.
        import time as clock
        self.assertEqual(self.bridge.state.pending_message_deletes(now=clock.time()), [])
        due = self.bridge.state.pending_message_deletes(now=clock.time() + 6)
        self.assertEqual(sorted(item["message_id"] for item in due), [10, 11])
        await self.bridge._delete_expired_messages(self.bot, now=clock.time() + 6)
        self.assertEqual(sorted(self.bot.deleted), [10, 11])

    async def test_owner_reaction_on_the_card_removes_card_and_notice(self) -> None:
        await self.bridge.on_reaction(reaction(1, 10, ["👍"]), self.context)
        self.assertEqual(sorted(self.bot.deleted), [10, 11])

    async def test_reaction_on_the_notice_works_too(self) -> None:
        await self.bridge.on_reaction(reaction(1, 11, ["👌"]), self.context)
        self.assertEqual(sorted(self.bot.deleted), [10, 11])

    async def test_strangers_removed_reactions_and_other_messages_are_ignored(self) -> None:
        await self.bridge.on_reaction(reaction(2, 10, ["👍"]), self.context)
        await self.bridge.on_reaction(reaction(1, 10, []), self.context)
        await self.bridge.on_reaction(reaction(1, 12, ["👍"]), self.context)
        self.assertEqual(self.bot.deleted, [])

    async def test_a_card_is_dismissed_once(self) -> None:
        await self.bridge.on_reaction(reaction(1, 10, ["👍"]), self.context)
        await self.bridge.on_reaction(reaction(1, 10, ["🔥"]), self.context)
        self.assertEqual(sorted(self.bot.deleted), [10, 11])

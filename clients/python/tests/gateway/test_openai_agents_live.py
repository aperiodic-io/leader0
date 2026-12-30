"""Leader0Session (leader0_client.openai_agents) against a Community node and the gateway, as real
processes: what the fake door cannot say for the real one."""

import asyncio
import unittest

from leader0_client.gateway import Fenced, Leader0
from leader0_client.openai_agents import Leader0Session

from .community import community


def item(i):
    return {"role": "user", "content": f"message {i}"}


class HeldSession(unittest.TestCase):
    def test_a_session_held_across_a_delete_and_another_s_claim_is_refused_and_keeps_its_writes(self):
        """Why: a stream deleted and written again starts its sequence numbers again, so the end
        a process read of the one deleted may be where the new one ends. Its append from the
        owner it still holds must be refused, and what the other process was told is stored
        must be all the session holds: the claim of the other is an epoch the stream's delete
        floor let in, and fences the older one (docs/ARCHITECTURE.md, a delete is an epoch floor)."""
        url = community(self)
        c = Leader0(url, "key-acme", backoff=0.02)
        a = Leader0Session("acme/session-1", c)
        asyncio.run(a.add_items([item(1)]))
        c.delete("acme/session-1")
        b = Leader0Session("acme/session-1", Leader0(url, "key-acme", backoff=0.02))
        asyncio.run(b.add_items([item(5)]))
        with self.assertRaises(Fenced):
            asyncio.run(a.add_items([item(2)]))
        for each in (b, Leader0Session("acme/session-1", c)):
            self.assertEqual(asyncio.run(each.get_items()), [item(5)])


if __name__ == "__main__":
    unittest.main()

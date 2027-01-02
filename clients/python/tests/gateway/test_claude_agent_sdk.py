"""Leader0SessionStore (leader0_client.claude_agent_sdk), a Claude Agent SDK session store, against
the fake door: no claude-agent-sdk needed here. The SDK's own conformance suite runs against a
real gateway (crates/acceptance-agents/features/clients.feature)."""

import asyncio
import json
import time
import unittest
from unittest import mock

import anyio
from hypothesis import given, settings
from hypothesis import strategies as st

from leader0_client import claude_agent_sdk
from leader0_client.claude_agent_sdk import Leader0SessionStore, _fold, _part
from leader0_client.gateway import Leader0, Leader0Error

from .fake import Fake

INDEX = "acme/claude/proj"
MAIN = {"project_key": "proj", "session_id": "s1"}
SUB = {**MAIN, "subpath": "subagents/agent-1"}


def entry(i, **more):
    return {"type": "user", "uuid": f"u-{i}", "n": i, **more}


def run(coro):
    return asyncio.run(coro)


def stored(s, stream):
    return [json.loads(m) for m in s.durable.get(stream, {"messages": []})["messages"]]


class Stores(unittest.TestCase):
    def door(self, retries=0):
        s = Fake(page_size=2)
        self.addCleanup(s.close)
        c = Leader0(s.url, "good", retries=retries, backoff=0.001)
        self.addCleanup(c.close)
        return s, c

    def test_a_session_and_its_subagent_come_back_from_another_process(self):
        # Why: the store is where a session is resumed from once its machine is gone: a new
        # store (another process) reads every entry in order, a page at a time, and names the
        # session and its subagents' transcripts.
        _, c = self.door()
        a = Leader0SessionStore(c)
        run(a.append(MAIN, [entry(0), entry(1)]))
        run(a.append(MAIN, [entry(2)]))
        run(a.append(SUB, [entry(3)]))
        run(a.append(MAIN, []))
        b = Leader0SessionStore(c)
        self.assertEqual(run(b.load(MAIN)), [entry(0), entry(1), entry(2)])
        self.assertEqual(run(b.load(SUB)), [entry(3)])
        self.assertEqual([x["session_id"] for x in run(b.list_sessions("proj"))], ["s1"])
        self.assertEqual(run(b.list_subkeys(MAIN)), ["subagents/agent-1"])
        self.assertIsNone(run(b.load({**MAIN, "session_id": "s2"})))
        self.assertEqual(run(b.list_sessions("other")), [])

    def test_a_session_whose_stream_retention_trimmed_is_an_error_not_an_empty_session(self):
        # Why: a session that was written and is no more there is not one never written: loaded
        # as none, or as empty, a resume would begin from nothing, in silence.
        s, c = self.door()
        store = Leader0SessionStore(c)
        s.trimmed.add("acme/" + store._stream("proj", "s1"))
        with self.assertRaises(Leader0Error) as e:
            run(store.load(MAIN))
        self.assertEqual(e.exception.status, 410)

    def test_a_batch_given_again_after_a_lost_answer_is_stored_once(self):
        # Why: the SDK gives a batch again when append raised, and the first may be stored:
        # its entries, those with no uuid too, are stored once, and the index counts it once.
        for fault in ("503-stored", "reset-stored", "503"):
            for lost in (0, 1):  # (the index record's answer, or the entries')
                s, c = self.door()
                a, batch = Leader0SessionStore(c), [entry(0), {"type": "last-prompt", "lastPrompt": "hi"}]
                run(a.append(MAIN, [entry(9)]))
                s.faults = [None] * lost + [fault]
                with self.assertRaises((Leader0Error, OSError)):
                    run(a.append(MAIN, batch))
                run(a.append(MAIN, batch))
                self.assertEqual(stored(s, INDEX + "/s1"), [entry(9), *batch], (fault, lost))
                self.assertEqual(len(stored(s, INDEX)), 2, (fault, lost))

    def test_a_batch_the_sdk_dropped_is_stored_before_the_next_one(self):
        # Why: after its third failure the SDK drops a batch and goes on. One whose outcome is
        # not known is settled first, so the transcript has no hole and stays in order.
        s, c = self.door()
        a = Leader0SessionStore(c)
        run(a.append(MAIN, [entry(0)]))
        s.faults = ["503-stored", "503", "503"]
        for _ in range(3):
            with self.assertRaises(Leader0Error):
                run(a.append(MAIN, [entry(1)]))
        run(a.append(MAIN, [entry(2)]))
        self.assertEqual(run(a.load(MAIN)), [entry(0), entry(1), entry(2)])
        self.assertEqual(len(stored(s, INDEX)), 3)

    def test_the_same_entries_twice_are_two_batches_and_an_uuid_is_loaded_once(self):
        # Why: the SDK's contract: an entry with no uuid is always kept (a title set again),
        # one whose uuid was stored before (a transcript imported twice) is a duplicate.
        _, c = self.door()
        a = Leader0SessionStore(c)
        title = {"type": "custom-title", "customTitle": "a"}
        for _ in range(2):
            run(a.append(MAIN, [title, entry(0)]))
        self.assertEqual(run(a.load(MAIN)), [title, entry(0), title])

    def test_a_refused_batch_does_not_stop_the_ones_after_it(self):
        # Why: a batch the door refuses for good (400) is refused each time it is sent: kept as
        # the one to settle first, it would refuse every batch after it.
        s, c = self.door()
        a = Leader0SessionStore(c)
        for i, status in enumerate(("400", "409", "413")):
            s.faults = [None, status, status]
            with self.assertRaises(Leader0Error):
                run(a.append(MAIN, [entry(-1)]))
            run(a.append(MAIN, [entry(i)]))
        self.assertEqual(run(a.load(MAIN)), [entry(0), entry(1), entry(2)])

    def test_a_delete_drops_what_was_given_before_it(self):
        # Why: a batch the SDK dropped waits for the next append. Of a transcript the index does
        # not name yet, a delete of its session missed it: an entry deleted came back.
        s, c = self.door()
        for named in (False, True):
            a = Leader0SessionStore(c)
            if named:
                run(a.append(SUB, [entry(0)]))
            s.faults = ["503"] * 3
            for _ in range(3):
                with self.assertRaises(Leader0Error):
                    run(a.append(SUB, [entry(1)]))
            run(a.delete(MAIN))
            run(a.append(SUB, [entry(2)]))
            self.assertEqual(run(a.load(SUB)), [entry(2)])
            run(a.delete(MAIN))

    def test_a_number_that_may_be_stored_is_not_used_again_for_another_batch(self):
        # Why: a send whose answer was lost, refused when it is sent again, was dropped and its
        # number kept: the next batch went under it, and it and every one after were refused
        # (409, stored with other bytes) until the process restarted.
        s, c = self.door()
        a = Leader0SessionStore(c)
        run(a.append(MAIN, [entry(0)]))
        s.faults = [None, "503-stored", "400", "400", "400"]
        for _ in range(3):
            with self.assertRaises(Leader0Error):
                run(a.append(MAIN, [entry(1)]))
        for i in (2, 3):
            run(a.append(MAIN, [entry(i)]))
        self.assertEqual(run(a.load(MAIN)), [entry(i) for i in range(4)])

    def test_a_key_refused_for_a_moment_makes_no_hole_and_no_duplicate(self):
        # Why: a 401 (a key the gateway cannot check just now) says nothing of the batch. Dropped
        # then, a batch yet to be settled was a hole, and one half stored was stored again.
        s, c = self.door()
        a = Leader0SessionStore(c)
        s.faults = ["503", "503", "503", "401"]
        for _ in range(3):
            with self.assertRaises(Leader0Error):
                run(a.append(MAIN, [entry(1)]))
        with self.assertRaises(Leader0Error):
            run(a.append(MAIN, [entry(2)]))
        run(a.append(MAIN, [entry(2)]))
        self.assertEqual(run(a.load(MAIN)), [entry(1), entry(2)])
        run(a.append(SUB, [entry(0)]))
        many = [{"type": "x", "n": i} for i in range(1500)]  # (two requests, the second refused)
        s.faults = [None, None, "401"]
        with self.assertRaises(Leader0Error):
            run(a.append(SUB, many))
        run(a.append(SUB, many))
        self.assertEqual(stored(s, INDEX + "/s1/" + _part("subagents/agent-1")), [entry(0), *many])

    def test_a_session_deleted_and_written_by_another_process_takes_the_first_one_s_batches(self):
        # Why: the stream is there again and does not know the first process's producer: its
        # batches were refused (400) until it restarted.
        _, c = self.door()
        a, b = Leader0SessionStore(c), Leader0SessionStore(c)
        run(a.append(MAIN, [entry(0)]))
        run(a.append(MAIN, [entry(1)]))
        run(b.delete(MAIN))
        run(b.append(MAIN, [entry(2)]))
        run(a.append(MAIN, [entry(3)]))
        self.assertEqual(run(a.load(MAIN)), [entry(2), entry(3)])

    def test_appends_at_once_to_one_session_are_each_stored_once(self):
        # Why: two clients of one process may write one session, each from a thread of its own:
        # two sends under one number are a conflict.
        s, c = self.door()
        a = Leader0SessionStore(c)

        async def at_once():
            await asyncio.gather(*(a.append(MAIN, [entry(i)]) for i in range(20)))

        run(at_once())
        self.assertEqual(sorted(e["n"] for e in run(a.load(MAIN))), list(range(20)))
        self.assertEqual(len(stored(s, INDEX)), 20)
        # (what is stored is not kept: a transcript's batches may be megabytes)
        self.assertEqual([(log.text, log.pending) for log in a._logs.values()], [("", [])])
        # (and one behind another gives up in the time it has)
        log = a._logs[INDEX.removeprefix("acme/") + "/s1"]
        with log.lock, mock.patch.object(claude_agent_sdk, "_APPEND_S", 0.05), self.assertRaises(TimeoutError):
            run(a.append(MAIN, [entry(20)]))

    def test_a_load_that_is_given_up_ends_then(self):
        # Why: the SDK gives a load `load_timeout_ms`, and a thread is not cancelled: it waited
        # for the door as long as the client tries, minutes.
        s, c = self.door()
        run(Leader0SessionStore(c).append(MAIN, [entry(0)]))
        s.slow = 1.0

        async def load():
            t = time.monotonic()
            with self.assertRaises(TimeoutError), anyio.fail_after(0.05):  # (as the SDK does)
                await Leader0SessionStore(c).load(MAIN)
            return time.monotonic() - t

        self.assertLess(run(load()), 0.8)
        with mock.patch.object(claude_agent_sdk, "_APPEND_S", 0.05), self.assertRaises(TimeoutError):
            run(Leader0SessionStore(c).load(MAIN))

    def test_a_door_that_does_not_answer_ends_an_append_with_a_timeout(self):
        # Why: the SDK gives an append 60 s and waits for a thread it cannot cancel: the append
        # ends by itself before that, as the TimeoutError the SDK knows.
        s, c = self.door(retries=50)
        s.faults = ["503"] * 60
        with mock.patch.object(claude_agent_sdk, "_APPEND_S", 0.05), self.assertRaises(TimeoutError):
            run(Leader0SessionStore(c).append(MAIN, [entry(0)]))

    def test_a_delete_takes_the_subagents_and_can_be_asked_again(self):
        # Why: a deleted session is gone whole. A delete cut between its streams is asked
        # again, and still finds what is left: the index says "deleted" last.
        s, c = self.door()
        a = Leader0SessionStore(c)
        run(a.delete(MAIN))  # (never written: nothing to do)
        self.assertEqual(s.durable, {})
        for key in (MAIN, SUB, {**MAIN, "subpath": "subagents/agent-2"}, {**MAIN, "session_id": "s2"}):
            run(a.append(key, [entry(0)]))
        run(a.delete({**MAIN, "subpath": "subagents/agent-2"}))
        self.assertEqual(run(a.list_subkeys(MAIN)), ["subagents/agent-1"])
        s.faults = [None, "503"]
        with self.assertRaises(Leader0Error):
            run(a.delete(MAIN))
        b = Leader0SessionStore(c)
        self.assertEqual(sorted(x["session_id"] for x in run(b.list_sessions("proj"))), ["s1", "s2"])
        run(b.delete(MAIN))
        self.assertEqual([x["session_id"] for x in run(b.list_sessions("proj"))], ["s2"])
        self.assertEqual(run(b.list_subkeys(MAIN)), [])
        self.assertEqual(sorted(s.durable), [INDEX, INDEX + "/s2"])
        # (and the session written again, by the store that wrote it before, starts anew)
        run(a.append(MAIN, [entry(5)]))
        self.assertEqual(run(b.load(MAIN)), [entry(5)])
        # (or deleted by another while this one's producer still counts its batches)
        run(b.delete(MAIN))
        run(a.append(MAIN, [entry(6)]))
        self.assertEqual(run(b.load(MAIN)), [entry(6)])

    def test_an_entry_larger_than_a_request_is_stored_in_parts(self):
        # Why: the door takes about 3.75 MiB a request, and a pasted image or a document is an
        # entry larger than that: refused, the session would be resumed without it, and
        # without what came before it. An entry whose last part never came is no entry.
        s, c = self.door()
        a = Leader0SessionStore(c)
        big = [entry(0), entry(1, image='"\\é🌍' * 700_000), entry(2)]
        run(a.append(MAIN, big))
        run(a.append(MAIN, [entry(3)]))
        self.assertEqual(run(a.load(MAIN)), [*big, entry(3)])
        sent = [b for p in s.durable[INDEX + "/s1"]["producers"].values() for b in p]
        self.assertGreater(len(sent), 2)
        self.assertLess(max(map(len, sent)), 3_500_000)
        cut = s.durable[INDEX + "/s1"]["messages"]
        del cut[2]
        self.assertEqual(run(a.load(MAIN)), [entry(0), entry(2), entry(3)])

    def test_a_key_that_is_no_stream_s_name_is_hashed(self):
        # Why: a project's key is as long as its directory's path, and a node's name at most 255
        # bytes; "a/b" of one key must not be another key's stream, nor ".." leave the store's.
        s, c = self.door()
        a = Leader0SessionStore(c, prefix="claude")
        keys = [
            {"project_key": "p" * 200, "session_id": "s" * 200, "subpath": "x/" * 100},
            {"project_key": "..", "session_id": "a/b"},
            {"project_key": "..", "session_id": "a", "subpath": "b"},
            {"project_key": "..", "session_id": "a", "subpath": "../b"},
        ]
        for i, key in enumerate(keys):
            run(a.append(key, [entry(i)]))
        for i, key in enumerate(keys):
            self.assertEqual(run(a.load(key)), [entry(i)])
        self.assertTrue(all(len(n) <= 255 and ".." not in n for n in s.durable))
        self.assertEqual(sorted(run(a.list_subkeys({"project_key": "..", "session_id": "a"}))), ["../b", "b"])


SESSIONS = st.sampled_from(["s1", "s2", "s3"])


class Props(unittest.TestCase):
    @given(st.lists(st.tuples(SESSIONS, st.sampled_from(["", "sub", "gone"]), st.integers(10**12, 10**13))))
    def test_props_the_last_record_is_the_latest_session_whatever_the_clocks_said(self, log):
        # Why: `continue` resumes the session with the largest time. The records' times are
        # their machines' clocks, which differ: the index's order decides, and a session's
        # time only grows.
        records, live, before = [], {}, 0
        for sid, what, ms in log:
            records.append(
                {"session": sid, "ms": ms, **({what: True} if what == "gone" else {what: "a"} if what else {})}
            )
            now = {k: v.mtime for k, v in _fold(records).items() if v.mtime is not None}
            if what == "gone":
                live.pop(sid, None)
            elif not what:
                live[sid] = len(records)
                self.assertEqual(max(now, key=now.get), sid)
                self.assertGreater(now[sid], before)
                self.assertGreaterEqual(now[sid], ms)
                before = now[sid]
            self.assertEqual(sorted(now, key=now.get), sorted(live, key=live.get))

    @settings(max_examples=60, deadline=None)
    @given(
        st.lists(
            st.tuples(
                SESSIONS,
                st.sampled_from([None, None, "subagents/agent-1"]),
                st.sampled_from(["append", "append", "append", "delete", "restart"]),
                st.lists(st.sampled_from([None, None, "503", "503-stored", "reset-stored", "401", "400"]), max_size=8),
            ),
            max_size=12,
        )
    )
    def test_model_a_store_agrees_with_what_the_sdk_was_told(self, steps):
        # Why: the store's model (crates/models/src/session_store.rs) on the code: the SDK
        # tries a batch three times and drops it, answers are lost, processes restart. After
        # every step each transcript holds the batches whose append returned, once each and in
        # order, and beside them only batches the SDK was told failed; the index holds a
        # batch once, names every session that holds an entry, and the last one written last.
        s = Fake(page_size=3)
        try:
            c = Leader0(s.url, "good", retries=0)
            store, n, want, tried, last = Leader0SessionStore(c), 0, {}, {}, None
            for sid, sub, op, faults in steps:
                key = {"project_key": "proj", "session_id": sid, **({"subpath": sub} if sub else {})}
                if op == "restart":
                    store = Leader0SessionStore(c)
                    continue
                if op == "delete":
                    run(store.delete(key))
                    for k in [k for k in tried if k == (sid, sub) or (not sub and k[0] == sid)]:
                        want.pop(k, None), tried.pop(k)
                    last = None if last == sid and not sub else last
                    continue
                n += 1
                tried.setdefault((sid, sub), []).append(n)
                s.faults = list(faults)
                for _ in range(3):
                    try:
                        run(store.append(key, [{"type": "x", "n": n}]))
                        want.setdefault((sid, sub), []).append(n)
                        last = sid if not sub else last
                        break
                    except (Leader0Error, OSError):
                        last = None if not sub else last  # (its record may be stored)
                s.faults = []
                listed = {x["session_id"]: x["mtime"] for x in run(store.list_sessions("proj"))}
                for (sid_, sub_), ns in tried.items():
                    k = {"project_key": "proj", "session_id": sid_, **({"subpath": sub_} if sub_ else {})}
                    got = [e["n"] for e in run(store.load(k)) or []]
                    self.assertEqual(got, sorted(set(got)))
                    self.assertLessEqual(set(want.get((sid_, sub_), [])), set(got))
                    self.assertLessEqual(set(got), set(ns))
                    if got and not sub_:
                        self.assertIn(sid_, listed)
                    if got and sub_:
                        self.assertIn(sub_, run(store.list_subkeys(k)))
                if last:
                    self.assertEqual(max(listed, key=listed.get), last)
                records = [r for r in stored(s, INDEX) if not r.get("gone")]
                self.assertLessEqual(len(records), n)
            c.close()
        finally:
            s.close()


if __name__ == "__main__":
    unittest.main()

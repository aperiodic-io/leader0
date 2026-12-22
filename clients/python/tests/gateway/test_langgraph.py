"""The LangGraph checkpointer (leader0_client.langgraph) on a door in this process. Against a real
gateway: LangGraph's conformance suite and the two runners of crates/acceptance-agents."""

import asyncio
import copy
import unittest
import uuid
from unittest import mock

import pytest

pytest.importorskip("langgraph.checkpoint", reason="langgraph-checkpoint 4 needs Python 3.11")

from hypothesis import given, settings
from hypothesis import strategies as st
from langgraph.checkpoint.base import ERROR, empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

import leader0_client.langgraph as langgraph
from leader0_client.durable import DurableStream
from leader0_client.gateway import Leader0, Leader0Error
from leader0_client.langgraph import CheckpointConflict, Leader0Saver
from tests.gateway.fake import Fake

THREADS = ("a", "b/é with a space, which is no name of a stream")
SPACES = ("", "sub:1")


def config(thread, ns="", id=None):
    at = {"thread_id": thread, "checkpoint_ns": ns}
    return {"configurable": at if id is None else {**at, "checkpoint_id": id}}


def put(saver, thread, id, parent=None, ns="", values=None, new=None, **metadata):
    """A checkpoint of `values`: channel -> (version, value)."""
    values = values or {}
    checkpoint = {
        **empty_checkpoint(),
        "id": id,
        "ts": "2026-01-01T00:00:00+00:00",
        "channel_values": {c: v for c, (_, v) in values.items() if v is not None},
        "channel_versions": {c: n for c, (n, _) in values.items()},
    }
    versions = checkpoint["channel_versions"]
    versions = versions if new is None else {c: n for c, n in versions.items() if c in new}
    return saver.put(config(thread, ns, parent), checkpoint, {"source": "loop", "step": 1, **metadata}, versions)


def number(n):
    return f"{n:04}"


value = st.none() | st.integers(0, 9) | st.text(max_size=400)
# (most in one place, where they meet)
where = st.just((THREADS[0], "")) | st.tuples(st.sampled_from(THREADS), st.sampled_from(SPACES))
ident = st.integers(1, 5).map(number)
step = st.one_of(
    st.tuples(
        st.just("put"), where, ident, st.none() | ident,
        st.dictionaries(st.sampled_from("xyz"), st.tuples(st.integers(1, 4), value)), st.integers(0, 1),
    ),
    st.tuples(
        st.just("writes"), where, ident, st.sampled_from(["t1", "t2"]),
        st.lists(st.tuples(st.sampled_from(["x", "y", ERROR]), value), min_size=1, max_size=3), st.sampled_from(["", "p"]),
    ),
    st.tuples(st.just("get"), where, st.none() | ident),
    st.tuples(st.just("list"), st.none() | where, st.none() | ident, st.none() | st.integers(0, 3), st.integers(0, 1)),
    st.tuples(st.just("delete"), st.sampled_from(THREADS)),
    st.tuples(st.just("restart")),
    st.tuples(st.just("fault"), st.sampled_from(["503", "503-stored", "reset-stored", "429"])),
)  # fmt: skip


class Saver(unittest.TestCase):
    def setUp(self):
        self.door = Fake(page_size=3)
        self.addCleanup(self.door.close)
        self.prefix = "langgraph"

    def saver(self, **options):
        c = Leader0(self.door.url, "good", retries=2, backoff=0.0001)
        self.addCleanup(c.close)
        return Leader0Saver(c, self.prefix, **options)

    @given(
        st.lists(st.tuples(st.integers(0, 1), step), max_size=25),
        st.sampled_from([(1, 0, 150), (900, 2, 300), (1 << 20, 4, 1 << 20)]),
    )
    @settings(max_examples=150, deadline=None)
    def test_it_answers_as_the_in_memory_saver_whatever_was_compacted_lost_or_restarted(self, steps, sizes):
        # Why: LangGraph's own saver says what a checkpointer answers. Ours must say the same from
        # any process, after a restart, with records in parts, state records at any point and
        # answers lost (model rules `by_id`, `keep_early`, `keep_parts`, `floor`).
        every, ratio, part = sizes
        small = mock.patch.multiple(langgraph, _STATE_EVERY=every, _STATE_RATIO=ratio, _PART=part, _BODY=4 * part)
        self.prefix, door = uuid.uuid4().hex, self.door
        with small:
            savers, reference = [self.saver(threads=1), self.saver()], InMemorySaver()
            for who, (op, *args) in steps:
                saver = savers[who]
                if op == "put":
                    (thread, ns), id, parent, values, run = args
                    for s in (saver, reference):
                        put(s, thread, id, parent, ns, values, run=run)
                elif op == "writes":
                    (thread, ns), id, task, writes, path = args
                    for s in (saver, reference):
                        s.put_writes(config(thread, ns, id), writes, task, path)
                elif op == "delete":
                    for s in (saver, reference):
                        s.delete_thread(args[0])
                elif op == "restart":
                    savers[who] = self.saver()
                elif op == "fault":
                    door.faults = [args[0]]
                elif op == "get":
                    at = config(*args[0], args[1])
                    self.assertEqual(saver.get_tuple(at), reference.get_tuple(at))
                else:
                    of, before, limit, run = args
                    said = [
                        list(
                            s.list(
                                of and config(*of),
                                filter={"run": run},
                                before=before and config("", "", before),
                                limit=limit,
                            )
                        )
                        for s in (saver, reference)
                    ]
                    if of is None and limit is not None:
                        # (which of the threads come first is each saver's)
                        self.assertEqual(len(said[0]), len(said[1]))
                        continue
                    key = lambda t: (t.config["configurable"]["thread_id"], t.config["configurable"]["checkpoint_ns"])  # noqa: E731
                    self.assertEqual(*(sorted(s, key=key) if of is None else s for s in said))
            door.faults = []
            for thread in THREADS:
                for ns in SPACES:
                    for id in [None, *map(number, range(1, 6))]:
                        at = config(thread, ns, id)
                        self.assertEqual(self.saver().get_tuple(at), reference.get_tuple(at), at)

    def tiny(self):
        """State records before every append, and records in parts."""
        small = mock.patch.multiple(langgraph, _STATE_EVERY=1, _STATE_RATIO=0, _PART=200, _BODY=600)
        small.start()
        self.addCleanup(small.stop)

    def between(self, saver, *steps):
        """Before each of the saver's next requests to append, the next of `steps` runs (None: none)."""
        left, real = list(steps), DurableStream.append

        def append(stream, *args, **kwargs):
            if stream._leader0 is saver._leader0 and left:
                step = left.pop(0)
                if step == "lost":
                    # (stored, and its answer lost: sent again it is refused, as the stream moved)
                    real(stream, *args, **kwargs)
                    left.pop(0)()
                elif step:
                    step()
            return real(stream, *args, **kwargs)

        patch = mock.patch.object(DurableStream, "append", append)
        patch.start()
        self.addCleanup(patch.stop)

    def test_a_checkpoint_stored_late_has_the_writes_a_state_record_left_out(self):
        # Why (model rule `floor`): a state record leaves out the writes of checkpoints that are
        # not the latest. One of those put after it must not be answered as if it had none.
        self.tiny()
        a = self.saver()
        a.put_writes(config("t", id=number(2)), [("x", "early")], "t1")
        put(a, "t", number(5))
        put(a, "t", number(2))
        got = self.saver().get_tuple(config("t", id=number(2)))
        self.assertEqual(got.pending_writes, [("t1", "x", "early")])

    def test_writes_stored_before_their_checkpoint_outlive_a_state_record(self):
        # Why (model rule `keep_early`): LangGraph stores a task's writes and its checkpoint at once,
        # so writes may be stored first, and a state record between them must carry them.
        self.tiny()
        a = self.saver()
        put(a, "t", number(1))
        a.put_writes(config("t", id=number(2)), [("x", "early")], "t1")
        a.put_writes(config("t", id=number(1)), [("x", "other")], "t1")
        put(a, "t", number(2), number(1))
        self.assertEqual(self.saver().get_tuple(config("t")).pending_writes, [("t1", "x", "early")])

    def test_of_two_runs_from_one_checkpoint_one_goes_on(self):
        # Why (model rules `expect`, `judge_again`): what `exclusive` promises. The run refused is
        # told which checkpoint it lost to, nothing of it is stored, and it goes on from there.
        a, b = self.saver(exclusive=True), self.saver(exclusive=True)
        put(a, "t", number(1))
        self.assertIsNotNone(b.get_tuple(config("t")))
        self.between(a, lambda: put(b, "t", number(2), number(1), values={"x": (1, "b")}))
        with self.assertRaisesRegex(CheckpointConflict, "thread t went on to checkpoint 0002 from 0001"):
            put(a, "t", number(3), number(1))
        self.assertEqual(len(list(self.saver().list(config("t")))), 2)
        self.assertEqual(a.get_tuple(config("t")).checkpoint["channel_values"], {"x": "b"})
        put(a, "t", number(3), number(2))
        with self.assertRaises(CheckpointConflict):
            put(b, "t", number(4))
        # (another namespace is another line, and a fork is meant to leave it)
        put(b, "t", number(4), ns="sub:1")
        put(b, "t", number(4), number(1), source="fork")
        # (one that is not exclusive goes on from anywhere)
        put(self.saver(), "t", number(5), number(1))

    def test_a_checkpoint_stored_whose_answer_was_lost_is_not_refused(self):
        # Why (model rule `by_id`): the run it was refused to would stop, though the thread went on
        # from its checkpoint. Nor are its writes stored a second time, over another's since.
        a, b = self.saver(exclusive=True), self.saver(exclusive=True)
        put(a, "t", number(1))
        self.between(a, "lost", lambda: put(b, "t", number(3), number(2)))
        put(a, "t", number(2), number(1))
        last = lambda text: b.put_writes(config("t", id=number(3)), [(ERROR, text)], "t1")  # noqa: E731
        self.between(a, "lost", lambda: last("b"))
        a.put_writes(config("t", id=number(3)), [(ERROR, "a")], "t1")
        self.assertEqual(a.get_tuple(config("t")).pending_writes, [("t1", ERROR, "b")])
        self.assertEqual(len(list(a.list(config("t")))), 3)

    def test_the_rest_of_a_long_checkpoint_is_judged_after_another_s(self):
        # Why (model rule `judge_rest`): a checkpoint in several requests is stored with the last.
        # Another run's that came between them won.
        a, b = self.saver(exclusive=True), self.saver(exclusive=True)
        put(a, "t", number(1))
        with mock.patch.multiple(langgraph, _PART=200, _BODY=600):
            self.between(a, None, lambda: put(b, "t", number(2), number(1)))
            with self.assertRaises(CheckpointConflict):
                put(a, "t", number(3), number(1), values={"x": (1, "x" * 2000)})
        self.assertEqual([t.config["configurable"]["checkpoint_id"] for t in b.list(config("t"))], ["0002", "0001"])

    def test_a_thread_deleted_by_another_process_begins_again(self):
        # Why: a process that held the thread must not answer from it, nor store on it, and one
        # deleted and made again as long is not the one it held.
        a, b = self.saver(), self.saver()
        put(a, "t", number(1))
        b.delete_thread("t")
        self.assertIsNone(a.get_tuple(config("t")))
        put(a, "t", number(1), values={"x": (1, "old")})
        b.delete_thread("t")
        put(b, "t", number(2), values={"x": (1, "new")})
        self.assertIsNone(a.get_tuple(config("t", id=number(1))))
        put(b, "t", number(3))
        b.delete_thread("t")
        put(b, "t", number(4))
        self.assertEqual([t.config["configurable"]["checkpoint_id"] for t in a.list(config("t"))], ["0004"])
        self.between(a, lambda: b.delete_thread("t"))
        put(a, "t", number(5))
        self.assertEqual([t.config["configurable"]["checkpoint_id"] for t in b.list(None)], ["0005"])

    def test_a_clone_with_another_serializer_reads_with_it(self):
        # Why: LangGraph compiles a graph with a clone of the saver whose serializer knows the
        # graph's types (`with_allowlist`), and both use the threads the saver holds.
        a = self.saver()
        put(a, "t", number(1), values={"x": (1, "v")})

        class Marked(JsonPlusSerializer):
            def loads_typed(self, data):
                v = super().loads_typed(data)
                return f"marked {v}" if v == "v" else v

        clone = copy.copy(a)
        clone.serde = Marked()
        self.assertEqual(clone.get_tuple(config("t")).checkpoint["channel_values"], {"x": "marked v"})
        self.assertEqual(a.get_tuple(config("t")).checkpoint["channel_values"], {"x": "v"})

    def test_a_long_thread_opens_from_its_state_record(self):
        # Why: opening a thread must not read all of it. The first answer of a new process costs
        # the state record and what came after it, whatever came before.
        a = self.saver()
        with mock.patch.object(langgraph, "_STATE_EVERY", 4000):
            for n in range(1, 60):
                put(a, "t", number(n), number(n - 1) if n > 1 else None, values={"x": (n, "v" * 500)})
            b = self.saver()
            with mock.patch.object(langgraph, "_State", side_effect=langgraph._State) as folds:
                self.assertEqual(b.get_tuple(config("t")).config["configurable"]["checkpoint_id"], number(59))
                self.assertLess(b._threads["t"]._grown, 20_000)
                self.assertIsNotNone(b._threads["t"].state.floor)
            folds.assert_called()
        self.assertEqual(b.get_tuple(config("t", id=number(3))).checkpoint["channel_values"], {"x": "v" * 500})
        self.assertIsNone(b._threads["t"].state.floor)
        self.assertEqual(len(list(b.list(config("t")))), 59)

    def test_what_runs_and_pruning_drop_is_gone_and_what_is_left_is_whole(self):
        # Why: LangGraph drops a run's checkpoints, or all but the latest: a new process must see
        # neither, from a state record written before or after the drop, and the latest as it was.
        for tiny in (False, True):
            if tiny:
                self.tiny()
            self.prefix = f"drop-{tiny}"
            a, b = self.saver(), self.saver()
            for n in (1, 2, 3):
                put(a, "t", number(n), number(n - 1) if n > 1 else None, values={"x": (n, n)}, run_id=f"r{n}")
            a.put_writes(config("t", id=number(3)), [("x", 1)], "t1")
            b.delete_for_runs([])
            b.delete_for_runs(["r3"])
            self.assertEqual(self.saver().get_tuple(config("t")).checkpoint["id"], number(2))
            a.prune(["t"])
            ids = [t.checkpoint["id"] for t in self.saver().list(config("t"))]
            self.assertEqual(ids, [number(2)])
            a.copy_thread("t", "u")
            put(a, "u", number(9), number(2))
            self.assertEqual([len(list(b.list(config(t)))) for t in ("t", "u")], [1, 2])
            b.prune(["u"], strategy="delete")
            self.assertEqual({t.config["configurable"]["thread_id"] for t in b.list(None)}, {"t"})

    def test_its_async_methods_answer_the_same_from_tasks_at_once(self):
        # Why: LangGraph stores the writes of a step's tasks from tasks of their own at once, and
        # none may be lost to another's.
        async def main():
            a = self.saver()
            at = await a.aput(config("t"), {**empty_checkpoint(), "id": number(1)}, {}, {})
            await asyncio.gather(*(a.aput_writes(at, [("x", n)], f"t{n}") for n in range(8)))
            got = await a.aget_tuple(at)
            self.assertEqual([w[2] for w in got.pending_writes], list(range(8)))
            self.assertEqual([t async for t in a.alist(config("t"))], [got])
            await a.acopy_thread("t", "u")
            await a.adelete_for_runs(["none"])
            await a.aprune(["u"])
            self.assertEqual(await a.aget_delta_channel_history(config=at, channels=["x"]), {"x": {"writes": []}})
            await a.adelete_thread("t")
            self.assertIsNone(await a.aget_tuple(config("t")))

        asyncio.run(main())

    def test_a_refusal_that_is_no_conflict_is_the_door_s(self):
        a = self.saver(exclusive=True)
        put(a, "t", number(1))
        self.door.faults = ["400"]
        with self.assertRaises(Leader0Error) as e:
            put(a, "t", number(2), number(1))
        self.assertNotIsInstance(e.exception, CheckpointConflict)


if __name__ == "__main__":
    unittest.main()

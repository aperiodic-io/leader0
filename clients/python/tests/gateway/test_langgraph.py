"""The LangGraph checkpointer (leader0_client.langgraph) on a door in this process. Against a real
gateway: LangGraph's conformance suite and the two runners of crates/acceptance-agents."""

import asyncio
import copy
import operator
import unittest
import uuid
from typing import Annotated, TypedDict
from unittest import mock

import pytest

pytest.importorskip("langgraph.checkpoint", reason="langgraph-checkpoint 4 needs Python 3.11")

from hypothesis import given, settings
from hypothesis import strategies as st
from langgraph.checkpoint.base import ERROR, empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import START, StateGraph
from langgraph.types import Command, interrupt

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


class Said(TypedDict):
    said: Annotated[list, operator.add]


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
                        # (one that may be applied is not sent again but by its caller)
                        try:
                            s.delete_thread(args[0])
                        except (Leader0Error, ConnectionError):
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

    def test_a_thread_whose_stream_retention_trimmed_is_an_error_not_an_empty_thread(self):
        # Why: a thread that was written and is no more there is not one never written: read as
        # empty, its next run would begin from nothing and lose what it held, in silence.
        a = self.saver()
        self.door.trimmed.add("acme/" + a._name("t"))
        with self.assertRaises(Leader0Error) as e:
            a.get_tuple(config("t"))
        self.assertEqual(e.exception.status, 410)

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

    def test_a_thread_deleted_and_written_again_as_a_long_checkpoint_goes_in_has_all_of_it(self):
        # Why: what of it went into the stream that was deleted is gone with it. The rest alone would
        # be told stored, and never read.
        a, b = self.saver(), self.saver()
        put(a, "t", number(1))

        def again():
            # (not as long as it was: docs/LANGGRAPH.md says what that would do)
            b.delete_thread("t")
            put(b, "t", number(2))
            put(b, "t", number(2))

        with mock.patch.multiple(langgraph, _PART=200, _BODY=600):
            self.between(a, None, again)
            put(a, "t", number(3), number(1), values={"x": (1, "x" * 2000)})
        self.assertEqual(self.saver().get_tuple(config("t")).checkpoint["channel_values"], {"x": "x" * 2000})

    def test_a_process_that_held_a_thread_deleted_and_written_again_does_not_store_on_what_it_held(self):
        # Why: a stream created again starts its offsets again, so the end this process read of the
        # one deleted may be where the new one ends. Its records, judged against what it held, and
        # its state record would go on the new one, and every reader would open the thread without
        # what was written to it (model rule `producer`, checkpoint_saver/MC_saver_deleted_offset_alone).
        self.tiny()
        a, b = self.saver(), self.saver()
        a.put_writes(config("t", id=number(1)), [("x", 0)], "t1")
        b.delete_thread("t")
        b.put_writes(config("t", id=number(5)), [("x", 0)], "t1")
        a.put_writes(config("t", id=number(1)), [("x", 0)], "t1")
        put(b, "t", number(5))
        for each in (a, b, self.saver()):
            self.assertEqual(each.get_tuple(config("t", id=number(5))).pending_writes, [("t1", "x", 0)])

    def test_a_thread_deleted_and_written_again_after_a_process_read_it_before_it_appends_keeps_what_was_written(self):
        # Why: reading the thread before each append does not close it: the stream may be deleted
        # and written again between that read and the append (checkpoint_saver/MC_saver_deleted_read_first).
        self.tiny()
        a, b = self.saver(), self.saver()
        a.put_writes(config("t", id=number(1)), [("x", 0)], "t1")
        a.get_tuple(config("t"))

        def again():
            b.delete_thread("t")
            b.put_writes(config("t", id=number(5)), [("x", 0)], "t1")

        self.between(a, again)
        a.put_writes(config("t", id=number(1)), [("x", 0)], "t1")
        put(b, "t", number(5))
        for each in (a, b, self.saver()):
            self.assertEqual(each.get_tuple(config("t", id=number(5))).pending_writes, [("t1", "x", 0)])

    def test_a_thread_copied_back_to_its_id_after_a_delete_is_written_again(self):
        # Why: a copy is a fork, whose stream knows none of its source's producers, though it
        # holds the source's records, and those of the thread before the delete under its own id.
        # Its next record must not go on as their producer: refused for ever, nothing more would
        # be stored on it (model rule `producer`).
        a = self.saver()
        put(a, "t", number(1))
        a.copy_thread("t", "u")
        a.delete_thread("t")
        a.copy_thread("u", "t")
        put(a, "t", number(2), number(1))
        put(self.saver(), "t", number(3), number(2))
        self.assertEqual(
            [c.checkpoint["id"] for c in self.saver().list(config("t"))], [number(3), number(2), number(1)]
        )

    def test_a_bad_request_of_a_state_record_fails_the_put_and_is_not_taken_for_another_stream_s(self):
        # Why: a 400 is the stream's having moved only when it is the door's answer to a producer
        # it does not know. Any other, read as moved, would be dropped with the state record, a put
        # told stored though every state record after it is refused the same way.
        self.tiny()
        a = self.saver()
        put(a, "t", number(1))
        self.door.faults = ["400"]
        with self.assertRaises(Leader0Error) as e:
            put(a, "t", number(2), number(1))
        self.assertEqual((e.exception.status, type(e.exception)), (400, Leader0Error))
        put(a, "t", number(2), number(1))

    def test_a_checkpoint_of_a_clock_that_is_behind_is_refused(self):
        # Why (model rule `newer`): the latest is the one with the greatest id, a time. An older
        # one stored on the latest would leave it the latest, and another run would go on from it too.
        a = self.saver(exclusive=True)
        put(a, "t", number(5))
        for more in ({}, {"source": "fork"}):
            with self.assertRaisesRegex(CheckpointConflict, "0003 is older than the thread's latest, 0005: .* clock"):
                put(a, "t", number(3), number(5), **more)
        # (its own again is a retry)
        put(a, "t", number(5))
        put(a, "t", number(6), number(5))

    def test_a_copy_asked_for_again_is_refused_unless_it_was_cut(self):
        # Why: the door finds the fork there and says so with no error, and nothing would be copied.
        a = self.saver()
        put(a, "t", number(1))
        with (
            mock.patch.object(langgraph._Thread, "commit", side_effect=TimeoutError),
            self.assertRaises(TimeoutError),
        ):
            a.copy_thread("t", "u")
        self.assertEqual(len(list(a.list(None))), 1)
        a.copy_thread("t", "u")
        put(a, "t", number(2), number(1))
        with self.assertRaisesRegex(Leader0Error, "thread u is there already"):
            a.copy_thread("t", "u")
        self.assertEqual([t.checkpoint["id"] for t in a.list(config("u"))], [number(1)])

    def test_a_put_that_meets_a_drop_twice_is_stored(self):
        # Why: what a state record left out is read from the thread's start, each time it is asked.
        self.tiny()
        a, b = self.saver(exclusive=True), self.saver(threads=0)
        for n in (1, 2, 3):
            put(b, "t", number(n), number(n - 1) if n > 1 else None, run_id=f"r{n}")

        def drop(n):
            b.put_writes(config("t", id=number(n)), [("x", 1)], "t1")
            b.delete_for_runs([f"r{n}"])

        self.between(a, lambda: drop(3), lambda: drop(2))
        with self.assertRaises(CheckpointConflict):
            put(a, "t", number(4), number(3))

    def graph(self, saver):
        """A graph that asks a person within a subgraph, which keeps a state of its own."""
        sub = (
            StateGraph(Said)
            .add_node("saw", lambda s: {"said": [f"saw {len(s['said'])}"]})
            .add_node("ask", lambda s: {"said": ["ans:" + interrupt("q")]})
            .add_edge(START, "saw")
            .add_edge("saw", "ask")
            .compile(checkpointer=True)
        )
        node = lambda s: {"said": [sub.invoke({"said": ["in"]})["said"][-1]]}  # noqa: E731
        return StateGraph(Said).add_node("sub", node).add_edge(START, "sub").compile(checkpointer=saver)

    def test_two_branches_of_a_thread_keep_their_own_values(self):
        # Why: two runs that go on from one checkpoint give a channel its next version each. With
        # one version for both, the value stored last would be read in both branches.
        echo = lambda s: {"said": ["re: " + s["said"][-1]]}  # noqa: E731
        graph = StateGraph(Said).add_node("echo", echo).add_edge(START, "echo").compile(checkpointer=self.saver())
        graph.invoke({"said": ["hi"]}, config("t"))
        hi = graph.get_state(config("t"))
        said = [graph.invoke({"said": [word]}, hi.config)["said"] for word in ("a", "b")]
        self.assertEqual(said, [["hi", "re: hi", "a", "re: a"], ["hi", "re: hi", "b", "re: b"]])
        ends = [h.values["said"] for h in graph.get_state_history(config("t")) if not h.next]
        self.assertEqual(sorted(ends), [hi.values["said"], *said])

    def test_a_replay_answers_as_the_in_memory_saver_s(self):
        # Why: one process that replays an older checkpoint is no second run, though the subgraph's
        # namespace, the same in each turn, went on since. Refused there, the thread's latest is
        # a fork whose resume is answered with an older turn's.
        def said(saver, durability):
            graph, at = self.graph(saver), config(f"t-{durability}")
            for n in (1, 2):
                graph.invoke({"said": [f"turn {n}"]}, at, durability=durability)
                graph.invoke(Command(resume=f"r{n}"), at, durability=durability)
            old = [h for h in graph.get_state_history(at) if h.next == ("sub",)][-1]
            graph.invoke(None, old.config, durability=durability)
            return graph.invoke(Command(resume="new"), at, durability=durability)["said"]

        for durability in ("sync", "exit"):
            for exclusive in (True, False):
                want = said(InMemorySaver(), durability)
                self.prefix = f"replay-{durability}-{exclusive}"
                with self.subTest(durability=durability, exclusive=exclusive):
                    self.assertEqual(said(self.saver(exclusive=exclusive), durability), want)

    def test_a_replay_that_completes_a_step_is_stored_but_an_exclusive_one_at_its_end_alone(self):
        # Why: with `exit` LangGraph never says that it was a replay (no checkpoint of source
        # `fork`), so it is what a run that lost is. docs/LANGGRAPH.md says so.
        def said(durability, exclusive):
            self.prefix = f"steps-{durability}-{exclusive}"
            b = StateGraph(Said).add_node("a", lambda _: {"said": ["a"]}).add_node("b", lambda _: {"said": ["b"]})
            graph = b.add_edge(START, "a").add_edge("a", "b").compile(checkpointer=self.saver(exclusive=exclusive))
            for turn in ("1", "2"):
                graph.invoke({"said": [turn]}, config("t"), durability="sync")
            old = [h for h in graph.get_state_history(config("t")) if h.next == ("a",)][-1]
            return graph.invoke(None, old.config, durability=durability)["said"]

        for durability in ("sync", "async", "exit"):
            for exclusive in (True, False):
                with self.subTest(durability=durability, exclusive=exclusive):
                    if exclusive and durability == "exit":
                        with self.assertRaises(CheckpointConflict):
                            said(durability, exclusive)
                    else:
                        self.assertEqual(said(durability, exclusive), ["1", "a", "b"])

    def test_a_delete_whose_answer_was_lost_is_not_sent_again(self):
        # Why: another process's thread may be there by then.
        a, b = self.saver(), self.saver()
        put(a, "t", number(1))
        real, begun = a._leader0._send, []

        def send(method, *args, **kwargs):
            got = real(method, *args, **kwargs)
            if method != "DELETE":
                return got
            if not begun:
                begun.append(put(b, "t", number(2)))
            raise ConnectionResetError("the answer is lost")

        with mock.patch.object(a._leader0, "_send", send), self.assertRaises(ConnectionResetError):
            a.delete_thread("t")
        self.assertEqual([c.checkpoint["id"] for c in b.list(config("t"))], [number(2)])

    def test_two_runs_within_one_checkpoint_s_subgraph_are_judged(self):
        # Why: what lets a replay's subgraph begin again must not let a second run in after it.
        a, b = self.saver(exclusive=True), self.saver(exclusive=True)
        put(a, "t", number(1))
        put(a, "t", number(2), ns="sub", parents={"": number(1)})
        put(a, "t", number(3), number(1))
        put(b, "t", number(4), ns="sub", parents={"": number(3)})
        with self.assertRaises(CheckpointConflict):
            put(a, "t", number(5), ns="sub", parents={"": number(3)})
        # (nor one of a checkpoint that is not the thread's latest)
        with self.assertRaises(CheckpointConflict):
            put(a, "t", number(5), ns="sub", parents={"": number(1)})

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

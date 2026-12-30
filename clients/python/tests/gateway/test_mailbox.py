"""Agent mailboxes over HTTP against the fake door: the Rust
SDK's conventions."""

import threading
import time
import unittest
import unittest.mock
from urllib.parse import unquote

from leader0_client import gateway
from leader0_client.gateway import Leader0, Message, inbox, session

from .fake import Fake


class Agents(unittest.TestCase):
    def door(self):
        s = Fake(page_size=2)
        self.addCleanup(s.close)
        return s, Leader0(s.url, "good", backoff=0.001)

    def answer_all(self, c, id, answer, times=1):
        """Agent `id` answers each request in its mailbox with `answer(body)`, `times` times
        (a second: as after a crash before its commit), then commits."""
        mailbox = c.mailbox("acme", id)
        got = mailbox.next(wait=2)
        for m in got:
            for _ in range(times):
                c.send(m.reply_to, m.reply(answer(m.body.decode())))
        mailbox.commit()
        return got

    def test_names_and_a_message_are_the_rust_sdk_s_byte_for_byte(self):
        # Why: an agent and a session are found by these names, and a message is these bytes,
        # by every SDK: the Rust SDK's, byte for byte (the TypeScript SDK's test holds the same
        # bytes), whatever the id holds.
        self.assertEqual(inbox("acme", "a1"), "acme/agents/a1/inbox")
        self.assertEqual(session("acme", "s1"), ("acme/agents/sessions/s1/in", "acme/agents/sessions/s1/out"))
        self.assertEqual(Message("r-1", "acme/r", b"q").encode(), b'["r-1","acme/r"]\nq')
        odd = 'a\nb"c\\d\x01\x1f\x7f/é 🌍'
        head = Message(odd, "", bytes([0, 10, 255])).encode().split(b"\n")[0]
        self.assertEqual(head, '["a\\nb\\"c\\\\d\\u0001\\u001f\x7f/é 🌍",""]'.encode())
        m = Message(odd, "x\ny", bytes([0, 10, 255]))
        self.assertEqual(Message.decode(m.encode()), m)
        self.assertEqual(m.reply("a"), Message(odd, "", "a"))
        for bad in [b"no newline", b'{"id":1}\n', b'["r-1"]\n', b'["r-1",2]\n', b"[\n", b'["\xff",""]\n']:
            with self.assertRaises(ValueError, msg=bad):
                Message.decode(bad)

    def test_waits_that_run_out_on_a_slow_read_are_empty_not_an_error(self):
        # Why: the try that runs into the wait's end timed out and, with no try left, raised
        # TimeoutError where reply() and next() promise None and [].
        s, _ = self.door()
        c = Leader0(s.url, "good", retries=0, backoff=0.001)
        mailbox = c.mailbox("acme", "a1")
        asker = c.requester("acme/agents/c1/replies", cursor="")
        s.slow = 0.5
        self.assertEqual(mailbox.next(wait=0.1), [])
        self.assertIsNone(asker.reply("r-1", timeout=0.1))

    def test_an_idle_wait_polls_on_the_connection_it_has(self):
        # Why: each poll of an idle wait opened a connection (over https a handshake), twenty a
        # second for every agent waiting.
        s, c = self.door()
        self.assertEqual(c.mailbox("acme", "a1").next(wait=0.3), [])
        self.assertIsNone(c.requester("acme/agents/c1/replies", cursor="").reply("r-1", timeout=0.3))
        self.assertEqual(s.connections, 1)

    def test_an_idle_wait_starts_no_look_it_has_no_time_for(self):
        # Why: an idle wait slept up to its deadline and then looked once more, with a try's
        # timeout of 1 ms: a door that took longer timed the try out, which closed the kept
        # connection, and the next request opened another (issue 348). A look after the first
        # starts only with a poll's interval left, by a clock the test holds (reads take no time).
        s, c = self.door()
        mailbox, asker = c.mailbox("acme", "a1"), c.requester("acme/agents/c1/replies", cursor="")
        for wait in [0.3, 0.32, 0.37]:
            for look in [lambda: mailbox.next(wait=wait), lambda: asker.reply("r-1", timeout=wait)]:
                now, left, real = [0.0], [], c.read

                def read(*a, **k):
                    deadline = k.get("_deadline")
                    left.append(None if deadline is None else deadline - now[0])
                    return real(*a, **k)

                clock = unittest.mock.Mock(monotonic=lambda: now[0], sleep=lambda d: now.__setitem__(0, now[0] + d))
                with unittest.mock.patch.object(c, "read", read), unittest.mock.patch.object(gateway, "time", clock):
                    self.assertIn(look(), ([], None))
                self.assertGreater(len(left), 1, wait)
                for got in left[1:]:
                    self.assertGreaterEqual(got, gateway.POLL - 1e-9, (wait, left))

    def test_messages_there_are_taken_at_the_first_look(self):
        # Why: a wait is for a mailbox with nothing in it: one with messages is answered at once,
        # by its first look, not when its wait runs out (a mutant of `Mailbox.next` held them
        # back to its deadline, issue 348). By a clock the test holds.
        s, c = self.door()
        c.send(inbox("acme", "a1"), Message("r-1", "acme/r", b"q"))
        mailbox = c.mailbox("acme", "a1")
        now, looks, real = [0.0], [], c.read

        def read(*a, **k):
            looks.append(now[0])
            return real(*a, **k)

        clock = unittest.mock.Mock(monotonic=lambda: now[0], sleep=lambda d: now.__setitem__(0, now[0] + d))
        with unittest.mock.patch.object(c, "read", read), unittest.mock.patch.object(gateway, "time", clock):
            self.assertEqual([m.id for m in mailbox.next(wait=5)], ["r-1"])
        self.assertEqual(looks, [0.0])

    def test_a_request_is_answered_and_its_reply_taken_by_its_id(self):
        # Why: a request reaches the agent's mailbox, sent raw under its id as its dedup id
        # (percent-encoded), and its reply comes back to the requester by its id.
        s, c = self.door()
        asker = c.requester("acme/agents/c1/replies")
        id = asker.request(inbox("acme", "a1"), '{"q":"2+2"}', id="r-é/1")
        seen = self.answer_all(c, "a1", lambda q: f"{q} = 4")
        self.assertEqual([(m.id, m.reply_to) for m in seen], [(id, "acme/agents/c1/replies")])
        r = asker.reply(id, timeout=2)
        self.assertEqual((r.id, r.body), (id, b'{"q":"2+2"} = 4'))
        self.assertEqual([unquote(d) for d in s.dedup_ids], [id, id])

    def test_a_requester_that_hears_no_reply_in_its_deadline_is_told_so(self):
        # Why: no scheduled messages: a requester bounds its own wait, and is told.
        _, c = self.door()
        asker = c.requester("acme/agents/c2/replies")
        id = asker.request(inbox("acme", "nobody"), "hello?")
        t0 = time.monotonic()
        self.assertIsNone(asker.reply(id, timeout=0.3))
        self.assertLess(time.monotonic() - t0, 2)

    def test_the_deadline_is_checked_between_reads_and_bounds_each_wait(self):
        # Why: the clock was read only after an empty page, so unrelated replies kept a wait
        # reading past its deadline. Clock-controlled: each read
        # takes 0.4 s. The first read is always made (a zero timeout still looks once); each
        # later one waits no longer than the budget left, and none starts after it.
        s = Fake(page_size=1)
        self.addCleanup(s.close)
        c = Leader0(s.url, "good", backoff=0.001)
        for i in range(3):
            c.append("acme/agents/c9/replies", Message(f"other{i}", "", b"x").encode())
        c.append("acme/agents/c9/replies", Message("want", "", b"yes").encode())
        for timeout, waits in [(0, []), (1, [0.6, 0.2])]:
            asker = c.requester("acme/agents/c9/replies", cursor="")
            now, waited, real = [0.0], [], c.read

            def read(*a, **k):
                waited.append(k.get("timeout"))
                now[0] += 0.4
                return real(*a, **k)

            clock = unittest.mock.Mock(monotonic=lambda: now[0], sleep=lambda d: now.__setitem__(0, now[0] + d))
            with unittest.mock.patch.object(c, "read", read), unittest.mock.patch.object(gateway, "time", clock):
                self.assertIsNone(asker.reply("want", timeout=timeout))
            self.assertEqual(len(waited), 1 + len(waits), timeout)
            for got, want in zip(waited[1:], waits):
                self.assertAlmostEqual(got, want)

    def loopback(self, event):
        """A client (backoff 300 ms) of a loopback door whose nth read of events is answered
        a page of `event(n)` (None: no events), but the second 503; and the reads' times."""
        import http.server
        import json

        gets = []

        class Door(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def do_GET(self):
                if "/cursor?" in self.path:
                    body, status = b'{"cursor":""}', 200
                else:
                    gets.append(time.monotonic())
                    n = len(gets)
                    if n == 2:
                        body, status = b'{"code":"unavailable","error":"no answer in time"}', 503
                    else:
                        e = event(n)
                        body, status = json.dumps({"events": [e] if e else [], "cursor": f"c{n}"}).encode(), 200
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        door = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Door)
        door.daemon_threads = True
        threading.Thread(target=door.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(lambda: (door.shutdown(), door.server_close()))
        return Leader0(f"http://127.0.0.1:{door.server_address[1]}", "good", backoff=0.3), gets

    def test_a_retried_read_never_outlasts_the_deadline(self):
        # Why: a read the door answers 503 is sent again after a backoff that slept whatever
        # its length, each try with the client's whole timeout, so a wait of 100 ms read on
        # past 300 ms and took a reply that came after it. Over a loopback server: an unrelated reply
        # at once, then a 503, then (a third GET, which must not be made) the reply.
        from .fake import _event

        want = Message("want", "", b"yes").encode()
        c, gets = self.loopback(lambda n: _event(Message("other", "", b"x").encode() if n == 1 else want, n))
        asker = c.requester("acme/agents/c10/replies", cursor="")
        t0 = time.monotonic()
        self.assertIsNone(asker.reply("want", timeout=0.1))
        self.assertLess(time.monotonic() - t0, 0.25)
        time.sleep(0.4)  # (a third GET, if one were still to come, has come by now)
        self.assertEqual(len(gets), 2)

    def test_a_mailbox_s_retried_read_never_outlasts_its_wait(self):
        # Why: as a reply's, a mailbox's read the door answers 503 was sent again after
        # a backoff whatever its length, each try with the client's whole timeout: a wait of
        # 100 ms read on past 300 ms and took a request that came after it. An empty page,
        # then a 503, then (a third read, which must not be made) a request.
        from .fake import _event

        c, gets = self.loopback(lambda n: None if n == 1 else _event(Message("late", "", b"x").encode(), n))
        mailbox = c.mailbox("acme", "a10")
        t0 = time.monotonic()
        self.assertEqual(mailbox.next(wait=0.1), [])
        self.assertLess(time.monotonic() - t0, 0.25)
        time.sleep(0.4)  # (a third read, if one were still to come, has come by now)
        self.assertEqual(len(gets), 2)

    def test_a_duplicate_reply_and_a_late_one_are_never_taken_for_the_next_request(self):
        # Why: an agent that dies before its commit answers again; a request given up is
        # answered late. Neither is taken for the next request.
        _, c = self.door()
        asker = c.requester("acme/agents/c3/replies")
        first = asker.request(inbox("acme", "a3"), "one")
        self.assertIsNone(asker.reply(first, timeout=0.2))
        self.answer_all(c, "a3", lambda q: q + "!", times=2)
        second = asker.request(inbox("acme", "a3"), "two")
        self.answer_all(c, "a3", lambda q: q + "!", times=2)
        self.assertEqual(asker.reply(second, timeout=2).body, b"two!")

    def test_a_requester_restarted_mid_wait_gets_the_reply_that_came_while_it_was_down(self):
        # Why: started again from the position saved with its request.
        _, c = self.door()
        asker = c.requester("acme/agents/c4/replies")
        id = asker.request(inbox("acme", "a4"), "ping")
        saved = asker.cursor
        self.answer_all(c, "a4", lambda q: "pong")
        self.assertEqual(c.requester("acme/agents/c4/replies", cursor=saved).reply(id, timeout=2).body, b"pong")

    def test_a_reply_that_comes_during_the_wait_is_taken(self):
        # Why: the wait polls on until its deadline: a reply that comes during it is taken.
        _, c = self.door()
        asker = c.requester("acme/agents/c6/replies")
        id = asker.request(inbox("acme", "a6"), "later")
        threading.Timer(0.2, lambda: self.answer_all(c, "a6", lambda q: q + "!")).start()
        self.assertEqual(asker.reply(id, timeout=5).body, b"later!")

    def test_an_event_that_is_not_a_message_is_passed_over_and_a_reply_stream_is_an_agent_stream(self):
        # Why: one that is not a message is passed over (logged), never taken for one, and
        # never stops the agent or the requester; a reply stream elsewhere than an agent
        # stream is refused before anything is sent.
        _, c = self.door()
        c.append(inbox("acme", "a7"), '["only one"]\nnot a message')
        asker = c.requester("acme/agents/c7/replies")
        id = asker.request(inbox("acme", "a7"), "q")
        c.append("acme/agents/c7/replies", '["r",2]\nnot a reply')
        with self.assertLogs("leader0", "WARNING") as logged:
            self.answer_all(c, "a7", lambda q: "a")
            self.assertEqual(asker.reply(id, timeout=2).body, b"a")
        self.assertEqual(len(logged.records), 2)
        with self.assertRaises(ValueError):
            c.requester("acme/replies")

    def test_an_agent_s_mailbox_goes_on_from_its_commit_across_a_restart(self):
        # Why: an agent restarted reads from where it committed (its group's position).
        s, c = self.door()
        asker = c.requester("acme/agents/c5/replies")
        for q in ["a", "b", "c"]:
            asker.request(inbox("acme", "a5"), q)
        first = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in first.next(wait=1)], [b"a", b"b"])
        # (died before its commit: it all again)
        second = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in second.next(wait=1)], [b"a", b"b"])
        second.commit()
        self.assertEqual(s.groups[("acme/agents/a5/inbox", "a5")] != "", True)
        third = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in third.next(wait=1)], [b"c"])
        self.assertEqual(third.next(wait=0.1), [])
        c.mailbox("acme", "a5").commit()  # (nothing read: nothing committed)


if __name__ == "__main__":
    unittest.main()

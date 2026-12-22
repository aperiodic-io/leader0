"""The SDK from a shell, for a server's end-to-end tests, with the
CLI's arguments and environment:
    LEADER0_URL=... LEADER0_KEY=... python3 drive.py append|read|tail <stream> [file] | ls
    ... python3 drive.py encode <stream> <file>...   (each file by a writer, then each again
    by a second writer of the same log: every one a retry)
    ... python3 drive.py claim|claim-encoded <stream> <file>...   (claims the stream, then
    appends each file: prints the claim and each append as JSON, epochs as strings)
    ... python3 drive.py owned <stream> <epoch> <file>   (appends under a claim made before)
    ... LEADER0_REPLICA=<name> LEADER0_EFFECTS=<file> python3 drive.py journal <stream>   (an
    agent's replica: as drive.mjs's)
    ... python3 drive.py agent <stream>   (an agent of the OpenAI Agents SDK, a Runner over a
    model that answers how many items it was given, its session a Leader0Session: a turn a line
    of stdin, a JSON line out each: `{"turn", "reply", "epoch"}` (its claim's), or `{"turn", "error"}` and status 3)
    ... python3 drive.py history <stream>   (a Leader0Session's get_items, as JSON)
    ... python3 drive.py claude <prefix> new|continue   (an agent of the Claude Agent SDK, a
    client whose transcript is mirrored to a Leader0SessionStore under `prefix`, in the directory
    it runs in; its Claude Code is claude_code.py's: a turn a line of stdin, `{"turn", "reply"}`
    out; continue: it goes on with the project's latest session)
    ... python3 drive.py claude-sessions <prefix>   (the project's sessions as the SDK lists them,
    latest first: each one's user turns, a JSON list a line)
    ... python3 drive.py claude-conformance <prefix>   (the SDK's conformance suite of a session
    store, each of its stores a prefix of its own under `prefix`)
    ... python3 drive.py langgraph <thread>   (a LangGraph graph on an exclusive Leader0Saver, its
    one node a model that answers with how many messages the thread holds: a turn a line of
    stdin, `{"turn", "reply"}` out. A turn "ask <x>" interrupts, "resume <y>" resumes it, and
    "hold: <x>" prints `{"asked": turn}` and waits for the file LEADER0_HOLD names)
    ... python3 drive.py langgraph-conformance <prefix>   (LangGraph's conformance suite of a
    checkpointer, each of its savers a prefix of its own under `prefix`)
    ... python3 drive.py journal-log <stream>   (claims the stream and prints each event of
    its log, as JSON, a line)
    ... python3 drive.py request <inbox> <reply_to> <id> <body>, reply <reply_to> <id>
    <timeout_ms> [<cursor>]   (an agent's requester: as drive.mjs's)
read and tail print an event a line, as a JSON string. A refusal ends it with status 3 and
`error: <the error's class> <status>` on standard error."""

import json
import os
import sys
import time

from leader0_client.gateway import Leader0, Leader0Error

op, stream, file = (sys.argv[1:] + ["", ""])[:3]
leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])


def show(page):
    for e in page.events:
        print(json.dumps(e.body.decode()), flush=True)


try:
    if op == "append":
        with open(file, "rb") as f:
            print(json.dumps(leader0.append(stream, f.read())))
    elif op == "encode":
        log = (f"drive-{os.getpid()}", time.time_ns())
        for w in (leader0.writer(stream, *log), leader0.writer(stream, *log)):
            # (a retry is the same request: the same event at the same time)
            for i, name in enumerate(sys.argv[3:]):
                with open(name, "rb") as f:
                    print(json.dumps(w.append(f.read(), time_us=i)))
    elif op in ("claim", "claim-encoded"):
        o = leader0.claim(stream, encode=op == "claim-encoded")
        print(json.dumps({"epoch": str(o.epoch), "next_seq": o.next_seq}))
        for name in sys.argv[3:]:
            with open(name, "rb") as f:
                print(json.dumps({**o.append(f.read()), "epoch": str(o.epoch)}))
    elif op == "owned":
        with open(sys.argv[4], "rb") as f:
            print(json.dumps(leader0.owner(stream, int(file)).append(f.read())))
    elif op == "journal":
        who, effects = os.environ["LEADER0_REPLICA"], os.environ["LEADER0_EFFECTS"]
        journal = leader0.journal(stream)
        print(json.dumps({"epoch": str(journal.epoch)}), flush=True)
        for line in sys.stdin:
            step = line.strip()

            def tool(step=step):
                with open(effects, "a") as f:
                    f.write(f"{who} {step}\n")
                return {"by": who, "step": step}

            try:
                print(json.dumps({"step": step, "result": journal.step(step, tool)}), flush=True)
            except Leader0Error as e:
                newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
                print(json.dumps({"step": step, "error": f"{type(e).__name__} {e.status}{newer}"}), flush=True)
                sys.exit(3)
    elif op == "agent":
        import asyncio

        from agents import Agent, Model, ModelResponse, Runner, Usage, set_tracing_disabled
        from openai.types.responses import ResponseOutputMessage, ResponseOutputText

        from leader0_client.openai_agents import Leader0Session

        class Counting(Model):
            # (no network: it answers with how many items of history it was given, and the last)
            async def get_response(self, system_instructions, input, *args, **kwargs):
                # (a turn "hold: ..." waits, mid-turn, until the file LEADER0_HOLD names is there)
                while input[-1]["content"].startswith("hold") and not os.path.exists(os.environ["LEADER0_HOLD"]):
                    await asyncio.sleep(0.05)
                said = f"heard {len(input)}: {input[-1]['content']}"
                text = ResponseOutputText(type="output_text", text=said, annotations=[])
                out = ResponseOutputMessage(
                    id="m", type="message", role="assistant", status="completed", content=[text]
                )
                return ModelResponse(output=[out], usage=Usage(), response_id=None)

            def stream_response(self, *args, **kwargs):
                raise NotImplementedError

        set_tracing_disabled(True)
        agent, session = Agent(name="echo", model=Counting()), Leader0Session(stream, leader0)
        print(json.dumps({"session": stream}), flush=True)
        for line in sys.stdin:
            turn = line.strip()
            try:
                result = asyncio.run(Runner.run(agent, turn, session=session))
                print(
                    json.dumps({"turn": turn, "reply": result.final_output, "epoch": str(session._owner.epoch)}),
                    flush=True,
                )
            except Leader0Error as e:
                newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
                print(json.dumps({"turn": turn, "error": f"{type(e).__name__} {e.status}{newer}"}), flush=True)
                sys.exit(3)
    elif op == "history":
        import asyncio

        from leader0_client.openai_agents import Leader0Session

        print(json.dumps(asyncio.run(Leader0Session(stream, leader0).get_items())))
    elif op == "claude":
        import asyncio

        from claude_agent_sdk import AssistantMessage, ClaudeAgentOptions, ClaudeSDKClient

        from leader0_client.claude_agent_sdk import Leader0SessionStore

        async def turns():
            options = ClaudeAgentOptions(
                cli_path=os.path.join(os.path.dirname(os.path.abspath(__file__)), "claude_code.py"),
                session_store=Leader0SessionStore(leader0, stream),
                continue_conversation=file == "continue",
            )
            async with ClaudeSDKClient(options) as client:
                print(json.dumps({"session": stream}), flush=True)
                while turn := (await asyncio.to_thread(sys.stdin.readline)).strip():
                    await client.query(turn)
                    async for m in client.receive_response():
                        if isinstance(m, AssistantMessage):
                            reply = m.content[0].text
                    # (at the result: the turn's transcript is in the store by now)
                    print(json.dumps({"turn": turn, "reply": reply}), flush=True)

        asyncio.run(turns())
    elif op == "claude-sessions":
        import asyncio

        from claude_agent_sdk import get_session_messages_from_store, list_sessions_from_store

        from leader0_client.claude_agent_sdk import Leader0SessionStore

        async def sessions():
            store = Leader0SessionStore(leader0, stream)
            for s in await list_sessions_from_store(store):
                said = await get_session_messages_from_store(store, s.session_id)
                print(json.dumps([m.message["content"] for m in said if m.type == "user"]))

        asyncio.run(sessions())
    elif op == "claude-conformance":
        import asyncio
        import itertools

        from claude_agent_sdk.testing import run_session_store_conformance

        from leader0_client.claude_agent_sdk import Leader0SessionStore

        n = itertools.count()
        asyncio.run(run_session_store_conformance(lambda: Leader0SessionStore(leader0, f"{stream}/{next(n)}")))
        print(f"{next(n)} stores")
    elif op == "langgraph":
        import operator
        from typing import Annotated, TypedDict

        from langgraph.graph import START, StateGraph
        from langgraph.types import Command, interrupt

        from leader0_client.langgraph import Leader0Saver

        class Thread(TypedDict):
            said: Annotated[list[str], operator.add]

        def model(state):
            heard = state["said"][-1]
            if heard.startswith("ask "):
                return {"said": [f"{heard[4:]}: {interrupt(heard[4:])}"]}
            if heard.startswith("hold"):
                print(json.dumps({"asked": heard}), flush=True)
                while not os.path.exists(os.environ["LEADER0_HOLD"]):
                    time.sleep(0.05)
            return {"said": [f"heard {len(state['said'])}: {heard}"]}

        graph = StateGraph(Thread).add_node("model", model).add_edge(START, "model")
        graph = graph.compile(checkpointer=Leader0Saver(leader0, exclusive=True))
        print(json.dumps({"session": stream}), flush=True)
        for line in sys.stdin:
            turn = line.strip()
            what = Command(resume=turn[7:]) if turn.startswith("resume ") else {"said": [turn]}
            try:
                got = graph.invoke(what, {"configurable": {"thread_id": stream}}, durability="sync")
            except Leader0Error as e:
                print(json.dumps({"turn": turn, "error": f"{type(e).__name__} {e.status}"}), flush=True)
                sys.exit(3)
            waits = got.get("__interrupt__")
            reply = f"waits: {waits[0].value}" if waits else got["said"][-1]
            print(json.dumps({"turn": turn, "reply": reply}), flush=True)
    elif op == "langgraph-conformance":
        import asyncio
        import itertools

        from langgraph.checkpoint.conformance import checkpointer_test, validate

        from leader0_client.langgraph import Leader0Saver

        n = itertools.count()

        @checkpointer_test(name="Leader0Saver")
        async def saver():
            yield Leader0Saver(leader0, f"{stream}/{next(n)}")

        report = asyncio.run(validate(saver))
        report.print_report()
        print(sorted(name for name, r in report.results.items() if r.passed))
        sys.exit(not report.passed_all_base())
    elif op == "journal-log":
        owner, start = leader0.claim(stream), 0
        while True:
            page = owner.read(start)
            for seq, body in page["events"]:
                print(body.decode())
                start = seq + 1
            if not page["events"] or start >= page["next_seq"]:
                break
    elif op == "read":
        page = leader0.read(stream)
        while page.events:
            show(page)
            page = leader0.read(stream, page.cursor)
    elif op == "tail":
        for page in leader0.tail(stream):
            show(page)
    elif op == "request":
        asker = leader0.requester(file)
        asker.request(stream, sys.argv[5], id=sys.argv[4])
        print(json.dumps(asker.cursor))
    elif op == "reply":
        cursor = sys.argv[5] if len(sys.argv) > 5 else None
        r = leader0.requester(stream, cursor=cursor).reply(file, timeout=int(sys.argv[4]) / 1000)
        print(json.dumps(r.body.decode(), ensure_ascii=False) if r else "none")
    elif op == "ls":
        print("\n".join(leader0.list()["streams"]))
    else:
        sys.exit(f"not an operation: {op}")
except Leader0Error as e:
    newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
    print(f"error: {type(e).__name__} {e.status}{newer}", file=sys.stderr)
    sys.exit(3)

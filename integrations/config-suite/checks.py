"""What each tool of the suite must have stored (`run.py`), read back through the gateway: the
prompt and reply its calls made, intact, with the fields its page says arrive."""
import json

MODEL = "gpt-4o-mini"
PROMPT = "What is the capital of France? (leader0 config suite)"
REPLY = "Paris is the capital of France."
TOKENS = (13, 7)


def spans(gw):
    got = gw.records()
    assert got, "nothing was stored"
    return got


def text_of(record):
    return json.dumps(record, ensure_ascii=False)


def a_call(gw, **fields):
    """The one record that holds the call's prompt and reply, with `fields` as they arrived."""
    got = [(s, r) for s, r in spans(gw) if PROMPT in text_of(r) and REPLY in text_of(r)]
    assert got, f"no record holds the prompt and the reply: {text_of(spans(gw))[:4000]}"
    for stream, r in got:
        if all(r.get(k) == v for k, v in fields.items()):
            return stream, r
    raise AssertionError(f"no record of the call has {fields}: {text_of(got)[:4000]}")


def gen_ai(gw):
    """A call whose SDK follows the GenAI conventions: every typed field arrives."""
    return a_call(
        gw,
        requestModel=MODEL,
        inputTokens=TOKENS[0],
        outputTokens=TOKENS[1],
        inputMessages=[{"role": "user", "parts": [{"type": "text", "content": PROMPT}]}],
    )


def litellm(gw):
    _, r = gen_ai(gw)
    assert r["outputMessages"][0]["parts"] == [{"type": "text", "content": REPLY}], r


def mapped(gw):
    """A call whose attributes fill the typed fields, whichever convention it speaks
    (docs/OTLP.md); its messages stay attributes, where they are not GenAI's."""
    return a_call(gw, operationName="chat", requestModel=MODEL, inputTokens=TOKENS[0], outputTokens=TOKENS[1])


langsmith = openllmetry = openinference = mapped


def logfire(gw):
    a_call(gw)


mlflow = logfire


def codex(gw):
    """Codex's prompt event (a log record, with its conversation's id) and its turn's span."""
    got = [r for _, r in spans(gw)]
    prompt = [r for r in got if r.get("attributes", {}).get("event.name") == "codex.user_prompt"]
    assert prompt, f"no codex.user_prompt record: {len(got)} records"
    a = prompt[0]["attributes"]
    assert a["prompt"] == PROMPT and a["conversation.id"], a
    assert any(r.get("name") == "run_turn" for r in got), "no span of the turn"
    # (the conversation's stream holds its events, sent outside a span too)
    stream = f"dev/{a['conversation.id']}"
    held = {r.get("attributes", {}).get("event.name") for s, r in spans(gw) if s == stream}
    assert {"codex.user_prompt", "codex.sse_event"} <= held, (stream, held, gw.streams())


def otelcol(gw):
    stream, _ = gen_ai(gw)
    assert stream == "dev/collector-demo", stream


def agentgateway(gw):
    _, r = gen_ai(gw)
    assert r["outputMessages"][0]["parts"] == [{"type": "text", "content": REPLY}], r


def gemini(gw):
    """One stream, the session's, holding the prompt, the reply and the token counts."""
    assert len({s for s, _ in spans(gw)}) == 1, f"not one stream: {gw.streams()}"
    by = {}
    for _, r in spans(gw):
        by.setdefault(r.get("attributes", {}).get("event.name", r.get("name")), r.get("attributes", {}))
    assert by.get("gemini_cli.user_prompt", {}).get("prompt") == PROMPT, sorted(by)
    said = by.get("gemini_cli.api_response", {})
    assert REPLY in said.get("response_text", ""), said
    assert (said.get("input_token_count"), said.get("output_token_count")) == TOKENS, said


def agent_router(gw):
    _, r = mapped(gw)
    a = r["attributes"]
    assert a["llm.input_messages.0.message.content"] == PROMPT, a
    assert a["llm.output_messages.0.message.content"] == REPLY, a
    assert (a["llm.token_count.prompt"], a["llm.token_count.completion"]) == TOKENS, a


def bifrost(gw):
    _, r = gen_ai(gw)
    assert r["outputMessages"][0]["parts"] == [{"type": "text", "content": REPLY}], r


def livekit(gw):
    stream, r = gen_ai(gw)
    assert stream == "dev/livekit-demo", stream
    assert r["outputMessages"][0]["parts"] == [{"type": "text", "content": REPLY}], r


def pipecat(gw):
    _, r = a_call(gw, requestModel=MODEL, inputTokens=TOKENS[0], outputTokens=TOKENS[1])
    assert r["attributes"]["output"] == REPLY and PROMPT in r["attributes"]["input"], r


def n8n(gw):
    """The workflow's span and each node's, in one trace."""
    got = {(r["name"], r["attributes"].get("n8n.node.name")) for _, r in spans(gw)}
    assert got >= {("workflow.execute", None), ("node.execute", "Ask"), ("node.execute", "Capital")}, got
    run = next(r for _, r in spans(gw) if r["name"] == "workflow.execute")["attributes"]
    assert (run["n8n.workflow.name"], run["n8n.execution.status"]) == ("config-suite", "success"), run
    assert len(gw.streams()) == 1, gw.streams()


def airflow(gw):
    """The DAG run's span and its task's, in one trace, each successful."""
    got = {r["name"]: r["attributes"] for _, r in spans(gw)}
    assert {"dag_run.capital", "task_run.answer"} <= set(got), sorted(got)
    assert got["task_run.answer"]["airflow.task_instance.state"] == "success", got["task_run.answer"]
    assert len(gw.streams()) == 1, gw.streams()


def durable(gw, stream):
    """What a Durable Streams stream holds, read from its start."""
    return gw.raw(f"/v1/stream/{stream}?offset=-1")


def durable_client(gw):
    # (the page runs the app twice: what a restarted writer appends is stored too)
    assert json.loads(durable(gw, "chat")) == [{"n": n} for n in (1, 2, 3, 4)] * 2, durable(gw, "chat")
    assert '[{"n":1},{"n":2},{"n":3},{"n":4}]' in gw.said, gw.said


def durable_state(gw):
    got = [(e["headers"]["operation"], e["key"]) for e in json.loads(durable(gw, "state"))]
    assert got == [("insert", "1"), ("insert", "2"), ("update", "1"), ("delete", "2"), ("insert", "3")], got
    assert "Ada L\nGrace" in gw.said, gw.said


def y_durable_streams(gw):
    assert "same" in gw.said.split(), gw.said
    # (compaction ran: the document is a snapshot and the updates since, both at the gateway)
    names = [s for s in gw.streams() if s.startswith("dev/yjs/demo/docs/notes/")]
    snapshots = [s for s in names if "/.snapshots/" in s]
    assert snapshots, names
    assert b"of the notes" in durable(gw, snapshots[-1].removeprefix("dev/")), snapshots


def tanstack_ai(gw):
    assert "resumed: Paris is the capital of France." in gw.said, gw.said
    held = durable(gw, "runs%2Frun-1")
    assert b"is the capital " in held and b"RUN_FINISHED" in held, held


# A fork is a copy here: what a deleted source leaves its forks is the one thing the protocol's
# suite asks that the gateway does not do (docs/integrations/DURABLE-STREAMS.md).
CONFORMANCE_FAILS = sorted([
    "should block re-creation of soft-deleted source (PUT returns 409)",
    "should cascade GC through three levels",
    "should cascade GC when last fork is deleted",
    "should preserve data when deleting middle of chain",
    "should return 409 for fork from soft-deleted source",
    "should return 410 for DELETE on soft-deleted source",
    "should return 410 for GET on soft-deleted source",
    "should return 410 for POST on soft-deleted source",
    "should soft-delete source while fork exists — fork still reads",
])


def durable_conformance(gw):
    report = json.loads((gw.work / "report.json").read_text())
    cases = [t for f in report["testResults"] for t in f["assertionResults"] if t["status"] == "failed"]
    failed = sorted(t["title"] for t in cases)
    why = [(t["title"], t.get("failureMessages")) for t in cases if t["title"] not in CONFORMANCE_FAILS]
    assert failed == CONFORMANCE_FAILS, f"failed {failed}: {why}"
    assert report["numPassedTests"] >= 320, report["numPassedTests"]

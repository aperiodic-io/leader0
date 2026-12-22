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
    # (the events sent outside a span, of no id the door reads: the service's stream)
    alone = [r for s, r in spans(gw) if s == "dev/services/codex_exec"]
    assert any(r["attributes"].get("event.name") == "codex.sse_event" for r in alone), gw.streams()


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

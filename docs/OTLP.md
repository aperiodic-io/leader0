# Send traces and logs over OTLP

The [HTTP door](QUICKSTART.md) takes OTLP/HTTP at `POST /v1/traces` and `POST /v1/logs`
(protobuf or JSON, gzip or not), with a tenant's token. Each span and log record is stored as
one event, as JSON, with every attribute it was sent, once however often it is sent.
[Query agent traces](QUERY-TRACES.md) reads them as Delta tables.

## Where a record goes

Under the tenant's first prefix, by the first of these a record has:

| The record has | Its stream |
|---|---|
| A conversation or session id (below) | `<prefix>/<id>` |
| A trace id (every span does) | `<prefix>/traces/<trace id>` |
| Neither (a log record) | `<prefix>/services/<service.name>` |

A stream's name holds `A-Z a-z 0-9 . _ ~ -` of an id. A `gen_ai.conversation.id` or `session.id`
of anything else is not stored, and named in the answer's `partialSuccess`. Another convention's id
of anything else keeps its record in its trace's stream (a log record of no trace: its
service's). In a service's name anything else is `_`, up to 128 bytes, and a record of no
`service.name` is in `services/unknown_service`. A service's stream takes all its records of no
id, so it grows with them: give its class a `retention_ms`.

Give OTLP a token whose prefix takes OTLP alone. A record's stream is written without an owner,
so a record whose id names a stream an agent [owns](SESSION-LOG.md) is not stored (named in the
answer's `partialSuccess`; the batch's others are), and a record that arrives first keeps the
agent from claiming it.

## Which attributes fill which field

The stored event has these fields, and the Delta table their columns. A value is the first of
its row's attributes that a record has: a count must be an integer, anything else a string that
is not empty. The attributes it was read from stay in `attributes` too, except the GenAI ones
that have a field of their own.

| Field (column) | GenAI | OpenInference | LangSmith | Traceloop (OpenLLMetry) |
|---|---|---|---|---|
| `conversationId` (`conversation_id`) | `gen_ai.conversation.id` | `session.id` | `langsmith.metadata.session_id`, then `.thread_id` | `traceloop.association.properties.session_id` |
| `operationName` (`operation_name`) | `gen_ai.operation.name` | `openinference.span.kind` | `langsmith.span.kind` | `traceloop.span.kind` |
| `requestModel` (`request_model`) | `gen_ai.request.model` | `llm.model_name` | `langsmith.metadata.ls_model_name` | `gen_ai.request.model` |
| `inputTokens` (`input_tokens`) | `gen_ai.usage.input_tokens` | `llm.token_count.prompt` | | `gen_ai.usage.prompt_tokens` |
| `outputTokens` (`output_tokens`) | `gen_ai.usage.output_tokens` | `llm.token_count.completion` | | `gen_ai.usage.completion_tokens` |

Codex CLI names its conversation `conversation.id`, which fills `conversationId` too, on
Codex's records alone (a `service.name` that starts with `codex`, as 0.179.0's does): other
tools write that key on some spans of a trace and not on others.

**Precedence:** left to right. GenAI's attribute wins, then OpenInference's, LangSmith's,
Traceloop's and Codex's.

A span kind is written in GenAI's words, in any case it was sent: `llm` is `chat`, `tool` is
`execute_tool`, `agent` is `invoke_agent`, `embedding` is `embeddings`, `retriever` is
`retrieval`, `chain` and `workflow` are `invoke_workflow`. Another kind is kept in lower case,
and `unknown` says nothing. A `gen_ai.operation.name` is kept as it was sent.

LangSmith's `langsmith.trace.session_id` is its project, not a conversation, and is not read.
Its threads are the metadata keys `session_id` and `thread_id`.

The names are those of openinference-semantic-conventions 0.1.48, langsmith 0.18.2 and
opentelemetry-semantic-conventions-ai 0.5.1 (OpenLLMetry 0.64.2).

## Send from LangSmith or OpenInference

Point the OTLP exporter at the door. The values are those `leader0-gateway-community dev`
prints (the [quickstart](QUICKSTART.md)):

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer $LEADER0_KEY"
export LANGSMITH_TRACING=true LANGSMITH_OTEL_ENABLED=true LANGSMITH_OTEL_ONLY=true
```

With the LangSmith SDK (`pip install langsmith opentelemetry-exporter-otlp-proto-http`), a
thread's runs fill its stream, here `dev/langsmith-thread-1`:

```python
from langsmith import Client, traceable

client = Client()


@traceable(run_type="llm", client=client, metadata={"thread_id": "langsmith-thread-1", "ls_model_name": "gpt-5"})
def call_model(question):
    usage = {"input_tokens": 11, "output_tokens": 7, "total_tokens": 18}
    return {"role": "assistant", "content": "hi", "usage_metadata": usage}


call_model("hello")
client.flush()
```

With OpenInference (`pip install openai openinference-instrumentation-openai
opentelemetry-exporter-otlp-proto-http`), a session's calls fill `dev/openinference-session-1`.
This calls OpenAI, with your `OPENAI_API_KEY`:

```python
from openai import OpenAI
from openinference.instrumentation import using_session
from openinference.instrumentation.openai import OpenAIInstrumentor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
OpenAIInstrumentor().instrument(tracer_provider=provider)

with using_session("openinference-session-1"):
    OpenAI().chat.completions.create(model="gpt-5", messages=[{"role": "user", "content": "hello"}])
provider.shutdown()
```

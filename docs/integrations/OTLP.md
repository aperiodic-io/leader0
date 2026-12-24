# Send traces to Leader0 from tools that speak OTLP

The gateway takes OTLP/HTTP at `POST /v1/traces` and `POST /v1/logs`, protobuf or JSON, gzip or
not, with a token as `Authorization: Bearer`. It does not take gRPC or metrics.

Each section below is run in CI as printed ([config suite](../../integrations/config-suite)),
at the version it names, against `leader0-gateway-community dev`
([quickstart](../QUICKSTART.md#on-your-machine)), and what the tool sent is read back. They read
two variables: `LEADER0_URL` (the gateway's HTTP door) and `LEADER0_KEY` (a token that writes
your prefix).

## Where the records go

A span or log record with a conversation or session id (`gen_ai.conversation.id`, `session.id`,
LangSmith's or Traceloop's, or Codex's `conversation.id`) is stored in that conversation's stream, `<prefix>/<id>`; any other
in its trace's, `<prefix>/traces/<trace id>`; a log record of neither in its service's,
`<prefix>/services/<service.name>`. Each is one event of JSON with every attribute it was sent.
The model, the token counts and the kind of call are also fields, whether the tool names them
as GenAI, OpenInference, LangSmith or Traceloop does ([the rules](../OTLP.md)). Read them like
any stream:

```console
curl -sSf "$LEADER0_URL/v1/streams?prefix=dev/" -H "Authorization: Bearer $LEADER0_KEY"
curl -sSf "$LEADER0_URL/v1/streams/dev/traces/<trace id>/events" -H "Authorization: Bearer $LEADER0_KEY"
```

## LiteLLM

<!-- tool: litellm -->

LiteLLM's `otel` callback, in the SDK. Its spans carry the GenAI conventions, so the model, the
token counts and both messages arrive as fields.

```console
pip install litellm==1.114.2 opentelemetry-sdk==1.46.2 opentelemetry-exporter-otlp-proto-http==1.46.2
```

```sh
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer $LEADER0_KEY"
python app.py
```

```python app.py
import litellm

litellm.callbacks = ["otel"]
answer = litellm.completion(
    model="openai/gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)

# Callbacks run after the call returns and do not wait for the write: let them finish.
from opentelemetry import trace
import time

time.sleep(2)
trace.get_tracer_provider().force_flush()
```

## LangSmith SDK (LangChain, LangGraph)

<!-- tool: langsmith -->

The LangSmith SDK exports over OTLP instead of to LangSmith. The model and the token counts
arrive as fields; `langsmith.*` attributes are kept as they are.

```console
pip install "langsmith[otel]==0.18.2" openai==3.74.1 opentelemetry-sdk==1.46.2 opentelemetry-exporter-otlp-proto-http==1.46.2
```

```sh
export LANGSMITH_TRACING=true
export LANGSMITH_OTEL_ENABLED=true
export LANGSMITH_OTEL_ONLY=true
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer $LEADER0_KEY"
python app.py
```

```python app.py
from langsmith import Client
from langsmith.wrappers import wrap_openai
from openai import OpenAI
from opentelemetry import trace

openai = wrap_openai(OpenAI())
answer = openai.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)

Client().flush()
trace.get_tracer_provider().force_flush()
```

## OpenLLMetry (Traceloop)

<!-- tool: openllmetry -->

Give the SDK the gateway as its base URL. The URL must start with `http://` or `https://`:
without it the SDK speaks gRPC.

```console
pip install traceloop-sdk==0.64.2 openai==3.74.1
```

```sh
export TRACELOOP_BASE_URL="$LEADER0_URL"
export TRACELOOP_HEADERS="Authorization=Bearer%20$LEADER0_KEY"
export TRACELOOP_METRICS_ENABLED=false
export TRACELOOP_TELEMETRY=false
python app.py
```

```python app.py
from openai import OpenAI
from traceloop.sdk import Traceloop

Traceloop.init(app_name="config-suite", disable_batch=True)

answer = OpenAI().chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)
```

## OpenInference (Arize Phoenix's `phoenix-otel`)

<!-- tool: openinference -->

Give `register` the traces path: a bare origin means gRPC. The model and the token counts arrive
as fields. OpenInference's messages (`llm.input_messages.*`) are kept as attributes.

```console
pip install arize-phoenix-otel==0.17.4 openinference-instrumentation-openai==0.1.81 openai==3.74.1
```

```sh
python app.py
```

```python app.py
import os

from openai import OpenAI
from openinference.instrumentation.openai import OpenAIInstrumentor
from phoenix.otel import register

tracers = register(
    endpoint=os.environ["LEADER0_URL"] + "/v1/traces",
    headers={"authorization": "Bearer " + os.environ["LEADER0_KEY"]},
    protocol="http/protobuf",
)
OpenAIInstrumentor().instrument(tracer_provider=tracers)

answer = OpenAI().chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)
tracers.force_flush()
```

## Logfire

<!-- tool: logfire -->

Logfire exports to any OTLP endpoint. It also sends metrics, which the gateway does not take:
turn them off, or each run logs a 404.

```console
pip install "logfire[httpx]==6.3.0" openai==3.74.1
```

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$LEADER0_KEY"
python app.py
```

```python app.py
import logfire
from openai import OpenAI

logfire.configure(send_to_logfire=False, metrics=False, console=False)
openai = OpenAI()
logfire.instrument_openai(openai)

answer = openai.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)
logfire.force_flush()
```

## MLflow Tracing

<!-- tool: mlflow -->

MLflow exports its traces over OTLP when the standard variables name an endpoint. Set the
protocol: its default is gRPC.

```console
pip install mlflow-tracing==3.19.0 sqlparse==0.5.5 pyyaml==6.0.3 openai==3.74.1 opentelemetry-sdk==1.46.2 opentelemetry-exporter-otlp-proto-http==1.46.2
```

```sh
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="$LEADER0_URL/v1/traces"
export OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_TRACES_HEADERS="Authorization=Bearer%20$LEADER0_KEY"
python app.py
```

```python app.py
import mlflow
from openai import OpenAI

mlflow.openai.autolog()

answer = OpenAI().chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}],
)
print(answer.choices[0].message.content)
mlflow.flush_trace_async_logging()
```

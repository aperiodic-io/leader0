# Send traces to Leader0 through a collector, an AI gateway or a voice framework

The door and where records go are as in [OTLP.md](OTLP.md). Each section below is run in CI as
printed ([config suite](../../integrations/config-suite)), at the version it names, against
`leader0-gateway-community dev`, and what arrived is read back. They read two variables:
`LEADER0_URL` (the gateway's HTTP door) and `LEADER0_KEY` (a token that writes your prefix);
the AI gateways also read your model's `OPENAI_API_KEY` and `OPENAI_BASE_URL`.

## OpenTelemetry Collector

<!-- tool: otelcol -->

The way in for anything that speaks only OTLP/gRPC: the Collector takes gRPC and exports
OTLP/HTTP. Tested with the `otelcol` 0.167.0 release.

`collector.yaml`:

```yaml collector.yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 127.0.0.1:4317
exporters:
  otlp_http:
    endpoint: ${env:LEADER0_URL}
    headers:
      authorization: Bearer ${env:LEADER0_KEY}
service:
  telemetry:
    metrics:
      level: none
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [otlp_http]
    logs:
      receivers: [otlp]
      exporters: [otlp_http]
```

An SDK that speaks gRPC, here Python's, is pointed at the Collector (`app.py`):

```python app.py
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint="http://127.0.0.1:4317", insecure=True)))
trace.set_tracer_provider(provider)

with trace.get_tracer("app").start_as_current_span("chat") as span:
    span.set_attributes(
        {
            "gen_ai.conversation.id": "collector-demo",
            "gen_ai.operation.name": "chat",
            "gen_ai.request.model": "gpt-4o-mini",
            "gen_ai.input.messages": '[{"role":"user","parts":[{"type":"text","content":"What is the capital of France? (leader0 config suite)"}]}]',
            "gen_ai.output.messages": '[{"role":"assistant","parts":[{"type":"text","content":"Paris is the capital of France."}]}]',
            "gen_ai.usage.input_tokens": 13,
            "gen_ai.usage.output_tokens": 7,
        }
    )
provider.shutdown()
```

```sh
otelcol --config collector.yaml &
sleep 2
python app.py
# the Collector sends what it holds when it is stopped
kill $!
wait $!
```

## agentgateway

<!-- tool: agentgateway -->

Point its tracing at the gateway's address (`host:port`) with `protocol: http`; its default is
gRPC. The two `attributes` put the prompt and reply on each span (they are off by default).
Tested with the `agentgateway` 1.8.1 release.

`config.yaml` (the model's address and key are yours):

```yaml config.yaml
config:
  # (the test's host has no IPv6, and runs these ports on loopback)
  enableIpv6: false
  adminAddr: 127.0.0.1:15000
  statsAddr: 127.0.0.1:15020
  readinessAddr: 127.0.0.1:15021
frontendPolicies:
  tracing:
    host: $OTLP_HOST
    protocol: http
    randomSampling: true
    attributes:
      gen_ai.input.messages: llm.prompt
      gen_ai.output.messages: llm.completion.map(c, {"role":"assistant","content":c})
    policies:
      backendAuth:
        key: $LEADER0_KEY
llm:
  port: 4001
  models:
    - name: "*"
      provider: openAI
      params:
        apiKey: $OPENAI_API_KEY
        baseUrl: $OPENAI_BASE_URL
```

```sh
export OTLP_HOST="${LEADER0_URL#*://}"
export OPENAI_BASE_URL="${OPENAI_BASE_URL:-https://api.openai.com/v1}"
agentgateway -f config.yaml &
curl -sSf --retry 60 --retry-delay 1 --retry-connrefused http://127.0.0.1:4001/v1/chat/completions -H 'content-type: application/json' \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"What is the capital of France? (leader0 config suite)"}]}'
# it sends what it holds when it is stopped
kill $!
wait $!
```

The test's gateway speaks `http`; an `https` one also needs a `backendTLS` policy beside
`backendAuth` (not tested here).

## Agent Router (was Envoy AI Gateway)

<!-- tool: agent-router nightly -->

`aigw run` takes the standard OTLP variables. Its logs and metrics exporters are turned off:
it logs over gRPC only, and the gateway takes no metrics. Its spans follow OpenInference: the
model and the token counts arrive as fields, the prompt and reply as attributes
(`llm.input_messages.*`, `llm.output_messages.*`), not message fields. Tested with the `aigw` 1.3.0 release, which downloads its Envoy on the first run
(so CI runs it by hand, not on each pull request).

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer $LEADER0_KEY"
export OTEL_LOGS_EXPORTER=none OTEL_METRICS_EXPORTER=none
aigw run &
# (ready once Envoy is up)
curl -sSf --retry 120 --retry-delay 1 --retry-connrefused http://127.0.0.1:1975/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"What is the capital of France? (leader0 config suite)"}]}'
# the spans are exported in batches: give the last one its 5 seconds, then stop it
sleep 8
kill $!
wait $!
```

## Bifrost

<!-- tool: bifrost -->

Bifrost's `otel` plugin, with `protocol: http` and the whole traces URL. `genai_extension`
spans carry the GenAI conventions, so the model, the token counts and both messages arrive as
fields. Tested with the `bifrost-http` 2.9.2 release.

`config.json` (virtual keys are turned off only to keep the example short):

```json config.json
{
  "$schema": "https://www.getbifrost.ai/schema",
  "client": {"enforce_auth_on_inference": false},
  "providers": {
    "openai": {
      "keys": [{"name": "openai", "value": "env.OPENAI_API_KEY", "models": ["*"], "weight": 1}],
      "network_config": {"base_url": "https://api.openai.com", "allow_private_network": true}
    }
  },
  "plugins": [
    {
      "name": "otel",
      "enabled": true,
      "config": {
        "collector_url": "env.OTLP_TRACES_URL",
        "protocol": "http",
        "trace_type": "genai_extension",
        "headers": {"Authorization": "env.OTLP_AUTHORIZATION"}
      }
    }
  ]
}
```

```sh
export OTLP_TRACES_URL="$LEADER0_URL/v1/traces"
export OTLP_AUTHORIZATION="Bearer $LEADER0_KEY"
mkdir app
# (the model's address: OpenAI's, unless OPENAI_BASE_URL names another)
export OPENAI_BASE_URL="${OPENAI_BASE_URL:-https://api.openai.com/v1}"
sed "s|https://api.openai.com|${OPENAI_BASE_URL%/v1}|" config.json > app/config.json
bifrost-http -app-dir app -host 127.0.0.1 -port 8090 &
curl -sSf --retry 60 --retry-delay 1 --retry-connrefused http://127.0.0.1:8090/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"openai/gpt-4o-mini","messages":[{"role":"user","content":"What is the capital of France? (leader0 config suite)"}]}'
sleep 2
kill $!
wait $!
```

## LiveKit Agents

<!-- tool: livekit -->

Give LiveKit's telemetry a tracer provider with an OTLP/HTTP exporter. Two arguments matter:
`metadata={"session.id": ...}` files the session's spans in one stream, and `allow_pii=True`
lets the messages leave for an endpoint that is not LiveKit Cloud. The `llm_request` span then
carries both messages and the token counts as fields.

```console
pip install livekit-agents==1.9.6 livekit-plugins-openai==1.9.6
```

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$LEADER0_KEY"
python app.py
```

```python app.py
import asyncio

from livekit.agents import Agent, AgentSession
from livekit.agents.telemetry import set_tracer_provider
from livekit.plugins import openai
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
set_tracer_provider(provider, metadata={"session.id": "livekit-demo"}, allow_pii=True)


async def main():
    async with openai.LLM(model="gpt-4o-mini") as llm, AgentSession(llm=llm) as session:
        await session.start(Agent(instructions="Answer in one sentence."))
        await session.run(user_input="What is the capital of France? (leader0 config suite)")
    provider.force_flush()


asyncio.run(main())
```

## Pipecat

<!-- tool: pipecat -->

`setup_tracing` with an OTLP/HTTP exporter, and `enable_tracing=True` on the worker. The model
call's span carries the token counts as fields and the prompt and reply as the attributes
`input` and `output`. Pipecat names its conversation `conversation.id`, which the gateway does
not file by: the spans are in their traces' streams.

```console
pip install "pipecat-ai[openai,tracing]==1.19.0" opentelemetry-exporter-otlp-proto-http==1.46.2
```

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$LEADER0_KEY"
python app.py
```

```python app.py
import asyncio
import os

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from pipecat.frames.frames import EndFrame, LLMContextFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.utils.tracing.setup import setup_tracing
from pipecat.workers.runner import WorkerRunner

setup_tracing(service_name="app", exporter=OTLPSpanExporter())


async def main():
    llm = OpenAILLMService(api_key=os.environ["OPENAI_API_KEY"], base_url=os.environ.get("OPENAI_BASE_URL"),
                           settings=OpenAILLMService.Settings(model="gpt-4o-mini"))
    task = PipelineWorker(Pipeline([llm]), enable_tracing=True, enable_turn_tracking=True, conversation_id="pipecat-demo")
    context = LLMContext([{"role": "user", "content": "What is the capital of France? (leader0 config suite)"}])
    await task.queue_frames([LLMContextFrame(context), EndFrame()])
    runner = WorkerRunner()
    await runner.add_workers(task)
    await runner.run()
    from opentelemetry import trace

    trace.get_tracer_provider().force_flush()


asyncio.run(main())
```

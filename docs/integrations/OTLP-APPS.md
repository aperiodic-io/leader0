# Send traces to Leader0 from agent apps that speak OTLP

As in [OTLP](OTLP.md): each section is run in CI as printed, at the version it names, against
`leader0-gateway-community dev`, and what the tool sent is read back. `LEADER0_URL` is the
gateway's HTTP door and `LEADER0_KEY` a token that writes your prefix.

## Codex CLI

<!-- tool: codex -->

The `[otel]` section of `~/.codex/config.toml`: log events to `/v1/logs`, spans to
`/v1/traces`, each URL given whole. TOML reads no variables, so the lines below write the key
into the file. If your `config.toml` already has an `[otel]` table (as after running these
lines once), edit it instead: TOML refuses a second one, and Codex then reads none of the file.

Records are filed by trace: Codex names its conversation `conversation.id`, which the gateway
does not file by. The log events Codex sends outside a span carry no trace id, so they are in
its service's stream, `<prefix>/services/codex_exec` for `codex exec`: `codex.sse_event` (with
the token counts) and `codex.turn_ttft`. The model's reply is not in what arrives.

```console
npm install -g @openai/codex@0.179.0
```

```sh
mkdir -p ~/.codex
cat >> ~/.codex/config.toml <<TOML
[otel]
log_user_prompt = true
exporter = { otlp-http = { endpoint = "$LEADER0_URL/v1/logs", protocol = "binary", headers = { "Authorization" = "Bearer $LEADER0_KEY" } } }
trace_exporter = { otlp-http = { endpoint = "$LEADER0_URL/v1/traces", protocol = "binary", headers = { "Authorization" = "Bearer $LEADER0_KEY" } } }
metrics_exporter = "none"
TOML
codex exec --skip-git-repo-check "What is the capital of France? (leader0 config suite)" </dev/null
```

## Gemini CLI

<!-- tool: gemini -->

Gemini CLI's telemetry variables. Set the protocol: its default is gRPC. Its events carry
`session.id`, so a session is one stream, `<prefix>/<session id>`, with the prompts, the
replies and the token counts (`GEMINI_TELEMETRY_LOG_PROMPTS=false` leaves the prompts out).
It also sends metrics, which the gateway does not take, and prints an export error for them;
it has no setting to send the rest without them.

```console
npm install -g @google/gemini-cli@0.74.1
```

```sh
export GEMINI_TELEMETRY_ENABLED=true
export GEMINI_TELEMETRY_TARGET=local
export GEMINI_TELEMETRY_OTLP_ENDPOINT="$LEADER0_URL"
export GEMINI_TELEMETRY_OTLP_PROTOCOL=http
export GEMINI_TELEMETRY_OTLP_HEADERS="Authorization=Bearer $LEADER0_KEY"
export GEMINI_TELEMETRY_TRACES_ENABLED=true
gemini -m gemini-3.5-flash -p "What is the capital of France? (leader0 config suite)" </dev/null
```

## n8n

<!-- tool: n8n nightly -->

n8n 2.50.18 (Node.js 24; run by hand in CI, it is slow to install), with its OpenTelemetry variables. Each execution is a trace: a span for
the workflow and one a node, with their names, ids and status, not the data that flowed through
them. Executions started by hand in the editor are not traced unless
`N8N_OTEL_TRACES_PRODUCTION_ONLY=false`. The workflow below is a webhook and one step.

```json workflow.json
{"id": "configsuite000001", "name": "config-suite", "active": false, "settings": {},
 "nodes": [
  {"id": "a1", "name": "Ask", "type": "n8n-nodes-base.webhook", "typeVersion": 2, "position": [0, 0], "webhookId": "cfg-suite",
   "parameters": {"httpMethod": "POST", "path": "config-suite", "responseMode": "lastNode"}},
  {"id": "a2", "name": "Capital", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [200, 0],
   "parameters": {"assignments": {"assignments": [{"id": "x", "name": "answer", "type": "string", "value": "Paris"}]}}}],
 "connections": {"Ask": {"main": [[{"node": "Capital", "type": "main", "index": 0}]]}}}
```

```sh
export N8N_OTEL_ENABLED=true
export N8N_OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export N8N_OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer $LEADER0_KEY"

n8n import:workflow --input=workflow.json
n8n publish:workflow --id=configsuite000001
n8n start > n8n.log 2>&1 &
n8n_pid=$!
trap 'kill $n8n_pid 2>/dev/null || true' EXIT
for i in $(seq 120); do curl -sf -X POST http://127.0.0.1:5678/webhook/config-suite && break; sleep 1; done
sleep 8   # spans are sent in batches
```

## Apache Airflow

<!-- tool: airflow -->

Airflow 3.4.1's own traces: a span for each DAG run and task instance, in one trace a run.
Name the exporter: the default, `otlp`, is gRPC, whatever `OTEL_EXPORTER_OTLP_PROTOCOL` says.
The DAG and the `airflow dags test` run below are what CI runs; a deployment sets the same
variables for its scheduler and workers.

```console
pip install apache-airflow==3.4.1 "apache-airflow-core[otel]==3.4.1"
```

```python dags/capital.py
from airflow.sdk import dag, task


@dag
def capital():
    @task
    def answer():
        return "Paris"

    answer()


capital()
```

```sh
export AIRFLOW__TRACES__OTEL_ON=True
export OTEL_TRACES_EXPORTER=otlp_proto_http
export OTEL_EXPORTER_OTLP_ENDPOINT="$LEADER0_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$LEADER0_KEY"

airflow db migrate > migrate.log
airflow dags test capital
```

#!/usr/bin/env python3
"""What the traces export stores of agent traces, against what was sent.

A corpus of bench/session/fetch_traces.py ([u32 session][u32 len][body], little endian; a body a
model call's request) is sent as OpenTelemetry GenAI spans through the real gateway's
`POST /v1/traces` (OTLP/HTTP protobuf) to a node that exports them as an `otel_traces` table, then
the bytes on the store (the spans and messages tables' Parquet, Delta logs and checkpoints) are
measured against the uncompressed OTLP request bodies, protobuf the baseline and JSON beside it.

  python3 bench/traces-export/run.py <corpora dir> <out.jsonl> [corpus=swe-full...]
      needs opentelemetry-proto (opentelemetry-exporter-otlp-proto-http) and release builds:
      cargo build --release -p leader0-node-agents -p leader0-gateway-community

A span a model call, a conversation a session (`gen_ai.conversation.id`), as GenAI
instrumentations send them: its input the conversation so far (`gen_ai.input.messages`), its
output the reply (the next call's new message), the tools it was offered
(`gen_ai.tool.definitions`). Requests of up to 32 spans, a session's in order, sessions one after
another.
"""
import hashlib, json, os, shutil, socket, struct, subprocess, sys, tempfile, time, urllib.error, urllib.request

from google.protobuf import json_format
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.trace.v1 import trace_pb2

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BIN = os.path.join(ROOT, "target", "release")
CORPORA = ["swe-full"]
BATCH = 32


def events(path):
    with open(path, "rb") as f:
        while h := f.read(8):
            s, n = struct.unpack("<II", h)
            yield s, f.read(n)


def det(*parts, n=8):
    return hashlib.sha256("/".join(map(str, parts)).encode()).digest()[:n]


def kv(k, v):
    a = AnyValue(int_value=v) if isinstance(v, int) else AnyValue(string_value=str(v))
    return KeyValue(key=k, value=a)


def chat_spans(name, bodies):
    """A session's chat bodies as its calls' spans: each body's messages its input, the next
    body's new message its output."""
    t0 = 1_764_000_000_000_000_000
    for k, b in enumerate(bodies):
        msgs = list(b.get("messages", []))
        if b.get("system"):
            msgs = [{"role": "system", "content": b["system"]}] + msgs
        nxt = bodies[k + 1].get("messages", []) if k + 1 < len(bodies) else []
        out = nxt[len(b.get("messages", []))] if len(nxt) > len(b.get("messages", [])) else None
        s = b["_session"]
        attrs = {
            "gen_ai.conversation.id": f"{name}-{s}",
            "gen_ai.operation.name": "chat",
            "gen_ai.request.model": b.get("model", ""),
            "gen_ai.input.messages": json.dumps(msgs, separators=(",", ":"), ensure_ascii=False),
            "gen_ai.output.messages": json.dumps([out] if out else [], separators=(",", ":"), ensure_ascii=False),
        }
        if b.get("tools"):
            attrs["gen_ai.tool.definitions"] = json.dumps(b["tools"], separators=(",", ":"), ensure_ascii=False)
        start = t0 + s * 3_600_000_000_000 + k * 3_000_000_000
        yield trace_pb2.Span(
            trace_id=det("trace", name, s, n=16), span_id=det("span", name, s, k), name="chat",
            kind=trace_pb2.Span.SPAN_KIND_CLIENT, start_time_unix_nano=start,
            end_time_unix_nano=start + 2_000_000_000, attributes=[kv(a, v) for a, v in attrs.items()],
        )


def spans(name, path):
    session, bodies = None, []
    for s, body in events(path):
        if s != session and bodies:
            yield from chat_spans(name, bodies)
            bodies = []
        session = s
        b = json.loads(body)
        b["_session"] = s
        bodies.append(b)
    yield from chat_spans(name, bodies)


def requests(name, path):
    batch = []
    for sp in spans(name, path):
        batch.append(sp)
        if len(batch) == BATCH:
            yield batch
            batch = []
    if batch:
        yield batch


def request(service, batch):
    r = ExportTraceServiceRequest()
    rs = r.resource_spans.add()
    rs.resource.attributes.append(kv("service.name", service))
    rs.scope_spans.add().spans.extend(batch)
    return r


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port, proc, what):
    for _ in range(600):
        if proc.poll() is not None:
            sys.exit(f"{what} exited")
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            return
        except OSError:
            time.sleep(0.1)
    sys.exit(f"{what} does not listen")


def metric(port, name):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as r:
        for line in r.read().decode().splitlines():
            if line.startswith(name + " "):
                return float(line.split()[1])
    return 0.0


def post(port, body):
    while True:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/traces", data=body, method="POST", headers={
            "Content-Type": "application/x-protobuf", "Authorization": "Bearer tok-bench"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                answer = r.read()
                assert not answer, f"spans refused: {answer!r}"
                return
        except urllib.error.HTTPError as e:
            if e.code not in (429, 503):
                raise
            time.sleep(0.5)


def sizes(table):
    out = {"spans": 0, "messages": 0, "log": 0, "checkpoints": 0, "files": 0}
    for d, _, fs in os.walk(table):
        for f in fs:
            p, n = os.path.join(d, f), os.path.getsize(os.path.join(d, f))
            if "/_delta_log" in p:
                out["checkpoints" if "checkpoint" in f else "log"] += n
            else:
                out["spans" if "/spans/" in p else "messages"] += n
                out["files"] += 1
    out["store"] = out["spans"] + out["messages"] + out["log"] + out["checkpoints"]
    return out


def run(name, path):
    tmp = tempfile.mkdtemp(prefix=f"traces-export-{name}-")
    node_port, metrics, http = free_port(), free_port(), free_port()
    subprocess.run([os.path.join(BIN, "leader0-node-single-agents"), "init", "--nodes", "1", "--base-port", str(node_port),
                    "--segment-mb", "64", "--dir", tmp], check=True, capture_output=True)
    cfg_path = os.path.join(tmp, "node-0.json")
    cfg = json.load(open(cfg_path))
    table = os.path.join(tmp, "table")
    cfg["listen_metrics"] = f"127.0.0.1:{metrics}"
    cfg["export"] = {"url": f"file://{table}", "kind": "otel_traces", "interval_ms": 1000,
                     "max_delay_ms": 5000, "compact_grace_ms": 0}
    cfg["streams"]["bench/*"] = {"export": True, "extents": True, "retention_ms": 86_400_000}
    json.dump(cfg, open(cfg_path, "w"))
    logs = open(os.path.join(tmp, "log"), "w")
    node = subprocess.Popen([os.path.join(BIN, "leader0-node-single-agents"), "serve", "--config", cfg_path], stdout=logs, stderr=logs)
    wait_port(node_port, node, "the node")
    gw_cfg = os.path.join(tmp, "gateway.json")
    json.dump({"listen_http": f"127.0.0.1:{http}", "nodes": ["tcp://" + cfg["listen_tcp"]], "node_token": cfg["token"],
               "tokens": [{"token": "tok-bench", "prefixes": ["bench/"]}]}, open(gw_cfg, "w"))
    gw = subprocess.Popen([os.path.join(BIN, "leader0-gateway-community"), "--config", gw_cfg], stdout=logs, stderr=logs)
    wait_port(http, gw, "the gateway")
    try:
        n = pb = js = 0
        t = time.time()
        for batch in requests(name, path):
            r = request(name, batch)
            body = r.SerializeToString()
            pb += len(body)
            js += len(json_format.MessageToJson(r, indent=None).encode())
            n += len(batch)
            post(http, body)
        sent = time.time() - t
        # (every span exported, then compaction settled: no compaction for 10 passes)
        while metric(metrics, "leader0_export_rows_total") < n:
            time.sleep(1)
        last, still = -1, 0
        while still < 10:
            c = metric(metrics, "leader0_export_compactions_total")
            still = still + 1 if c == last else 0
            last = c
            time.sleep(1)
        s = sizes(table)
        s.update(corpus=name, spans_sent=n, otlp_protobuf=pb, otlp_json=js, send_s=round(sent, 1),
                 compactions=last, checkpoints_written=metric(metrics, "leader0_export_checkpoints_total"),
                 vs_protobuf=round(pb / s["store"], 1), vs_json=round(js / s["store"], 1))
        return s
    finally:
        gw.terminate()
        node.terminate()
        gw.wait()
        node.wait()
        if not os.environ.get("KEEP"):
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    corpora, out = sys.argv[1], sys.argv[2]
    for name in sys.argv[3:] or CORPORA:
        r = run(name, os.path.join(corpora, name + ".bin"))
        print(json.dumps(r), flush=True)
        with open(out, "a") as f:
            f.write(json.dumps(r) + "\n")

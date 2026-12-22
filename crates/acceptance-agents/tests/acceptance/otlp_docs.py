"""docs/OTLP.md's examples, run as printed against the door (features/traces-export.feature): its
shell block, then each Python block with the environment that left. Only the model is a stand-in:
`OPENAI_BASE_URL` points at a server here that answers one chat completion. Then a log record of no
conversation and no trace, of service `codex_cli_rs` as Codex CLI sends them, through the SDK.

Arguments: the page, the door's URL, the tenant's token. Exits non-zero if a block fails.
"""
import http.server
import json
import os
import re
import subprocess
import sys
import threading

page, url, token = sys.argv[1:4]

LOG = """
from opentelemetry._logs import LogRecord
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource

provider = LoggerProvider(resource=Resource.create({"service.name": "codex_cli_rs"}))
provider.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
provider.get_logger("codex").emit(LogRecord(event_name="codex.user_prompt", body="of no id"))
provider.shutdown()
"""


class Model(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length", 0)))
        message = {"role": "assistant", "content": "hi"}
        body = json.dumps(
            {
                "id": "c1",
                "object": "chat.completion",
                "created": 1,
                "model": "gpt-5",
                "choices": [{"index": 0, "finish_reason": "stop", "message": message}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18},
            }
        ).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


model = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Model)
threading.Thread(target=model.serve_forever, daemon=True).start()

blocks = re.findall(r"^```(sh|python)\n(.*?)^```$", open(page).read(), re.M | re.S)
shell = "".join(code for lang, code in blocks if lang == "sh")
scripts = [code for lang, code in blocks if lang == "python"]
assert shell and len(scripts) == 2, "the page's examples"
env = dict(
    os.environ,
    LEADER0_URL=url,
    LEADER0_KEY=token,
    OPENAI_BASE_URL=f"http://127.0.0.1:{model.server_port}/v1",
    OPENAI_API_KEY="unused",
    NO_PROXY="127.0.0.1",
    no_proxy="127.0.0.1",
)
out = subprocess.run(["sh", "-ec", shell + "env -0"], env=env, capture_output=True, check=True)
env = dict(v.split("=", 1) for v in out.stdout.decode().split("\0") if v)
for code in scripts + [LOG]:
    subprocess.run([sys.executable, "-c", code], env=env, check=True, timeout=120)

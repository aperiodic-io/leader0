"""A model on loopback for the suite's tools to call: OpenAI's chat completions and responses,
both streamed or not. It answers `checks.REPLY` and counts `checks.TOKENS`."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import checks


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, body, kind="application/json"):
        self.send_response(200)
        self.send_header("content-type", kind)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def sse(self, events):
        out = "".join((f"event: {e['type']}\n" if "type" in e else "") + f"data: {json.dumps(e)}\n\n" for e in events)
        self.send((out + "data: [DONE]\n\n").encode(), "text/event-stream")

    def do_GET(self):
        self.send(json.dumps({"object": "list", "data": [{"id": checks.MODEL, "object": "model"}]}).encode())

    def do_POST(self):
        ask = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        i, o = checks.TOKENS
        if "enerateContent" in self.path:  # (Gemini's, streamed or not)
            got = {
                "candidates": [{"content": {"role": "model", "parts": [{"text": checks.REPLY}]}, "finishReason": "STOP", "index": 0}],
                "usageMetadata": {"promptTokenCount": i, "candidatesTokenCount": o, "totalTokenCount": i + o},
            }
            if "streamGenerateContent" in self.path:
                return self.send(f"data: {json.dumps(got)}\n\n".encode(), "text/event-stream")
            return self.send(json.dumps(got).encode())
        if self.path.endswith("/responses"):
            item = {
                "type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": checks.REPLY, "annotations": []}],
            }
            usage = {"input_tokens": i, "output_tokens": o, "total_tokens": i + o}
            resp = {
                "id": "resp_1", "object": "response", "created_at": 1, "status": "completed",
                "model": ask.get("model", checks.MODEL), "output": [item], "usage": usage,
                "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
            }
            if not ask.get("stream"):
                return self.send(json.dumps(resp).encode())
            return self.sse([
                {"type": "response.created", "response": {**resp, "status": "in_progress", "output": []}},
                {"type": "response.output_item.added", "output_index": 0, "item": {**item, "content": []}},
                {"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": checks.REPLY},
                {"type": "response.output_item.done", "output_index": 0, "item": item},
                {"type": "response.completed", "response": resp},
            ])
        base = {"id": "chatcmpl-1", "created": 1, "model": ask.get("model", checks.MODEL)}
        usage = {"prompt_tokens": i, "completion_tokens": o, "total_tokens": i + o}
        if not ask.get("stream"):
            choice = {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": checks.REPLY}}
            return self.send(json.dumps({**base, "object": "chat.completion", "choices": [choice], "usage": usage}).encode())
        chunk = {**base, "object": "chat.completion.chunk"}
        self.sse([
            {**chunk, "choices": [{"index": 0, "delta": {"role": "assistant", "content": checks.REPLY}}]},
            {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}], "usage": usage},
        ])


def serve():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def environment(server):
    """The variables the model SDKs read, naming `server`."""
    at = f"http://127.0.0.1:{server.server_address[1]}"
    return {
        "FAKE_MODEL_URL": at,
        "OPENAI_API_KEY": "sk-test",
        "OPENAI_BASE_URL": f"{at}/v1",
        "OPENAI_API_BASE": f"{at}/v1",
    }

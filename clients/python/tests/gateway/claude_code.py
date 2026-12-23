#!/usr/bin/env python3
"""Claude Code for a test of an Agent SDK's session store, with no network and no model: as the
SDK's `cli_path`, it speaks the CLI's stream-json protocol as far as a session goes. It answers a
turn with how many entries its transcript holds and the turn (`heard 3: plan`), and mirrors each
entry to the SDK as the CLI does, a user's as it comes. `--resume=<id>` reads the transcript the
SDK put in CLAUDE_CONFIG_DIR. A turn "hold: ..." waits, its user's entry mirrored, until the file
LEADER0_HOLD names is there."""

import json
import os
import re
import sys
import time
import uuid
from pathlib import Path

if "-v" in sys.argv or "--version" in sys.argv:
    sys.exit(print("2.1.300 (Claude Code)"))


def say(**v):
    print(json.dumps(v), flush=True)


def keep(kind, content):
    message = {"role": kind, "content": content}
    entry = {"type": kind, "uuid": str(uuid.uuid4()), "parentUuid": transcript[-1]["uuid"] if transcript else None}
    entry |= {"sessionId": session, "cwd": os.getcwd(), "isSidechain": False, "message": message}
    entry["timestamp"] = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
    transcript.append(entry)
    say(type="transcript_mirror", filePath=str(file), entries=[entry])


projects = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude") / "projects"
session = next((a.split("=", 1)[1] for a in sys.argv if a.startswith("--resume=")), None)
transcript = []
if session:
    (file,) = projects.glob(f"*/{session}.jsonl")
    transcript = [json.loads(line) for line in file.read_text().splitlines()]
else:
    session = str(uuid.uuid4())
    file = projects / re.sub("[^a-zA-Z0-9]", "-", os.path.realpath(os.getcwd())) / f"{session}.jsonl"

for line in sys.stdin:
    asked = json.loads(line)
    if asked["type"] == "control_request":
        done = {"subtype": "success", "request_id": asked["request_id"], "response": {}}
        say(type="control_response", response=done)
    if asked["type"] != "user":
        continue
    turn = asked["message"]["content"]
    keep("user", turn)
    while turn.startswith("hold") and not os.path.exists(os.environ["LEADER0_HOLD"]):
        time.sleep(0.05)
    text = [{"type": "text", "text": f"heard {len(transcript)}: {turn}"}]
    keep("assistant", text)
    message = {"role": "assistant", "model": "none", "content": text}
    say(type="assistant", session_id=session, parent_tool_use_id=None, message=message)
    took = {"duration_ms": 1, "duration_api_ms": 1, "num_turns": 1, "is_error": False}
    say(type="result", subtype="success", session_id=session, **took)

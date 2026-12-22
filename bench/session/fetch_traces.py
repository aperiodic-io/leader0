#!/usr/bin/env python3
"""Real agent traces for the benches here (extents.sh, ../traces-export): the first 300 runs of nebius/SWE-agent-trajectories (shard 0 at
68195a1, CC-BY-4.0), as one Anthropic-shaped request body per model turn.

  python3 fetch_traces.py <out_dir>     # needs pyarrow; writes swe-full.bin and swe-mask.bin

swe-full: every request repeats the whole history. swe-mask: tool outputs older than five turns
are replaced by a line, as SWE-agent's history processor sends them. Format: [u32 session]
[u32 len][body], little endian. The data is not redistributed here.
"""
import json, struct, sys, urllib.request, os
import pyarrow.parquet as pq

URL = "https://huggingface.co/datasets/nebius/SWE-agent-trajectories/resolve/68195a1/data/train-00000-of-00012.parquet"
out = sys.argv[1]
os.makedirs(out, exist_ok=True)
src = os.path.join(out, "train-00000-of-00012.parquet")
if not os.path.exists(src):
    urllib.request.urlretrieve(URL, src)
rows = pq.ParquetFile(src).read_row_group(0).slice(0, 300).to_pylist()
full, mask = open(os.path.join(out, "swe-full.bin"), "wb"), open(os.path.join(out, "swe-mask.bin"), "wb")
n = logical = 0
for s, row in enumerate(rows):
    system, msgs = "", []
    for t in row["trajectory"]:
        if t["role"] == "system":
            system = t["system_prompt"] or t["text"] or ""
            continue
        if t["role"] == "ai" and msgs:
            for f, keep in ((full, None), (mask, 5)):
                ms = []
                users = [i for i, m in enumerate(msgs) if m["role"] == "user"]
                old = set(users[1:-keep]) if keep else set()  # the first user turn is the issue
                for i, m in enumerate(msgs):
                    ms.append({"role": "user", "content": "Old output omitted"} if i in old else m)
                body = json.dumps({"model": row["model_name"], "max_tokens": 4096, "system": system, "messages": ms}).encode()
                f.write(struct.pack("<II", s, len(body)) + body)
                if keep is None:
                    n, logical = n + 1, logical + len(body)
        msgs.append({"role": "assistant" if t["role"] == "ai" else "user", "content": t["text"] or ""})
print(json.dumps({"sessions": len(rows), "requests": n, "full_bytes": logical}))

#!/usr/bin/env python3
"""bench/agentflow/scripts/summary.py <results.jsonl>... : the runs as markdown tables."""
import json, sys

rows = [json.loads(l) for p in sys.argv[1:] for l in open(p)]
def name(d):
    b = d["backend"]
    if b == "postgres" and "sync" in d["label"]:
        return "PostgreSQL + sync standby"
    return {"postgres": "PostgreSQL", "leader0": "Leader0"}[b] + (" (hot 4 GiB)" if "hot4g" in d["label"] else "")
def stored(d):
    st = d["storage"]
    return st["database_bytes"] if "database_bytes" in st else sum(x[1] for x in st["stored_by_node"] if x) / 3
def q(d, k, p="p50_ms"):
    return d["stats"]["latency"][k][p]

print("| Run | Backend | Agents | Wall s | Agents/s | Events/s | Backend CPU µs/event | Backend cores | Client cores | Peak PSS GB | Stored GB/copy | Disk written GB | Errors |")
print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
for d in rows:
    s, r, t = d["stats"], d["resources"], d["throughput"]
    print(f"| {d['label']} | {name(d)} | {s['agents']:,} | {d['elapsed_s']:.0f} | {t['agents_per_s']:,.0f} | {t['events_per_s']:,.0f} | "
          f"{r['backend_cpu_us_per_event']:.0f} | {r['backend_cores_busy']:.2f} | {r['client_cpu_s']/d['elapsed_s']:.2f} | "
          f"{r['backend_peak_pss_bytes']/1e9:.2f} | {stored(d)/1e9:.2f} | {r['disk_written_bytes']/1e9:.1f} | {s['errors']:,} |")
print()
print("| Run | Backend | Append p50 / p99 ms | Dispatch p50 / p99 ms | Stage handoff p50 / p99 ms | Live viewer p50 / p99 ms | Workflow p50 s | Peak live agents |")
print("|---|---|---:|---:|---:|---:|---:|---:|")
for d in rows:
    w = d["stats"]["latency"]["watch"]
    watch = f"{w['p50_ms']:.1f} / {w['p99_ms']:.1f}" if w["n"] else "–"
    print(f"| {d['label']} | {name(d)} | {q(d,'append'):.2f} / {q(d,'append','p99_ms'):.1f} | {q(d,'dispatch'):.1f} / {q(d,'dispatch','p99_ms'):.1f} | "
          f"{q(d,'handoff'):.1f} / {q(d,'handoff','p99_ms'):.1f} | {watch} | {q(d,'workflow')/1000:.1f} | {d['peak_live_agents']:,} |")

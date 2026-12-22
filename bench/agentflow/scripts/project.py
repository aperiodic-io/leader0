#!/usr/bin/env python3
"""bench/agentflow/scripts/project.py <results.jsonl> : what running N agents a day costs on each backend,
from the measured CPU, storage and disk writes per agent. Prints markdown tables.

Prices: AWS us-east-1 on-demand list prices (Graviton), as published in 2025; they move, the ratios
less so. Every assumption is a constant below.
"""
import json
import sys

HOURS = 730  # a month
# $ per vCPU-hour
EC2_VCPU_H = 0.0408        # m7g.xlarge $0.1632 / 4 vCPU (self-managed Leader0, self-managed PostgreSQL)
RDS_VCPU_H = 0.1195        # db.r7g.2xlarge ~$0.956 / 8 vCPU (RDS for PostgreSQL, single-AZ)
# $ per GB-month
EBS_GB = 0.08              # gp3
RDS_GB = 0.115             # RDS gp3 storage, per copy
# capacity planning
PEAK = 2.0                 # peak hour / average hour
UTIL = 0.6                 # target CPU utilisation at peak
RETENTION_DAYS = 30        # transcripts kept
MIN_VCPU = 2               # per node / instance


def load(path):
    runs = {}
    for line in open(path):
        d = json.loads(line)
        runs[(d["label"], d["backend"])] = d
    return runs


def per_agent(d):
    s, r, st = d["stats"], d["resources"], d["storage"]
    agents = s["agents"]
    if d["backend"] == "postgres":
        stored = st["database_bytes"] / agents  # one copy (a standby holds another)
        copies = 2 if "sync" in d["label"] else 1
    else:
        stored = sum(x[1] for x in st["stored_by_node"] if x) / 3 / agents  # one node's copy
        copies = 3
    return {
        "cpu_ms": r["backend_cpu_ms_per_agent"],
        "stored": stored,
        "copies": copies,
        "written": r["disk_written_bytes"] / agents,
        "llm": s["llm"]["dollars"] / agents,
        "events": s["events"] / agents,
    }


S3_GB = 0.023              # S3 Standard, one copy (11 nines by itself)
HOT_DAYS = 1               # tiered rows: transcripts older than this live in S3


def cost(p, agents_day, flavour, tiered=False):
    rate = agents_day / 86400
    vcpu = max(p["cpu_ms"] / 1000 * rate * PEAK / UTIL, MIN_VCPU * p["copies"])
    per_day = p["stored"] * agents_day / 1e9  # GB of one copy a day
    if tiered:
        hot, cold = per_day * HOT_DAYS * p["copies"], per_day * (RETENTION_DAYS - HOT_DAYS)
    else:
        hot, cold = per_day * RETENTION_DAYS * p["copies"], 0.0
    gb = hot + cold
    if flavour == "rds":
        compute = vcpu * RDS_VCPU_H * HOURS
        storage = hot * RDS_GB + cold * S3_GB
    else:
        compute = vcpu * EC2_VCPU_H * HOURS
        storage = hot * EBS_GB + cold * S3_GB
    write_mb_s = p["written"] * rate * PEAK / 1e6
    return vcpu, gb, compute, storage, write_mb_s


def main():
    runs = load(sys.argv[1])
    print("| Run | Backend | CPU ms/agent | Events/agent | Stored KB/agent (1 copy) | Copies | Disk written KB/agent | LLM $/agent |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    profiles = {}
    for (label, backend), d in sorted(runs.items()):
        p = per_agent(d)
        profiles[(label, backend)] = p
        print(f"| {label} | {backend} | {p['cpu_ms']:.2f} | {p['events']:.1f} | {p['stored']/1e3:.1f} | {p['copies']} | "
              f"{p['written']/1e3:.1f} | {p['llm']:.4f} |")
    print()

    def mix(cpu_run, store_run):
        # CPU at a production load (the live runs: a cluster is sized for its peak and runs below
        # it), storage and disk writes from 300k agents
        if cpu_run not in profiles or store_run not in profiles:
            return None
        p = dict(profiles[store_run])
        p["cpu_ms"] = profiles[cpu_run]["cpu_ms"]
        p["written"] = profiles[cpu_run]["written"]
        return p

    choices = [
        ("PostgreSQL on RDS, synchronous standby (Multi-AZ)", mix(("live-sync", "postgres"), ("scale-sync", "postgres")), "rds", False),
        ("PostgreSQL self-managed, synchronous standby", mix(("live-sync", "postgres"), ("scale-sync", "postgres")), "ec2", False),
        ("PostgreSQL single node, no standby", mix(("live", "postgres"), ("scale", "postgres")), "ec2", False),
        ("Leader0, 3 nodes", mix(("live", "leader0"), ("scale", "leader0")), "ec2", False),
        ("PostgreSQL self-managed + standby, older than a day in S3 (projection)", mix(("live-sync", "postgres"), ("scale-sync", "postgres")), "ec2", True),
        ("Leader0, 3 nodes, older than a day in S3 (projection: the cold tier)", mix(("live", "leader0"), ("scale", "leader0")), "ec2", True),
    ]
    for day in (1e6, 1e7, 1e8):
        print(f"**{day:,.0f} agents a day** ({day/86400:,.0f}/s on average, {RETENTION_DAYS} days of transcripts kept)\n")
        print("| Deployment | vCPU at peak | Stored GB (all copies) | Compute $/mo | Storage $/mo | Infra $/mo | Disk writes MB/s at peak | LLM $/mo | Infra / LLM |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for name, p, flavour, tiered in choices:
            if p is None:
                continue
            vcpu, gb, compute, storage, w = cost(p, day, flavour, tiered)
            llm = p["llm"] * day * 30
            infra = compute + storage
            print(f"| {name} | {vcpu:,.0f} | {gb:,.0f} | {compute:,.0f} | {storage:,.0f} | {infra:,.0f} | {w:,.1f} | {llm:,.0f} | {infra/llm:.2%} |")
        print()


if __name__ == "__main__":
    main()

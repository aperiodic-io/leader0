#!/usr/bin/env python3
"""replace.py BIN STREAMS [files]: seconds for a wiped node of three to hold every stream again."""
import sys, os, shutil, tempfile, time, subprocess, resource
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../scale"))
import run
bind, n = sys.argv[1], int(sys.argv[2])
work = tempfile.mkdtemp(prefix="repl-", dir=None)
def bench(self, steps, *a):
    import subprocess
    o = subprocess.run([f"{self.bin}/leader0-bench","streams","--cluster",f"{self.dir}/cluster.json","--copies","3","--size","100000","--steps",steps,*map(str,a)],check=True,stdout=subprocess.PIPE,text=True,timeout=300).stdout
run.Cluster.bench = bench
c = run.Cluster(bind, 3, work)
cpu = lambda i: sum(map(int, open(f"/proc/{c.procs[i].pid}/stat").read().rsplit(")",1)[1].split()[11:13])) / 100
try:
    for i in range(3): c.start(i)
    t = time.time(); c.bench("load", "--streams", n, "--in-flight", 64); print(f"load {time.time()-t:.1f}s", flush=True)
    time.sleep(5)
    had = c.streams(1)
    if "files" in sys.argv:
        c.kill(2); d = c.data[2]
        print("dir", subprocess.run(["du", "-sm", "--apparent-size", d], capture_output=True, text=True).stdout, sorted(os.listdir(d)))
        r = c.start(2); print(f"plain restart {r:.2f}s"); c.kill(2)
        t = time.time(); shutil.copytree(d, d + ".c"); subprocess.run(["sync"]); print(f"copy of its files {time.time()-t:.2f}s"); shutil.rmtree(d + ".c")
        for f in ("streams.redb",):
            p = os.path.join(d, f)
            if os.path.exists(p): os.remove(p)
        try: print(f"start from its log alone {c.start(2):.2f}s")
        except Exception as e: print("start from log alone:", e, open(f"{work}/n2.log").read()[-600:])
    for round in range(1 if "files" in sys.argv else 2):
        c.kill(2); shutil.rmtree(c.data[2])
        c0, c1 = cpu(0), cpu(1)
        t = time.time(); c.start(2)
        while c.streams(2) < had and time.time() - t < 1200: time.sleep(0.2)
        took = time.time() - t
        print(f"RESULT {n} streams replaced in {took:.1f}s cpu new={cpu(2):.1f}s peers={cpu(0)-c0:.1f},{cpu(1)-c1:.1f}s", flush=True)
        time.sleep(5)
    c.bench("ends", "--streams", n)
finally:
    c.stop(); shutil.rmtree(work, ignore_errors=True)

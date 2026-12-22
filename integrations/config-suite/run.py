#!/usr/bin/env python3
"""The config suite: each tool of the pages in docs/integrations/, run at a pinned version with
the config its section prints, against a fresh `leader0-gateway-community dev`, and what it
sent read back through the gateway (README.md).

    run.py [TOOL...]       # all but the heavy ones by default; LEADER0_GATEWAY_BIN names the gateway
    run.py --nightly       # the heavy ones: the sections marked `<!-- tool: NAME nightly -->`
"""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

import checks
import fake_model

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PAGES = ROOT / "docs" / "integrations"
GATEWAY = os.environ.get("LEADER0_GATEWAY_BIN") or str(ROOT / "target/debug/leader0-gateway-community")
CACHE = Path(os.environ.get("CONFIG_SUITE_CACHE") or Path.home() / ".cache/leader0-config-suite")


NIGHTLY = set()
GLOBAL = set()  # (installed with `npm install -g`: their commands are on the reader's PATH)


def sections():
    """Each `<!-- tool: NAME -->` section of the pages: its `sh` blocks in order, and its files
    (a fence that names one: ```python app.py)."""
    out = {}
    for page in sorted(PAGES.glob("*.md")):
        parts = re.split(r"<!-- tool: ([\w-]+)( nightly)? -->", page.read_text())
        for name, nightly, body in zip(parts[1::3], parts[2::3], parts[3::3]):
            body = re.split(r"^## ", body, flags=re.M)[0]
            sh, files, pins = [], {}, []
            for lang, file, text in re.findall(r"^```(\w+)[ ]?([\w./-]*)\n(.*?)^```$", body, re.M | re.S):
                if file:
                    files[file] = text
                elif lang == "sh":
                    sh.append(text)
                elif lang == "console":  # (how to install: never run, its pins are checked)
                    # (`name[extra]==1.2`'s name is `name`)
                    pins += re.findall(r"([\w@./-]+?)(?:\[[\w,-]*\])?(?:==|@)(\d+\.\d+[\w.-]*)", text)
            assert name not in out, f"two sections of {name}"
            out[name] = ("\n".join(sh), files, pins)
            if re.search(r"^npm install -g ", body, re.M):
                GLOBAL.add(name)
            if nightly:
                NIGHTLY.add(name)
    return out


def locked(tool):
    """What `tool`'s lockfile installs, as `name version` lines."""
    d = HERE / "tools" / tool
    if (d / "requirements.txt").exists():
        return dict(re.findall(r"^([\w.-]+)==([\w.]+)", (d / "requirements.txt").read_text(), re.M))
    if (d / "package-lock.json").exists():
        lock = json.loads((d / "package-lock.json").read_text())["packages"]
        return {k.removeprefix("node_modules/"): v.get("version") for k, v in lock.items() if k}
    return {}


def install(tool):
    """`tool`'s environment, from its files in `tools/`: the directories its commands are found
    in, and its variables. A change to any of those files installs it again."""
    d, at = HERE / "tools" / tool, CACHE / tool
    if not d.is_dir():
        return [], {}
    want = "".join(f"{f.name}\n{f.read_text()}" for f in sorted(d.iterdir()) if f.name != "before.sh")
    stamp = at / "installed"
    fresh = not stamp.exists() or stamp.read_text() != want
    if fresh:
        shutil.rmtree(at, ignore_errors=True)
        at.mkdir(parents=True)
    path, env = [], {}
    if (d / "requirements.txt").exists():
        venv = at / "venv"
        if fresh:
            subprocess.run(["uv", "venv", "-q", str(venv)], check=True)
            lock = str(d / "requirements.txt")
            subprocess.run(["uv", "pip", "sync", "-q", "--require-hashes", "-p", str(venv), lock], check=True)
        path, env = [venv / "bin"], {"VIRTUAL_ENV": str(venv)}
    if (d / "package.json").exists():
        if fresh:
            for f in ("package.json", "package-lock.json"):
                shutil.copy(d / f, at / f)
            npm = ["npm", "ci", "--silent", "--legacy-peer-deps", "--no-audit", "--no-fund"]
            subprocess.run(npm, cwd=at, check=True)
        path, env = [at / "node_modules/.bin"], {"NODE_MODULES": str(at / "node_modules")}
    if (d / "install.sh").exists():  # (a release binary, alone or beside the SDK that calls it)
        if fresh:
            subprocess.run(["sh", str(d / "install.sh"), str(at)], check=True)
        path.append(at)
    stamp.write_text(want)
    return path, env


def shell(script, cwd, env, timeout):
    """`sh -e` of `script`: its exit code and what it and all it started printed. Whatever it
    left running (a page that failed before it stopped its server) is killed."""
    with tempfile.TemporaryFile("w+") as out:
        p = subprocess.Popen(
            ["sh", "-e", "-c", script], cwd=cwd, env=env, stdout=out, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            code = p.wait(timeout)
        except subprocess.TimeoutExpired:
            code = f"none within {timeout}s"
        finally:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            p.wait()
        out.seek(0)
        return code, out.read()


class Gateway:
    """`leader0-gateway-community dev` in a directory of its own, and what it holds."""

    def __init__(self, at):
        self.log = open(at / "gateway.log", "w")
        self.p = subprocess.Popen(
            [GATEWAY, "dev", "--http", "127.0.0.1:0"], cwd=at, stdout=self.log, stderr=subprocess.STDOUT
        )
        deadline = time.monotonic() + 60
        while True:
            said = (at / "gateway.log").read_text()
            got = dict(re.findall(r"^export (LEADER0_URL|LEADER0_KEY)=(\S+)$", said, re.M))
            if len(got) == 2:
                break
            assert self.p.poll() is None and time.monotonic() < deadline, said
            time.sleep(0.05)
        self.url, self.key = got["LEADER0_URL"], got["LEADER0_KEY"]

    def raw(self, path):
        r = urllib.request.Request(self.url + path, headers={"authorization": f"Bearer {self.key}"})
        with urllib.request.urlopen(r, timeout=30) as got:
            return got.read()

    def get(self, path):
        return json.loads(self.raw(path))

    def streams(self):
        return [s if isinstance(s, str) else s["name"] for s in self.get("/v1/streams?prefix=dev/")["streams"]]

    def events(self, stream):
        cursor, out = "", []
        while True:
            page = self.get(f"/v1/streams/{stream}/events?cursor={urllib.parse.quote(cursor)}")
            if not page["events"]:
                return out
            out += page["events"]
            cursor = page["cursor"]

    def records(self):
        """Every OTLP span and log record stored, as `(stream, record)`."""
        return [(s, json.loads(e["text"])) for s in self.streams() for e in self.events(s)]

    def close(self):
        self.p.kill()
        self.p.wait()
        self.log.close()


def run(tool, section):
    sh, files, pins = section
    have = locked(tool)
    for name, version in pins:
        assert have.get(name) == version, f"{tool}: the page installs {name} {version}, the lock {have.get(name)}"
    path, env = install(tool)
    if "NODE_MODULES" in env and tool not in GLOBAL:
        path = []
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        (tmp / "gw").mkdir()
        work = tmp / "work"
        work.mkdir()
        # (an ES module finds its packages beside it, not by a variable)
        if "NODE_MODULES" in env:
            (work / "node_modules").symlink_to(env["NODE_MODULES"])
        for name, text in files.items():
            (work / name).parent.mkdir(parents=True, exist_ok=True)
            (work / name).write_text(text)
        gw = Gateway(tmp / "gw")
        model = fake_model.serve()
        try:
            env = {
                "PATH": os.pathsep.join([*map(str, path), os.environ["PATH"]]),
                "HOME": str(work),
                **env,
                "LEADER0_URL": gw.url,
                "LEADER0_KEY": gw.key,
                # (the model the tool calls: ours, which answers `checks.REPLY`)
                **fake_model.environment(model),
            }
            for k in ("HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"):
                if k in os.environ:
                    env[k] = os.environ[k]
            env["NO_PROXY"] = env["no_proxy"] = "127.0.0.1,localhost"
            # (what only the suite needs, such as pointing the tool at our model: not the page's)
            before = HERE / "tools" / tool / "before.sh"
            if before.exists():
                sh = f". '{before}'\n{sh}"
            code, said = shell(sh, work, env, 300)
            assert code == 0, f"{tool}: the page's commands failed ({code}):\n{said}"
            check = getattr(checks, tool.replace("-", "_"))
            gw.said, gw.work = said, work
            # (an exporter may still be flushing from a process it left)
            deadline = time.monotonic() + 30
            while True:
                try:
                    check(gw)
                    break
                except AssertionError as e:
                    if time.monotonic() > deadline:
                        raise AssertionError(f"{tool}: {e}\nthe tool said:\n{said}") from e
                    time.sleep(0.5)
        finally:
            model.shutdown()
            gw.close()


def main():
    all_ = sections()
    missing = [t for t in all_ if not hasattr(checks, t.replace("-", "_"))]
    assert not missing, f"no check of {missing}"
    unrun = sorted({d.name for d in (HERE / "tools").iterdir() if d.is_dir()} - set(all_))
    assert not unrun, f"pinned but on no page: {unrun}"
    failed = []
    asked = sys.argv[1:]
    if asked == ["--nightly"]:
        asked = sorted(NIGHTLY)
    for tool in asked or sorted(set(all_) - NIGHTLY):
        start = time.monotonic()
        try:
            run(tool, all_[tool])
            print(f"ok   {tool} ({time.monotonic() - start:.0f}s)", flush=True)
        except Exception as e:  # (every tool runs, whatever another says)
            failed.append(tool)
            print(f"FAIL {tool}: {e}", flush=True)
    sys.exit(f"failed: {' '.join(failed)}" if failed else 0)


if __name__ == "__main__":
    main()

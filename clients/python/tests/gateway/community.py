"""A node and the HTTP gateway in front of it, as real processes, for the tests that need the
real gateway. These are live tests: they run when `LEADER0_BIN_DIR` names a directory that holds
`leader0-node-single-agents` (the one-node binary with the agents' addon, whose forks the tests
read) and `leader0-gateway-community`, and are skipped without it: CI's clients job builds both.
As the TypeScript SDK's community.js."""

import json
import os
import shutil
import socket
import subprocess
import tempfile
import time

BINS = os.environ.get("LEADER0_BIN_DIR", "")


def _bin(name: str) -> str:
    p = os.path.join(BINS, name)
    if not os.path.exists(p):
        raise RuntimeError(f"{p} is not there (LEADER0_BIN_DIR)")
    return p


def _port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _listening(port: int, proc: subprocess.Popen):
    deadline = time.monotonic() + 30
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            if time.monotonic() > deadline or proc.poll() is not None:
                raise RuntimeError(f"nothing listens on {port}")
            time.sleep(0.05)


def community(test) -> str:
    """Starts both for `test` (stopped at its cleanup): the door's URL. Keys: `key-acme` to
    `acme/`, `key-bolt` to `bolt/`."""
    if not BINS:
        test.skipTest("live: needs a gateway (LEADER0_BIN_DIR)")
    d = tempfile.mkdtemp(prefix="leader0-py-")
    node_port, http_port = _port(), _port()
    subprocess.run(
        [
            _bin("leader0-node-single-agents"),
            "init",
            "--nodes",
            "1",
            "--segment-mb",
            "1",
            "--base-port",
            str(node_port),
            "--dir",
            d,
        ],
        check=True,
        capture_output=True,
    )
    with open(os.path.join(d, "cluster.json")) as f:
        token = json.load(f)["token"]
    with open(os.path.join(d, "gateway.json"), "w") as f:
        json.dump(
            {
                "listen_http": f"127.0.0.1:{http_port}",
                "nodes": [f"tcp://127.0.0.1:{node_port}"],
                "node_token": token,
                "tokens": [{"token": "key-acme", "prefixes": ["acme/"]}, {"token": "key-bolt", "prefixes": ["bolt/"]}],
            },
            f,
        )

    def run(name, *args):
        log = open(os.path.join(d, f"{name}.log"), "ab")
        p = subprocess.Popen([_bin(name), *args], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log)
        log.close()
        test.addCleanup(p.wait)
        test.addCleanup(p.kill)
        return p

    test.addCleanup(shutil.rmtree, d, True)
    node = run("leader0-node-single-agents", "serve", "--config", os.path.join(d, "node-0.json"))
    gateway = run("leader0-gateway-community", "--config", os.path.join(d, "gateway.json"))
    _listening(node_port, node)
    _listening(http_port, gateway)
    return f"http://127.0.0.1:{http_port}"

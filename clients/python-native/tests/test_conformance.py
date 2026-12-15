"""The conformance suite every client runs (clients/conformance, clients/ARCHITECTURE.md): each
entry of damaged.json refused by its decoder with ProtocolError and nothing else (R14), and the
acceptance suite's tests naming every scenario of scenarios.json."""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
from typing import Any

import pytest

from leader0_native import codec, errors
from leader0_native.codec import Cursor

CONFORMANCE = Path(os.environ.get("LEADER0_CONFORMANCE", Path(__file__).resolve().parents[2] / "conformance"))
DAMAGED: list[dict[str, Any]] = json.loads((CONFORMANCE / "damaged.json").read_text())["entries"]
SCENARIOS: list[dict[str, Any]] = json.loads((CONFORMANCE / "scenarios.json").read_text())["scenarios"]


def decode(kind: str, b: bytes, e: dict[str, Any]) -> None:
    if kind == "batch":
        codec.decode_batch(b)
    elif kind in ("batches", "timed_batches"):
        codec.take_batches(b, kind == "timed_batches", Cursor())
    elif kind == "frame_header":
        codec.frame_header(b)
    elif kind == "acks":
        codec.split_acks(b, e["n"])
    elif kind == "owner":
        codec.owner_answer(b)
    else:
        raise AssertionError(f"a kind of damage this client does not know: {kind}")


@pytest.mark.parametrize("e", DAMAGED, ids=[e["name"] for e in DAMAGED])
def test_r14_damaged_is_refused_with_protocol(e: dict[str, Any]) -> None:
    b = bytes.fromhex(e["hex"])
    zstd = e["kind"] == "batch" and b[:4] in (b"PCZ3", b"PCZ5")
    try:
        decode(e["kind"], b, e)
    except errors.ProtocolError:
        return
    except errors.Unsupported:
        assert zstd and not codec.HAS_ZSTD, f"{e['name']}: Unsupported with a zstd module here"
        return
    raise AssertionError(f"{e['name']} ({e['why']}) read")


def test_the_corpus_of_damage_covers_every_kind() -> None:
    assert {e["kind"] for e in DAMAGED} == {"batch", "batches", "timed_batches", "frame_header", "acks", "owner"}
    assert len(DAMAGED) >= 90


def test_the_acceptance_suite_names_every_scenario() -> None:
    """test_acceptance.py has a test of each scenario, its name starting with its id (test_c01_):
    a scenario it cannot run is skipped there by name, saying why."""
    tree = ast.parse((Path(__file__).parent / "test_acceptance.py").read_text())
    names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_c")}
    for s in SCENARIOS:
        prefix = f"test_{s['id'].lower()}_"
        assert any(n.startswith(prefix) for n in names), f"no test of {s['id']}: {s['title']}"
    assert len({s["id"] for s in SCENARIOS}) == len(SCENARIOS)

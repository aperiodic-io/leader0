"""Shared helpers of the tests: the golden corpus (clients/fixtures) and asyncio runs."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from hypothesis import settings

FIXTURES = Path(os.environ.get("LEADER0_FIXTURES", Path(__file__).resolve().parents[2] / "fixtures"))

# CI runs more examples than a laptop does by default
settings.register_profile("ci", max_examples=400, deadline=None)
settings.register_profile("dev", max_examples=100, deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dev"))


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


@pytest.fixture
def wire_json() -> Any:
    return fixture("wire.json")

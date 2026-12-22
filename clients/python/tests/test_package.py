"""The package's names, as a user installs and imports it: the distribution `leader0-client`
(pip install leader0-client, the name every SDK has), the import package `leader0_client`."""

from __future__ import annotations

import importlib
import importlib.metadata


def test_the_distribution_is_leader0_client_and_imports_as_leader0_client() -> None:
    package = importlib.import_module("leader0_client")
    assert importlib.metadata.version("leader0-client") == package.__version__
    assert importlib.metadata.metadata("leader0-client")["Name"] == "leader0-client"


def test_the_gateway_client_and_the_agent_helpers_are_modules_of_the_one_package() -> None:
    gateway = importlib.import_module("leader0_client.gateway")
    sessions = importlib.import_module("leader0_client.openai_agents")
    extents = importlib.import_module("leader0_client.extents")
    assert {"Leader0", "Journal", "Mailbox", "Requester", "Owner"} <= set(gateway.__all__)
    assert sessions.Leader0Session and extents.Encoder

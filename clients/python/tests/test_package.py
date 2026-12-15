"""The package's names, as a user installs and imports it: the distribution `leader0-client`
(pip install leader0-client, the name every SDK has), the import package `leader0_client`."""

from __future__ import annotations

import importlib
import importlib.metadata


def test_the_distribution_is_leader0_client_and_imports_as_leader0_client() -> None:
    package = importlib.import_module("leader0_client")
    assert importlib.metadata.version("leader0-client") == package.__version__
    assert importlib.metadata.metadata("leader0-client")["Name"] == "leader0-client"

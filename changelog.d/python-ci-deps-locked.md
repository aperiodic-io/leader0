- The Python client's CI installs its dev dependencies from `ci-requirements-<version>.txt`, pinned
  per Python version, so a dependency release reaches CI only when someone bumps it in a pull
  request. `mypy --strict` now runs in each CI run against the Python that run tests, not always
  against 3.10.

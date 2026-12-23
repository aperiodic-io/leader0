#!/usr/bin/env python3
"""The runner's own tests: `python3 integrations/config-suite/test_run.py` (no tool, no gateway)."""
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

import checks
import run


class Runner(unittest.TestCase):
    def test_every_pin_a_page_installs_is_checked(self):
        """Why: a page that names another version than the lockfile would still pass, and tell a
        user to install what was never run. A package with extras is a package."""
        pins = {name: v for _, _, p in run.sections().values() for name, v in p}
        for name in ("langsmith", "logfire", "pipecat-ai", "apache-airflow-core"):
            self.assertIn(name, pins)

    def test_a_page_that_fails_beside_its_server_says_why_and_stops_the_server(self):
        """Why: `sh -e` leaves at the failing line, before the page stops what it started; the
        server held the run's output for its whole timeout, and its port afterwards."""
        with tempfile.TemporaryDirectory() as tmp:
            start = time.monotonic()
            code, said = run.shell("sleep 60 & echo $! >pid; echo why; exit 3", tmp, dict(os.environ), 30)
            self.assertLess(time.monotonic() - start, 10)
            self.assertEqual((code, said.strip()), (3, "why"))
            stat = Path(f"/proc/{Path(tmp, 'pid').read_text().strip()}/stat")
            time.sleep(0.2)
            self.assertTrue(not stat.exists() or stat.read_text().split()[2] == "Z", "the server lives")

    def test_a_conformance_case_that_fails_says_why(self):
        """Why: CI's log had the title of a case that failed once, and nothing to find its cause by."""
        with tempfile.TemporaryDirectory() as tmp:
            case = {"title": "reads", "status": "failed", "failureMessages": ["expected 404 to be 200"]}
            report = {"testResults": [{"assertionResults": [case]}], "numPassedTests": 320}
            Path(tmp, "report.json").write_text(json.dumps(report))
            with self.assertRaisesRegex(AssertionError, "reads.*expected 404 to be 200"):
                checks.durable_conformance(SimpleNamespace(work=Path(tmp)))

    def test_a_tool_whose_pin_changed_is_installed_again(self):
        """Why: a bumped binary that was not fetched again passes as the old one."""
        with tempfile.TemporaryDirectory() as tmp:
            run.HERE, run.CACHE, here, cache = Path(tmp), Path(tmp, "cache"), run.HERE, run.CACHE
            try:
                script = Path(tmp, "tools", "t", "install.sh")
                script.parent.mkdir(parents=True)
                for version in ("1", "2"):
                    script.write_text(f'[ -e "$1/bin" ] || echo {version} > "$1/bin"\n')
                    run.install("t")
                    self.assertEqual(Path(tmp, "cache", "t", "bin").read_text().strip(), version)
            finally:
                run.HERE, run.CACHE = here, cache


if __name__ == "__main__":
    unittest.main()

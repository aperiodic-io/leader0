# The config suite

The tools that work with the gateway by configuration alone, each run for real in CI: the
pages in [`docs/integrations/`](../../docs/integrations) print what to set, and this runs what
they print.

```sh
cargo build -p leader0-gateway-community -p leader0-node-agents
integrations/config-suite/run.py            # every tool but the heavy; or name some: run.py litellm
integrations/config-suite/run.py --nightly  # the heavy and the flaky: n8n (needs Node 24), Agent Router
```

For each `<!-- tool: NAME -->` section of a page, `run.py` installs `tools/NAME` from its
lockfile, writes the section's named code blocks to a directory, runs its `sh` blocks there
against a `leader0-gateway-community dev` of its own (with a model of the suite's own on
loopback, `fake_model.py`, in place of a provider), and then `checks.NAME` reads back through
the gateway what the tool sent. It needs `uv`, Node 22 and `npm`. CI's `config-suite` job runs
every tool on each pull request but those marked `<!-- tool: NAME nightly -->`, which the
`config-suite-nightly` workflow runs on dispatch.

What a page's commands need only in the test (pointing a tool at the suite's model) is in
`tools/NAME/before.sh`; a tool that is a release binary is fetched by `tools/NAME/install.sh`
and checked against its hash.

The runner's own tests: `python3 integrations/config-suite/test_run.py`.

To add a tool: a section in a page, its pins in `tools/NAME` (`requirements.in`, then
`tools/lock.sh`; or `package.json`, then `npm i --package-lock-only`), and its check in
`checks.py`. The versions in a section's install line must be the lockfile's.

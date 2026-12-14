# Contributing to Leader0

Thank you for helping. Leader0 is Apache-2.0: what you contribute is licensed under it too
(Apache License 2.0, §5).

## Sign your commits (DCO)

Every commit carries a sign-off: by adding it, you certify the
[Developer Certificate of Origin 1.1](https://developercertificate.org/), that you wrote the change
or otherwise have the right to submit it under the project's licence.

```sh
git commit -s -m "storage: what changed"
```

which adds `Signed-off-by: Your Name <you@example.com>`. CI's `dco` job fails a pull request with a
commit that has none (`git commit --amend -s`, or `git rebase --signoff main`, then push).

## How a change is made

Read [AGENTS.md](AGENTS.md): it holds the rules every change follows, whoever writes it, a person
or a coding assistant. In short:

- **Test first.** Write the test that encodes why the behaviour matters, watch it fail, then change
  the code. Say in the pull request which test failed first.
- **An acceptance scenario** for anything a client or an operator can observe
  (`crates/cluster/tests/acceptance/features`).
- **Formal verification** of a new feature or a protocol, format or invariant change: a property
  or model test reaches every changed line (the formal-coverage gate), and a protocol is modelled
  in `crates/models` before it is built.
- **The invariants** in AGENTS.md are never broken: an acknowledgement means durable, records
  validate themselves, formats are versioned.

Pull request titles follow `<type>(<scope>): <summary>` (`fix(storage): ...`). Every CI job must be
green.

## How a pull request lands

This repository is published from the maintainers' upstream. A maintainer reviews your pull
request here, applies it upstream with you credited as its author, and the next sync carries it
back; the pull request is then closed, linking the commit that holds it.

## Reporting security issues

See [SECURITY.md](SECURITY.md). Do not open a public issue for a vulnerability.

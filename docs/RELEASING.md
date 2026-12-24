# Releasing Leader0

A release publishes the node and every SDK at one version, from one tag of this repository, by
`.github/workflows/release.yml` on GitHub's hosted `ubuntu-latest`. Once it is published, a
version cannot be published again (crates.io, npm and PyPI refuse it), so everything is built and
checked before anything is published.

## What a release publishes

| Artifact | Registry | Name |
|---|---|---|
| Core node image | ghcr.io | `ghcr.io/aperiodic-io/leader0:<version>`, `:<major.minor>`, `:latest` (linux/amd64, linux/arm64) |
| Binaries (`leader0-node`, `leader0-node-single`) | GitHub release | `leader0-<version>-{x86_64,aarch64}-unknown-linux-gnu.tar.gz` (with `LICENSE`, `NOTICE`, `THIRD-PARTY.txt`) |
| C client | GitHub release | `leader0-client-c-<version>.tar.gz` (headers, sources, CMake, pkg-config template, examples; library and pkg-config `leader0-client`) |
| C++ client | GitHub release | `leader0-client-cpp-<version>.tar.gz` (`cpp/` and the C client it builds, `c/`; library and pkg-config `leader0-client++`) |
| Checksums | GitHub release | `SHA256SUMS` of every tarball |
| Rust SDK | crates.io | `leader0-client`, and `leader0-wire` (its dependency) |
| Go SDK | Go module proxy | `github.com/aperiodic-io/leader0/clients/go`, tag `clients/go/v<version>` |
| TypeScript SDK | npm | `@aperiodic-io/leader0-client` (with provenance), only with the repository variable `NPM_PUBLISH` = `true`: off by default, and off for 0.9.0 |
| Python SDK | PyPI | `leader0-client` (trusted publishing): the sdist, a pure wheel, and a Linux x86_64 wheel (`manylinux_2_34`) with the trace codec |

The crates `leader0-storage`, `leader0-node`, `leader0-cluster` and `leader0-models` are not
published; the node ships as binaries and images.

The images hold the release's own binaries, the ones in its tarballs. The aarch64 binaries are
cross-compiled on x86_64, so the arm64 image needs no emulated build. The `Dockerfile` copies them
in, and the images run as user 65532 in `/data`.

The tarballs and the images (`/usr/share/doc/leader0/`) hold `THIRD-PARTY.txt`: the licence and
notice files of every crate linked into the binaries. `scripts/release.sh third-party` makes it
(`scripts/third-party.py`) from `cargo tree`, resolved as the release build is. A crate with no
licence file of its own gets the Apache-2.0 text if it offers that licence, else fails it; which licences are allowed is `cargo deny`'s (`deny.toml`).

## The workflow

On a pull request that changes code (and by hand), the workflow is a dry run. It builds and checks
every artifact above and publishes nothing. A pull request that can change no artifact runs only
`check`, and the build, crate, npm, Python and Go jobs are skipped: documentation (Markdown files,
`docs/`, `LICENSE` and `NOTICE`; `ci.yml` does not run for it either, and `pr.yml` checks the names
and the sign-offs), or only the sources of crates no release ships, `jepsen/`, `fuzz/`, `bench/`, `integrations/` and other
workflows
(`scripts/ci-paths.py released`).

- `check`: every manifest is at the workspace's version (`scripts/release.sh versions`), runs
  `scripts/release.sh test` (including the README version references) and actionlint, and reports
  which publish secrets are set (whether each is set, never its value).
- `build`: both binaries for both architectures, `THIRD-PARTY.txt` and their tarballs, the C and C++ tarballs (each
  one configured, built and installed alone, and an example linked against it), `SHA256SUMS`,
  and both images for both platforms, each one run with `--version` and checked to hold
  `THIRD-PARTY.txt`.
- `crates`: `cargo publish --dry-run -p leader0-wire -p leader0-client`, and the testkit's pin.
- `npm`: `npm pack`, which builds the trace codec into the package (`prepack`), and
  `npm publish --dry-run` of that file.
- `python`: the sdist and both wheels built (`scripts/release.sh python-dists`), and
  `twine check --strict` run on them.
- `go`: the module builds and vets at its path.

On a tag `vX.Y.Z`, pushed or passed by cut-release (`workflow_call`, below), the same jobs run first. `check` also requires the tag on `main`, the tag
`clients/go/vX.Y.Z` on the same commit, the Python client in the tree and the secrets set. Only when
all of them are green does `draft` create the GitHub release, as a draft with every tarball, and then
the publishing jobs run, on what the dry run built (no job that can publish compiles anything):
`images`, `crates-publish`, `npm-publish` (only with `NPM_PUBLISH` = `true`;
skipped otherwise, which keeps the release green) and `pypi-publish`. Last, `release`
makes the draft the latest release.

If a publishing job fails, the release stays a draft. Find out why and re-run only that job.
A whole run again (or `release` by hand with the tag, below) is safe as well, and finishes a
release that stopped part way:

- `crates-publish` publishes only the crates crates.io has not got at the version, `npm-publish`
  skips a version npm has, and `pypi-publish` skips files PyPI has (`--skip-existing`).
- An image already pushed at the version is kept (a rebuild never replaces a published digest),
  and its `X.Y` and `latest` tags are pointed at it. Only a definite "not found" builds one; any
  other registry error stops the job.
- A draft with every asset is kept as it is; a draft missing any gets the run's whole set, its
  `SHA256SUMS` included, so the sums always match the tarballs.

If the run stops before anything publishes (its `check`, or a job of the dry-run phase), the
tags stay. Fix the cause on `main`, then run **release** by hand (Actions, release, *Run
workflow* on `main`, or `gh workflow run release.yml --ref main -f tag=vX.Y.Z`): `main`'s
workflow releases the tag's commit. cut-release refuses a version that is tagged already, so it
is not the way to retry.

## Secrets and settings

| What | Where | For |
|---|---|---|
| `CRATES_IO_TOKEN` | repository secret | crates.io API token with `publish-new` and `publish-update` for `leader0-wire` and `leader0-client` |
| `NPM_PUBLISH` | repository variable | `true` to publish to npm (and then `NPM_TOKEN` is required); unset, npm is not published |
| `NPM_TOKEN` | repository secret | only with `NPM_PUBLISH`: an npm automation (or granular) token that can publish `@aperiodic-io/leader0-client`. The npm organisation `aperiodic-io` must exist. |
| PyPI trusted publishers | pypi.org | `leader0-client`: owner `aperiodic-io`, repository `leader0`, environment `release`, one publisher with workflow `release.yml` (a pushed tag) and one with workflow `cut-release.yml` (a dispatched release: PyPI may match the calling workflow, so both are listed) |
| `release` environment | repository settings | gates `pypi-publish`. A deployment rule that limits it to tags refuses a dispatched release, which runs on `main`: allow `main` too, or no rule |
| `GITHUB_TOKEN` | built in | `packages: write` for ghcr.io, `contents: write` for the release. A package that already exists must give this repository write access (package settings, *Manage Actions access*). |

## Cutting a release

From the Actions tab: **cut-release**, *Run workflow*, on `main` (`.github/workflows/cut-release.yml`):

| Input | What |
|---|---|
| `bump` | `none` releases the version `main` is at; `patch`, `minor` or `major` bumps it first |
| `version` | optional: an exact `X.Y.Z` instead of the bump |

Or from a shell: `gh workflow run cut-release.yml --ref main -f bump=patch`.

It refuses any ref but `main`, a `main` whose head has no green `ci`, `models` and `pr` runs, and a version that is
tagged already. `main`'s `ci` runs one at a time, and of the pushes made meanwhile only the newest
gets one, so a release waits for the runs of `main`'s head: merge nothing until they have finished. A bump runs `scripts/release.sh set-version`, which sets every version source
(`scripts/release.sh versions` lists them), the lockfiles' workspace crates, the README's version
references, the Go README's install line and `CHANGELOG.md` (the entries in `changelog.d/` are
gathered into its `Unreleased` section and their files removed, and that section becomes the
release's), and begins `docs/releases/X.Y.Z.md` if there are no notes. It commits
`build(release): cut vX.Y.Z` to `main`. Write the notes before you run it. If `main`
refuses the push of `GITHUB_TOKEN` (branch protection), it opens that
commit as a pull request instead and stops: merge it once its checks are green, then run
cut-release again with `bump` `none`. A bump pushed to `main` by `GITHUB_TOKEN` starts no `ci` run
of its own; the gate is on the commit before it, and the bump changes versions only.

It then tags that commit `vX.Y.Z` and `clients/go/vX.Y.Z` in one atomic push, and calls
`release.yml` with the tag (a tag `GITHUB_TOKEN` pushes starts no workflow by itself). From there
the release runs as on a pushed tag (*The workflow*, above).

By hand instead, on a commit of `main` that is at the version already:

```sh
git tag -a vX.Y.Z -m "Leader0 X.Y.Z" && git tag -a clients/go/vX.Y.Z -m "Leader0 Go client X.Y.Z"
git push --atomic origin vX.Y.Z clients/go/vX.Y.Z
```

Then check that each artifact installs from its registry:

- `cargo add leader0-client@X.Y.Z`, `go get github.com/aperiodic-io/leader0/clients/go@vX.Y.Z`,
  `npm install @aperiodic-io/leader0-client@X.Y.Z` (with `NPM_PUBLISH`) and `pip install leader0-client==X.Y.Z`;
- `docker run --rm ghcr.io/aperiodic-io/leader0:X.Y.Z --version`;
- the tarballs: `sha256sum -c SHA256SUMS`.

Every step is in `scripts/release.sh` and can be run by hand, without publishing: `versions`,
`next`, `set-version`, `third-party`, `binaries`, `c-tarballs`, `c-check`, `python-dists`, `notes` and `sums`; `test` is its own
check, which the release's dry run runs with actionlint over both release workflows.

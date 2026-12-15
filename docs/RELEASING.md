# Releasing Leader0

A release publishes the node and every SDK at one version, from one tag of this repository, by
`.github/workflows/release.yml` on GitHub's hosted `ubuntu-latest`. Once it is published, a
version cannot be published again (crates.io, npm and PyPI refuse it), so everything is built and
checked before anything is published.

## What a release publishes

| Artifact | Registry | Name |
|---|---|---|
| Core node image | ghcr.io | `ghcr.io/aperiodic-io/leader0:<version>`, `:<major.minor>`, `:latest` (linux/amd64, linux/arm64) |
| Community node image | ghcr.io | `ghcr.io/aperiodic-io/leader0-community:<version>`, `:<major.minor>`, `:latest` |
| Binaries (`leader0-node`, `leader0-node-community`) | GitHub release | `leader0-<version>-{x86_64,aarch64}-unknown-linux-gnu.tar.gz` |
| C client | GitHub release | `leader0-client-c-<version>.tar.gz` (headers, sources, CMake, pkg-config template, examples; library and pkg-config `leader0-client`) |
| C++ client | GitHub release | `leader0-client-cpp-<version>.tar.gz` (`cpp/` and the C client it builds, `c/`; library and pkg-config `leader0-client++`) |
| Checksums | GitHub release | `SHA256SUMS` of every tarball |
| Rust SDK | crates.io | `leader0-client`, and `leader0-wire` (its dependency) |
| Go SDK | Go module proxy | `github.com/aperiodic-io/leader0/clients/go`, tag `clients/go/v<version>` |
| TypeScript SDK | npm | `@aperiodic-io/leader0-client` (with provenance), only with the repository variable `NPM_PUBLISH` = `true`: off by default, and off for 0.9.0 |
| Python SDK | PyPI | `leader0-client` (trusted publishing) |

The crates `leader0-storage`, `leader0-node`, `leader0-cluster` and `leader0-models` are not
published; the node ships as binaries and images.

The images hold the release's own binaries, the ones in its tarballs. The aarch64 binaries are
cross-compiled on x86_64, so the arm64 image needs no emulated build. The `Dockerfile` copies them
in, and the images run as user 65532 in `/data`.

## The workflow

On every pull request (and by hand) the workflow is a dry run. It builds and checks every artifact
above and publishes nothing:

- `check`: every manifest is at the workspace's version (`scripts/release.sh versions`). It
  also reports which publish secrets are set (whether each is set, never its value).
- `build`: both binaries for both architectures and their tarballs, the C and C++ tarballs (each
  one configured, built and installed alone, and an example linked against it), `SHA256SUMS`,
  and both images for both platforms, each one run with `--version`.
- `crates`: `cargo publish --dry-run -p leader0-wire -p leader0-client`, and the testkit's pin.
- `npm`: `npm publish --dry-run`.
- `python`: the sdist and wheel built, and `twine check --strict` run on them.
- `go`: the module builds and vets at its path.

On a tag `vX.Y.Z`, the same jobs run first. `check` also requires the tag on `main`, the tag
`clients/go/vX.Y.Z` on the same commit, the Python client in the tree and the secrets set. `build`
creates the GitHub release as a draft with every tarball. Only when all of them are green do the
publishing jobs run: `images`, `crates-publish`, `npm-publish` (only with `NPM_PUBLISH` = `true`;
skipped otherwise, which keeps the release green) and `pypi-publish`. Last, `release`
makes the draft the latest release.

If a publishing job fails, the release stays a draft. Find out why and re-run only that job.
Never re-run the whole workflow: crates.io and PyPI refuse a version they already have.

## Secrets and settings

| What | Where | For |
|---|---|---|
| `CRATES_IO_TOKEN` | repository secret | crates.io API token with `publish-new` and `publish-update` for `leader0-wire` and `leader0-client` |
| `NPM_PUBLISH` | repository variable | `true` to publish to npm (and then `NPM_TOKEN` is required); unset, npm is not published |
| `NPM_TOKEN` | repository secret | only with `NPM_PUBLISH`: an npm automation (or granular) token that can publish `@aperiodic-io/leader0-client`. The npm organisation `aperiodic-io` must exist. |
| PyPI trusted publisher | pypi.org | `leader0-client`: owner `aperiodic-io`, repository `leader0`, workflow `release.yml`, environment `release` (a pending publisher before the first upload) |
| `GITHUB_TOKEN` | built in | `packages: write` for ghcr.io, `contents: write` for the release. A package that already exists must give this repository write access (package settings, *Manage Actions access*). |

## Cutting a release

1. A pull request (`build(release): cut vX.Y.Z`) sets the version everywhere:
   - the workspace's `Cargo.toml`, plus `clients/rust/Cargo.toml` and its `leader0-wire` dependency;
   - the lockfiles (`cargo update --workspace`, in `fuzz/` and `jepsen/sidecar/` too);
   - `clients/typescript/package.json` and `package-lock.json` (`npm version X.Y.Z --no-git-tag-version`);
   - `clients/python/pyproject.toml` and `leader0_client.__version__`;
   - the C and C++ `CMakeLists.txt` `project(... VERSION ...)` and `LEADER0_VERSION` in `leader0.h`;
   - `testkit::IMAGE`, the Go README's `go get ...@vX.Y.Z`, and the top-level README's install table.

   It also adds the `CHANGELOG.md` section and the notes, `docs/releases/X.Y.Z.md`. The release's
   own dry run checks every one of them (`scripts/release.sh versions X.Y.Z`).
2. Merge it once CI is green, the release workflow's dry run included.
3. Tag the merge commit on `main` and push both tags at once:

   ```sh
   git tag -a vX.Y.Z -m "Leader0 X.Y.Z" && git tag -a clients/go/vX.Y.Z -m "Leader0 Go client X.Y.Z"
   git push --atomic origin vX.Y.Z clients/go/vX.Y.Z
   ```
4. Watch the workflow. Then check that each artifact installs from its registry:
   - `cargo add leader0-client@X.Y.Z`, `go get github.com/aperiodic-io/leader0/clients/go@vX.Y.Z`,
     `npm install @aperiodic-io/leader0-client@X.Y.Z` (with `NPM_PUBLISH`) and `pip install leader0-client==X.Y.Z`;
   - `docker run --rm ghcr.io/aperiodic-io/leader0:X.Y.Z --version` and the same for the Community image;
   - the tarballs: `sha256sum -c SHA256SUMS`.

Every step is in `scripts/release.sh` and can be run by hand, without publishing: `versions`,
`binaries`, `c-tarballs`, `c-check`, `notes` and `sums`.

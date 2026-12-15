# The node images (docs/RELEASING.md): `core`, ghcr.io/aperiodic-io/leader0 (leader0-node, the
# cluster's binary), and `community`, ghcr.io/aperiodic-io/leader0-community
# (leader0-node-community, one node). Adapted from the private monorepo's image (its Dockerfile):
# the same base, user, data directory and licences under /usr/share/doc/leader0, but the binaries
# are the release's own, built by release.yml for each architecture on GitHub's hosted runner
# (aarch64 cross-compiled), and copied in, so an arm64 image needs no emulated build. The build
# context holds them as `bin/<amd64|arm64>/<binary>`, beside LICENSE and NOTICE:
#
#   docker buildx build --platform linux/amd64,linux/arm64 --target core -t <tag> <context>
#
# Nothing runs on the target platform: a stage that does runs on the builder's (`BUILDPLATFORM`).

FROM --platform=$BUILDPLATFORM debian:trixie-slim AS files
# the public CAs an object store's TLS is checked against; /data, the non-root user's
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* && mkdir /data

FROM debian:trixie-slim AS base
COPY --from=files /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=files --chown=65532:65532 /data /data
COPY LICENSE NOTICE /usr/share/doc/leader0/
WORKDIR /data
USER 65532:65532
LABEL org.opencontainers.image.source="https://github.com/aperiodic-io/leader0" \
      org.opencontainers.image.licenses="Apache-2.0"

# Core: `docker run <image> serve --config ...`; anything else is leader0-node's command line
FROM base AS core
ARG TARGETARCH
COPY --chmod=755 bin/${TARGETARCH}/leader0-node /usr/local/bin/leader0-node
LABEL org.opencontainers.image.description="Leader0 Core: the leaderless message broker's clustered node (leader0-node)"
ENTRYPOINT ["leader0-node"]

# Community: one node, one copy
FROM base AS community
ARG TARGETARCH
COPY --chmod=755 bin/${TARGETARCH}/leader0-node-community /usr/local/bin/leader0-node-community
LABEL org.opencontainers.image.description="Leader0 Community: one node of the leaderless message broker (leader0-node-community)"
ENTRYPOINT ["leader0-node-community"]

#!/usr/bin/env bash
# The Jepsen suite's cluster (jepsen/README.md): build, start, test, stop.
#
#   jepsen/run.sh build             # both node builds, the sidecar, LazyFS, the images
#   jepsen/run.sh up [nodes]        # a control container and n1..nN (default 5)
#   jepsen/run.sh test <lein run test args>   # e.g. --workload append --nemesis partition,kill
#   jepsen/run.sh suite <args>      # the standard matrix (lein run suite)
#   jepsen/run.sh check             # the checkers' own tests (lein test)
#   jepsen/run.sh report <md> <store>   # what CI keeps of a run (report.clj): a summary, and the log
#   jepsen/run.sh down
#
# JEPSEN_M2: the control node's Maven repository (default: the volume leader0-jepsen-m2; an
# absolute host path to reuse one, e.g. ~/.m2). JEPSEN_PROJECT: the compose project (several
# clusters side by side on one host). JEPSEN_TAG: the images' tag (default latest).
# JEPSEN_LEIN: lein's flags (e.g. -o, offline). JEPSEN_HEAP: the control JVM's heap (6g).
# JEPSEN_DISK_MB: each node's data volume (a tmpfs the disk-full fault fills).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
dk=$here/docker
project=${JEPSEN_PROJECT:-leader0-jepsen}
compose=("docker" "compose" "-p" "$project" "-f" "$dk/compose.yml")
# (the images' tag: runs of different refs side by side on one host keep their own)
tag=${JEPSEN_TAG:-latest}
# lazyfs at the commit jepsen.lazyfs pins (jepsen 0.3.16: 0.3.0)
LAZYFS_COMMIT=0.3.0

build() {
  cd "$root"
  # the Leader0 build (the design notes §4.2) and the full build
  cargo build --release --locked -p leader0-cluster --bin leader0-node \
    --no-default-features --features enterprise,mimalloc,export
  cp target/release/leader0-node "$dk/leader0-node-leader0"
  # (the full build where this tree holds the Enterprise crate; a public tree has the Core node
  # alone, which `--build full` then runs too: the suite exercises no tenant)
  if [ -d crates/tenancy ]; then
    cargo build --release --locked -p leader0-tenancy --bin leader0-node
    cp target/release/leader0-node "$dk/leader0-node-full"
  else
    cp "$dk/leader0-node-leader0" "$dk/leader0-node-full"
  fi
  (cd "$here/sidecar" && cargo build --release --locked)
  if [ ! -d "$dk/lazyfs" ]; then
    git clone -q https://github.com/dsrhaslab/lazyfs.git "$dk/lazyfs"
    git -C "$dk/lazyfs" checkout -q "$LAZYFS_COMMIT"
  fi
  # (what LazyFS's CMake fetches at that commit: libs/libpcache/CMakeLists.txt)
  [ -d "$dk/lazyfs-deps/toml" ] || git clone -q --depth 1 -b v3.7.1 https://github.com/ToruNiina/toml11 "$dk/lazyfs-deps/toml"
  [ -d "$dk/lazyfs-deps/spdlog" ] || git clone -q --depth 1 -b v1.10.0 https://github.com/gabime/spdlog "$dk/lazyfs-deps/spdlog"
  # (the control node's key to the nodes: made in a container, the host may have no ssh-keygen)
  # (owned by whoever runs this: a root-owned key of mode 600 is one a non-root runner's
  # docker build cannot read, and the control image got a key that does not load)
  # (again when one is there but not readable: a root-owned one a checkout's clean left)
  [ -r "$dk/id_rsa" ] || docker run --rm -v "$dk:/k" debian:trixie-slim sh -c \
    "rm -f /k/id_rsa /k/id_rsa.pub && apt-get update -qq && apt-get install -y -qq openssh-client > /dev/null && ssh-keygen -q -t rsa -b 3072 -N '' -f /k/id_rsa && chown $(id -u):$(id -g) /k/id_rsa /k/id_rsa.pub"
  docker build -q -t "leader0-jepsen-node:$tag" -f "$dk/node.Dockerfile" "$dk"
  docker build -q -t "leader0-jepsen-control:$tag" -f "$dk/control.Dockerfile" "$dk"
}

up() {
  local n=${1:-5} m2=${JEPSEN_M2:-leader0-jepsen-m2} disk=${JEPSEN_DISK_MB:-2048}
  # (dependencies kept across runs and projects: a volume `down -v` leaves alone)
  [[ $m2 == /* ]] || docker volume create "$m2" > /dev/null
  {
    echo "name: $project"
    echo "networks: {jepsen: {}}"
    [[ $m2 == /* ]] || echo "volumes: {$m2: {external: true}}"
    echo "services:"
    echo "  control:"
    echo "    image: leader0-jepsen-control:$tag"
    echo "    hostname: control"
    echo "    volumes: [\"$here:/jepsen\", \"$m2:/root/.m2\"]"
    echo "    networks: [jepsen]"
    echo "    depends_on: [$(seq -s, -f 'n%g' 1 "$n")]"
    for i in $(seq 1 "$n"); do
      echo "  n$i:"
      echo "    image: leader0-jepsen-node:$tag"
      echo "    hostname: n$i"
      # (iptables, FUSE for LazyFS, SIGSTOP of the node's process)
      echo "    privileged: true"
      echo "    tmpfs: [\"/var/lib/leader0:size=${disk}m\"]"
      echo "    networks: [jepsen]"
    done
  } > "$dk/compose.yml"
  "${compose[@]}" up -d --wait
  printf 'n%s\n' $(seq 1 "$n") > "$here/nodes"
  # (the control node logs in to every node before a test does: on a refusal, sshd's own
  # account of why, rather than every test crashing on "Exhausted available authentication")
  for i in $(seq 1 "$n"); do
    for _ in $(seq 1 30); do
      "${compose[@]}" exec -T control ssh -o BatchMode=yes -o ConnectTimeout=2 "n$i" true 2> /dev/null && continue 2
      sleep 1
    done
    "${compose[@]}" exec -T control ssh -v -o BatchMode=yes "n$i" true || true
    "${compose[@]}" logs "n$i" | tail -20
    echo "run.sh: the control node cannot log in to n$i" >&2
    exit 1
  done
}

lein_run() {
  "${compose[@]}" exec -T -e JEPSEN_HEAP="${JEPSEN_HEAP:-6g}" control lein ${JEPSEN_LEIN:-} run "$@" --nodes-file /jepsen/nodes \
    --username root --ssh-private-key /root/.ssh/id_rsa
}

case "${1:-}" in
  build) build ;;
  up) up "${2:-5}" ;;
  test) shift; lein_run test "$@" ;;
  suite) shift; lein_run suite "$@" ;;
  check) "${compose[@]}" exec -T control lein ${JEPSEN_LEIN:-} test ;;
  report) shift; "${compose[@]}" exec -T control lein ${JEPSEN_LEIN:-} run -m jepsen.leader0.report "$@" ;;
  down) "${compose[@]}" down -v --remove-orphans ;;
  *) sed -n '2,16p' "$0"; exit 64 ;;
esac

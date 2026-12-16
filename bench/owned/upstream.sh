#!/bin/sh
set -eu
for repo in tikv/raft-rs databendlabs/openraft jlon/OpenPaxos jdpanderson/pnyx dyxushuai/quepaxa benschulz/paxakos PierreZ/paros etcd-io/raft lni/dragonboat Tencent/phxpaxos vitorenesduarte/fantoch; do
    gh api "repos/$repo" --jq '[.full_name,.created_at,.pushed_at,.archived,.license.spdx_id]|@tsv'
done

# Placement groups at three copies

Keep flat rendezvous for arbitrary cluster sizes. Fixed groups cut the number of
peers sharing data but failed the 1.05 peak/mean limit across the size range.
At 512 nodes and one million streams the trade-off was as follows.

| Maximum group | Peak/mean | Sharing pairs | Minimum recovery peers | Probability of any loss given three failures |
| --- | ---: | ---: | ---: | ---: |
| Flat | 1.039 | 130816 | 511 | 4.397% |
| 6 | 1.200 | 1270 | 4 | 0.0076% |
| 9 | 1.148 | 2044 | 7 | 0.0214% |
| 12 | 1.099 | 2794 | 10 | 0.0415% |

Uneven groups matter. At 288 nodes and one million streams, groups of 12
passed all four checks. Peak/mean was 1.033, adding one node moved 0.924
times the ideal number of copies, adding a group moved 1.001 times ideal,
and all nodes shared data with 11 peers. At 256 nodes the same policy reached
1.081. Equal group weights give each node in a smaller group more work.
At 100k streams even flat placement missed 1.05 at 512 nodes (1.120).
These samples measure stream counts. A hot stream can still skew load.

## Reproduce

Run from the workspace root with a release build.

```sh
cargo test --release -p leader0-wire --example placement_groups
cargo run --release -p leader0-wire --example placement_groups > results/placement-groups.csv
```

[All 56 cases](placement-groups.csv) use production `nodes_of`, unique failure
domains, keys `stream-0` onwards and node IDs starting at zero. Group 0 means
flat. Otherwise distribute nodes round-robin across ceil(n/g) groups, choose
one by rendezvous with seeds starting at 10000, then choose three nodes in it.
Each growth experiment preserves existing memberships. Add one node to the
last (smallest) group or add a new full group. Divide the fraction of replica
copies relocated by k/(n+k) for k added nodes. A ratio below one can mean
underfilling the new capacity. Flat placement has no group operation.

Recovery peers count distinct surviving neighbours for a single lost node.
They bound the number of sources available for recovery. With three uniformly chosen
simultaneous permanent node failures, the exact probability of losing at least
one sampled stream is the number of distinct unordered replica triples divided
by C(n,3). It is conditional on those three failures.
There is no correlated failure, rebalancing, traffic or repair simulation.

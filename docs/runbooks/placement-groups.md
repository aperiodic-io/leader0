# Lay a cluster out in placement groups

For a cluster of some two dozen nodes or more, up to the 128 a cluster may have. Each stream is then on nodes of one group, and
a node added or lost moves streams of its group alone. docs/ARCHITECTURE.md ("Placement
groups") has why, and what it costs.

Before the first list with groups:

- **Choose the size for the cluster you will have.** 32 nodes are two groups of 12 and 8 over, which
  `--groups-of` deals to the two; in groups of 8 they are four. Groups are not laid out anew later without moving most
  streams.
- Nodes name their failure `domain`, and each group will have nodes in at least as many domains
  as the most copies of any class (`target_copies`, `copies`).
- The cluster has settled: every node shows one `leader0_placement_version`, and
  `leader0_streams_leaving` 0. `place` refuses while more than one node has not settled, and names them.
- Remove `replace_after_ms` while you run `place` (docs/ARCHITECTURE.md, "Replacing a node that
  stays unreachable").

## 1. Lay the nodes out

```sh
leader0-node place --cluster cluster.json --nodes nodes.json --groups-of 12
# group 0 weighs 12: nodes [0, 2, 4, ...]
# group 1 weighs 12: nodes [1, 3, 5, ...]
```

`nodes.json` lists every node, as for any `place`. The nodes are dealt over groups of 12 or more
(none is left over: 23 nodes are one group), each domain evenly. In a cluster that holds data this moves most streams, once: expect each
node to fetch and hand off most of what it holds. Do it early, or when the cluster is quiet.

**Write the groups into `nodes.json` afterwards** (`"group": 0` for each node, as printed).
A later list that names no groups is refused in a cluster that has them, with `--groups-of` too.

## 2. Grow

- **Add a node to a group**: list it with the group's number, in the domain that has the fewest
  of the group's nodes. It takes streams from that group; no other stream moves.
- **Add a group**: list at least as many new nodes as a group has (12), with a new number, or
  with none and `--groups-of 12`, the other nodes with theirs. It takes its share of streams
  from every group.

Give one list at a time, and wait until every node has settled before the next.

## 3. Groups of different sizes

A group's weight is its share of the streams: the number of nodes it was laid out with. It
does not change when a node comes or goes. To make a group that gained nodes take more
streams, say so:

```json
{"nodes": [...], "target_copies": 3, "groups": [{"id": 0, "weight": 15}]}
```

This form gives every rule of the list: name the `copies` and `owned` classes the cluster has
too, or they are dropped. A group it does not weigh keeps its weight. Weights of about the
nodes' number keep the nodes evenly full. Keep them that small: each request hashes a stream
once for every unit of weight.

## 4. Spread streams over zones

By default a stream's nodes are in failure domains of their own, and nothing says which domains are
in one zone: a zone lost can take every copy. To spread copies over zones, name each node's
`domain` as `region/zone/rack` and say so in the list:

```json
{"nodes": [{"id": 0, "domain": "eu/a/r1", "addr": "tcp://...", "group": 0}, ...],
 "target_copies": 3, "zones": true}
```

- **Every later list in this form needs `"zones": true` too**, or the streams go back to racks
  alone. A file of nodes alone keeps it.
- **Use as many zones as a stream has copies.** With fewer, some of its copies share a zone.
  `place` takes the list and says so: `group 0 has nodes in 2 zones: of a stream on 3 nodes, some
  share a zone`. Losing the zone that holds two of three copies leaves one, or
  none of a batch acknowledged a moment before: an ack waits for two racks, not for two zones.
- **Keep the zones of a group even.** A small zone takes more of the copies than its share of the nodes,
  so its nodes are fuller. With 8 racks in one zone and 4 in another, nodes held 0.87 to 1.25 of the
  average, against 0.99 to 1.02 by racks alone.
- **A group is in one region.** `--groups-of` lays each region out by itself, and gives a region
  that has none yet a group, however few its nodes. A stream is not copied
  to another region; the off-site archive is for that.
- **A cluster that holds data moves many streams** when it turns zones on, or renames domains. Wait
  until it has settled before anything else.

## 5. A node is dead

As in any cluster ([replace-a-node.md](replace-a-node.md)). List its replacement in the same group and
the same domain, so that the group keeps its shape. With `replace_after_ms` a dead node is
taken out only where its group keeps enough failure domains without it.

## 6. Go back to one pool

Give a list whose nodes name no group, in the form that gives the rules
(`{"nodes": [...], "target_copies": 3, ...}`). Most streams move again.

## Refusals

| `place` says | Do |
|---|---|
| `group 1 has nodes in 2 failure domains, and a stream is on 3 nodes` | add a node of another domain to the group, or merge it into another |
| `node 7 names no group, in a list of groups` | give it one, or `--groups-of` if there are enough such nodes for a group |
| `node 7 names group 4, which the list has not` | a node refused a list made by hand: name the group in `groups` |
| `node 3 is in group 1, and the file does not say so` | write each node's group into the file (section 1) |
| `group 0 has nodes in regions eu and us` | a group for each region |
| `node 7's domain is "b": a list with zones gives each as region/zone/rack` | name all three, or leave `zones` out |
| `a cluster has at most 128`, from every node | the most a cluster may have |
| `have not settled under the list` | wait: the last list is still being applied |

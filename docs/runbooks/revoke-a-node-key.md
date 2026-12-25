# Revoke a node's key

A machine was taken, or may have been. Its node must be no peer of the others, whatever it still
holds: its key, the tokens, the clients' connections. docs/ARCHITECTURE.md, A key for each node, has
why. The nodes that stay need `require_node_keys`; without it the peers' token still makes a peer.

1. **Take the node out of `peers` in every node's config, and out of `cluster.json`.** No restart
   yet. A node started on an empty directory trusts its config's `peers`, and `place` asks every node
   of `cluster.json`.
2. **Give the list without it**, among the nodes and in `keys`:

   ```sh
   leader0-node place --cluster cluster.json --nodes nodes.json
   # nodes.json: {"nodes": [...], "target_copies": 3, "copies": {...}, "owned": {...}, "keys": {"0": "...", "1": "..."}}
   ```

   `copies` and `owned` as they were: a file that leaves `copies` out clears them, and one that drops
   an owned class is refused. It must say every node
   took the list. Look again after a repair pass: `leader0_placement_version` is that version on every
   node, and the revoked node still in no list. If not, give the list again.
3. **Change `token` and `peer_token`** in every config and in `cluster.json`, stop every node, then
   start them all: a node with the new `peer_token` and one with the old refuse each other. Until then
   the old `token` can give a list with other keys: do not stop after step 2.
4. If the node kept the control plane, change the voters ([replace a node](replace-a-node.md), 1 and
   2): one that is refused still counts for the majority.

What only the revoked node held is not handed off. A claim of a stream it held may be refused as
needing its promise: start an empty node with its id and a new key, in the list again
([replace a node](replace-a-node.md), 5).

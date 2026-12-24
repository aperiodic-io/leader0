- A node may have a key of its own (`node_key`, made by `leader0-node node-key`), and the list given
  by `place` the public half of each (`keys`): a peer is then taken for the node whose key signed its
  hello, and one whose key is taken out of the list is refused, its open connections closed.
  `require_node_keys` refuses a peer with no key in the list, and `place` a list with a node and
  not its key (without `--force`). A list with keys is of scheme 4, and a node that keeps one records
  it in format 7: a node of a version before refuses both.

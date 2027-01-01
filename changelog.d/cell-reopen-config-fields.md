- A node that starts over on a peer's copied files (`Node::again`) drops its old core before
  opening the new one on the same directory: the core is held as an `Option`, where before a
  throwaway core in `dir/none` was opened to drop the old one. The recovery path is unchanged.
- `log_shares` and `object_store` are fields of the cell's config, read as such: the config is no
  longer cut and re-serialized to take `log_shares` out, and `object_store` is no longer taken out
  before the node runs; the node reads the archive's settings from its config. Unknown fields stay
  refused by name.

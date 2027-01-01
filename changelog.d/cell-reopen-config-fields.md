- `leader0-node form` takes the config of a node with an `object_store`: it refused it, and the
  operator had to cut the section out first.
- A node that starts over on a peer's copied files lets go of its old core before it opens the new
  one, and opens no throwaway core in `<data_dir>/none` meanwhile.

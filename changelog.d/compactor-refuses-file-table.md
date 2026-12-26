- `leader0-export-compactor` refuses a `file://` table by name: the nodes write the table too, and a
  directory has one writer. A table in an object store is compacted as before.

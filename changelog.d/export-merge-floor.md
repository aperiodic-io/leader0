- The export writes a file again without a deleted stream's rows where it also holds a later
  writer's, in Delta, Iceberg and the agents' messages table, with `export.compact_files` at 0 too
  (docs/EXPORT-FORMATS.md). An Iceberg data file's name says its rows' oldest epoch as well as the
  newest: a table with files named otherwise is refused at load, by name.

- The export writes its Parquet files (Delta's, Iceberg's and the agents' messages table's) with a
  writer of its own (`crates/tables`) instead of the `parquet` crate's: two thirds of the time, a
  third of the memory, and files up to an eighth smaller, as a dictionary is written only where it
  makes a column smaller. A table begun by an earlier version is added to as it is.

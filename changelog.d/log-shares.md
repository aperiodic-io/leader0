- `log_shares` in a cell's node config gives each tenant's prefix a share of the log: a tenant that
  writes much no longer has the others' data dropped by `retention_bytes`, and is refused by name at
  its own share.

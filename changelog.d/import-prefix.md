- `leader0-node copy --from old.json --cluster new.json --prefix a/` copies a prefix's streams and
  its readers' positions into another cluster, batches, identities and accept times as they were;
  run again it goes on from what is there (docs/ARCHITECTURE.md). Both clusters run this release.

- The nodes' S3 store is their own (HTTP/1.1 over rustls, Signature Version 4): the `object_store`
  and `reqwest` libraries are gone from `leader0-node` and `leader0-node-single`. The options and
  `AWS_*` variables a store takes are listed in docs/ARCHITECTURE.md, by the names they had; any
  other option, and a variable that would change what is stored or how the store is reached, is
  refused at the start by name. Keys still come from the options, the environment, a web
  identity, a container or the instance. Store urls are `s3://` (or `s3a://`), `file://` and
  `memory://`.

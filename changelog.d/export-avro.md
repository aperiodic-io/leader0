- Iceberg's manifests are written and read by the export's own Avro (`leader0_tables::avro`), and
  the node is built with neither `parquet` nor `apache-avro`: existing tables read as before, an
  engine's deflated manifests too.

# Query agent traces

A node writes the spans and log records that the [HTTP door](QUICKSTART.md) takes at
`POST /v1/traces` and `POST /v1/logs` (OTLP/HTTP) as two Delta tables on an object store or a
directory, read in place by any engine that reads Delta. No leader0 process serves a query.
[OTLP](OTLP.md) says which attributes of which convention fill which column.

## Turn it on

The export is in the agents' build of the node,
[`leader0-node-single-agents`](SESSION-LOG.md#run-a-node-for-sessions). In its config:

```json
"export": {"url": "s3://my-bucket/traces", "kind": "otel_traces"},
"streams": {"acme/*": {"extents": true, "export": true, "retention_ms": 604800000}}
```

Every stream of an exported class goes to the table, and an event that is not a span becomes a
row of nulls. Give the door a token whose prefix takes OTLP alone (here `acme/`), and keep
recordings and other sessions under other prefixes.

The class needs `extents: true` as well as `export: true`: the door stores spans encoded, and the
node refuses to start with `export` and not `extents`. `url` is `s3://bucket/prefix` or
`file:///dir`: a directory has one writer process, so a cluster's nodes share one only in
tests and single-host development (it is unsafe on ext4, and untested on network filesystems), and in production use an object
store. The store's credentials come from the `AWS_*` variables, or from
`export.options` (the names [the archive's store](ARCHITECTURE.md) takes, such as `aws_endpoint_url` and `aws_allow_http`).
The table's other settings are in [export formats](EXPORT-FORMATS.md). This kind is Delta only.

## The tables

A cluster keeps them under the first part of their streams' names: with the prefix `acme/`,
`<url>/acme/spans` and `<url>/acme/messages`. One node keeps them at `<url>`, as below.

- `<url>/spans`: a row per span, and a row per log record (`signal = 'log'`). Ids, times,
  status, `span_attributes` and `resource_attributes` (maps of string to string), the GenAI
  fields as columns (`conversation_id`, `operation_name`, `provider_name`, `request_model`,
  `input_tokens`, `output_tokens`, ...), `events` and `links` as JSON, and `input_messages`
  and `output_messages`: the hashes of the call's messages, in order.
- `<url>/messages`: each distinct message of a conversation once a day: `hash`, `role`,
  `content` (the message less its role, as JSON), `first_seen_ns`, `conversation_id`.

A call's messages are its span's hashes joined to the messages of its span's `topic` (the
conversation's stream, `<prefix>/<conversation id>`) and `dt` (its day), in list order. Both
tables are partitioned by `topic` and `dt` (`spans` also by `service_name` and `hr`), so a
filter on `topic` or `dt` reads only its files. A filter on `conversation_id` or `trace_id` reads
every file's footer and skips the rest by their Bloom filters, in an engine that reads them.

A conversation re-sends its history on every call. The export stores each message once and the
calls as lists of hashes, and deleting a conversation's stream removes its files whole, with no
rewrite of other conversations' files.

The DuckDB, Polars, pyarrow and DataFusion examples were run against tables a node exported,
read from a directory (DuckDB 2.0, Polars 2.2, `deltalake` 1.7, pyarrow 27). The ClickHouse,
Spark and Trino examples are not tested.

The examples use `export.url` `s3://my-bucket/traces`, the prefix `acme/`, and answer:

1. One trace by its `trace_id`.
2. A conversation rebuilt in order, joining `spans` to `messages`.
3. Tokens and cost per model per day.
4. p50 and p95 latency per operation.
5. Failed calls and their errors.
6. Tool calls by name.
7. A content search over messages.
8. Conversations per user over a time range.

A log record finds its span by the same `trace_id` and `span_id` (a call's log records are in its
trace's stream, `topic = 'acme/traces/<trace id>'`, its span in its conversation's).

## DuckDB

DuckDB with its `delta` and `httpfs` extensions. The secret is any of DuckDB's S3 secrets
(`PROVIDER credential_chain` reads the AWS environment and profiles instead); for MinIO, R2 or
another S3-compatible store, add `ENDPOINT '<host:port>'` and `URL_STYLE 'path'`.

```sql
INSTALL httpfs; LOAD httpfs;
INSTALL delta; LOAD delta;
CREATE SECRET traces (
    TYPE s3,
    KEY_ID '<access key id>',
    SECRET '<secret access key>',
    REGION 'us-east-1'
);
CREATE VIEW spans AS FROM delta_scan('s3://my-bucket/traces/spans');
CREATE VIEW messages AS FROM delta_scan('s3://my-bucket/traces/messages');
```

```sql
-- 1. One trace, by its trace_id
SELECT span_id, parent_span_id, name, operation_name, request_model,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS ms, status_code
FROM spans
WHERE trace_id = '4bf92f3577b34da6a3ce929d0e0e4736' AND signal IS NULL
ORDER BY start_time_unix_nano;
```

```sql
-- 2. A conversation rebuilt in order: each call's input, then its output
WITH calls AS (
    SELECT span_id, start_time_unix_nano, topic, dt, 'input' AS side,
           unnest(input_messages) AS hash, generate_subscripts(input_messages, 1) AS i
    FROM spans
    WHERE topic = 'acme/support-42' AND conversation_id = 'support-42' AND operation_name = 'chat'
    UNION ALL
    SELECT span_id, start_time_unix_nano, topic, dt, 'output' AS side,
           unnest(output_messages) AS hash, generate_subscripts(output_messages, 1) AS i
    FROM spans
    WHERE topic = 'acme/support-42' AND conversation_id = 'support-42' AND operation_name = 'chat'
)
SELECT c.span_id, c.side, c.i, m.role, m.content
FROM calls c JOIN messages m USING (topic, dt, hash)
ORDER BY c.start_time_unix_nano, c.side, c.i;
```

```sql
-- 3. Tokens and cost per model per day, over model calls alone (an agent's span may carry
--    its calls' usage, summed); the prices, USD per million tokens, are yours
WITH prices(request_model, input_usd, output_usd) AS (
    VALUES ('gpt-5', 1.25, 10.0), ('claude-sonnet-4-5', 3.0, 15.0)
)
SELECT dt, request_model, count(*) AS calls,
       sum(input_tokens) AS input_tokens, sum(output_tokens) AS output_tokens,
       round(sum(input_tokens * input_usd + output_tokens * output_usd) / 1e6, 6) AS usd
FROM spans JOIN prices USING (request_model)
WHERE operation_name IN ('chat', 'generate_content', 'text_completion')
GROUP BY dt, request_model
ORDER BY dt, request_model;
```

```sql
-- 4. p50 and p95 latency per operation, in milliseconds
SELECT operation_name, count(*) AS spans,
       quantile_cont((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.5) AS p50_ms,
       quantile_cont((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.95) AS p95_ms
FROM spans
WHERE signal IS NULL
GROUP BY operation_name
ORDER BY operation_name;
```

```sql
-- 5. Failed calls and their errors (status_code 2: OTLP's ERROR)
SELECT start_time_unix_nano, conversation_id, name, status_message,
       span_attributes['error.type'] AS error_type
FROM spans
WHERE status_code = 2
ORDER BY start_time_unix_nano;
```

```sql
-- 6. Tool calls by name
SELECT span_attributes['gen_ai.tool.name'] AS tool, count(*) AS calls,
       count(*) FILTER (WHERE status_code = 2) AS failed,
       avg((end_time_unix_nano - start_time_unix_nano) / 1e6) AS avg_ms
FROM spans
WHERE operation_name = 'execute_tool'
GROUP BY tool
ORDER BY calls DESC, tool;
```

A message is a row of each conversation and day that holds it, and a call's reply sent again in
a log record is a row of its trace's stream too (`conversation_id` null): question 7 keeps the
conversations' copies, once each. The messages of one call are first seen at once (its start): `role`
breaks their tie.

```sql
-- 7. A content search over messages, each message of a conversation once
SELECT conversation_id, role, content ->> '$.parts[0].content' AS text,
       min(first_seen_ns) AS first_seen_ns
FROM messages
WHERE content ILIKE '%checkout_total%' AND conversation_id IS NOT NULL
GROUP BY conversation_id, hash, role, content
ORDER BY first_seen_ns, conversation_id, role;
```

```sql
-- 8. Conversations, model calls and their tokens per user over the last 7 days (UTC)
SELECT span_attributes['user.id'] AS user_id,
       count(DISTINCT conversation_id) AS conversations,
       count(*) FILTER (WHERE operation_name IN ('chat', 'generate_content', 'text_completion')) AS calls,
       sum(input_tokens + output_tokens) FILTER (WHERE operation_name IN ('chat', 'generate_content', 'text_completion')) AS tokens
FROM spans
WHERE dt >= strftime(CAST(now() AT TIME ZONE 'UTC' AS DATE) - INTERVAL 6 DAY, '%Y-%m-%d')
  AND signal IS NULL
GROUP BY user_id
ORDER BY user_id;
```

```sql
-- A log record with its span: the same trace_id and span_id
SELECT s.name, s.request_model, l.event_name, l.body
FROM spans l
JOIN spans s ON s.trace_id = l.trace_id AND s.span_id = l.span_id AND s.signal IS NULL
WHERE l.signal = 'log' AND l.trace_id = '4bf92f3577b34da6a3ce929d0e0e4736';
```

## Polars

Polars 2.2 with `deltalake` 1.7 (`pip install polars deltalake`). `storage_options` takes
the names [the archive's store](ARCHITECTURE.md) takes (`aws_endpoint_url` and `aws_allow_http` for an S3-compatible store);
with none, the AWS environment is read. Each example ends in a frame.

```python
from datetime import datetime, timedelta, timezone

import polars as pl

storage = {
    "aws_access_key_id": "<access key id>",
    "aws_secret_access_key": "<secret access key>",
    "aws_region": "us-east-1",
}
spans = pl.scan_delta("s3://my-bucket/traces/spans", storage_options=storage)
messages = pl.scan_delta("s3://my-bucket/traces/messages", storage_options=storage)
ms = (pl.col("end_time_unix_nano") - pl.col("start_time_unix_nano")) / 1e6
model_call = pl.col("operation_name").is_in(["chat", "generate_content", "text_completion"])


def attr(key):
    """A span attribute's value (span_attributes is a map)."""
    return pl.col("span_attributes").map.get(key)
```

```python
# 1. One trace, by its trace_id
(
    spans.filter(pl.col("trace_id") == "4bf92f3577b34da6a3ce929d0e0e4736", pl.col("signal").is_null())
    .sort("start_time_unix_nano")
    .select("span_id", "parent_span_id", "name", "operation_name", "request_model", ms.alias("ms"), "status_code")
    .collect()
)
```

```python
# 2. A conversation rebuilt in order: each call's input, then its output
calls = spans.filter(
    pl.col("topic") == "acme/support-42",
    pl.col("conversation_id") == "support-42",
    pl.col("operation_name") == "chat",
)
sides = [
    calls.select(
        "span_id", "start_time_unix_nano", "topic", "dt",
        side=pl.lit(side), hash=pl.col(f"{side}_messages"),
        i=pl.int_ranges(1, pl.col(f"{side}_messages").list.len() + 1),
    ).explode("hash", "i")
    for side in ("input", "output")
]
(
    pl.concat(sides)
    .join(messages, on=["topic", "dt", "hash"])
    .sort("start_time_unix_nano", "side", "i")
    .select("span_id", "side", "i", "role", "content")
    .collect()
)
```

```python
# 3. Tokens and cost per model per day, over model calls alone (an agent's span may carry
#    its calls' usage, summed); the prices, USD per million tokens, are yours
prices = pl.LazyFrame(
    {"request_model": ["gpt-5", "claude-sonnet-4-5"], "input_usd": [1.25, 3.0], "output_usd": [10.0, 15.0]}
)
cost = pl.col("input_tokens") * pl.col("input_usd") + pl.col("output_tokens") * pl.col("output_usd")
(
    spans.filter(model_call)
    .join(prices, on="request_model")
    .group_by("dt", "request_model")
    .agg(
        calls=pl.len(),
        input_tokens=pl.col("input_tokens").sum(),
        output_tokens=pl.col("output_tokens").sum(),
        usd=(cost.sum() / 1e6).round(6),
    )
    .sort("dt", "request_model")
    .collect()
)
```

```python
# 4. p50 and p95 latency per operation, in milliseconds
(
    spans.filter(pl.col("signal").is_null())
    .group_by("operation_name")
    .agg(spans=pl.len(), p50_ms=ms.quantile(0.5, "linear"), p95_ms=ms.quantile(0.95, "linear"))
    .sort("operation_name")
    .collect()
)
```

```python
# 5. Failed calls and their errors (status_code 2: OTLP's ERROR)
(
    spans.filter(pl.col("status_code") == 2)
    .sort("start_time_unix_nano")
    .select("start_time_unix_nano", "conversation_id", "name", "status_message", error_type=attr("error.type"))
    .collect()
)
```

```python
# 6. Tool calls by name
(
    spans.filter(pl.col("operation_name") == "execute_tool")
    .group_by(tool=attr("gen_ai.tool.name"))
    .agg(calls=pl.len(), failed=(pl.col("status_code") == 2).sum(), avg_ms=ms.mean())
    .sort(["calls", "tool"], descending=[True, False])
    .collect()
)
```

```python
# 7. A content search over messages, each message of a conversation once
(
    messages.filter(pl.col("content").str.contains("(?i)checkout_total"), pl.col("conversation_id").is_not_null())
    .group_by("conversation_id", "hash", "role", "content")
    .agg(pl.col("first_seen_ns").min())
    .sort("first_seen_ns", "conversation_id", "role")
    .select("conversation_id", "role", pl.col("content").str.json_path_match("$.parts[0].content").alias("text"), "first_seen_ns")
    .collect()
)
```

```python
# 8. Conversations, model calls and their tokens per user over the last 7 days (UTC)
since = (datetime.now(timezone.utc).date() - timedelta(days=6)).isoformat()
(
    spans.filter(pl.col("dt") >= since, pl.col("signal").is_null())
    .group_by(user_id=attr("user.id"))
    .agg(
        conversations=pl.col("conversation_id").drop_nulls().n_unique(),
        calls=model_call.sum(),
        tokens=(pl.col("input_tokens") + pl.col("output_tokens")).filter(model_call).sum(),
    )
    .sort("user_id")
    .collect()
)
```

```python
# A log record with its span: the same trace_id and span_id
logs = spans.filter(pl.col("signal") == "log", pl.col("trace_id") == "4bf92f3577b34da6a3ce929d0e0e4736")
calls = spans.filter(pl.col("signal").is_null()).select("trace_id", "span_id", "name", "request_model")
(
    logs.select("trace_id", "span_id", "event_name", "body")
    .join(calls, on=["trace_id", "span_id"])
    .select("name", "request_model", "event_name", "body")
    .collect()
)
```

## pyarrow

`deltalake` hands a table to pyarrow as a dataset, filtered by partition and statistics before a
file is read (`pip install deltalake pyarrow`). With no `storage_options`, the AWS environment
(variables, profile, instance role) is read.

```python
import pyarrow.compute as pc
from deltalake import DeltaTable

storage = {
    "aws_access_key_id": "<access key id>",
    "aws_secret_access_key": "<secret access key>",
    "aws_region": "us-east-1",
}
spans = DeltaTable("s3://my-bucket/traces/spans", storage_options=storage).to_pyarrow_dataset()

# 1. One trace, by its trace_id
trace = spans.to_table(
    columns=["span_id", "parent_span_id", "name", "start_time_unix_nano", "end_time_unix_nano"],
    filter=(pc.field("trace_id") == "4bf92f3577b34da6a3ce929d0e0e4736") & pc.field("signal").is_null(),
).sort_by("start_time_unix_nano")

# 3. Tokens per model per day, over model calls alone
tokens = (
    spans.to_table(
        columns=["dt", "request_model", "input_tokens", "output_tokens"],
        filter=pc.field("operation_name").isin(["chat", "generate_content", "text_completion"]),
    )
    .group_by(["dt", "request_model"])
    .aggregate([("input_tokens", "sum"), ("output_tokens", "sum")])
    .sort_by([("dt", "ascending"), ("request_model", "ascending")])
)
```

## DataFusion

`deltalake`'s `QueryBuilder` is DataFusion's SQL over Delta tables, in the same package. With
no `storage_options`, the AWS environment is read. `percentile_cont` is exact;
`approx_percentile_cont` (a t-digest) is the cheaper, approximate one for many spans.

```python
from deltalake import DeltaTable, QueryBuilder

storage = {
    "aws_access_key_id": "<access key id>",
    "aws_secret_access_key": "<secret access key>",
    "aws_region": "us-east-1",
}
qb = QueryBuilder()
qb.register("spans", DeltaTable("s3://my-bucket/traces/spans", storage_options=storage))
qb.register("messages", DeltaTable("s3://my-bucket/traces/messages", storage_options=storage))

# 2. A conversation rebuilt in order: each call's input
rebuilt = qb.execute("""
    WITH calls AS (
        SELECT span_id, start_time_unix_nano, topic, dt,
               unnest(input_messages) AS hash,
               unnest(range(1, CAST(cardinality(input_messages) AS BIGINT) + 1)) AS i
        FROM spans
        WHERE topic = 'acme/support-42' AND conversation_id = 'support-42' AND operation_name = 'chat'
    )
    SELECT c.span_id, c.i, m.role, m.content
    FROM calls c JOIN messages m ON m.topic = c.topic AND m.dt = c.dt AND m.hash = c.hash
    ORDER BY c.start_time_unix_nano, c.i
""").read_all()

# 4. p50 and p95 latency per operation, in milliseconds
latency = qb.execute("""
    SELECT operation_name, count(*) AS spans,
           percentile_cont((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.5) AS p50_ms,
           percentile_cont((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.95) AS p95_ms
    FROM spans WHERE signal IS NULL
    GROUP BY operation_name ORDER BY operation_name
""").read_all()
```

## ClickHouse (not tested)

The `deltaLake` table function reads a table over S3's HTTPS URL. With no keys (`deltaLake(url)`)
and `use_environment_credentials` on in the server's `s3` config, it reads the AWS environment or
the instance role; otherwise keep the keys in a named collection, out of each query:

```sql
CREATE NAMED COLLECTION traces AS
    url = 'https://my-bucket.s3.us-east-1.amazonaws.com/traces/',
    access_key_id = '<access key id>',
    secret_access_key = '<secret access key>';
```

```sql
-- 2. A conversation rebuilt in order: each call's input
WITH calls AS (
    SELECT span_id, start_time_unix_nano, topic, dt, hash, i
    FROM deltaLake(traces, url = 'https://my-bucket.s3.us-east-1.amazonaws.com/traces/spans/')
    ARRAY JOIN input_messages AS hash, arrayEnumerate(input_messages) AS i
    WHERE topic = 'acme/support-42' AND conversation_id = 'support-42' AND operation_name = 'chat'
)
SELECT c.span_id, c.i, m.role, m.content
FROM calls AS c
INNER JOIN deltaLake(traces, url = 'https://my-bucket.s3.us-east-1.amazonaws.com/traces/messages/') AS m
    ON m.topic = c.topic AND m.dt = c.dt AND m.hash = c.hash
ORDER BY c.start_time_unix_nano, c.i;
```

```sql
-- 4. p50 and p95 latency per operation, in milliseconds
SELECT operation_name, count() AS spans,
       quantileExact(0.5)((end_time_unix_nano - start_time_unix_nano) / 1e6) AS p50_ms,
       quantileExact(0.95)((end_time_unix_nano - start_time_unix_nano) / 1e6) AS p95_ms
FROM deltaLake(traces, url = 'https://my-bucket.s3.us-east-1.amazonaws.com/traces/spans/')
WHERE signal IS NULL
GROUP BY operation_name
ORDER BY operation_name;
```

## Spark (not tested)

PySpark 4.0 with Delta Lake 4.0 and Hadoop's S3A, whose default credential chain reads the AWS
environment, profile or instance role. Only with none of those, set
`spark.hadoop.fs.s3a.access.key` and `spark.hadoop.fs.s3a.secret.key` too.

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("traces")
    .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.0,org.apache.hadoop:hadoop-aws:3.4.1")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.read.format("delta").load("s3a://my-bucket/traces/spans").createOrReplaceTempView("spans")
spark.read.format("delta").load("s3a://my-bucket/traces/messages").createOrReplaceTempView("messages")

# 2. A conversation rebuilt in order: each call's input (posexplode counts from 0)
spark.sql("""
    WITH calls AS (
        SELECT span_id, start_time_unix_nano, topic, dt, i, hash
        FROM spans LATERAL VIEW posexplode(input_messages) t AS i, hash
        WHERE topic = 'acme/support-42' AND conversation_id = 'support-42' AND operation_name = 'chat'
    )
    SELECT c.span_id, c.i, m.role, m.content
    FROM calls c JOIN messages m ON m.topic = c.topic AND m.dt = c.dt AND m.hash = c.hash
    ORDER BY c.start_time_unix_nano, c.i
""").show(truncate=False)

# 8. Conversations per user over the last 7 days (the session's time zone: set it to UTC)
spark.sql("""
    SELECT span_attributes['user.id'] AS user_id, count(DISTINCT conversation_id) AS conversations
    FROM spans
    WHERE dt >= date_format(date_sub(current_date(), 6), 'yyyy-MM-dd') AND signal IS NULL
    GROUP BY 1 ORDER BY 1
""").show()
```

## Trino (not tested)

Trino's Delta Lake connector, with a file metastore on the same bucket. The catalog,
`etc/catalog/delta.properties`, takes the keys from the server's environment; leave the two key
lines out to use the instance role:

```properties
connector.name=delta_lake
hive.metastore=file
hive.metastore.catalog.dir=s3://my-bucket/trino-metastore
delta.register-table-procedure.enabled=true
fs.native-s3.enabled=true
s3.region=us-east-1
s3.aws-access-key=${ENV:AWS_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:AWS_SECRET_ACCESS_KEY}
```

Register the tables once:

```sql
CREATE SCHEMA delta.traces;
CALL delta.system.register_table(schema_name => 'traces', table_name => 'spans', table_location => 's3://my-bucket/traces/spans');
CALL delta.system.register_table(schema_name => 'traces', table_name => 'messages', table_location => 's3://my-bucket/traces/messages');
```

```sql
-- 2. A conversation rebuilt in order: each call's input
SELECT s.span_id, t.i, m.role, m.content
FROM delta.traces.spans s
CROSS JOIN UNNEST(s.input_messages) WITH ORDINALITY AS t(hash, i)
JOIN delta.traces.messages m ON m.topic = s.topic AND m.dt = s.dt AND m.hash = t.hash
WHERE s.topic = 'acme/support-42' AND s.conversation_id = 'support-42' AND s.operation_name = 'chat'
ORDER BY s.start_time_unix_nano, t.i;
```

```sql
-- 3. Tokens per model per day, over model calls alone
SELECT dt, request_model, count(*) AS calls,
       sum(input_tokens) AS input_tokens, sum(output_tokens) AS output_tokens
FROM delta.traces.spans
WHERE operation_name IN ('chat', 'generate_content', 'text_completion')
GROUP BY dt, request_model
ORDER BY dt, request_model;
```

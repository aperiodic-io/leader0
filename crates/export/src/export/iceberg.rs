//! Iceberg v2 export (`ExportFormat::Iceberg`).
//!
//! A lightweight Iceberg writer using the node's own Parquet writer: metadata JSON versions
//! under `metadata/v<N>.metadata.json`, Avro manifest lists and manifests, and data files under
//! `data/`. Commits use optimistic conditional creation of the next metadata version, like the
//! Delta path; a refused create reads the winner and retries unless a log this node read moved.
use super::Host;
use super::bounds;
use super::*;
use apache_avro::types::Value as Avro;
use apache_avro::{Reader as AvroReader, Schema as AvroSchema, Writer as AvroWriter};

const FORMAT_VERSION: u8 = 2;
test_pub! {
/// How many snapshots (and log entries) the metadata keeps: each holds every watermark, so
/// nothing a restart needs is in an older one, and a commit's cost stays bounded.
const KEEP_SNAPSHOTS: usize = 100;
}
const ENVELOPE_NAMES: [&str; 8] = [
    "stream",
    "writer",
    "epoch",
    "seq",
    "event_time_us",
    "accept_ms",
    "key",
    "payload",
];

// ---- Metadata JSON (Iceberg v2) ----

test_pub! {
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Metadata {
    format_version: u8,
    table_uuid: String,
    location: String,
    pub last_sequence_number: i64,
    last_updated_ms: i64,
    last_column_id: i32,
    current_schema_id: i32,
    pub schemas: Vec<SchemaJson>,
    default_spec_id: i32,
    partition_specs: Vec<PartitionSpecJson>,
    last_partition_id: i32,
    sort_orders: Vec<SortOrderJson>,
    default_sort_order_id: i32,
    properties: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<SnapshotJson>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    snapshot_log: Vec<SnapshotLogJson>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    metadata_log: Vec<MetadataLogJson>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    refs: BTreeMap<String, RefJson>,
}
}

test_pub! {
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SchemaJson {
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "schema-id")]
    schema_id: i32,
    pub fields: Vec<FieldJson>,
}
}

test_pub! {
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FieldJson {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    ty: serde_json::Value,
}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PartitionSpecJson {
    spec_id: i32,
    fields: Vec<PartitionFieldJson>,
}

test_pub! {
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PartitionFieldJson {
    pub source_id: i32,
    pub field_id: i32,
    pub name: String,
    transform: String,
}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SortOrderJson {
    order_id: i32,
    fields: Vec<serde_json::Value>,
}

test_pub! {
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SnapshotJson {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: SummaryJson,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
}
}

test_pub! {
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SummaryJson {
    pub operation: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, String>,
}
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SnapshotLogJson {
    snapshot_id: i64,
    timestamp_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct MetadataLogJson {
    metadata_file: String,
    timestamp_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RefJson {
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "type")]
    kind: String,
}

// ---- Avro manifest list ----

test_pub! {
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ManifestFileAvro {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: i64,
    pub existing_rows_count: i64,
    pub deleted_rows_count: i64,
    pub partitions: Option<Vec<FieldSummaryAvro>>,
    pub key_metadata: Option<Vec<u8>>,
}
}

test_pub! {
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct FieldSummaryAvro {
    pub contains_null: bool,
    contains_nan: Option<bool>,
    #[serde(with = "apache_avro::serde::bytes_opt")]
    pub lower_bound: Option<Vec<u8>>,
    #[serde(with = "apache_avro::serde::bytes_opt")]
    pub upper_bound: Option<Vec<u8>>,
}
}

// ---- Iceberg schema from ExportConfig ----

test_pub! {
fn kind_type(kind: Kind) -> Result<(&'static str, bool)> {
    // bool: UTF8 converted type
    Ok(match kind {
        Kind::String => ("string", true),
        Kind::Long => ("long", false),
        Kind::Double => ("double", false),
        Kind::Map | Kind::List => {
            bail!("export.format iceberg: map and list columns are not supported")
        }
    })
}
}

test_pub! {
fn ice_fields(cfg: &ExportConfig) -> Result<Vec<FieldJson>> {
    let mut fields = vec![
        FieldJson {
            id: 1,
            name: "stream".into(),
            required: true,
            ty: "string".into(),
        },
        FieldJson {
            id: 2,
            name: "writer".into(),
            required: true,
            ty: "string".into(),
        },
        FieldJson {
            id: 3,
            name: "epoch".into(),
            required: true,
            ty: "long".into(),
        },
        FieldJson {
            id: 4,
            name: "seq".into(),
            required: true,
            ty: "long".into(),
        },
        FieldJson {
            id: 5,
            name: "event_time_us".into(),
            required: true,
            ty: "long".into(),
        },
        FieldJson {
            id: 6,
            name: "accept_ms".into(),
            required: true,
            ty: "long".into(),
        },
        FieldJson {
            id: 7,
            name: "key".into(),
            required: true,
            ty: "binary".into(),
        },
        FieldJson {
            id: 8,
            name: "payload".into(),
            required: true,
            ty: "binary".into(),
        },
    ];
    for c in &cfg.columns {
        let (t, _) = kind_type(c.kind)?;
        fields.push(FieldJson {
            id: fields.len() as i32 + 1,
            name: c.name.clone(),
            required: false,
            ty: t.into(),
        });
    }
    for name in cfg.layout().columns() {
        let required = name != cfg.key.as_ref().map_or("", |k| k.name.as_str());
        fields.push(FieldJson {
            id: fields.len() as i32 + 1,
            name: name.clone(),
            required,
            ty: "string".into(),
        });
    }
    Ok(fields)
}
}

test_pub! {
fn partition_fields(cfg: &ExportConfig, fields: &[FieldJson]) -> Result<Vec<PartitionFieldJson>> {
    let mut out = vec![];
    for (i, name) in cfg.layout().columns().into_iter().enumerate() {
        let source = fields
            .iter()
            .find(|f| f.name == name)
            .with_context(|| format!("partition column {name} is not in the schema"))?;
        out.push(PartitionFieldJson {
            source_id: source.id,
            field_id: 1000 + i as i32,
            name,
            transform: "identity".into(),
        });
    }
    Ok(out)
}
}

test_pub! {
fn schema_json(cfg: &ExportConfig) -> Result<(SchemaJson, Vec<PartitionFieldJson>, i32)> {
    let fields = ice_fields(cfg)?;
    let last_column_id = fields.iter().map(|f| f.id).max().unwrap_or(0);
    let parts = partition_fields(cfg, &fields)?;
    let schema = SchemaJson {
        kind: "struct".into(),
        schema_id: 0,
        fields,
    };
    Ok((schema, parts, last_column_id))
}
}

test_pub! {
fn new_metadata(cfg: &ExportConfig, location: &str, now: u64) -> Result<Metadata> {
    let (schema, parts, last_column_id) = schema_json(cfg)?;
    let last_partition_id = parts.iter().map(|p| p.field_id).max().unwrap_or(999);
    Ok(Metadata {
        format_version: FORMAT_VERSION,
        table_uuid: uuid_v4(),
        location: location.trim_end_matches('/').to_string(),
        last_sequence_number: 0,
        last_updated_ms: now as i64,
        last_column_id,
        current_schema_id: 0,
        schemas: vec![schema],
        default_spec_id: 0,
        partition_specs: vec![PartitionSpecJson {
            spec_id: 0,
            fields: parts,
        }],
        last_partition_id,
        sort_orders: vec![SortOrderJson {
            order_id: 0,
            fields: vec![],
        }],
        default_sort_order_id: 0,
        properties: BTreeMap::new(),
        current_snapshot_id: None,
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        refs: BTreeMap::new(),
    })
}
}

test_pub! {
fn uuid_v4() -> String {
    let b: [u8; 16] = rand::random();
    let mut h = String::with_capacity(36);
    for (i, x) in b.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            h.push('-');
        }
        let x = match i {
            6 => (x & 0x0f) | 0x40,
            8 => (x & 0x3f) | 0x80,
            _ => *x,
        };
        h.push_str(&format!("{x:02x}"));
    }
    h
}
}

test_pub! {
fn checkpoint_metadata(cfg: &ExportConfig, m: &Metadata) -> Result<()> {
    ensure!(
        m.format_version == FORMAT_VERSION,
        "Iceberg table format version {}: this node writes 2",
        m.format_version
    );
    let (schema, parts, _) = schema_json(cfg)?;
    let cur = m
        .schemas
        .iter()
        .find(|s| s.schema_id == m.current_schema_id)
        .context("Iceberg metadata has no current schema")?;
    let spec = m
        .partition_specs
        .iter()
        .find(|s| s.spec_id == m.default_spec_id)
        .context("Iceberg metadata has no default partition spec")?;
    ensure!(
        *cur == schema && spec.fields == parts,
        "the Iceberg table is partitioned or typed otherwise than export's hour, key and columns say: they are fixed for a table"
    );
    Ok(())
}
}

fn read_metadata_bytes(bytes: &[u8], cfg: &ExportConfig, location: &str) -> Result<Metadata> {
    let metadata: Metadata = serde_json::from_slice(bytes)?;
    checkpoint_metadata(cfg, &metadata)?;
    ensure!(
        metadata.location.trim_end_matches('/') == location.trim_end_matches('/'),
        "Iceberg table at {} has location {}, not {location}",
        cfg.url,
        metadata.location
    );
    Ok(metadata)
}

// ---- Avro encoding ----

test_pub! {
fn record(pairs: Vec<(&str, Avro)>) -> Avro {
    Avro::Record(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}
}

test_pub! {
fn opt(v: Option<Avro>) -> Avro {
    match v {
        Some(v) => Avro::Union(1, Box::new(v)),
        None => Avro::Union(0, Box::new(Avro::Null)),
    }
}
}

test_pub! {
fn manifest_schema(parts: &[PartitionFieldJson]) -> Result<AvroSchema> {
    let pfields = parts
        .iter()
        .map(|p| {
            format!(
                r#"{{"name":"{}","type":["null","string"],"default":null,"field-id":{}}}"#,
                p.name, p.field_id
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let schema = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","default":0,"field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[__PARTITION_FIELDS__]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140},{"name":"first_row_id","type":["null","long"],"default":null,"field-id":142},{"name":"referenced_data_file","type":["null","string"],"default":null,"field-id":143},{"name":"content_offset","type":["null","long"],"default":null,"field-id":144},{"name":"content_size_in_bytes","type":["null","long"],"default":null,"field-id":145}]},"field-id":2}]}"#
    .replace("__PARTITION_FIELDS__", &pfields);
    let mut schema = AvroSchema::parse_str(&schema)?;
    mark_logical_maps(&mut schema)?;
    Ok(schema)
}
}

/// apache-avro's text parser drops `logicalType: map` from array maps; the Iceberg Rust writer
/// puts it there programmatically and readers (DuckDB) use it to type the map columns.
fn mark_logical_maps(schema: &mut AvroSchema) -> Result<()> {
    const MAPS: [&str; 6] = [
        "column_sizes",
        "value_counts",
        "null_value_counts",
        "nan_value_counts",
        "lower_bounds",
        "upper_bounds",
    ];
    fn walk(schema: &mut AvroSchema) -> Result<()> {
        if let AvroSchema::Record(r) = schema {
            for f in &mut r.fields {
                if MAPS.contains(&f.name.as_str()) {
                    if let AvroSchema::Union(u) = &f.schema {
                        let variants = u.variants();
                        if variants.len() == 2
                            && let AvroSchema::Array(a) = &variants[1]
                        {
                            let mut a = a.clone();
                            a.attributes.insert(
                                "logicalType".into(),
                                serde_json::Value::String("map".into()),
                            );
                            let union = apache_avro::schema::UnionSchema::new(vec![
                                AvroSchema::Null,
                                AvroSchema::Array(a),
                            ])
                            .expect("null and an array are distinct union variants");
                            f.schema = AvroSchema::Union(union);
                        }
                    }
                } else {
                    walk(&mut f.schema)?;
                }
            }
        }
        Ok(())
    }
    walk(schema)
}

fn partition_values(part: &Part, layout: &Layout) -> Vec<Option<String>> {
    layout
        .columns()
        .into_iter()
        .map(|c| part.value(&c))
        .collect()
}

test_pub! {
fn entry_value(
    status: i32,
    snapshot_id: Option<i64>,
    seq: Option<i64>,
    file_seq: Option<i64>,
    file: &IceFile,
    layout: &Layout,
) -> Avro {
    let parts = partition_values(&file.part, layout);
    let partition = Avro::Record(
        layout
            .columns()
            .into_iter()
            .zip(parts)
            .map(|(k, v)| (k, opt(v.map(Avro::String))))
            .collect(),
    );
    let empty = || opt(Some(Avro::Array(vec![])));
    let data_file = record(vec![
        ("content", Avro::Int(0)),
        ("file_path", Avro::String(file.uri.clone())),
        ("file_format", Avro::String("PARQUET".into())),
        ("partition", partition),
        ("record_count", Avro::Long(file.rows as i64)),
        ("file_size_in_bytes", Avro::Long(file.size as i64)),
        ("column_sizes", empty()),
        ("value_counts", empty()),
        ("null_value_counts", empty()),
        ("nan_value_counts", empty()),
        ("lower_bounds", empty()),
        ("upper_bounds", empty()),
        ("key_metadata", opt(None)),
        ("split_offsets", opt(Some(Avro::Array(vec![Avro::Long(4)])))),
        ("equality_ids", opt(None)),
        ("sort_order_id", opt(None)),
        ("first_row_id", opt(None)),
        ("referenced_data_file", opt(None)),
        ("content_offset", opt(None)),
        ("content_size_in_bytes", opt(None)),
    ]);
    record(vec![
        ("status", Avro::Int(status)),
        ("snapshot_id", opt(snapshot_id.map(Avro::Long))),
        ("sequence_number", opt(seq.map(Avro::Long))),
        ("file_sequence_number", opt(file_seq.map(Avro::Long))),
        ("data_file", data_file),
    ])
}
}

test_pub! {
fn write_manifest_bytes(
    schema: &AvroSchema,
    table_schema: &SchemaJson,
    parts: &[PartitionFieldJson],
    entries: &[Avro],
) -> Result<Vec<u8>> {
    let mut w = AvroWriter::new(schema, Vec::new())?;
    w.add_user_metadata("schema".into(), serde_json::to_vec(table_schema)?)?;
    w.add_user_metadata("schema-id".into(), table_schema.schema_id.to_string())?;
    w.add_user_metadata("partition-spec".into(), serde_json::to_vec(parts)?)?;
    w.add_user_metadata("partition-spec-id".into(), "0")?;
    w.add_user_metadata("format-version".into(), "2")?;
    w.add_user_metadata("content".into(), "data")?;
    for e in entries {
        w.append_value_ref(e)?;
    }
    Ok(w.into_inner()?)
}
}

test_pub! {
pub(super) const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519}]}"#;
}

test_pub! {
fn write_manifest_list_bytes(
    snapshot_id: i64,
    parent: Option<i64>,
    seq: i64,
    manifests: &[ManifestFileAvro],
) -> Result<Vec<u8>> {
    let schema = AvroSchema::parse_str(MANIFEST_LIST_SCHEMA)?;
    let mut w = AvroWriter::new(&schema, Vec::new())?;
    w.add_user_metadata("snapshot-id".into(), snapshot_id.to_string())?;
    let parent = parent.map_or_else(|| "null".into(), |p| p.to_string());
    w.add_user_metadata("parent-snapshot-id".into(), parent)?;
    w.add_user_metadata("sequence-number".into(), seq.to_string())?;
    w.add_user_metadata("format-version".into(), "2")?;
    for m in manifests {
        let v = apache_avro::to_value(m)?.resolve(&schema)?;
        w.append_value_ref(&v)?;
    }
    Ok(w.into_inner()?)
}
}

/// A reader of an Avro file from the store, its writer schema read (the header) and checked.
///
/// `apache-avro` decodes a value by the writer schema in the file's own header, by a recursion
/// a level of the value: a schema that names a type and refers to it again (a record holding
/// itself) nests a value as deep as its bytes go, and the stack overflowed, which aborts the
/// process (code review of this change:
/// `a_manifest_whose_schema_refers_to_itself_is_refused_before_it_is_decoded`). Neither this
/// node's manifests nor Iceberg's refer to a named type, so one that does is refused; without a
/// reference a value nests no deeper than its schema, whose JSON `serde_json` reads to 128
/// levels at most.
fn avro_reader(bytes: &[u8]) -> Result<AvroReader<'static, std::io::Cursor<Vec<u8>>>> {
    let plain = bounds::avro_plain(bytes, bounds::INFLATED_BYTES)?;
    let reader = AvroReader::new(&plain.bytes[..])?;
    let mut todo = vec![reader.writer_schema()];
    while let Some(s) = todo.pop() {
        match s {
            AvroSchema::Ref { name } => bail!("an Avro schema that refers to {name}"),
            AvroSchema::Record(r) => {
                ensure!(
                    r.fields.iter().all(|f| avro_min_bytes(&f.schema) > 0),
                    "an Avro record of a field no bytes encode"
                );
                todo.extend(r.fields.iter().map(|f| &f.schema))
            }
            AvroSchema::Array(a) => {
                ensure!(
                    avro_min_bytes(&a.items) > 0,
                    "an Avro array of items no bytes encode"
                );
                todo.push(&a.items)
            }
            AvroSchema::Map(m) => todo.push(&m.types),
            AvroSchema::Union(u) => todo.extend(u.variants()),
            _ => {}
        }
    }
    let mut budget = bounds::Budget::new(bounds::FILE_BYTES);
    for (values, at) in &plain.blocks {
        let block = &plain.bytes[at.clone()];
        bounds::avro_block(reader.writer_schema(), *values, &mut budget, block)?;
    }
    drop(reader);
    Ok(AvroReader::new(std::io::Cursor::new(plain.bytes))?)
}

/// The fewest bytes a value of `s` encodes in. An array's items are counted by its blocks'
/// counts, so where they take no bytes (null, a record of nulls, a fixed of none) a few bytes
/// make as many values as a count says: a 126-byte manifest list took 1.8 GB (a second code
/// review of this change; `apache-avro` bounds each array, not a value). An array of such
/// items is refused (`avro_reader`), so a value holds no more items than its block has bytes,
/// inflated: a file's deflated blocks inflate to `bounds::INFLATED_BYTES` in all (`avro_plain`).
/// (`s` holds no reference, `avro_reader`, so the recursion is the schema's depth: its JSON's.)
fn avro_min_bytes(s: &AvroSchema) -> usize {
    use apache_avro::schema::InnerDecimalSchema;
    match s {
        AvroSchema::Null => 0,
        AvroSchema::Record(r) => r.fields.iter().map(|f| avro_min_bytes(&f.schema)).sum(),
        AvroSchema::Fixed(f) => f.size,
        AvroSchema::Decimal(d) => match &d.inner {
            InnerDecimalSchema::Fixed(f) => f.size,
            InnerDecimalSchema::Bytes => 1,
        },
        // (a duration's 12 bytes, a varint, a length, a count, a union's index or a float: one
        // at least, all a caller asks of these)
        _ => 1,
    }
}

test_pub! {
pub(super) fn read_manifest_list_bytes(bytes: &[u8]) -> Result<Vec<ManifestFileAvro>> {
    let reader = avro_reader(bytes)?;
    let mut out = vec![];
    for v in reader {
        let m = apache_avro::from_value::<ManifestFileAvro>(&v?)?;
        // (this node writes data manifests alone: one of deletes is not read as data)
        ensure!(
            m.content == 0,
            "{}: a manifest of content {}, not of data files",
            m.manifest_path,
            m.content
        );
        out.push(m);
    }
    Ok(out)
}
}

test_pub! {
fn avro_field<'a>(v: &'a Avro, name: &str) -> Result<&'a Avro> {
    match v {
        Avro::Record(fields) => fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v)
            .with_context(|| format!("Avro record has no {name}")),
        other => bail!("expected an Avro record, got {other:?}"),
    }
}
}

test_pub! {
fn un_union(v: &Avro) -> &Avro {
    match v {
        Avro::Union(_, inner) => inner,
        v => v,
    }
}
}

test_pub! {
fn avro_str(v: &Avro) -> Result<String> {
    match un_union(v) {
        Avro::String(s) => Ok(s.clone()),
        other => bail!("expected Avro string, got {other:?}"),
    }
}
}

test_pub! {
fn avro_i64(v: &Avro) -> Result<i64> {
    match un_union(v) {
        Avro::Long(n) => Ok(*n),
        Avro::Int(n) => Ok(*n as i64),
        other => bail!("expected Avro long, got {other:?}"),
    }
}
}

test_pub! {
fn avro_opt_i64(v: &Avro) -> Result<Option<i64>> {
    match un_union(v) {
        Avro::Null => Ok(None),
        _ => Ok(Some(avro_i64(v)?)),
    }
}
}

test_pub! {
struct RawEntry {
    status: i32,
    snapshot_id: Option<i64>,
    seq: Option<i64>,
    file_seq: Option<i64>,
    uri: String,
    pub rows: u64,
    size: u64,
    pub partition: Vec<Option<String>>,
}
}

test_pub! {
fn read_manifest_entries(bytes: &[u8], parts: &[PartitionFieldJson]) -> Result<Vec<RawEntry>> {
    let reader = avro_reader(bytes)?;
    let mut out = vec![];
    for v in reader {
        let v = v?;
        // (0 EXISTING, 1 ADDED, 2 DELETED: any other is no status a live file is read by)
        let status = avro_i64(avro_field(&v, "status")?)?;
        ensure!(
            (0..=2).contains(&status),
            "an Avro manifest entry of status {status}"
        );
        let status = status as i32;
        let snapshot_id = avro_opt_i64(avro_field(&v, "snapshot_id")?)?;
        let seq = avro_opt_i64(avro_field(&v, "sequence_number")?)?;
        let file_seq = avro_opt_i64(avro_field(&v, "file_sequence_number")?)?;
        let df = un_union(avro_field(&v, "data_file")?);
        let uri = avro_str(avro_field(df, "file_path")?)?;
        // (a delete file, content 1 or 2, is not read as one of data)
        let content = avro_i64(avro_field(df, "content")?)?;
        ensure!(content == 0, "{uri}: a file of content {content}, not data");
        let rows = u64::try_from(avro_i64(avro_field(df, "record_count")?)?)
            .context("an Avro manifest record count outside a u64")?;
        let size = u64::try_from(avro_i64(avro_field(df, "file_size_in_bytes")?)?)
            .context("an Avro manifest file size outside a u64")?;
        let p = un_union(avro_field(df, "partition")?);
        let mut partition = vec![];
        for pf in parts {
            let val = un_union(avro_field(p, &pf.name)?);
            partition.push(match val {
                Avro::Null => None,
                Avro::String(s) => Some(s.clone()),
                other => bail!("partition field {} is not a string: {other:?}", pf.name),
            });
        }
        out.push(RawEntry {
            status,
            snapshot_id,
            seq,
            file_seq,
            uri,
            rows,
            size,
            partition,
        });
    }
    Ok(out)
}
}

// ---- Live table state ----

test_pub! {
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IceFile {
    /// Path under the table root (`data/...`).
    pub rel: String,
    /// Full Iceberg file URI (under the table location).
    pub uri: String,
    pub part: Part,
    pub size: u64,
    pub rows: u64,
    pub max_accept_ms: u64,
    pub max_epoch: u64,
    /// Its oldest row's epoch (`Exporter::mixed`).
    pub min_epoch: u64,
}
}

#[derive(Clone, Debug)]
struct IceEntry {
    file: IceFile,
    snapshot_id: i64,
    seq: i64,
    file_seq: i64,
}

test_pub! {
#[derive(Clone, Debug)]
pub(crate) struct IceManifest {
    record: ManifestFileAvro,
    entries: Vec<IceEntry>,
}
}

test_pub! {
#[derive(Clone, Debug)]
pub(crate) struct IceTable {
    pub location: String,
    pub version: u64,
    pub last_seq: i64,
    pub metadata: Metadata,
    pub manifests: Vec<IceManifest>,
    pub files: BTreeMap<String, IceFile>,
    pub watermarks: BTreeMap<String, u64>,
    pub removed: BTreeMap<String, u64>,
}
}

fn file_name(r: u128, epochs: (u64, u64), max_accept_ms: u64, rows: u64) -> String {
    let (min, max) = epochs;
    format!("{r:032x}-{min}-{max}-{max_accept_ms}-{rows}.parquet")
}

test_pub! {
/// A data file's oldest and newest epochs, its newest accept time and its rows, by its name.
fn parse_file_name(rel: &str) -> Result<((u64, u64), u64, u64)> {
    let name = rel
        .rsplit('/')
        .next()
        .context("a file path without a name")?;
    let stem = name
        .strip_suffix(".parquet")
        .with_context(|| format!("not a Parquet data file: {rel}"))?;
    let p: Vec<&str> = stem.split('-').collect();
    ensure!(p.len() == 5, "a data file name in an unknown format: {rel}");
    Ok(((p[1].parse()?, p[2].parse()?), p[3].parse()?, p[4].parse()?))
}
}

test_pub! {
fn part_from_values(cfg: &ExportConfig, values: &[Option<String>]) -> Result<Part> {
    let layout = cfg.layout();
    let cols = layout.columns();
    ensure!(
        cols.len() == values.len(),
        "Iceberg partition has {} values, expected {}",
        values.len(),
        cols.len()
    );
    let mut topic = None;
    let mut dt = None;
    let mut hr = None;
    let mut key = None;
    for (name, v) in cols.into_iter().zip(values) {
        match name.as_str() {
            "topic" => topic = v.clone(),
            "dt" => dt = v.clone(),
            "hr" => {
                let h = v
                    .as_deref()
                    .context("Iceberg partition hr is null")?
                    .parse::<u8>()
                    .context("Iceberg partition hr is not an hour")?;
                ensure!(h < 24, "Iceberg partition hr {h} is not an hour");
                hr = Some(h);
            }
            other => key = Some((other.to_string(), v.clone())),
        }
    }
    Ok(Part {
        topic: topic.context("Iceberg partition topic is null")?,
        key,
        dt: dt.context("Iceberg partition dt is null")?,
        hr,
    })
}
}

test_pub! {
fn strip_location<'a>(uri: &'a str, location: &str) -> Result<&'a str> {
    let prefix = format!("{}/", location.trim_end_matches('/'));
    uri.strip_prefix(&prefix)
        .with_context(|| format!("{uri}: not under the table location {location}"))
}
}

fn ice_file(location: &str, cfg: &ExportConfig, raw: &RawEntry) -> Result<IceFile> {
    let rel = strip_location(&raw.uri, location)?.to_string();
    let ((min_epoch, max_epoch), max_accept_ms, rows) = parse_file_name(&rel)?;
    ensure!(
        rows == raw.rows,
        "file name rows {rows} != manifest rows {}",
        raw.rows
    );
    Ok(IceFile {
        rel,
        uri: raw.uri.clone(),
        part: part_from_values(cfg, &raw.partition)?,
        size: raw.size,
        rows: raw.rows,
        max_accept_ms,
        max_epoch,
        min_epoch,
    })
}

test_pub! {
fn partition_summary(files: &[&IceFile], layout: &Layout) -> Vec<FieldSummaryAvro> {
    layout
        .columns()
        .into_iter()
        .map(|col| {
            let mut contains_null = false;
            let mut lo: Option<Vec<u8>> = None;
            let mut hi: Option<Vec<u8>> = None;
            for f in files {
                match f.part.value(&col) {
                    None => contains_null = true,
                    Some(v) => {
                        let b = v.into_bytes();
                        lo = Some(match lo {
                            None => b.clone(),
                            Some(lo) if b < lo => b.clone(),
                            Some(lo) => lo,
                        });
                        hi = Some(match hi {
                            None => b.clone(),
                            Some(hi) if b > hi => b,
                            Some(hi) => hi,
                        });
                    }
                }
            }
            FieldSummaryAvro {
                contains_null,
                contains_nan: Some(false),
                lower_bound: lo,
                upper_bound: hi,
            }
        })
        .collect()
}
}

impl<X: Ext> Exporter<X> {
    test_pub! {
    async fn iceberg_load(
        &self,
        prefix: &Path,
        location: &str,
        cfg: &ExportConfig,
    ) -> Result<Option<IceTable>> {
        let dir = prefix.clone().join("metadata");
        let listed = self.list_objects(&dir).await?;
        let mut versions: Vec<(u64, Path)> = listed
            .iter()
            .filter_map(|m| {
                let n = m.location.filename()?;
                let v = n.strip_prefix('v')?.strip_suffix(".metadata.json")?;
                Some((v.parse().ok()?, m.location.clone()))
            })
            .collect();
        if versions.is_empty() {
            return Ok(None);
        }
        versions.sort();
        for (i, (v, _)) in versions.iter().enumerate() {
            ensure!(
                *v == i as u64,
                "the Iceberg metadata log has no version {i}"
            );
        }
        let (version, path) = versions.pop().unwrap();
        let (_, bytes) = (self.get_object(&path, 1 << 30).await?)
            .with_context(|| format!("{path}: gone while read"))?;
        let metadata = read_metadata_bytes(&bytes, cfg, location)
            .with_context(|| format!("{path}: metadata"))?;
        let (_, parts, _) = schema_json(cfg)?;
        // (the current snapshot holds every log's watermark: an engine may expire the others)
        let mut watermarks = BTreeMap::new();
        if let Some(snap) = metadata
            .current_snapshot_id
            .and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id))
        {
            let s = snap
                .summary
                .extra
                .get("leader0.watermarks")
                .with_context(|| {
                    format!(
                        "snapshot {} has no leader0.watermarks: not a snapshot of this node's \
                     (read as every log at 0, every event would be exported again)",
                        snap.snapshot_id
                    )
                })?;
            watermarks = serde_json::from_str(s).context("snapshot watermarks")?;
        }
        let mut removed = BTreeMap::new();
        if let Some(snap) = metadata
            .current_snapshot_id
            .and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id))
            .or_else(|| metadata.snapshots.last())
            && let Some(s) = snap.summary.extra.get("leader0.removed")
        {
            removed = serde_json::from_str(s).context("snapshot removed files")?;
        }
        let mut manifests = vec![];
        let mut files = BTreeMap::new();
        if let Some(snap) = metadata
            .current_snapshot_id
            .and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id))
        {
            let list_rel = strip_location(&snap.manifest_list, location)?;
            let (_, lb) = (self
                .get_object(&Self::at(prefix, list_rel)?, 1 << 30)
                .await?)
                .with_context(|| format!("{}: manifest list gone", snap.manifest_list))?;
            for record in
                (read_manifest_list_bytes(&lb).with_context(|| snap.manifest_list.clone()))?
            {
                let mrel = strip_location(&record.manifest_path, location)?;
                let (_, mb) = (self.get_object(&Self::at(prefix, mrel)?, 1 << 30).await?)
                    .with_context(|| format!("{}: manifest gone", record.manifest_path))?;
                ensure!(
                    mb.len() as i64 == record.manifest_length,
                    "{}: {} bytes, its manifest list says {}",
                    record.manifest_path,
                    mb.len(),
                    record.manifest_length
                );
                let mut entries = vec![];
                for raw in (read_manifest_entries(&mb, &parts)
                    .with_context(|| record.manifest_path.clone()))?
                {
                    if raw.status == 2 {
                        continue;
                    }
                    let file = ice_file(location, cfg, &raw)?;
                    let snapshot_id = raw.snapshot_id.unwrap_or(record.added_snapshot_id);
                    let seq = raw.seq.unwrap_or(record.sequence_number);
                    let file_seq = raw.file_seq.unwrap_or(record.sequence_number);
                    files.insert(file.rel.clone(), file.clone());
                    entries.push(IceEntry {
                        file,
                        snapshot_id,
                        seq,
                        file_seq,
                    });
                }
                ensure!(
                    entries.len() as i64
                        == record.added_files_count as i64 + record.existing_files_count as i64,
                    "{}: {} files, its manifest list says {}",
                    record.manifest_path,
                    entries.len(),
                    record.added_files_count as i64 + record.existing_files_count as i64
                );
                manifests.push(IceManifest { record, entries });
            }
            // (a manifest list cut at a block boundary reads as fewer manifests, with no error)
            if let Some(total) = snap.summary.extra.get("total-data-files") {
                ensure!(
                    total.parse::<usize>().ok() == Some(files.len()),
                    "{}: {} live files, its snapshot says {total}",
                    snap.manifest_list,
                    files.len()
                );
            }
        }
        Ok(Some(IceTable {
            location: metadata.location.clone(),
            version,
            last_seq: metadata.last_sequence_number,
            metadata,
            manifests,
            files,
            watermarks,
            removed,
        }))
    }
    }

    test_pub! {
    async fn iceberg_version_hint(&self, prefix: &Path, version: u64) -> Result<()> {
        let path = prefix.clone().join("metadata").join("version-hint.text");
        let data = Bytes::from(version.to_string());
        for _ in 0..8 {
            match self.get_object(&path, 64).await? {
                Some((meta, bytes)) => {
                    if std::str::from_utf8(&bytes)
                        .ok()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .is_some_and(|v| v >= version)
                    {
                        return Ok(());
                    }
                    if self.cfg.url.starts_with("file:") {
                        self.put_object(&path, data.clone(), PutMode::Overwrite)
                            .await?;
                        return Ok(());
                    }
                    let mode = if meta.e_tag.is_some() || meta.version.is_some() {
                        PutMode::Update(object_store::UpdateVersion {
                            e_tag: meta.e_tag,
                            version: meta.version,
                        })
                    } else {
                        PutMode::Overwrite
                    };
                    match self.put_object(&path, data.clone(), mode).await {
                        Ok(()) => return Ok(()),
                        Err(
                            object_store::Error::AlreadyExists { .. }
                            | object_store::Error::Precondition { .. },
                        ) => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
                None => match self.put_object(&path, data.clone(), PutMode::Create).await {
                    Ok(()) => return Ok(()),
                    Err(
                        object_store::Error::AlreadyExists { .. }
                        | object_store::Error::Precondition { .. },
                    ) => continue,
                    Err(e) => return Err(e.into()),
                },
            }
        }
        bail!("export: Iceberg version hint at {} did not settle", path)
    }
    }

    test_pub! {
    async fn iceberg_ensure_table(
        &self,
        prefix: &Path,
        location: &str,
        now: u64,
    ) -> Result<IceTable> {
        if let Some(t) = self.iceberg_load(prefix, location, &self.cfg).await? {
            return Ok(t);
        }
        self.refuse_other_format(prefix).await?;
        let metadata = new_metadata(&self.cfg, location, now)?;
        let bytes = serde_json::to_vec(&metadata)?;
        let path = prefix.clone().join("metadata").join("v0.metadata.json");
        match self
            .put_object(&path, Bytes::from(bytes), PutMode::Create)
            .await
        {
            Ok(()) => {
                self.iceberg_version_hint(prefix, 0).await?;
                Ok(IceTable {
                    location: metadata.location.clone(),
                    version: 0,
                    last_seq: 0,
                    metadata,
                    manifests: vec![],
                    files: BTreeMap::new(),
                    watermarks: BTreeMap::new(),
                    removed: BTreeMap::new(),
                })
            }
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => self
                .iceberg_load(prefix, location, &self.cfg)
                .await?
                .context("the Iceberg table vanished after a create conflict"),
            Err(e) => Err(e.into()),
        }
    }
    }

    /// Write one Iceberg data file for `part`/`rows`.
    async fn write_ice_file(
        &self,
        prefix: &Path,
        location: &str,
        part: &Part,
        rows: &[Row],
    ) -> Result<IceFile> {
        let layout = self.cfg.layout();
        let bytes = write_parquet(
            rows,
            &self.cfg.columns,
            self.level(),
            None,
            Some((part, &layout)),
        );
        let bytes = bytes?;
        let max_epoch = rows.iter().map(|r| r.epoch).max().unwrap_or(0);
        let max_accept_ms = rows.iter().map(|r| r.accept_ms).max().unwrap_or(0);
        let min_epoch = rows.iter().map(|r| r.epoch).min().unwrap_or(0);
        let epochs = (min_epoch, max_epoch);
        let name = file_name(rand::random(), epochs, max_accept_ms, rows.len() as u64);
        let rel = format!("data/{name}");
        let size = bytes.len() as u64;
        self.put_object(&Self::at(prefix, &rel)?, bytes.into(), PutMode::Create)
            .await?;
        self.stats.rows.fetch_add(rows.len() as u64, Relaxed);
        self.stats.files.fetch_add(1, Relaxed);
        Ok(IceFile {
            uri: format!("{}/{}", location.trim_end_matches('/'), rel),
            rel,
            part: part.clone(),
            size,
            rows: rows.len() as u64,
            max_accept_ms,
            max_epoch,
            min_epoch,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_ice_manifest(
        &self,
        prefix: &Path,
        location: &str,
        snapshot_id: i64,
        seq: i64,
        table_schema: &SchemaJson,
        parts: &[PartitionFieldJson],
        avro_schema: &AvroSchema,
        entries: &[Avro],
        files: &[&IceFile],
        existing: bool,
        min_seq: i64,
    ) -> Result<ManifestFileAvro> {
        let bytes = write_manifest_bytes(avro_schema, table_schema, parts, entries)?;
        let length = bytes.len() as i64;
        let path = prefix.clone().join("metadata").join(format!(
            "{snapshot_id}-m{:016x}.avro",
            rand::random::<u64>()
        ));
        self.put_object(&path, bytes.into(), PutMode::Create)
            .await?;
        let rel = path.filename().unwrap_or_default().to_string();
        let n = files.len() as i32;
        let rows = files.iter().map(|f| f.rows as i64).sum::<i64>();
        Ok(ManifestFileAvro {
            manifest_path: format!("{}/metadata/{rel}", location.trim_end_matches('/')),
            manifest_length: length,
            partition_spec_id: 0,
            content: 0,
            sequence_number: seq,
            min_sequence_number: min_seq,
            added_snapshot_id: snapshot_id,
            added_files_count: if existing { 0 } else { n },
            existing_files_count: if existing { n } else { 0 },
            deleted_files_count: 0,
            added_rows_count: if existing { 0 } else { rows },
            existing_rows_count: if existing { rows } else { 0 },
            deleted_rows_count: 0,
            partitions: Some(partition_summary(files, &self.cfg.layout())),
            key_metadata: None,
        })
    }

    fn follow_iceberg<H: Host>(&self, node: &H, table: &IceTable, now: u64) -> Vec<String> {
        table
            .files
            .values()
            .filter(|f| {
                let deleted = self.floor(node, &f.part.topic) > f.max_epoch;
                let keep = node.keeps_ms(&f.part.topic);
                let expired = keep.is_some_and(|k| f.max_accept_ms.saturating_add(k) < now);
                deleted || expired
            })
            .map(|f| f.rel.clone())
            .collect()
    }

    test_pub! {
    async fn iceberg_commit_files(
        &self,
        st: &mut State<X>,
        mut adds: Vec<IceFile>,
        mut removes: Vec<String>,
        require_live: &[String],
        now: u64,
        with_marks: bool,
    ) -> Result<bool> {
        let cfg = &self.cfg;
        let (table_schema, parts, _) = schema_json(cfg)?;
        let avro_schema = manifest_schema(&parts)?;
        let layout = cfg.layout();
        // (a compaction moves no watermark: the rows a pass has read and not written are in no
        // file, and a mark past them would lose them with the pass, as Delta's `merge` has no `txn`)
        let read: BTreeMap<String, u64> = (st.read.iter())
            .map(|(log, &(_, mark))| (app_id(log), mark))
            .collect();
        let marks = match with_marks {
            true => read.clone(),
            false => BTreeMap::new(),
        };
        // (every log read is checked on a refused create, a compaction's too: adopting a table
        // another node moved a log's watermark in would write its rows again)
        let initial: BTreeMap<String, Option<u64>> = {
            let t = st.ice.as_ref().context("no Iceberg table")?;
            read.keys()
                .map(|id| (id.clone(), t.watermarks.get(id).copied()))
                .collect()
        };
        loop {
            let table = st.ice.as_ref().context("no Iceberg table")?.clone();
            let remove_live: Vec<String> = removes
                .iter()
                .filter(|p| table.files.contains_key(*p))
                .cloned()
                .collect();
            let remove_set: std::collections::BTreeSet<String> =
                remove_live.iter().cloned().collect();
            let wm_changed: BTreeMap<String, u64> = marks
                .iter()
                .filter(|&(id, &mark)| table.watermarks.get(id).copied().unwrap_or(0) != mark)
                .map(|(id, &mark)| (id.clone(), mark))
                .collect();
            if adds.is_empty() && remove_live.is_empty() && wm_changed.is_empty() {
                st.ice = Some(table);
                return Ok(false);
            }
            ensure!(
                !std::mem::take(&mut self.faults.lock().fail_commit),
                "a test's fault: no commit"
            );
            let location = &table.location;
            let prefix = &st.prefix;
            let snapshot_id = loop {
                let id = (rand::random::<u64>() & i64::MAX as u64) as i64;
                if id > 0 && table.metadata.snapshots.iter().all(|s| s.snapshot_id != id) {
                    break id;
                }
            };
            // (never back in time: a node taking over may have a clock behind the last one's)
            let now = now.max(table.metadata.last_updated_ms.max(0) as u64);
            let new_seq = (table.last_seq.checked_add(1))
                .context("an Iceberg table at its last sequence number")?;
            let mut manifests: Vec<IceManifest> = vec![];
            let mut records: Vec<ManifestFileAvro> = vec![];
            for m in &table.manifests {
                if !m.entries.iter().any(|e| remove_set.contains(&e.file.rel)) {
                    records.push(m.record.clone());
                    manifests.push(m.clone());
                    continue;
                }
                let survivors: Vec<&IceEntry> = m
                    .entries
                    .iter()
                    .filter(|e| !remove_set.contains(&e.file.rel))
                    .collect();
                if survivors.is_empty() {
                    continue;
                }
                let min_seq = survivors.iter().map(|e| e.seq).min().unwrap_or(new_seq);
                let entries: Vec<Avro> = survivors
                    .iter()
                    .map(|e| {
                        entry_value(
                            0,
                            Some(e.snapshot_id),
                            Some(e.seq),
                            Some(e.file_seq),
                            &e.file,
                            &layout,
                        )
                    })
                    .collect();
                let files: Vec<&IceFile> = survivors.iter().map(|e| &e.file).collect();
                let rec = self
                    .write_ice_manifest(
                        prefix,
                        location,
                        snapshot_id,
                        new_seq,
                        &table_schema,
                        &parts,
                        &avro_schema,
                        &entries,
                        &files,
                        true,
                        min_seq,
                    )
                    .await?;
                records.push(rec.clone());
                manifests.push(IceManifest {
                    record: rec,
                    entries: survivors.into_iter().cloned().collect(),
                });
            }
            if !adds.is_empty() {
                let entries: Vec<Avro> = adds
                    .iter()
                    .map(|f| entry_value(1, None, None, None, f, &layout))
                    .collect();
                let files: Vec<&IceFile> = adds.iter().collect();
                let rec = self
                    .write_ice_manifest(
                        prefix,
                        location,
                        snapshot_id,
                        new_seq,
                        &table_schema,
                        &parts,
                        &avro_schema,
                        &entries,
                        &files,
                        false,
                        new_seq,
                    )
                    .await?;
                records.push(rec.clone());
                manifests.push(IceManifest {
                    record: rec,
                    entries: adds
                        .iter()
                        .map(|f| IceEntry {
                            file: f.clone(),
                            snapshot_id,
                            seq: new_seq,
                            file_seq: new_seq,
                        })
                        .collect(),
                });
            }
            let mut live = table.files.clone();
            let mut removed_next = table.removed.clone();
            for p in &remove_live {
                live.remove(p);
                removed_next.insert(p.clone(), now);
            }
            let added_rows: u64 = adds.iter().map(|f| f.rows).sum();
            let added_size: u64 = adds.iter().map(|f| f.size).sum();
            let del_rows: u64 = remove_live
                .iter()
                .filter_map(|p| table.files.get(p))
                .map(|f| f.rows)
                .sum();
            let del_size: u64 = remove_live
                .iter()
                .filter_map(|p| table.files.get(p))
                .map(|f| f.size)
                .sum();
            for f in &adds {
                live.insert(f.rel.clone(), f.clone());
            }
            let total_rows: u64 = live.values().map(|f| f.rows).sum();
            let total_size: u64 = live.values().map(|f| f.size).sum();
            // (`replace` is "no logical data change": a compaction that dropped nothing alone)
            let operation = if !adds.is_empty() && !remove_live.is_empty() {
                match with_marks || added_rows != del_rows {
                    true => "overwrite",
                    false => "replace",
                }
            } else if !adds.is_empty() {
                "append"
            } else {
                "delete"
            };
            let mut extra = BTreeMap::from([
                ("added-data-files".to_string(), adds.len().to_string()),
                ("added-records".into(), added_rows.to_string()),
                ("added-files-size".into(), added_size.to_string()),
                ("deleted-data-files".into(), remove_live.len().to_string()),
                ("deleted-records".into(), del_rows.to_string()),
                ("deleted-files-size".into(), del_size.to_string()),
                ("total-data-files".into(), live.len().to_string()),
                ("total-records".into(), total_rows.to_string()),
                ("total-files-size".into(), total_size.to_string()),
                ("changed-partition-count".into(), live.len().to_string()),
            ]);
            let all_marks: BTreeMap<String, u64> = {
                let mut m = table.watermarks.clone();
                m.extend(wm_changed.clone());
                m
            };
            extra.insert(
                "leader0.watermarks".into(),
                serde_json::to_string(&all_marks)?,
            );
            if !removed_next.is_empty() {
                extra.insert(
                    "leader0.removed".into(),
                    serde_json::to_string(&removed_next)?,
                );
            }
            let list = write_manifest_list_bytes(
                snapshot_id,
                table.metadata.current_snapshot_id,
                new_seq,
                &records,
            );
            let list_bytes = list?;
            let list_rel = format!(
                "metadata/snap-{snapshot_id}-0-{:016x}.avro",
                rand::random::<u64>()
            );
            self.put_object(
                &Self::at(prefix, &list_rel)?,
                list_bytes.into(),
                PutMode::Create,
            )
            .await?;
            let snapshot = SnapshotJson {
                snapshot_id,
                parent_snapshot_id: table.metadata.current_snapshot_id,
                sequence_number: new_seq,
                timestamp_ms: now as i64,
                manifest_list: format!("{}/{}", location.trim_end_matches('/'), list_rel),
                summary: SummaryJson {
                    operation: operation.into(),
                    extra,
                },
                schema_id: Some(table.metadata.current_schema_id),
            };
            let mut meta = table.metadata.clone();
            meta.metadata_log.push(MetadataLogJson {
                metadata_file: format!(
                    "{}/metadata/v{}.metadata.json",
                    location.trim_end_matches('/'),
                    table.version
                ),
                timestamp_ms: meta.last_updated_ms,
            });
            meta.last_sequence_number = new_seq;
            meta.last_updated_ms = now as i64;
            meta.current_snapshot_id = Some(snapshot_id);
            meta.snapshots.push(snapshot);
            meta.snapshot_log.push(SnapshotLogJson {
                snapshot_id,
                timestamp_ms: now as i64,
            });
            meta.refs.insert(
                "main".into(),
                RefJson {
                    snapshot_id,
                    kind: "branch".into(),
                },
            );
            let cut = |len: usize| len.saturating_sub(KEEP_SNAPSHOTS);
            let n = cut(meta.snapshots.len());
            meta.snapshots.drain(..n);
            let n = cut(meta.snapshot_log.len());
            meta.snapshot_log.drain(..n);
            let n = cut(meta.metadata_log.len());
            meta.metadata_log.drain(..n);
            let version = table.version + 1;
            let bytes = serde_json::to_vec(&meta)?;
            let path = prefix
                .clone()
                .join("metadata")
                .join(format!("v{version}.metadata.json"));
            match self
                .put_object(&path, Bytes::from(bytes), PutMode::Create)
                .await
            {
                Ok(()) => {
                    self.iceberg_version_hint(prefix, version).await?;
                    let mut watermarks = table.watermarks.clone();
                    watermarks.extend(wm_changed);
                    let removed_now = remove_live.len() as u64;
                    for f in &adds {
                        live.insert(f.rel.clone(), f.clone());
                    }
                    st.ice = Some(IceTable {
                        location: meta.location.clone(),
                        version,
                        last_seq: new_seq,
                        metadata: meta,
                        manifests,
                        files: live,
                        watermarks,
                        removed: removed_next,
                    });
                    self.stats.commits.fetch_add(1, Relaxed);
                    self.stats.removed.fetch_add(removed_now, Relaxed);
                    return Ok(true);
                }
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => {
                    let latest = self
                        .iceberg_load(prefix, location, cfg)
                        .await?
                        .context("the Iceberg table vanished after a commit conflict")?;
                    for (id, before) in &initial {
                        ensure!(
                            latest.watermarks.get(id).copied() == *before,
                            "export: a log was committed by another node since this one read it; \
                             the table is read again"
                        );
                    }
                    if require_live.iter().any(|p| !latest.files.contains_key(p)) {
                        st.ice = Some(latest);
                        return Ok(false);
                    }
                    adds.retain(|f| !latest.files.contains_key(&f.rel));
                    removes = removes
                        .into_iter()
                        .filter(|p| latest.files.contains_key(p))
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    st.ice = Some(latest);
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    }

    test_pub! {
    async fn commit_iceberg<H: Host>(
        &self,
        node: &H,
        st: &mut State<X>,
        removes: Vec<String>,
        now: u64,
    ) -> Result<()> {
        let (mut adds, mut parts) = (vec![], vec![]);
        for (part, rows) in std::mem::take(&mut st.rows) {
            let keep = node.keeps_ms(&part.topic);
            let floor = self.floor(node, &part.topic);
            let rows: Vec<Row> = rows
                .into_iter()
                .filter(|r| r.epoch >= floor)
                .filter(|r| keep.is_none_or(|k| r.accept_ms.saturating_add(k) >= now))
                .collect();
            if !rows.is_empty() {
                parts.push((part, rows));
            }
        }
        self.record(node, st, parts.iter().flat_map(|p| &p.1))
            .await?;
        for (part, rows) in parts {
            for rows in bounds::split(rows, &self.cfg.columns, self.merge_bytes.load(Relaxed)) {
                adds.push(
                    self.write_ice_file(&st.prefix, &st.url, &part, &rows)
                        .await?,
                );
            }
        }
        (st.bytes, st.since, st.open) = (0, None, 0);
        self.iceberg_commit_files(st, adds, removes, &[], now, true)
            .await?;
        st.read.retain(|_, r| r.0 != r.1);
        st.landed = st.swept;
        Ok(())
    }
    }

    test_pub! {
    async fn merge_iceberg<H: Host>(
        &self,
        node: &H,
        st: &mut State<X>,
        picked: Vec<String>,
        now: u64,
    ) -> Result<()> {
        let table = st.ice.as_ref().context("no Iceberg table")?.clone();
        let Some(first) = picked.first().and_then(|p| table.files.get(p)) else {
            return Ok(());
        };
        let part = first.part.clone();
        let floor = self.floor(node, &part.topic);
        let keep = node.keeps_ms(&part.topic);
        let live = |accept: u64| keep.is_none_or(|k| accept.saturating_add(k) >= now);
        let mut rows = vec![];
        let (mut bytes, mut taken) = (0, vec![]);
        let least = picked.len().min(2);
        for p in picked {
            let f = table.files.get(&p).context("a picked file is not live")?;
            let at = Self::at(&st.prefix, &f.rel)?;
            let data = (self.get_object(&at, f.size).await).and_then(|got| {
                got.with_context(|| format!("{}: a data file not in the store", f.rel))
            });
            let read = data.and_then(|d| rows_of_n(d.1, Some(self.cfg.columns.len())));
            let charge = |rows: &[Row]| bounds::events_bytes(rows, &self.cfg.columns);
            let file = match least {
                1 => Some(Some(self.read_alone(&p, read)?)),
                _ => self.mergeable(&p, of_the_file(read)?, &mut bytes, charge),
            };
            let Some(file) = file else { continue };
            let Some(file) = file else { break };
            rows.extend((file.into_iter()).filter(|r| r.epoch >= floor && live(r.accept_ms)));
            taken.push(p);
        }
        let picked = taken;
        if picked.len() < least || self.overtaken()? || self.floor(node, &part.topic) != floor {
            return Ok(());
        }
        let mut adds = vec![];
        if !rows.is_empty() {
            adds.push(
                self.write_ice_file(&st.prefix, &st.url, &part, &rows)
                    .await?,
            );
        }
        let committed = self
            .iceberg_commit_files(st, adds, picked.clone(), &picked, now, false)
            .await?;
        if committed {
            self.stats.compactions.fetch_add(1, Relaxed);
        }
        Ok(())
    }
    }

    /// `mixed`, of an Iceberg table's files.
    fn mixed_iceberg<H: Host>(&self, node: &H, table: &IceTable) -> Vec<String> {
        let unread = self.unread.lock();
        (table.files.values())
            .filter(|f| {
                let floor = self.own_floor(node, &f.part.topic);
                two_sided(f.min_epoch, f.max_epoch, floor, &f.rel, &unread)
            })
            .map(|f| f.rel.clone())
            .collect()
    }

    test_pub! {
    fn picks_iceberg(&self, table: &IceTable) -> Vec<Vec<String>> {
        if self.cfg.compact_files < 2 {
            return vec![];
        }
        let mut by: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
        for f in table
            .files
            .values()
            .filter(|f| f.size < self.cfg.target_file_bytes)
            .filter(|f| !self.set_aside.lock().contains(&f.rel))
        {
            by.entry(f.part.dir())
                .or_default()
                .push((f.rel.clone(), f.size));
        }
        let mut out = vec![];
        for (_, mut files) in by {
            if files.len() < self.cfg.compact_files {
                continue;
            }
            files.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
            let mut total = 0u64;
            let picked: Vec<String> = files
                .into_iter()
                .take_while(|(_, s)| {
                    total += *s;
                    total <= self.cfg.target_file_bytes
                })
                .map(|(p, _)| p)
                .collect();
            if picked.len() >= 2 {
                out.push(picked);
            }
        }
        out
    }
    }

    async fn compact_iceberg<H: Host>(&self, node: &H, st: &mut State<X>, now: u64) -> Result<()> {
        let table = st.ice.as_ref().context("no Iceberg table")?;
        for one in self.mixed_iceberg(node, table) {
            let r = self.merge_iceberg(node, st, vec![one.clone()], now).await;
            self.or_left(&one, r)?;
        }
        let table = st.ice.as_ref().context("no Iceberg table")?;
        let picks = self.picks_iceberg(table);
        for picked in picks {
            self.merge_iceberg(node, st, picked, now).await?;
        }
        Ok(())
    }

    test_pub! {
    async fn purge_iceberg(&self, st: &mut State<X>, now: u64) -> Result<()> {
        let due: Vec<String> = {
            let Some(table) = st.ice.as_ref() else {
                return Ok(());
            };
            table
                .removed
                .iter()
                .filter(|(_, t)| t.saturating_add(self.cfg.compact_grace_ms) <= now)
                .map(|(p, _)| p.clone())
                .collect()
        };
        for p in due {
            ensure!(
                p.starts_with("data/") && !p.split('/').any(|c| c == ".." || c == "."),
                "export: Iceberg removed file {p:?} is outside data/"
            );
            let at = Self::at(&st.prefix, &p)?;
            self.delete_object(&at).await?;
            if let Some(table) = st.ice.as_mut() {
                table.removed.remove(&p);
            }
        }
        Ok(())
    }
    }

    pub(super) async fn pass_inner_iceberg<H: Host>(
        &self,
        node: &H,
        now: u64,
        st: &mut State<X>,
        logs: &mut std::collections::BTreeSet<LogId>,
        synced: leader0_storage::Lsn,
    ) -> Result<()> {
        if st.ice.is_none() {
            let table = self.iceberg_ensure_table(&st.prefix, &st.url, now).await?;
            // (a crash between a version and its hint left the hint behind: readers follow it)
            self.iceberg_version_hint(&st.prefix, table.version).await?;
            st.ice = Some(table);
            self.rebuild(node, st).await?;
            st.loaded = true;
        }
        logs.extend(st.read.keys().cloned());
        self.readable(node, logs, st);
        st.waits.clear();
        self.fill(node, now, logs, st).await?;
        for log in logs.clone() {
            tokio::task::yield_now().await;
            while logs.contains(&log) {
                match self.read_log(node, &log, synced, now, st).await? {
                    Some(true) => break,
                    Some(false) => {
                        self.commit_iceberg(node, st, vec![], now).await?;
                        self.fill(node, now, logs, st).await?;
                    }
                    None => _ = logs.remove(&log),
                }
            }
        }
        if let Some(w) = self.window(node).filter(|_| st.waits.is_empty()) {
            st.seen.sweep(now, w);
            st.swept = now;
        }
        let removes = {
            let table = st.ice.as_ref().context("no Iceberg table")?;
            self.follow_iceberg(node, table, now)
        };
        let due = st.since.is_some_and(|t| {
            st.bytes >= self.cfg.target_file_bytes || now.saturating_sub(t) >= self.cfg.max_delay_ms
        });
        if !removes.is_empty() && self.route.get().is_some() {
            self.purge.store(true, Relaxed);
        }
        if !removes.is_empty() || due {
            self.commit_iceberg(node, st, removes, now).await?;
        }
        self.compact_iceberg(node, st, now).await?;
        self.purge_iceberg(st, now).await?;
        Ok(())
    }
}

// ---- Readers for tests and acceptance steps ----

fn schema_fields(meta: &Metadata) -> Result<(SchemaJson, Vec<PartitionFieldJson>)> {
    let schema = meta
        .schemas
        .iter()
        .find(|s| s.schema_id == meta.current_schema_id)
        .context("Iceberg metadata has no current schema")?
        .clone();
    let spec = meta
        .partition_specs
        .iter()
        .find(|s| s.spec_id == meta.default_spec_id)
        .context("Iceberg metadata has no default partition spec")?
        .clone();
    Ok((schema, spec.fields))
}

fn part_from_partition(spec: &[PartitionFieldJson], values: &[Option<String>]) -> Result<Part> {
    let mut topic = None;
    let mut dt = None;
    let mut hr = None;
    let mut key = None;
    for (f, v) in spec.iter().zip(values) {
        match f.name.as_str() {
            "topic" => topic = v.clone(),
            "dt" => dt = v.clone(),
            "hr" => {
                hr = Some(
                    v.as_deref()
                        .context("Iceberg partition hr is null")?
                        .parse::<u8>()?,
                )
            }
            other => key = Some((other.to_string(), v.clone())),
        }
    }
    Ok(Part {
        topic: topic.context("Iceberg partition topic is null")?,
        key,
        dt: dt.context("Iceberg partition dt is null")?,
        hr,
    })
}

async fn latest_iceberg_metadata(x: &Exporter, prefix: &Path) -> Result<(u64, Metadata)> {
    let dir = prefix.clone().join("metadata");
    let listed = x.list_objects(&dir).await?;
    let mut versions: Vec<(u64, Path)> = listed
        .iter()
        .filter_map(|m| {
            let n = m.location.filename()?;
            let v = n.strip_prefix('v')?.strip_suffix(".metadata.json")?;
            Some((v.parse().ok()?, m.location.clone()))
        })
        .collect();
    versions.sort();
    let (v, path) = versions.last().context("no Iceberg metadata")?.clone();
    let (_, bytes) = (x.get_object(&path, 1 << 30).await?)
        .with_context(|| format!("{path}: gone while read"))?;
    Ok((
        v,
        serde_json::from_slice(&bytes).with_context(|| format!("{path}: metadata"))?,
    ))
}

/// The rows an Iceberg table at `url` holds, through its current snapshot's manifests.
pub async fn scan_iceberg(url: &str) -> Result<Vec<(Part, Row)>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let location = url.trim_end_matches('/').to_string();
    let (_, meta) = latest_iceberg_metadata(&x, &x.prefix).await?;
    let (schema, parts) = schema_fields(&meta)?;
    let env = ENVELOPE_NAMES.as_slice();
    let part_names: Vec<&str> = parts.iter().map(|p| p.name.as_str()).collect();
    let promoted = schema
        .fields
        .iter()
        .filter(|f| !env.contains(&f.name.as_str()) && !part_names.contains(&f.name.as_str()))
        .count();
    let mut out = vec![];
    let Some(snap) = meta
        .current_snapshot_id
        .and_then(|id| meta.snapshots.iter().find(|s| s.snapshot_id == id))
    else {
        return Ok(out);
    };
    let list_rel = strip_location(&snap.manifest_list, &location)?;
    let (_, lb) = (x
        .get_object(&Exporter::<NoExt>::at(&x.prefix, list_rel)?, 1 << 30)
        .await?)
        .context("manifest list gone")?;
    for record in (read_manifest_list_bytes(&lb).with_context(|| snap.manifest_list.clone()))? {
        let mrel = strip_location(&record.manifest_path, &location)?;
        let (_, mb) = (x
            .get_object(&Exporter::<NoExt>::at(&x.prefix, mrel)?, 1 << 30)
            .await?)
            .context("manifest gone")?;
        for raw in
            (read_manifest_entries(&mb, &parts).with_context(|| record.manifest_path.clone()))?
        {
            if raw.status == 2 {
                continue;
            }
            let rel = strip_location(&raw.uri, &location)?;
            let part = part_from_partition(&parts, &raw.partition)?;
            let (_, bytes) = (x
                .get_object(&Exporter::<NoExt>::at(&x.prefix, rel)?, raw.size)
                .await?)
                .with_context(|| format!("{rel}: gone"))?;
            for r in rows_of_n(bytes, Some(promoted)).with_context(|| rel.to_string())? {
                out.push((part.clone(), r));
            }
        }
    }
    Ok(out)
}

/// The live data files of an Iceberg table at `url` (paths relative to the table root).
pub async fn live_files_iceberg(url: &str) -> Result<Vec<String>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let location = url.trim_end_matches('/').to_string();
    let (_, meta) = latest_iceberg_metadata(&x, &x.prefix).await?;
    let (_, parts) = schema_fields(&meta)?;
    let mut out = vec![];
    let Some(snap) = meta
        .current_snapshot_id
        .and_then(|id| meta.snapshots.iter().find(|s| s.snapshot_id == id))
    else {
        return Ok(out);
    };
    let list_rel = strip_location(&snap.manifest_list, &location)?;
    let (_, lb) = (x
        .get_object(&Exporter::<NoExt>::at(&x.prefix, list_rel)?, 1 << 30)
        .await?)
        .context("manifest list gone")?;
    for record in (read_manifest_list_bytes(&lb).with_context(|| snap.manifest_list.clone()))? {
        let mrel = strip_location(&record.manifest_path, &location)?;
        let (_, mb) = (x
            .get_object(&Exporter::<NoExt>::at(&x.prefix, mrel)?, 1 << 30)
            .await?)
            .context("manifest gone")?;
        for raw in
            (read_manifest_entries(&mb, &parts).with_context(|| record.manifest_path.clone()))?
        {
            if raw.status != 2 {
                out.push(strip_location(&raw.uri, &location)?.to_string());
            }
        }
    }
    Ok(out)
}

#[cfg(feature = "fuzz")]
#[doc(hidden)]
pub mod fuzz {
    use super::*;

    fn config() -> ExportConfig {
        serde_json::from_value(serde_json::json!({
            "url": "file:///x", "format": "iceberg", "hour": true,
            "key": {"name": "sym", "from": {"json": "/sym"}},
            "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
        }))
        .expect("the fuzz export config is valid")
    }

    pub fn metadata(bytes: &[u8]) -> Result<Vec<u8>> {
        let cfg = config();
        let metadata = read_metadata_bytes(bytes, &cfg, "file:///x")?;
        let encoded = serde_json::to_vec(&metadata)?;
        let back = read_metadata_bytes(&encoded, &cfg, "file:///x")?;
        ensure!(
            serde_json::to_value(&back)? == serde_json::to_value(&metadata)?,
            "Iceberg metadata does not round-trip"
        );
        Ok(encoded)
    }

    pub fn manifest_list(bytes: &[u8]) -> Result<Vec<u8>> {
        let manifests = read_manifest_list_bytes(bytes)?;
        let encoded = write_manifest_list_bytes(0, None, 0, &manifests)?;
        let back = read_manifest_list_bytes(&encoded)?;
        ensure!(
            serde_json::to_value(&back)? == serde_json::to_value(&manifests)?,
            "an Iceberg manifest list does not round-trip"
        );
        Ok(encoded)
    }

    pub fn manifest(bytes: &[u8]) -> Result<Vec<u8>> {
        let cfg = config();
        let (schema, parts, _) = schema_json(&cfg)?;
        let entries = read_manifest_entries(bytes, &parts)?;
        let files = entries
            .iter()
            .map(|raw| ice_file("file:///x", &cfg, raw))
            .collect::<Result<Vec<_>>>()?;
        let layout = cfg.layout();
        let values = entries
            .iter()
            .zip(&files)
            .map(|(raw, file)| {
                entry_value(
                    raw.status,
                    raw.snapshot_id,
                    raw.seq,
                    raw.file_seq,
                    file,
                    &layout,
                )
            })
            .collect::<Vec<_>>();
        let encoded = write_manifest_bytes(&manifest_schema(&parts)?, &schema, &parts, &values)?;
        let back = read_manifest_entries(&encoded, &parts)?;
        let back_files = back
            .iter()
            .map(|raw| ice_file("file:///x", &cfg, raw))
            .collect::<Result<Vec<_>>>()?;
        ensure!(files == back_files, "an Iceberg manifest's files changed");
        ensure!(
            entries.len() == back.len()
                && entries.iter().zip(&back).all(|(a, b)| {
                    a.status == b.status
                        && a.snapshot_id == b.snapshot_id
                        && a.seq == b.seq
                        && a.file_seq == b.file_seq
                }),
            "an Iceberg manifest's entries changed"
        );
        Ok(encoded)
    }
}

#[cfg(test)]
mod props_iceberg {
    use super::*;
    use proptest::prelude::*;

    fn summary() -> impl Strategy<Value = FieldSummaryAvro> {
        (
            any::<bool>(),
            proptest::option::of(any::<bool>()),
            proptest::option::of(proptest::collection::vec(any::<u8>(), 0..8)),
            proptest::option::of(proptest::collection::vec(any::<u8>(), 0..8)),
        )
            .prop_map(|(a, b, c, d)| FieldSummaryAvro {
                contains_null: a,
                contains_nan: b,
                lower_bound: c,
                upper_bound: d,
            })
    }

    fn manifest() -> impl Strategy<Value = ManifestFileAvro> {
        (
            "[a-z0-9/._-]{1,40}",
            (0..1i64 << 40, 0..4i32, 0..1000i64),
            (0..1000i64, 0..1i64 << 40, 0..100i32),
            (0..100i32, 0..100i32),
            proptest::option::of(proptest::collection::vec(summary(), 0..4)),
        )
            .prop_map(|(path, (len, spec, seq), (min, snap, a), (e, d), parts)| {
                ManifestFileAvro {
                    manifest_path: path,
                    manifest_length: len,
                    partition_spec_id: spec,
                    content: 0,
                    sequence_number: seq,
                    min_sequence_number: min,
                    added_snapshot_id: snap,
                    added_files_count: a,
                    existing_files_count: e,
                    deleted_files_count: d,
                    added_rows_count: seq,
                    existing_rows_count: min,
                    deleted_rows_count: 0,
                    partitions: parts,
                    key_metadata: None,
                }
            })
    }

    fn json(m: &[ManifestFileAvro]) -> Vec<serde_json::Value> {
        m.iter().map(|x| serde_json::to_value(x).unwrap()).collect()
    }

    proptest! {
        /// Why: a manifest list is what says which manifests the table has. It reads back as
        /// written; a list cut anywhere reads as a prefix of its manifests or is refused, never
        /// as others; and damage anywhere never panics.
        #[test]
        fn a_manifest_list_round_trips_and_a_damaged_one_is_a_prefix_or_refused(
            list in proptest::collection::vec(manifest(), 0..6),
            cut in any::<proptest::sample::Index>(),
            flip in any::<proptest::sample::Index>(),
            bit in 0u8..8,
        ) {
            let bytes = write_manifest_list_bytes(7, Some(6), 3, &list).unwrap();
            prop_assert_eq!(json(&read_manifest_list_bytes(&bytes).unwrap()), json(&list));
            let at = cut.index(bytes.len());
            if let Ok(got) = read_manifest_list_bytes(&bytes[..at]) {
                prop_assert!(got.len() <= list.len());
                prop_assert_eq!(json(&got), json(&list[..got.len()]));
            }
            let mut bad = bytes.clone();
            let i = flip.index(bad.len());
            bad[i] ^= 1 << bit;
            let _ = read_manifest_list_bytes(&bad);
        }

        /// Why (review of this change): a manifest of delete files (content 1) was read as one
        /// of data files, its deletes taken for rows. This node writes data manifests alone, so
        /// a list naming another kind is refused.
        #[test]
        fn a_manifest_list_naming_a_delete_manifest_is_refused(
            mut list in proptest::collection::vec(manifest(), 1..4),
            which in any::<proptest::sample::Index>(),
            content in prop_oneof![1i32..3, any::<i32>()],
        ) {
            prop_assume!(content != 0);
            let i = which.index(list.len());
            list[i].content = content;
            let bytes = write_manifest_list_bytes(7, Some(6), 3, &list).unwrap();
            prop_assert!(read_manifest_list_bytes(&bytes).is_err());
        }

        /// Why: the table's metadata is the root of everything this node reads back: it
        /// round-trips as JSON, and one whose schema or partition spec is not the config's is
        /// refused (field ids are fixed for a table).
        #[test]
        fn the_metadata_round_trips_and_a_changed_schema_is_refused(
            now in 0u64..1 << 41,
            which in 0usize..8,
            id in 100i32..200,
        ) {
            let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
                "url": "file:///x", "format": "iceberg", "hour": true,
                "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
            })).unwrap();
            let m = new_metadata(&cfg, "file:///x", now).unwrap();
            let bytes = serde_json::to_vec(&m).unwrap();
            let back = read_metadata_bytes(&bytes, &cfg, "file:///x").unwrap();
            prop_assert_eq!(serde_json::to_value(&back).unwrap(), serde_json::to_value(&m).unwrap());
            prop_assert!(read_metadata_bytes(&bytes, &cfg, "file:///y").is_err());
            let mut bad = back.clone();
            let n = bad.schemas[0].fields.len();
            bad.schemas[0].fields[which % n].id = id;
            prop_assert!(checkpoint_metadata(&cfg, &bad).is_err());
            let mut bad = back.clone();
            bad.format_version = 3;
            prop_assert!(checkpoint_metadata(&cfg, &bad).is_err());
        }

        #[test]
        fn arbitrary_metadata_bytes_are_refused_or_round_trip(
            bytes in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
                "url": "file:///x", "format": "iceberg", "hour": true,
                "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
            })).unwrap();
            if let Ok(m) = read_metadata_bytes(&bytes, &cfg, "file:///x") {
                let encoded = serde_json::to_vec(&m).unwrap();
                let back = read_metadata_bytes(&encoded, &cfg, "file:///x").unwrap();
                prop_assert_eq!(serde_json::to_value(&back).unwrap(), serde_json::to_value(&m).unwrap());
            }
        }
    }
}

#[cfg(test)]
mod props_iceberg_numbers {
    use super::*;
    use proptest::prelude::*;

    fn field_mut<'a>(v: &'a mut Avro, name: &str) -> &'a mut Avro {
        let Avro::Record(fields) = v else {
            panic!("an Avro record")
        };
        &mut fields.iter_mut().find(|(k, _)| k == name).unwrap().1
    }

    /// An Avro container file whose writer schema is `schema` and whose one block holds
    /// `data`, written by hand (`apache-avro`'s writer encodes a value by recursion too).
    fn container(schema: &str, data: &[u8]) -> Vec<u8> {
        fn long(out: &mut Vec<u8>, v: i64) {
            let mut z = ((v << 1) ^ (v >> 63)) as u64;
            while z >= 0x80 {
                out.push(z as u8 | 0x80);
                z >>= 7;
            }
            out.push(z as u8);
        }
        let mut f = b"Obj\x01".to_vec();
        long(&mut f, 1);
        long(&mut f, "avro.schema".len() as i64);
        f.extend(b"avro.schema");
        long(&mut f, schema.len() as i64);
        f.extend(schema.as_bytes());
        long(&mut f, 0);
        let sync = [7u8; 16];
        f.extend(sync);
        long(&mut f, 1);
        long(&mut f, data.len() as i64);
        f.extend(data);
        f.extend(sync);
        f
    }

    /// Why (code review of this change): `apache-avro` decodes a value by the writer schema
    /// in the file's own header, a recursion a level of the value, unbounded where the schema
    /// names itself: a 100 KB manifest of one record nested 100000 deep overflowed the stack,
    /// which aborts the process (no panic to contain). A writer schema that refers to a named
    /// type is refused before a value is decoded; the same schema written out once reads.
    #[test]
    fn a_manifest_whose_schema_refers_to_itself_is_refused_before_it_is_decoded() {
        let recursive =
            r#"{"type":"record","name":"r","fields":[{"name":"n","type":["null","r"]}]}"#;
        let mut deep = vec![0x02; 100_000];
        deep.push(0x00);
        let file = container(recursive, &deep);
        assert!(read_manifest_list_bytes(&file).is_err());
        assert!(read_manifest_entries(&file, &[]).is_err());
        assert!(avro_reader(&container(recursive, &[0x00])).is_err());
        // (a reference anywhere: a map's values, an array's items)
        for inner in [
            r#"{"type":"map","values":"r"}"#,
            r#"{"type":"array","items":"r"}"#,
        ] {
            let s = format!(
                r#"{{"type":"record","name":"r","fields":[{{"name":"n","type":{inner}}}]}}"#
            );
            assert!(avro_reader(&container(&s, &[0x00])).is_err(), "{s}");
        }
        // (second review of this change: an array of items no bytes encode, null or a record
        // of nulls or a fixed of none, read as many as its count says: 126 bytes took 1.8 GB)
        for items in [
            r#""null""#,
            r#"{"type":"array","items":"null"}"#,
            r#"{"type":"record","name":"e","fields":[{"name":"a","type":"null"}]}"#,
            r#"{"type":"fixed","name":"f","size":0}"#,
            r#"{"type":"fixed","name":"z","size":0,"logicalType":"decimal","precision":1}"#,
        ] {
            let s = format!(r#"{{"type":"array","items":{items}}}"#);
            assert!(avro_reader(&container(&s, &[0x00])).is_err(), "{s}");
        }
        // (items of a byte at least read: a fixed of one, decimals, a duration's 12)
        for items in [
            r#"{"type":"fixed","name":"f","size":1}"#,
            r#"{"type":"fixed","name":"x","size":4,"logicalType":"decimal","precision":2}"#,
            r#"{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}"#,
            r#"{"type":"fixed","name":"d","size":12,"logicalType":"duration"}"#,
        ] {
            let s = format!(r#"{{"type":"array","items":{items}}}"#);
            assert!(avro_reader(&container(&s, &[0x00])).is_ok(), "{s}");
        }
        let flat = r#"{"type":"record","name":"r","fields":[{"name":"n","type":["null","long"]}]}"#;
        assert_eq!(
            avro_reader(&container(flat, &[0x02, 0x04]))
                .unwrap()
                .count(),
            1
        );
    }

    proptest! {
        #[test]
        fn manifest_numbers_are_refused_or_read_exactly(
            status in prop_oneof![0i64..4, any::<i64>()],
            content in prop_oneof![0i32..3, any::<i32>()],
            rows in any::<i64>(),
            size in any::<i64>(),
        ) {
            let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
                "url": "file:///x", "format": "iceberg", "hour": true,
                "key": {"name": "sym", "from": {"json": "/sym"}},
                "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
            })).unwrap();
            let (schema, parts, _) = schema_json(&cfg).unwrap();
            let mut avro_schema = manifest_schema(&parts).unwrap();
            let AvroSchema::Record(record) = &mut avro_schema else {
                panic!("a record schema")
            };
            record.fields.iter_mut().find(|f| f.name == "status").unwrap().schema = AvroSchema::Long;
            let file = IceFile {
                rel: "data/0123456789abcdef0123456789abcdef-1-1-2-3.parquet".into(),
                uri: "file:///x/data/0123456789abcdef0123456789abcdef-1-1-2-3.parquet".into(),
                part: Part {
                    topic: "t".into(),
                    key: Some(("sym".into(), None)),
                    dt: "2020-01-01".into(),
                    hr: Some(3),
                },
                size: 10,
                rows: 3,
                max_accept_ms: 2,
                max_epoch: 1,
                min_epoch: 1,
            };
            let mut entry = entry_value(1, None, None, None, &file, &cfg.layout());
            *field_mut(&mut entry, "status") = Avro::Long(status);
            let data_file = field_mut(&mut entry, "data_file");
            *field_mut(data_file, "record_count") = Avro::Long(rows);
            *field_mut(data_file, "file_size_in_bytes") = Avro::Long(size);
            *field_mut(data_file, "content") = Avro::Int(content);
            let bytes = write_manifest_bytes(&avro_schema, &schema, &parts, &[entry]).unwrap();
            let decoded = read_manifest_entries(&bytes, &parts);
            // (review of this change: a status past 2, DELETED, read as a live file, and a
            // delete file, content 1 or 2, as a data file)
            match ((0..=2).contains(&status).then_some(status as i32), content, u64::try_from(rows), u64::try_from(size)) {
                (Some(status), 0, Ok(rows), Ok(size)) => {
                    let got = decoded.unwrap();
                    prop_assert_eq!(got.len(), 1);
                    prop_assert_eq!(got[0].status, status);
                    prop_assert_eq!(got[0].rows, rows);
                    prop_assert_eq!(got[0].size, size);
                }
                _ => prop_assert!(decoded.is_err(), "status {status}, content {content}, rows {rows}, size {size} accepted as {:?}", decoded.map(|v| v.into_iter().map(|e| (e.status, e.rows, e.size)).collect::<Vec<_>>())),
            }
        }
    }
}

#[cfg(test)]
mod props_iceberg_mutants {
    use super::*;

    /// Why (mutants): a partition column's value is its key's by name and none for another name.
    #[test]
    fn a_part_gives_the_value_of_its_own_column_alone() {
        let p = Part {
            topic: "t".into(),
            key: Some(("k".into(), Some("v".into()))),
            dt: "2026-01-02".into(),
            hr: Some(3),
        };
        assert_eq!(p.value("topic").as_deref(), Some("t"));
        assert_eq!(p.value("hr").as_deref(), Some("03"));
        assert_eq!(p.value("k").as_deref(), Some("v"));
        assert_eq!(p.value("other"), None);
    }

    /// Why (mutants): field ids run on from the envelope's 8 through the promoted columns and
    /// then the partition columns, each once.
    #[test]
    fn the_parquet_field_ids_are_the_tables() {
        let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
            "url": "file:///x", "format": "iceberg", "hour": true,
            "columns": [
                {"name": "a", "from": {"json": "/a"}, "type": "long"},
                {"name": "b", "from": {"json": "/b"}, "type": "double"}
            ],
        }))
        .unwrap();
        let p = Part {
            topic: "t".into(),
            key: None,
            dt: "d".into(),
            hr: Some(1),
        };
        let t = iceberg_parquet_schema(&cfg.columns, &p, &cfg.layout()).unwrap();
        let ids: Vec<i32> = t
            .get_fields()
            .iter()
            .map(|f| f.get_basic_info().id())
            .collect();
        assert_eq!(ids, (1..=ids.len() as i32).collect::<Vec<_>>());
        assert_eq!(ids.len(), 8 + 2 + cfg.layout().columns().len());
    }
}

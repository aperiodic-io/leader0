//! POC: the official Apache Iceberg Rust crate (0.10.1) reads Leader0's Iceberg export,
//! and writes an Iceberg table DuckDB reads. See docs/EXPORT-FORMATS.md.
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt;
use iceberg::arrow::arrow_schema_to_schema;
use iceberg::io::{FileIO, LocalFsStorageFactory};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, PartitionKey, Struct, Literal, TableMetadata, UnboundPartitionSpec, Transform};
use iceberg::table::StaticTable;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, TableCreation, TableIdent, NamespaceIdent};
use parquet::file::properties::WriterProperties;

fn latest_metadata(dir: &std::path::Path) -> Result<String> {
    let mut versions: Vec<(u64, std::path::PathBuf)> = std::fs::read_dir(dir.join("metadata"))?
        .filter_map(|e| {
            let p = e.ok()?.path();
            let n = p.file_name()?.to_str()?.to_string();
            let v = n.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse().ok()?;
            Some((v, p))
        })
        .collect();
    versions.sort();
    let (_, p) = versions.last().context("no metadata version")?;
    Ok(format!("file://{}", p.display()))
}

async fn read(dir: &str) -> Result<()> {
    let dir = std::path::Path::new(dir).canonicalize()?;
    let meta = latest_metadata(&dir)?;
    let table = StaticTable::from_metadata_file(
        &meta,
        TableIdent::from_strs(["ns", "t"]).unwrap(),
        FileIO::new_with_fs(),
    )
    .await?;
    let start = Instant::now();
    let batches: Vec<RecordBatch> = table.scan().build()?.to_arrow().await?.try_collect().await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let seqs: i64 = batches
        .iter()
        .map(|b| {
            let i = b.schema().index_of("seq").unwrap();
            b.column(i).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().sum::<i64>()
        })
        .sum();
    println!("read rows={rows} seq_sum={seqs} ms={:.2} batches={}", start.elapsed().as_secs_f64() * 1000., batches.len());
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("read") => read(&args[2]).await,
        Some("write") => write(&args[2], args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1000)).await,
        _ => anyhow::bail!("usage: compare-iceberg read <table-dir> | write <dir> [rows]"),
    }
}

async fn write(root: &str, rows: usize) -> Result<()> {
    let _ = std::fs::remove_dir_all(root);
    std::fs::create_dir_all(root)?;
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("c", HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), format!("file://{root}"))]))
        .await?;
    let ns = NamespaceIdent::new("ns".into());
    catalog.create_namespace(&ns, HashMap::new()).await?;
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("stream", DataType::Utf8, true).with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        Field::new("seq", DataType::Int64, true).with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
        Field::new("payload", DataType::Binary, true).with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
        Field::new("topic", DataType::Utf8, false).with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())])),
    ]));
    let schema = arrow_schema_to_schema(&arrow_schema)?;
    let spec = UnboundPartitionSpec::builder().add_partition_field(4, "topic", Transform::Identity)?.build();
    let table = catalog
        .create_table(&ns, TableCreation::builder().name("t".into()).schema(schema).partition_spec(spec).format_version(iceberg::spec::FormatVersion::V2).build())
        .await?;
    let start = Instant::now();
    let location_generator = DefaultLocationGenerator::new(table.metadata())?;
    let file_name_generator = DefaultFileNameGenerator::new("data".into(), None, DataFileFormat::Parquet);
    let pw = ParquetWriterBuilder::new(WriterProperties::default(), table.metadata().current_schema().clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(pw, table.file_io().clone(), location_generator, file_name_generator);
    let part = PartitionKey::new(
        table.metadata().default_partition_spec().as_ref().clone(),
        table.metadata().current_schema().clone(),
        Struct::from_iter([Some(Literal::string("trades"))]),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(Some(part)).await?;
    let batch = RecordBatch::try_new(arrow_schema.clone(), vec![
        Arc::new(StringArray::from(vec!["s"; rows])) as ArrayRef,
        Arc::new(Int64Array::from((0..rows as i64).collect::<Vec<_>>())) as ArrayRef,
        Arc::new(BinaryArray::from_vec(vec![b"x".as_slice(); rows])) as ArrayRef,
        Arc::new(StringArray::from(vec!["trades"; rows])) as ArrayRef,
    ])?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    let write_ms = start.elapsed().as_secs_f64() * 1000.;
    let start = Instant::now();
    let tx = Transaction::new(&table);
    let action = tx.fast_append().add_data_files(files);
    let tx = action.apply(tx)?;
    let table = tx.commit(&catalog).await?;
    ensure!(table.metadata().current_snapshot().is_some(), "no snapshot");
    println!(
        "write rows={rows} write_ms={write_ms:.2} commit_ms={:.2} metadata={}",
        start.elapsed().as_secs_f64() * 1000.,
        table.metadata_location().unwrap_or("")
    );
    Ok(())
}

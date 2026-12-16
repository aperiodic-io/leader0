use super::*;
use arrow::datatypes::{Field, Schema};
use delta_kernel::{
    Snapshot,
    committer::FileSystemCommitter,
    engine::{arrow_conversion::TryFromKernel, arrow_data::ArrowEngineData},
    object_store::local::LocalFileSystem,
    transaction::UpdateTableOperation,
};
use delta_kernel_default_engine::{DefaultEngine, executor::tokio::TokioMultiThreadExecutor};
use std::sync::Arc;
type Engine = DefaultEngine<TokioMultiThreadExecutor>;
type Table = Arc<Snapshot>;
pub fn engine() -> Result<Engine> {
    Ok(
        DefaultEngine::builder(Arc::new(LocalFileSystem::new().with_fsync(true)))
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                tokio::runtime::Handle::current(),
            )))
            .build(),
    )
}
pub async fn open(e: &Engine, u: Url) -> Result<Table> {
    Ok(Snapshot::builder_for(u.as_str()).build(e)?)
}
pub async fn count(e: &Engine, t: &Table) -> Result<usize> {
    let scan = t.clone().scan_builder().build()?;
    let mut count = 0;
    for batch in scan.scan_metadata(e)? {
        count = batch?.visit_scan_files(count, |n, _| *n += 1)?;
    }
    Ok(count)
}
pub async fn version(e: &Engine, t: &Table, id: &str) -> Result<Option<i64>> {
    Ok(t.reader().get_app_id_version(id, e)?)
}
pub async fn checkpoint(e: &Engine, t: &Table) -> Result<()> {
    t.checkpoint(e, None)?;
    Ok(())
}
pub async fn commit(e: &Engine, t: &Table, files: &[Value], marks: &[Value]) -> Result<()> {
    let mut builder = t
        .clone()
        .update_table(UpdateTableOperation::Write, "Leader0 bench", true);
    for m in marks {
        builder = builder
            .with_transaction_id(m["appId"].as_str().unwrap(), m["version"].as_i64().unwrap());
    }
    let mut txn = builder.build(e, Box::new(FileSystemCommitter::new()))?;
    let schema = Schema::try_from_kernel(txn.add_files_schema().as_ref())?;
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(Field::new(
        "tags",
        schema
            .field_with_name("partitionValues")?
            .data_type()
            .clone(),
        true,
    )));
    let mut decoder =
        arrow::json::ReaderBuilder::new(Arc::new(Schema::new(fields))).build_decoder()?;
    decoder.serialize(files)?;
    txn.add_files(Box::new(ArrowEngineData::new(decoder.flush()?.unwrap())));
    ensure!(txn.commit(e)?.is_committed(), "commit refused");
    Ok(())
}
pub fn bulk(e: &Engine, t: &Table) -> Result<Marks> {
    super::bulk::read(e, t.clone())
}

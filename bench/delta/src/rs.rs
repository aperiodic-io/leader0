use super::*;
use deltalake_core::{
    DeltaTable,
    kernel::{
        Action,
        transaction::{CommitBuilder, CommitProperties},
    },
    protocol::{DeltaOperation, SaveMode, checkpoints::create_checkpoint},
};
pub fn engine() -> Result<()> {
    Ok(())
}
pub async fn open(_: &(), u: Url) -> Result<DeltaTable> {
    Ok(deltalake_core::open_table(u).await?)
}
pub async fn count(_: &(), t: &DeltaTable) -> Result<usize> {
    Ok(t.snapshot()?.log_data().num_files())
}
pub async fn version(_: &(), t: &DeltaTable, id: &str) -> Result<Option<i64>> {
    Ok(t.snapshot()?
        .transaction_version(t.log_store().as_ref(), id)
        .await?)
}
pub async fn checkpoint(_: &(), t: &DeltaTable) -> Result<()> {
    create_checkpoint(t, None).await?;
    Ok(())
}
pub async fn commit(_: &(), t: &DeltaTable, files: &[Value], marks: &[Value]) -> Result<()> {
    let txns = marks
        .iter()
        .cloned()
        .map(serde_json::from_value)
        .collect::<Result<Vec<_>, _>>()?;
    let props = CommitProperties::default()
        .with_application_transactions(txns)
        .with_create_checkpoint(false);
    let actions = files
        .iter()
        .cloned()
        .map(|f| serde_json::from_value(f).map(Action::Add))
        .collect::<Result<Vec<_>, _>>()?;
    CommitBuilder::from(props)
        .with_actions(actions)
        .build(
            Some(t.snapshot()?),
            t.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .await?;
    Ok(())
}
pub fn bulk(_: &(), t: &DeltaTable) -> Result<Marks> {
    let store = t.log_store();
    let engine = store.engine(None);
    let snap = buoyant_kernel::Snapshot::builder_for(store.transaction_url(None)?)
        .at_version(t.snapshot()?.version())
        .build(engine.as_ref())?;
    super::bulk::read(engine.as_ref(), snap)
}

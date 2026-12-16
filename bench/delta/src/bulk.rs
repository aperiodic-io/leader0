// Use the reconciled checkpoint stream without writing a checkpoint. This
// gives the connector all transactions at one snapshot in one log pass.
use super::*;
#[cfg(feature = "rs")]
use buoyant_kernel as kernel;
#[cfg(feature = "kernel")]
use delta_kernel as kernel;
use kernel::{
    arrow::array::{Array, AsArray},
    arrow::datatypes::Int64Type,
    engine::arrow_data::ArrowEngineData,
};
pub fn read(
    engine: &dyn kernel::Engine,
    snapshot: std::sync::Arc<kernel::Snapshot>,
) -> Result<Marks> {
    let writer = snapshot.create_checkpoint_writer(engine)?;
    let mut result = Marks::new();
    for batch in writer.checkpoint_data(engine)? {
        let data = ArrowEngineData::try_from_engine_data(batch?.apply_selection_vector()?)?;
        let Some(col) = data.record_batch().column_by_name("txn") else {
            continue;
        };
        let txn = col.as_struct();
        let ids = txn.column_by_name("appId").unwrap().as_string::<i32>();
        let versions = txn
            .column_by_name("version")
            .unwrap()
            .as_primitive::<Int64Type>();
        for i in 0..txn.len() {
            if txn.is_valid(i) {
                ensure!(ids.is_valid(i) && versions.is_valid(i));
                ensure!(
                    result
                        .insert(ids.value(i).to_owned(), versions.value(i))
                        .is_none()
                );
            }
        }
    }
    Ok(result)
}

use super::*;
use leader0_node::{
    export::{Action, Exporter, Table, commit_path, encode},
    obj::Bucket,
};
type State = (Exporter, Table);
pub fn engine() -> Result<()> {
    Ok(())
}
pub async fn open(_: &(), u: Url) -> Result<State> {
    let x = Exporter::open(&serde_json::from_value(
        serde_json::json!({"url":u.as_str(),"checkpoint_interval":1}),
    )?)?;
    let t = x.read_log_table(x.prefix()).await?;
    Ok((x, t))
}
pub async fn count(_: &(), (_, t): &State) -> Result<usize> {
    Ok(t.files.len())
}
pub async fn version(_: &(), (_, t): &State, id: &str) -> Result<Option<i64>> {
    Ok(t.txns.get(id).map(|&v| v as i64))
}
pub async fn checkpoint(_: &(), (x, t): &State) -> Result<()> {
    x.checkpointed(x.prefix(), Some(t), 0).await
}
pub async fn commit(_: &(), (x, t): &State, files: &[Value], marks: &[Value]) -> Result<()> {
    let mut actions = vec![];
    for f in files {
        actions.push(Action {
            add: Some(serde_json::from_value(f.clone())?),
            ..Default::default()
        });
    }
    for m in marks {
        actions.push(Action {
            txn: Some(serde_json::from_value(m.clone())?),
            ..Default::default()
        });
    }
    let bytes = encode(&actions);
    x.put_object(
        &commit_path(x.prefix(), t.next),
        bytes.clone().into(),
        object_store::PutMode::Create,
    )
    .await?;
    t.clone().apply(&bytes)?;
    Ok(())
}
pub fn bulk(_: &(), (_, t): &State) -> Result<Marks> {
    Ok(t.txns.iter().map(|(k, v)| (k.clone(), *v as i64)).collect())
}

//! What a node says of the nodes it settled without (`leader0_settled_without`:
//! docs/runbooks/replace-a-node.md).

use leader0_acceptance::*;

#[then(
    regex = r"^node (\d+)'s metrics say it settled without (?:node (\d+)|no node), within (\d+) seconds$"
)]
pub async fn settled_without(w: &mut Mesh, node: usize, without: String, secs: u64) {
    let want: Vec<String> = (!without.is_empty())
        .then(|| format!("leader0_settled_without{{node=\"{without}\"}} 1"))
        .into_iter()
        .collect();
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let m = scrape(w, node).await;
        let said: Vec<&str> = (series_of(&m).into_iter())
            .filter(|l| l.starts_with("leader0_settled_without{"))
            .collect();
        if said == want {
            return;
        }
        assert!(Instant::now() < deadline, "node {node} says {said:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

//! A panic on a node (features/panic.feature): on a core thread the process aborts, in a
//! request's task the request fails alone. The panics are the node's `test-util` faults
//! (`leader0_node::panics::fault`), named in its environment at its start.

use super::*;

#[when(
    regex = r#"^node (\d+) is restarted to panic (?:on its WAL thread at its next write|in (a read of|a cursor read of|an append to) stream "([\w/-]+)")$"#
)]
pub async fn restarted_to_panic(w: &mut Mesh, i: usize, what: String, stream: String) {
    let at = match what.as_str() {
        "" => "wal".to_string(),
        "an append to" => format!("append {stream}"),
        "a cursor read of" => format!("cursor read {stream}"),
        _ => format!("read {stream}"),
    };
    w.kill(i);
    w.panic_at.insert(i, at);
    w.start(i);
    w.wait_ready(i).await;
}

#[then(regex = r"^node (\d+) aborts within (\d+) seconds$")]
pub async fn aborts(w: &mut Mesh, i: usize, secs: u64) {
    use std::os::unix::process::ExitStatusExt;
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            let log = w.node_log(i);
            assert_eq!(st.signal(), Some(libc::SIGABRT), "{st:?}: {log}");
            assert!(log.contains("a test's fault at wal"), "{log}");
            assert!(
                log.contains("aborting, to recover at the next start"),
                "{log}"
            );
            w.procs.lock().unwrap()[i] = None;
            w.panic_at.remove(&i);
            return;
        }
        assert!(Instant::now() < deadline, "node {i} still runs");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    regex = r#"^a (read|cursor read) of stream "([\w/-]+)" from node (\d+) fails, and node \d+ still runs$"#
)]
pub async fn read_fails_alone(w: &mut Mesh, how: String, stream: String, i: usize) {
    let read = match how.as_str() {
        "read" => Control::Read {
            stream: stream.clone(),
            from_time_us: 0,
            limit: 10,
        },
        _ => Control::ReadCursor {
            stream: stream.clone(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        },
    };
    let at = match how.as_str() {
        "read" => format!("read {stream}"),
        _ => format!("cursor read {stream}"),
    };
    let client = w.client();
    let answered = tokio::time::timeout(Duration::from_secs(5), client.control(i, &read));
    assert!(
        !matches!(answered.await, Ok(Ok(_))),
        "the read was answered"
    );
    let log = w.node_log(i);
    assert!(log.contains(&format!("a test's fault at {at}")), "{log}");
    let st = w.procs.lock().unwrap()[i]
        .as_mut()
        .unwrap()
        .try_wait()
        .unwrap();
    assert!(st.is_none(), "node {i} exited: {st:?}: {log}");
}

/// One frame of two appends (`Kind::AppendMany`), as a client with several waiting sends them:
/// the second panics in the node, so the frame's task fails and neither is answered.
#[when(
    regex = r#"^a client sends node (\d+) one frame of an append to stream "([\w/-]+)" and one to stream "([\w/-]+)", and gets no answer$"#
)]
pub async fn frame_unanswered(w: &mut Mesh, i: usize, first: String, second: String) {
    let appends = [&first, &second].map(|stream| {
        let log = LogId {
            stream: stream.clone(),
            writer: "framed".into(),
            epoch: 1,
        };
        encode_append(1, &Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap())
    });
    let client = w.client();
    let answer = client.call(i, Kind::AppendMany, encode_append_many(&appends));
    let answer = tokio::time::timeout(Duration::from_secs(2), answer).await;
    assert!(!matches!(answer, Ok(Ok(_))), "the frame was answered");
    let log = w.node_log(i);
    assert!(
        log.contains(&format!("a test's fault at append {second}")),
        "{log}"
    );
}

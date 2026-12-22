//! What a tenant sends the gateway as the node's export table has it (features/traces-export.feature):
//! its events as it sent them, and its spans as an `otel_traces` table, which DuckDB queries.

use super::*;
use leader0_acceptance::parquet::*;

#[when(
    regex = r#"^tenant "(\w+)" appends (\d+) JSON events to stream "([\w/-]+)" through the gateway's HTTP door$"#
)]
pub async fn appends_over_http(w: &mut Mesh, tenant: String, n: usize, stream: String) {
    for i in 0..n {
        let event = format!(r#"{{"order":{i},"note":"{}"}}"#, "same so far ".repeat(8));
        let path = format!("/v1/streams/{stream}/events");
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/json",
            "--data-binary",
            &event,
        ];
        let (status, said) = crate::curl(w, &tenant, &args, &path);
        assert_eq!(status, 200, "{said}");
        w.ext.get::<crate::otlp::Exported>().events.push(event);
    }
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w/-]+)"'s events as the tenant sent them, each once$"#
)]
pub async fn holds_as_sent(w: &mut Mesh, secs: u64, stream: String) {
    let n = w.ext.get::<crate::otlp::Exported>().events.len();
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let got: Vec<String> = (got.iter())
        .map(|r| String::from_utf8_lossy(&r.payload).into_owned())
        .collect();
    assert_eq!(got, w.ext.get::<crate::otlp::Exported>().events);
}

#[when(
    regex = r#"^the OpenTelemetry Python SDK of service "([\w-]+)" exports (\d+) GenAI spans of conversation "([\w-]+)" as tenant "(\w+)"$"#
)]
pub async fn sdk_exports(
    w: &mut Mesh,
    service: String,
    n: usize,
    conversation: String,
    tenant: String,
) {
    let url = format!("http://127.0.0.1:{}/v1/traces", w.http_port.unwrap());
    let script = format!(
        "{}/crates/acceptance-agents/tests/acceptance/otlp_export.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .arg(script)
        .args([
            url,
            format!("tok-{tenant}"),
            conversation,
            n.to_string(),
            service,
        ])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the exporter failed: {said}");
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let lines: Vec<&str> = text.lines().collect();
    let (trace, spans) = lines.split_last().unwrap();
    w.ext.get::<crate::otlp::Exported>().spans = spans.iter().map(|s| s.to_string()).collect();
    w.ext.get::<crate::otlp::Exported>().trace = trace.strip_prefix("trace ").unwrap().into();
    assert_eq!(w.ext.get::<crate::otlp::Exported>().spans.len(), n);
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the traces' table finds the exporter's span of no conversation by its trace id, and each of its (\d+) spans once by service "([\w-]+)"$"#
)]
pub async fn duckdb_finds_spans(w: &mut Mesh, secs: u64, n: usize, service: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        // (a cluster's tables are under the first part of their streams' names, as `table_of`'s)
        let scope = table(w).join("acme");
        let at = if scope.exists() { scope } else { table(w) }.join("spans");
        let by_trace = duckdb(&format!(
            "SELECT service_name, trace_id FROM delta_scan('{}') WHERE trace_id = '{}'",
            at.display(),
            w.ext.get::<crate::otlp::Exported>().trace
        ));
        let by_service = duckdb(&format!(
            "SELECT span_id FROM delta_scan('{}') WHERE service_name = '{service}'",
            at.display()
        ));
        let mut spans: Vec<String> = (by_service.iter())
            .map(|r| r["span_id"].as_str().unwrap().to_string())
            .collect();
        spans.sort();
        let mut want = w.ext.get::<crate::otlp::Exported>().spans.clone();
        if by_trace.len() == 1 && spans.len() == n {
            assert_eq!(by_trace[0]["service_name"], service.as_str());
            spans.dedup();
            assert_eq!(spans.len(), n, "a span twice");
            want.sort();
            assert!(
                want.iter().all(|s| spans.contains(s)),
                "{spans:?} lacks one of {want:?}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "by trace id: {by_trace:?}; by service: {} of {n}",
            spans.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the traces' table reads the exporter's span by its trace id, with its attributes, event, link and messages, and its log record with its reply$"#
)]
pub async fn duckdb_reads_the_whole_call(w: &mut Mesh, secs: u64) {
    let at = table(w).join("spans");
    let msgs = table(w).join("messages");
    let deadline = Instant::now() + Duration::from_secs(secs);
    // (a message by its hash: the first of a list, from the messages table)
    let first = |list: &str| {
        format!(
            "(SELECT json_extract_string(m.content, '$.parts[0].content') FROM delta_scan('{}') m \
             WHERE m.hash = {list}[1])",
            msgs.display()
        )
    };
    let sql = format!(
        "SELECT signal, span_id, service_name, span_attributes['app.user.tier'] AS tier, \
         span_attributes['app.retries'] AS retries, request_model, input_tokens, \
         json_extract_string(events, '$[0].name') AS event, \
         json_extract_string(links, '$[0].traceId') AS link, \
         {} AS input, {} AS output \
         FROM delta_scan('{}') WHERE trace_id = '{}' ORDER BY signal NULLS FIRST",
        first("input_messages"),
        first("output_messages"),
        at.display(),
        w.ext.get::<crate::otlp::Exported>().trace
    );
    loop {
        let rows = duckdb(&sql);
        if rows.len() == 2 {
            let (span, log) = (&rows[0], &rows[1]);
            let e = &w.ext.get::<crate::otlp::Exported>();
            assert_eq!(span["span_id"], e.spans[0].as_str(), "{rows:?}");
            assert_eq!(span["service_name"], "checkout", "{rows:?}");
            assert_eq!(
                (&span["tier"], &span["retries"]),
                (&"gold".into(), &"2".into()),
                "{rows:?}"
            );
            assert_eq!(
                (&span["request_model"], &span["input_tokens"]),
                (&"gpt-5".into(), &3.into()),
                "{rows:?}"
            );
            assert_eq!(
                (&span["event"], &span["link"]),
                (&"app.cache.miss".into(), &e.link.as_str().into()),
                "{rows:?}"
            );
            assert_eq!(span["input"], "hello", "{rows:?}");
            assert_eq!(
                (&log["signal"], &log["span_id"], &log["output"]),
                (&"log".into(), &e.spans[0].as_str().into(), &"reply".into()),
                "{rows:?}"
            );
            return;
        }
        assert!(Instant::now() < deadline, "by trace id: {rows:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^the OpenTelemetry Python SDK of service "([\w-]+)" exports conversation "([\w-]+)" of (\d+) model calls, each sending the conversation so far, as tenant "(\w+)"$"#
)]
pub async fn sdk_exports_conversation(
    w: &mut Mesh,
    service: String,
    conversation: String,
    n: usize,
    tenant: String,
) {
    let url = format!("http://127.0.0.1:{}/v1/traces", w.http_port.unwrap());
    let script = format!(
        "{}/crates/acceptance-agents/tests/acceptance/otlp_conversation.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .arg(script)
        .args([
            url,
            format!("tok-{tenant}"),
            conversation,
            n.to_string(),
            service,
        ])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the exporter failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    w.ext.get::<crate::otlp::Exported>().spans = text.lines().map(|s| s.to_string()).collect();
    assert_eq!(w.ext.get::<crate::otlp::Exported>().spans.len(), n);
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB rebuilds each of conversation "([\w-]+)"'s (\d+) calls from the spans and messages tables, and the messages table holds each of its (\d+) messages once$"#
)]
pub async fn duckdb_rebuilds(
    w: &mut Mesh,
    secs: u64,
    conversation: String,
    n: usize,
    distinct: usize,
) {
    let (spans, msgs) = (table(w).join("spans"), table(w).join("messages"));
    // (a call's input rebuilt: its hashes in order, each joined to its message in the
    // partition its span is in, the conversation's topic and day)
    let rebuilt = format!(
        "WITH s AS (SELECT span_id, topic, dt, unnest(input_messages) AS hash, \
         generate_subscripts(input_messages, 1) AS i FROM delta_scan('{}') \
         WHERE conversation_id = '{conversation}') \
         SELECT s.span_id, to_json(list(m.role ORDER BY s.i)) AS roles, \
         to_json(list(json_extract_string(m.content, '$.parts[0].content') ORDER BY s.i)) AS texts \
         FROM s JOIN delta_scan('{}') m USING (topic, dt, hash) GROUP BY s.span_id",
        spans.display(),
        msgs.display()
    );
    let stored = format!(
        "SELECT count(*) AS n, count(DISTINCT hash) AS d FROM delta_scan('{}') \
         WHERE conversation_id = '{conversation}'",
        msgs.display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let calls = duckdb(&rebuilt);
        let counts = duckdb(&stored);
        let full = calls.len() == n && counts.first().is_some_and(|c| c["d"] == distinct);
        if full {
            assert_eq!(
                counts[0]["n"], distinct,
                "a message stored twice: {counts:?}"
            );
            // (call k sends the system prompt, then k turns and k - 1 replies, in order)
            for (k, id) in w
                .ext
                .get::<crate::otlp::Exported>()
                .spans
                .iter()
                .enumerate()
            {
                let c = calls.iter().find(|c| c["span_id"] == id.as_str()).unwrap();
                let roles: Vec<&str> = c["roles"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap())
                    .collect();
                let texts: Vec<&str> = c["texts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap())
                    .collect();
                assert_eq!(roles.len(), 2 * k + 2, "call {k}: {roles:?}");
                assert_eq!(roles[0], "system");
                for j in 0..=k {
                    assert_eq!(
                        (roles[2 * j + 1], texts[2 * j + 1]),
                        (
                            "user",
                            format!("step {j}: run the tests and fix what fails").as_str()
                        )
                    );
                    if j < k {
                        assert_eq!(
                            (roles[2 * j + 2], texts[2 * j + 2]),
                            (
                                "assistant",
                                format!("step {j}: the tests ran; {j} failures fixed").as_str()
                            )
                        );
                    }
                }
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "calls rebuilt: {}; messages: {counts:?}",
            calls.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^the OpenTelemetry Python SDK exports the agent runs docs/QUERY-TRACES.md queries, as tenant "(\w+)"$"#
)]
pub async fn sdk_exports_agent_runs(w: &mut Mesh, tenant: String) {
    let url = format!("http://127.0.0.1:{}", w.http_port.unwrap());
    let script = format!(
        "{}/crates/acceptance-agents/tests/acceptance/otlp_agent_runs.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .args([script, url, format!("tok-{tenant}")])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the exporter failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[then(
    regex = r#"^within (\d+) seconds docs/QUERY-TRACES.md's DuckDB, Polars, pyarrow and DataFusion examples, run as printed against the tables, give the answers those runs make$"#
)]
pub async fn query_docs_answer(w: &mut Mesh, secs: u64) {
    let repo = crate::otlp::REPO;
    let out = Command::new("python3")
        .arg(format!(
            "{repo}/crates/acceptance-agents/tests/acceptance/query_docs.py"
        ))
        .arg(format!("{repo}/docs/QUERY-TRACES.md"))
        .arg(table(w))
        .arg(secs.to_string())
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the page's examples: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[when(
    regex = r#"^docs/OTLP.md's examples run as printed, and service "[\w-]+" exports a log record of no conversation and no trace, as tenant "(\w+)"$"#
)]
pub async fn docs_otlp_runs(w: &mut Mesh, tenant: String) {
    let repo = crate::otlp::REPO;
    let out = Command::new("python3")
        .arg(format!(
            "{repo}/crates/acceptance-agents/tests/acceptance/otlp_docs.py"
        ))
        .arg(format!("{repo}/docs/OTLP.md"))
        .arg(format!("http://127.0.0.1:{}", w.http_port.unwrap()))
        .arg(format!("tok-{tenant}"))
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the page's examples: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[then(regex = r#"^stream "([\w/-]+)" holds that log record once as tenant "(\w+)"$"#)]
pub async fn holds_the_log(w: &mut Mesh, stream: String, tenant: String) {
    let (status, said) = crate::curl(w, &tenant, &[], &format!("/v1/streams/{stream}/events"));
    assert_eq!(status, 200, "{said}");
    let page: serde_json::Value = serde_json::from_str(&said).unwrap();
    let events = page["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{said}");
    let log: serde_json::Value = serde_json::from_str(events[0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        (&log["signal"], &log["body"], &log["eventName"]),
        (
            &"log".into(),
            &"of no id".into(),
            &"codex.user_prompt".into()
        ),
        "{log}"
    );
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan reads both examples' calls with their conversation, operation, model and tokens as columns, and the log record by its service$"#
)]
pub async fn duckdb_reads_conventions(w: &mut Mesh, secs: u64) {
    let at = table(w).join("spans");
    // (a model's span is LangSmith's `call_model` and OpenInference's `ChatCompletion`)
    let sql = format!(
        "SELECT service_name, conversation_id, operation_name, request_model, input_tokens, \
         output_tokens, signal, body FROM delta_scan('{}') ORDER BY conversation_id NULLS LAST",
        at.display()
    );
    let call = |id: &str| {
        serde_json::json!({
            "conversation_id": id, "operation_name": "chat", "request_model": "gpt-5",
            "input_tokens": 11, "output_tokens": 7,
        })
    };
    let want = [call("langsmith-thread-1"), call("openinference-session-1")];
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let rows = duckdb(&sql);
        if rows.len() == 3 {
            for (row, want) in rows.iter().zip(&want) {
                for (k, v) in want.as_object().unwrap() {
                    assert_eq!(&row[k], v, "{k}: {rows:?}");
                }
            }
            assert_eq!(
                (
                    &rows[2]["service_name"],
                    &rows[2]["signal"],
                    &rows[2]["body"]
                ),
                (&"codex_cli_rs".into(), &"log".into(), &"of no id".into()),
                "{rows:?}"
            );
            return;
        }
        assert!(Instant::now() < deadline, "rows: {rows:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

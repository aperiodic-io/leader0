#![no_main]
use bytes::Bytes;
use leader0_export::export::{
    Action, ExportConfig, Format, Meta, Protocol, Table, checkpoint, encode,
};
use libfuzzer_sys::fuzz_target;
use std::collections::BTreeMap;

fn initialized() -> Table {
    let cfg: ExportConfig =
        serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
    let actions = [
        Action {
            protocol: Some(Protocol {
                min_reader_version: 1,
                min_writer_version: 2,
            }),
            ..Default::default()
        },
        Action {
            meta: Some(Meta {
                id: "table".into(),
                name: None,
                description: None,
                format: Format {
                    provider: "parquet".into(),
                    options: BTreeMap::new(),
                },
                schema_string: cfg.schema_string(),
                partition_columns: cfg.layout().columns(),
                configuration: BTreeMap::new(),
                created_time: None,
            }),
            ..Default::default()
        },
    ];
    let mut table = Table::default();
    table.apply(&encode(&actions)).unwrap();
    table
}

fn commit(data: &[u8], mut table: Table) {
    let before = table.clone();
    if table.apply(data).is_err() {
        assert_eq!(table, before, "a refused Delta commit changed the table");
        return;
    }
    let text = std::str::from_utf8(data).expect("an accepted Delta commit is UTF-8");
    let body = text.strip_suffix('\n').unwrap_or(text);
    let mut encoded = Vec::new();
    for line in body.split('\n') {
        let action: serde_json::Value =
            serde_json::from_str(line).expect("an accepted Delta action is JSON");
        serde_json::to_writer(&mut encoded, &action).expect("an accepted Delta action re-encodes");
        encoded.push(b'\n');
    }
    let mut again = before;
    again
        .apply(&encoded)
        .expect("an accepted Delta commit re-encodes and replays");
    assert_eq!(
        table, again,
        "an accepted Delta commit re-encodes consistently"
    );
}

fn checkpoint_at(data: &[u8], version: u64) {
    let decode = |bytes| {
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = Table::of_checkpoint(bytes, version);
        std::panic::set_hook(hook);
        result
    };
    if let Ok(table) = decode(Bytes::copy_from_slice(data)) {
        let encoded = checkpoint(&table).expect("an accepted Delta table checkpoints");
        let back = decode(Bytes::from(encoded)).expect("an accepted Delta checkpoint re-encodes");
        assert_eq!(back, table, "an accepted Delta checkpoint round-trips");
    }
}

fuzz_target!(|data: &[u8]| {
    commit(data, Table::default());
    commit(data, initialized());
    let at = data.len().saturating_sub(8);
    let version = data
        .get(at..)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_le_bytes)
        .unwrap_or(0);
    checkpoint_at(data, version);
    checkpoint_at(data, u64::MAX);
});

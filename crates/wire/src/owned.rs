//! An owned stream's events as SDKs and nodes type them (the design notes, "Control
//! events"; decision 7, forks), and a fork's refusals: the words an SDK and the node that runs
//! the stream's owner (`leader0_node::owner`) share.


/// A control event of an owned stream (the design notes, "Control events"): an event
/// whose payload is `{"type": "checkpoint" | "handoff" | "fork", ..}`, which readers read as
/// any other and SDKs type (`parse`).
/// Limitation: a payload, the bytes a client could write too: an owner can write one with
/// `append`, which the nodes do not take as the stream's checkpoint (`Owner::checkpoint`
/// tells them); a reserved field of the batch if that ever matters.
#[derive(Clone, Debug, PartialEq)]
pub enum ControlEvent {
    /// The owner's state as of this event (`Owner::checkpoint`): a claim is handed the latest
    /// one, and retention keeps the stream from it.
    Checkpoint { state: serde_json::Value },
    /// The owner of epoch `from` hands the stream to `to`, with a note (`Owner::handoff`):
    /// advisory, never a fence (decision 6: anyone may still claim).
    Handoff { from: u64, to: String, note: String },
    /// A fork of `from` at `at` (`fork_event`, decision 7).
    Fork { from: String, at: u64 },
}

impl ControlEvent {
    /// The event's payload: JSON, its keys in order (a fork's as `fork_event` always wrote it).
    pub fn encode(&self) -> Vec<u8> {
        use serde_json::json;
        let v = match self {
            ControlEvent::Checkpoint { state } => json!({ "type": "checkpoint", "state": state }),
            ControlEvent::Handoff { from, to, note } => {
                json!({ "type": "handoff", "from": from, "to": to, "note": note })
            }
            ControlEvent::Fork { from, at } => json!({ "type": "fork", "from": from, "at": at }),
        };
        v.to_string().into_bytes()
    }

    /// The control event a payload is, or None: another event.
    pub fn parse(payload: &[u8]) -> Option<ControlEvent> {
        let v: serde_json::Value = serde_json::from_slice(payload).ok()?;
        let s = |k: &str| v.get(k)?.as_str().map(String::from);
        let n = |k: &str| v.get(k)?.as_u64();
        match v.get("type")?.as_str()? {
            "checkpoint" => Some(ControlEvent::Checkpoint {
                state: v.get("state")?.clone(),
            }),
            "handoff" => Some(ControlEvent::Handoff {
                from: n("from")?,
                to: s("to")?,
                note: s("note")?,
            }),
            "fork" => Some(ControlEvent::Fork {
                from: s("from")?,
                at: n("at")?,
            }),
            _ => None,
        }
    }
}







#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn control_event() -> impl Strategy<Value = ControlEvent> {
        let text = "[a-z/ é\"\\\\]{0,8}";
        let state = prop_oneof![
            Just(serde_json::Value::Null),
            any::<i64>().prop_map(|n| serde_json::json!({ "n": n, "list": [n] })),
            text.prop_map(serde_json::Value::String),
        ];
        prop_oneof![
            state.prop_map(|state| ControlEvent::Checkpoint { state }),
            (any::<u64>(), text, text).prop_map(|(from, to, note)| ControlEvent::Handoff {
                from,
                to,
                note
            }),
            (text, any::<u64>()).prop_map(|(from, at)| ControlEvent::Fork { from, at }),
        ]
    }

    proptest! {
        /// Why: readers and SDKs type an owned stream's control events by their payload (F1-4):
        /// each reads back as written, a fork's payload is the bytes a fork always wrote (a
        /// fork cut short by one release is resumed by another: `fork_resume` compares bytes),
        /// and an event that is no control event, or one that lacks a field, reads as none.
        #[test]
        fn a_control_event_reads_back_and_other_events_are_none(e in control_event(), cut in any::<prop::sample::Index>()) {
            let b = e.encode();
            prop_assert_eq!(ControlEvent::parse(&b), Some(e.clone()));
            if let ControlEvent::Fork { from, at } = &e {
                let old = serde_json::json!({ "type": "fork", "from": from, "at": at });
                prop_assert_eq!(&b, &old.to_string().into_bytes());
            }
            let mut v: serde_json::Value = serde_json::from_slice(&b).unwrap();
            let keys: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
            let k = &keys[cut.index(keys.len())];
            v.as_object_mut().unwrap().remove(k);
            prop_assert_eq!(ControlEvent::parse(v.to_string().as_bytes()), None);
            prop_assert_eq!(ControlEvent::parse(&b[..b.len() - 1]), None);
        }
    }

    /// Why: an owner's own events are the client's: one with another type, or none, is not
    /// a control event, however much it looks like one.
    #[test]
    fn an_event_of_another_type_is_no_control_event() {
        for p in [
            &br#"{"type":"checkpoints","state":1}"#[..],
            br#"{"state":1}"#,
            br#"{"type":"handoff","from":-1,"to":"b","note":""}"#,
            br#"[1,2]"#,
            b"plain text",
        ] {
            assert_eq!(
                ControlEvent::parse(p),
                None,
                "{}",
                String::from_utf8_lossy(p)
            );
        }
    }


}

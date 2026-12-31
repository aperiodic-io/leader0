//! The table takes any ops that read, whatever their numbers are: what `group`'s bytes seldom come
//! to, for most bodies are JSON or a batch. No entry may end the process, for every node would come
//! to it at every start; and what a table says of its streams afterwards is one that reads. After each
//! entry comes the audit record that is due, as a leader has it, and what the edition is afterwards
//! reads back the same.
#![no_main]
mod any;
use any::{Num, One, body, is_whole};
use leader0_cell::mv::{Pull, Row};
use leader0_cell::table::Table;
use leader0_cell::{edition, op, seg};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|entries: Vec<(Num, Vec<One>)>| {
    let mut t = Table::new(1);
    for (idx, (accept_ms, ops)) in (1..).zip(entries) {
        let mut b = accept_ms.n().to_le_bytes().to_vec();
        for one in ops {
            if matches!(one, One::Cut) {
                t.cut();
            } else {
                let whole = is_whole(&one);
                if let Some((kind, body)) = body(one) {
                    op::put_as(&mut b, kind, whole, 1, 1, &[&body]);
                }
            }
        }
        // (`Core::note`)
        if let Some(due) = t.edition.due(&|s| t.marks.writes(s), 0, "cell-f") {
            op::put(&mut b, op::Kind::Append, 0, 0, &[&due]);
        }
        // (one this build does not serve is refused, loudly: a node of it stops there)
        if let Err(e) = seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, _| {}) {
            assert!(e.to_string().contains("does not serve"), "{e:#}");
            return;
        }
        t.sweep(1);
    }
    for (i, s) in t.streams.iter().enumerate() {
        assert_eq!(t.find(&s.name), Some(i as u32));
        // (what a node asks of a stream for a reader, a mover and a snapshot)
        let sees = t.sees(s);
        for r in s.logs.iter().flat_map(|l| l.held.values()) {
            sees.has(r.born());
        }
        let _ = (Row::of(&t, s), Pull::of(&t, &s.name, (0, 0)));
    }
    t.gaps(9);
    let is = t.edition.save();
    assert_eq!(edition::load(&is).unwrap().save(), is);
});

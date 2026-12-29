use super::model_release::{batch, open, write};
use super::*;
use proptest::prelude::*;

proptest! {
    /// Why: a stream's frontiers are asked once a log by the archive's pass (and by packs,
    /// a delete, repair's lacks), and answering one stream by walking every log under the
    /// store's lock made a pass over 50k quiet streams quadratic, and held appends behind
    /// it (results/archive-packing.md). One stream's frontiers are its own logs', the same
    /// as every stream's filtered to it.
    #[test]
    fn one_stream_s_frontiers_are_every_stream_s_filtered_to_it(
        ops in prop::collection::vec((0usize..6, 0usize..4, 1u64..3, 0u64..3), 1..32),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, false);
        let streams = ["a", "b", "c", "ab"];
        let all_out = Dormancy { idle_ms: 0, budget: 0 };
        for (op, st, epoch, seq) in ops {
            match op {
                // (streams checkpointed and put out of RAM: dormant, from their summaries)
                0 => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(all_out, 0);
                }
                // (one woken again by asking it)
                1 => drop(s.frontiers(Some(streams[st])).unwrap()),
                _ => {
                    let b = batch(streams[st], epoch, seq);
                    if matches!(s.reserve(&b), Reserve::New) {
                        let lsn = write(&mut log, &b).0;
                        s.mark_durable(&b, lsn);
                    }
                }
            }
            // asked of one stream first, then of all (one asked wakes it; all reads the
            // dormant ones' summaries), and of all first, then of one
            let one = s.frontiers(Some(streams[st])).unwrap();
            let all = s.frontiers(None).unwrap();
            for st in streams {
                let want: Vec<Frontier> =
                    all.iter().filter(|f| f.log.stream == st).cloned().collect();
                prop_assert_eq!(s.frontiers(Some(st)).unwrap(), want, "{}", st);
            }
            let again: Vec<Frontier> =
                all.iter().filter(|f| f.log.stream == streams[st]).cloned().collect();
            prop_assert_eq!(one, again);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
}

//! Explicit-state model checker for Leader0's protocol models.
//!
//! Replaces TLC's JVM interpreter with compiled Rust BFS over compact states:
//! - Safety invariants (`check_inv`, including `~ENABLED Next` via `has_next`)
//! - Action properties (`check_step`, e.g. `[][P(s, s')]_vars`)
//! - Symmetry canonicalization (`canonicalize`)
//! - Weak-fairness liveness (`<>[]P`) via Tarjan's SCC over the reachable graph
//! - Content-addressed pass caching (`MODELS_CACHE_DIR`)

use rustc_hash::{FxHashMap, FxHashSet};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fmt::Debug;
use std::fs;
use std::hash::Hash;
use std::path::Path;

/// Outcome of checking a single model configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResult {
    pub distinct: usize,
    pub violated: Option<&'static str>,
}

/// A finite-state safety (and optional action-property) model.
pub trait Model: Sized {
    type State: Clone + Eq + Hash + Debug;

    fn init(&self) -> Vec<Self::State>;
    fn next(&self, state: &Self::State, out: &mut Vec<Self::State>);

    fn canonicalize(&self, state: Self::State) -> Self::State {
        state
    }

    /// Check state invariants. `has_next` is true iff `next(state)` emitted at least one state.
    fn check_inv(&self, state: &Self::State, has_next: bool) -> Result<(), &'static str>;

    /// Check action properties (`[][P(s, s')]_vars`) on each transition.
    fn check_step(&self, _prev: &Self::State, _next: &Self::State) -> Result<(), &'static str> {
        Ok(())
    }
}

/// Exhaustive BFS safety + action-property checker.
pub fn check_safety<M: Model>(model: &M) -> CheckResult {
    // (the states seen, by fingerprint: a state whole is what a model's memory is, 8 GiB at
    // owned/MC_owned_retention's 33M, over a CI runner's 7)
    let mut seen: FxHashSet<u128> = FxHashSet::default();
    let mut queue: VecDeque<M::State> = VecDeque::new();
    let mut next_buf: Vec<M::State> = Vec::new();

    for s in model.init() {
        let cs = model.canonicalize(s);
        if seen.insert(fingerprint(&cs)) {
            queue.push_back(cs);
        }
    }

    while let Some(state) = queue.pop_front() {
        next_buf.clear();
        model.next(&state, &mut next_buf);
        let has_next = !next_buf.is_empty();

        if let Err(inv) = model.check_inv(&state, has_next) {
            return CheckResult {
                distinct: seen.len(),
                violated: Some(inv),
            };
        }

        for ns in next_buf.drain(..) {
            if let Err(inv) = model.check_step(&state, &ns) {
                return CheckResult {
                    distinct: seen.len(),
                    violated: Some(inv),
                };
            }
            let cns = model.canonicalize(ns);
            if seen.insert(fingerprint(&cns)) {
                queue.push_back(cns);
            }
        }
    }

    CheckResult {
        distinct: seen.len(),
        violated: None,
    }
}

/// `check_safety`, keeping each state's parent: the shortest path to the first violation,
/// for reading a counterexample (a model's `trace_*` test). Holds every state whole: for
/// small configs only.
pub fn find_trace<M: Model>(model: &M) -> Option<(&'static str, Vec<M::State>)> {
    let mut parent: FxHashMap<M::State, Option<M::State>> = FxHashMap::default();
    let mut queue: VecDeque<M::State> = VecDeque::new();
    let mut next_buf: Vec<M::State> = Vec::new();
    for s in model.init() {
        let cs = model.canonicalize(s);
        if !parent.contains_key(&cs) {
            parent.insert(cs.clone(), None);
            queue.push_back(cs);
        }
    }
    let path = |parent: &FxHashMap<M::State, Option<M::State>>, mut s: M::State| {
        let mut out = vec![s.clone()];
        while let Some(Some(p)) = parent.get(&s) {
            out.push(p.clone());
            s = p.clone();
        }
        out.reverse();
        out
    };
    while let Some(state) = queue.pop_front() {
        next_buf.clear();
        model.next(&state, &mut next_buf);
        if let Err(inv) = model.check_inv(&state, !next_buf.is_empty()) {
            return Some((inv, path(&parent, state)));
        }
        for ns in next_buf.drain(..) {
            let cns = model.canonicalize(ns);
            if let Err(inv) = model.check_step(&state, &cns) {
                let mut p = path(&parent, state.clone());
                p.push(cns);
                return Some((inv, p));
            }
            if !parent.contains_key(&cns) {
                parent.insert(cns.clone(), Some(state.clone()));
                queue.push_back(cns);
            }
        }
    }
    None
}

/// A state's fingerprint: 128 bits, a SipHash and an FxHash of it side by side (two unlike
/// hashes, so their collisions are not the same states'), as TLC keeps 64 bits. Two states of
/// one print would have the second taken as seen and its successors not explored: with n
/// states, a chance of about n²/2^129 if the halves were independent (1e-24 at 33M); TLC's 64
/// bits give about n²/2^65.
fn fingerprint<S: Hash>(s: &S) -> u128 {
    use std::hash::{BuildHasher, DefaultHasher, Hasher};
    let mut sip = DefaultHasher::new();
    s.hash(&mut sip);
    let fx = rustc_hash::FxBuildHasher.hash_one(s);
    ((sip.finish() as u128) << 64) | fx as u128
}

/// A model with weak-fairness liveness `<>[]goal` under weak fairness of `num_fair_actions`
/// action families.
pub trait FairModel: Model {
    /// Name of the temporal property (e.g. `"Converge"`, `"Heals"`).
    fn property_name(&self) -> &'static str;

    /// Number of weak-fairness action families `WF_vars(A_i)` (up to 64).
    fn num_fair_actions(&self) -> usize;

    /// Emit `(next_state, taken_mask)` transitions where bit `i` of `taken_mask` is set iff the
    /// transition executes fair action `i`. The checker derives enabled actions from the
    /// labels of non-stuttering transitions.
    fn next_fair(&self, state: &Self::State, out: &mut Vec<(Self::State, u64)>);

    /// The predicate `P` in `<>[]P`.
    fn goal(&self, state: &Self::State) -> bool;
}

/// Exhaustive BFS + Tarjan SCC checker for safety invariants and `<>[]goal` under weak fairness.
pub fn check_liveness<M: FairModel>(model: &M) -> CheckResult {
    let n_fair = model.num_fair_actions();
    assert!(
        n_fair <= 64,
        "at most 64 weak-fairness action families supported"
    );
    let all_fair: u64 = if n_fair == 64 {
        u64::MAX
    } else {
        (1u64 << n_fair) - 1
    };

    let mut ids: FxHashMap<M::State, usize> = FxHashMap::default();
    let mut states: Vec<M::State> = Vec::new();
    let mut adj: Vec<Vec<(usize, u64)>> = Vec::new();
    let mut enabled: Vec<u64> = Vec::new();
    let mut goals: Vec<bool> = Vec::new();

    for s in model.init() {
        let cs = model.canonicalize(s);
        if let std::collections::hash_map::Entry::Vacant(e) = ids.entry(cs.clone()) {
            let id = states.len();
            e.insert(id);
            states.push(cs);
        }
    }

    let mut buf: Vec<(M::State, u64)> = Vec::new();
    let mut cur = 0usize;
    while cur < states.len() {
        buf.clear();
        let state = states[cur].clone();
        model.next_fair(&state, &mut buf);
        let has_next = !buf.is_empty();

        if let Err(inv) = model.check_inv(&state, has_next) {
            return CheckResult {
                distinct: states.len(),
                violated: Some(inv),
            };
        }

        let mut edges = Vec::with_capacity(buf.len());
        let mut enabled_mask = 0;
        for (ns, mask) in buf.drain(..) {
            if let Err(inv) = model.check_step(&state, &ns) {
                return CheckResult {
                    distinct: states.len(),
                    violated: Some(inv),
                };
            }
            // Weak fairness `WF_vars(A)` requires non-stuttering `<<A>>_vars` (`ns != state`).
            let effective_mask = if ns == state { 0 } else { mask };
            enabled_mask |= effective_mask;
            let cns = model.canonicalize(ns);
            let nid = match ids.get(&cns) {
                Some(&id) => id,
                None => {
                    let id = states.len();
                    ids.insert(cns.clone(), id);
                    states.push(cns);
                    id
                }
            };
            edges.push((nid, effective_mask));
        }

        enabled.push(enabled_mask);
        goals.push(model.goal(&state));
        adj.push(edges);
        cur += 1;
    }

    // Iterative Tarjan's SCC over `0..states.len()`.
    let n = states.len();
    let mut index_counter = 0u32;
    let mut index = vec![u32::MAX; n];
    let mut lowlink = vec![0u32; n];
    let mut on_stack = vec![false; n];
    let mut stack: Vec<usize> = Vec::new();
    let mut sccs: Vec<Vec<usize>> = Vec::new();

    for start in 0..n {
        if index[start] != u32::MAX {
            continue;
        }
        let mut call_stack: Vec<(usize, usize)> = vec![(start, 0)];
        index[start] = index_counter;
        lowlink[start] = index_counter;
        index_counter += 1;
        stack.push(start);
        on_stack[start] = true;

        while let Some((v, ei)) = call_stack.last_mut() {
            let v = *v;
            if *ei < adj[v].len() {
                let (w, _) = adj[v][*ei];
                *ei += 1;
                if index[w] == u32::MAX {
                    index[w] = index_counter;
                    lowlink[w] = index_counter;
                    index_counter += 1;
                    stack.push(w);
                    on_stack[w] = true;
                    call_stack.push((w, 0));
                } else if on_stack[w] {
                    lowlink[v] = lowlink[v].min(index[w]);
                }
            } else {
                call_stack.pop();
                if let Some(&(p, _)) = call_stack.last() {
                    lowlink[p] = lowlink[p].min(lowlink[v]);
                }
                if lowlink[v] == index[v] {
                    let mut comp = Vec::new();
                    while let Some(w) = stack.pop() {
                        on_stack[w] = false;
                        comp.push(w);
                        if w == v {
                            break;
                        }
                    }
                    sccs.push(comp);
                }
            }
        }
    }

    // An SCC violates `<>[]goal` iff it contains at least one `!goal` state and admits a
    // weakly-fair infinite run staying inside the SCC:
    // - either a single-state stuttering run (`enabled[u] & all_fair == 0`), or
    // - a cycle in the SCC where every fair action `i` is either disabled at some state in the SCC
    //   or taken by some intra-SCC edge.
    let mut in_scc = vec![u32::MAX; n];
    for (scc_id, comp) in sccs.iter().enumerate() {
        let has_bad = comp.iter().any(|&u| !goals[u]);
        if !has_bad {
            continue;
        }
        let tag = scc_id as u32;
        for &u in comp {
            in_scc[u] = tag;
        }

        // Single-state stuttering run is always allowed by `[][Next]_vars`.
        for &u in comp {
            if !goals[u] && (enabled[u] & all_fair) == 0 {
                return CheckResult {
                    distinct: n,
                    violated: Some(model.property_name()),
                };
            }
        }

        // Multi-edge / self-loop fair cycle inside the SCC.
        let mut disabled_somewhere = 0u64;
        let mut taken_in_scc = 0u64;
        let mut has_edge = false;
        for &u in comp {
            disabled_somewhere |= !enabled[u] & all_fair;
            for &(v, mask) in &adj[u] {
                if in_scc[v] == tag {
                    has_edge = true;
                    taken_in_scc |= mask;
                }
            }
        }
        if has_edge && ((disabled_somewhere | taken_in_scc) & all_fair) == all_fair {
            return CheckResult {
                distinct: n,
                violated: Some(model.property_name()),
            };
        }
    }

    CheckResult {
        distinct: n,
        violated: None,
    }
}

/// Registration entry for one model configuration (one a config of the TLA+ spec it replaced).
pub struct Case {
    /// Name, `<area>/<config>`, matched by the CLI's filter, e.g. `"wal/MC_gate"`.
    pub name: &'static str,
    /// Model module name, e.g. `"WalGate"`.
    pub spec: &'static str,
    /// Source file path (`file!()`), hashed into the content-addressed pass cache.
    pub source_file: &'static str,
    /// If `Some(inv)`, the config MUST violate `inv` (negative / counterexample config).
    pub expect: Option<&'static str>,
    /// True for `Nightly_*` configs (run only in `nightly` mode).
    pub nightly: bool,
    /// Runner function returning distinct state count and any violated invariant.
    pub run: fn() -> CheckResult,
}

/// The `Cargo.lock` entries `root` builds with: its own, its dependencies' and theirs (a
/// dependency named with a version, `name 1.2.3`, is that one of the lock's entries of the name).
/// None when no entry is named `root`.
fn locked_packages(lock: &str, root: &str) -> Option<String> {
    let pkgs: Vec<&str> = lock.split("[[package]]").skip(1).collect();
    let field = |p: &str, key: &str| -> Option<String> {
        let line = p
            .lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix(" = \""))?;
        Some(line.trim_end_matches('"').to_string())
    };
    let name = |p: &str| field(p, "name").unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut todo: Vec<usize> = (0..pkgs.len()).filter(|&i| name(pkgs[i]) == root).collect();
    while let Some(i) = todo.pop() {
        if !seen.insert(i) {
            continue;
        }
        let deps = pkgs[i]
            .split("dependencies = [")
            .nth(1)
            .and_then(|d| d.split(']').next());
        for dep in deps.unwrap_or_default().lines() {
            let mut dep = dep.trim().trim_matches(|c| c == '"' || c == ',').split(' ');
            let (n, v) = (dep.next().unwrap_or_default(), dep.next());
            todo.extend((0..pkgs.len()).filter(|&j| {
                name(pkgs[j]) == n
                    && v.is_none_or(|v| field(pkgs[j], "version").as_deref() == Some(v))
            }));
        }
    }
    (!seen.is_empty()).then(|| seen.into_iter().map(|i| pkgs[i]).collect())
}

/// Compute a content-addressed cache key for `case` from `checker.rs`, the model's source file,
/// the modules it uses, its crate's `Cargo.toml` (leader0-models' or leader0-models-private's,
/// the crate `source_file` is in), the locked packages that crate builds with (`Cargo.lock`'s
/// entries for its dependencies and theirs: a bump of another crate's keeps every pass), and
/// `rust-toolchain.toml`.
pub fn cache_key(repo_root: &Path, case: &Case) -> Option<String> {
    let mut hasher = Sha256::new();
    hasher.update(b"leader0-models-v3\n");
    hasher.update(case.name.as_bytes());
    hasher.update(b"\n");
    hasher.update(if case.nightly {
        b"nightly\n".as_slice()
    } else {
        b"pr\n".as_slice()
    });
    if let Some(exp) = case.expect {
        hasher.update(exp.as_bytes());
    }
    hasher.update(b"\n");
    // what decides the case's result: the toolchain, the checker, its model, and the modules
    // its model uses (`crate::<module>`, `super::<module>`, every name in a group
    // `crate::{a, b::X}`), and theirs; not the runner's registry (`main.rs`), which every new
    // case edits. A name that only looks like a module widens the key, never narrows it.
    let krate = case.source_file.split("/src/").next().unwrap_or_default();
    let manifest = format!("{krate}/Cargo.toml");
    let mut files: Vec<String> = vec![
        manifest.clone(),
        "rust-toolchain.toml".into(),
        "crates/models/src/checker.rs".into(),
        case.source_file.into(),
    ];
    let mut scan = files.len() - 1;
    while scan < files.len() {
        let text = fs::read_to_string(repo_root.join(&files[scan])).ok()?;
        let not_name = |c: char| !(c.is_ascii_alphanumeric() || c == '_');
        for after in text.replace("super::", "crate::").split("crate::").skip(1) {
            let names = match after.strip_prefix('{') {
                Some(group) => {
                    let mut depth = 1;
                    let end = |c: char| {
                        depth += i32::from(c == '{') - i32::from(c == '}');
                        depth == 0
                    };
                    group.split(end).next().unwrap_or_default()
                }
                None => after.split(not_name).next().unwrap_or_default(),
            };
            for name in names.split(not_name) {
                let rel = format!("{krate}/src/{name}.rs");
                if !name.is_empty() && repo_root.join(&rel).is_file() && !files.contains(&rel) {
                    files.push(rel);
                }
            }
        }
        scan += 1;
    }
    for rel in &files {
        let bytes = fs::read(repo_root.join(rel)).ok()?;
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        hasher.update(&bytes);
        hasher.update(b"\0");
    }
    // (a lock that names no such package: the whole file, wider and never narrower)
    let lock = fs::read_to_string(repo_root.join("Cargo.lock")).ok()?;
    let package = fs::read_to_string(repo_root.join(&manifest)).ok()?;
    let package = package
        .lines()
        .find_map(|l| l.strip_prefix("name = \""))
        .map(|n| n.trim_end_matches('"'));
    hasher.update(
        package
            .and_then(|p| locked_packages(&lock, p))
            .unwrap_or(lock)
            .as_bytes(),
    );
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Some(hex)
}

static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Run a single `Case` with optional content-addressed caching. Returns `(passed, log_line)`.
pub fn run_case(case: &Case, repo_root: &Path, cache_dir: Option<&Path>) -> (bool, String) {
    let key = cache_dir.and_then(|_| cache_key(repo_root, case));
    if let (Some(dir), Some(k)) = (cache_dir, &key)
        && dir.join(k).is_file()
    {
        return (true, format!("cached {} ({})", case.name, case.spec));
    }

    let start = crate::clock::now();
    let res = (case.run)();
    let secs = (crate::clock::now() - start).as_secs_f64();
    if res.distinct == 0 {
        return (
            false,
            format!("FAIL  {} ({}): no initial states", case.name, case.spec),
        );
    }

    let (ok, msg) = match case.expect {
        None => match res.violated {
            None => (
                true,
                format!(
                    "ok    {} ({}): {} distinct states, {:.2}s",
                    case.name, case.spec, res.distinct, secs
                ),
            ),
            Some(inv) => (
                false,
                format!(
                    "FAIL  {} ({}): violated {} after {} states ({:.2}s)",
                    case.name, case.spec, inv, res.distinct, secs
                ),
            ),
        },
        Some(expected) => match res.violated {
            Some(inv) if inv == expected => (
                true,
                format!(
                    "ok    {} ({}): violates {} as expected ({:.2}s)",
                    case.name, case.spec, expected, secs
                ),
            ),
            Some(inv) => (
                false,
                format!(
                    "FAIL  {} ({}): expected violation of {}, got {}",
                    case.name, case.spec, expected, inv
                ),
            ),
            None => (
                false,
                format!(
                    "FAIL  {} ({}): expected violation of {}, but {} states passed",
                    case.name, case.spec, expected, res.distinct
                ),
            ),
        },
    };

    if ok && let (Some(dir), Some(k)) = (cache_dir, &key) {
        let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = dir.join(format!("{k}.tmp.{}.{seq}", std::process::id()));
        if fs::write(&tmp, format!("{}\n", case.name)).is_ok() {
            let _ = fs::rename(&tmp, dir.join(k));
        }
    }
    (ok, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a fingerprint stands for its state among 33M others: both halves count, so two
    /// states one of its hashes cannot tell apart are two.
    #[test]
    fn a_fingerprint_tells_apart_what_one_hash_does_not() {
        use std::hash::BuildHasher;
        // (FxHash of a pair is ((a·K) + b)·K: (0, K) and (1, 0) collide)
        let (x, y) = ((0u64, 0xf135_7aea_2e62_a9c5u64), (1u64, 0u64));
        let fx = |v| rustc_hash::FxBuildHasher.hash_one(v);
        assert_eq!(fx(x), fx(y), "an FxHash collision");
        assert_ne!(fingerprint(&x), fingerprint(&y));
    }

    /// Why: a pass is cached by what decides the case's result, and only that. A change to its
    /// own model, a module its model uses, or the checker makes it checked again; a change to
    /// another model or to the runner's registry (`main.rs`, edited by every new case) keeps
    /// the passes of the cases it did not change, so a PR adding a case runs that case alone.
    /// A module is used however it is named: `crate::b`, a group `crate::{d, e::{X}, g}` (and
    /// nothing after it), `super::f` (a model file's `super` is the crate).
    #[test]
    fn a_pass_is_keyed_by_its_model_and_what_it_uses_and_nothing_else() {
        let root = std::env::temp_dir().join(format!("models-key-{}", std::process::id()));
        let src = root.join("crates/models/src");
        fs::create_dir_all(&src).unwrap();
        let put = |rel: &str, text: &str| fs::write(root.join(rel), text).unwrap();
        for rel in [
            "crates/models/Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
        ] {
            put(rel, "x");
        }
        for (f, text) in [
            ("checker", "c"),
            ("main", "mod a; mod b; mod c;"),
            // (a path of no model file, as `crate::checker::...` beside a module's: passed over)
            (
                "a",
                "use crate::b::Shared; use crate::{d, e::{X}, g}; c(); super::f::g(); crate::nothing_here::f();",
            ),
            ("b", "pub struct Shared;"),
            ("d", "pub fn d() {}"),
            ("e", "pub struct X;"),
            ("f", "pub fn g() {}"),
            ("g", "pub fn g() {}"),
            ("c", "other model"),
        ] {
            put(&format!("crates/models/src/{f}.rs"), text);
        }
        let case = Case {
            name: "a/MC",
            spec: "A",
            source_file: "crates/models/src/a.rs",
            expect: None,
            nightly: false,
            run: || CheckResult {
                distinct: 1,
                violated: None,
            },
        };
        let key = || cache_key(&root, &case).unwrap();
        let mut was = key();
        for (rel, kept) in [
            ("main", true),
            ("c", true),
            ("b", false),
            ("d", false),
            ("e", false),
            ("f", false),
            ("g", false),
            ("a", false),
            ("checker", false),
        ] {
            put(&format!("crates/models/src/{rel}.rs"), "changed");
            assert_eq!(key() == was, kept, "{rel}.rs changed");
            was = key();
        }
        // a model of another crate on this checker (crates/models-private): the modules it uses
        // are its own crate's, and so is the manifest
        fs::create_dir_all(root.join("crates/models-private/src")).unwrap();
        put("crates/models-private/Cargo.toml", "x");
        put(
            "crates/models-private/src/p.rs",
            "use crate::checker::Case; use crate::q;",
        );
        put("crates/models-private/src/q.rs", "q");
        put("crates/models/src/q.rs", "q");
        let private = Case {
            name: "p/MC",
            spec: "P",
            source_file: "crates/models-private/src/p.rs",
            expect: None,
            nightly: false,
            run: || CheckResult {
                distinct: 1,
                violated: None,
            },
        };
        let key = || cache_key(&root, &private).unwrap();
        let mut was = key();
        for (rel, kept) in [
            ("crates/models/src/q.rs", true),
            ("crates/models/Cargo.toml", true),
            ("crates/models-private/src/q.rs", false),
            ("crates/models-private/Cargo.toml", false),
            ("crates/models/src/checker.rs", false),
        ] {
            put(rel, "changed again");
            assert_eq!(key() == was, kept, "{rel} changed");
            was = key();
        }
        let _ = fs::remove_dir_all(&root);
    }

    /// Why: a lockfile change for another crate (every dependency bump of the workspace) left every
    /// pass cold, 17.5 minutes of the models job. A pass is keyed by the locked versions this
    /// crate builds with, its dependencies and theirs, and no other package: a dependency
    /// named with a version (`multi 2.0.0`) is that one of the lock's two.
    #[test]
    fn a_pass_is_keyed_by_the_locked_packages_of_this_crate_and_no_other() {
        let root = std::env::temp_dir().join(format!("models-lock-{}", std::process::id()));
        fs::create_dir_all(root.join("crates/models/src")).unwrap();
        let put = |rel: &str, text: &str| fs::write(root.join(rel), text).unwrap();
        put(
            "crates/models/Cargo.toml",
            "[package]\nname = \"leader0-models\"\n",
        );
        put("rust-toolchain.toml", "x");
        put("crates/models/src/checker.rs", "c");
        put("crates/models/src/a.rs", "a");
        let lock = |models: &str, dep: &str, leaf: &str, old: &str, new: &str, other: &str| {
            let pkg = |name: &str, version: &str, sum: &str, deps: &[&str]| {
                let deps: String = deps.iter().map(|d| format!(" \"{d}\",\n")).collect();
                format!(
                    "[[package]]\nname = \"{name}\"\nversion = \"{version}\"\nchecksum = \"{sum}\"\ndependencies = [\n{deps}]\n\n"
                )
            };
            put(
                "Cargo.lock",
                &[
                    pkg("leader0-models", "0.1.0", models, &["dep", "multi 2.0.0"]),
                    pkg("dep", "1.0.0", dep, &["leaf"]),
                    pkg("leaf", "1.0.0", leaf, &[]),
                    pkg("multi", "1.0.0", old, &[]),
                    pkg("multi", "2.0.0", new, &[]),
                    pkg("other", "1.0.0", other, &["dep"]),
                    pkg("unrelated", "1.0.0", other, &[]),
                ]
                .concat(),
            );
        };
        let case = Case {
            name: "a/MC",
            spec: "A",
            source_file: "crates/models/src/a.rs",
            expect: None,
            nightly: false,
            run: || CheckResult {
                distinct: 1,
                violated: None,
            },
        };
        let key = || cache_key(&root, &case).unwrap();
        lock("m", "d", "l", "o", "n", "x");
        let base = key();
        // not this crate's: a package nothing it builds with names, and the other version of one
        lock("m", "d", "l", "o", "n", "y");
        assert_eq!(key(), base, "another package's checksum");
        lock("m", "d", "l", "changed", "n", "x");
        assert_eq!(
            key(),
            base,
            "the version of a package its dependency does not name"
        );
        // its own: itself, a dependency, one's dependency, the version it names
        for (i, args) in [
            ["m2", "d", "l", "o", "n"],
            ["m", "d2", "l", "o", "n"],
            ["m", "d", "l2", "o", "n"],
            ["m", "d", "l", "o", "n2"],
        ]
        .iter()
        .enumerate()
        {
            lock(args[0], args[1], args[2], args[3], args[4], "x");
            assert_ne!(key(), base, "case {i}");
        }
        // a lock that names no such package keys on the whole file: wider, never narrower
        put("Cargo.lock", "x");
        let whole = key();
        put("Cargo.lock", "y");
        assert_ne!(key(), whole);
        let _ = fs::remove_dir_all(&root);
    }

    struct Tiny {
        fail_inv: bool,
    }
    impl Model for Tiny {
        type State = u8;
        fn init(&self) -> Vec<u8> {
            vec![0]
        }
        fn next(&self, &s: &u8, out: &mut Vec<u8>) {
            if s < 1 {
                out.push(1);
            }
        }
        fn check_inv(&self, &s: &u8, _has_next: bool) -> Result<(), &'static str> {
            if self.fail_inv && s == 1 {
                return Err("Inv");
            }
            Ok(())
        }
    }

    #[test]
    fn safety_pass_and_violation() {
        let ok = check_safety(&Tiny { fail_inv: false });
        assert_eq!(
            ok,
            CheckResult {
                distinct: 2,
                violated: None
            }
        );
        let bad = check_safety(&Tiny { fail_inv: true });
        assert_eq!(bad.violated, Some("Inv"));
    }

    struct FairTiny {
        fair: bool,
        progress: bool,
    }
    impl Model for FairTiny {
        type State = u8;
        fn init(&self) -> Vec<u8> {
            vec![0]
        }
        fn next(&self, &s: &u8, out: &mut Vec<u8>) {
            if s == 0 {
                out.push(0);
                if self.progress {
                    out.push(1);
                }
            }
        }
        fn check_inv(&self, _s: &u8, _has_next: bool) -> Result<(), &'static str> {
            Ok(())
        }
    }
    impl FairModel for FairTiny {
        fn property_name(&self) -> &'static str {
            "ReachesOne"
        }
        fn num_fair_actions(&self) -> usize {
            if self.fair { 1 } else { 0 }
        }
        fn next_fair(&self, &s: &u8, out: &mut Vec<(u8, u64)>) {
            if s == 0 {
                out.push((0, u64::from(self.fair)));
                if self.progress {
                    out.push((1, u64::from(self.fair)));
                }
            }
        }
        fn goal(&self, &s: &u8) -> bool {
            s == 1
        }
    }

    #[test]
    fn weak_fairness_liveness() {
        assert_eq!(
            check_liveness(&FairTiny {
                fair: true,
                progress: true
            })
            .violated,
            None
        );
        assert_eq!(
            check_liveness(&FairTiny {
                fair: false,
                progress: true
            })
            .violated,
            Some("ReachesOne")
        );
    }

    #[test]
    fn a_stuttering_action_does_not_make_a_bad_run_unfair() {
        assert_eq!(
            check_liveness(&FairTiny {
                fair: true,
                progress: false
            })
            .violated,
            Some("ReachesOne")
        );
    }
}

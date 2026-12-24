//! Explicit-state model checker for Leader0's protocol models.
//!
//! The search is klaw's (`Walk` is a model as its machine); a model is ours:
//! - Safety invariants (`check_inv`, including `~ENABLED Next` via `has_next`)
//! - Action properties (`check_step`, e.g. `[][P(s, s')]_vars`)
//! - Symmetry canonicalization (`canonicalize`)
//! - Weak-fairness liveness (`<>[]P`)
//! - The shortest run that breaks a promise (`CheckResult::trace`)
//! - Content-addressed pass caching (`MODELS_CACHE_DIR`)

use sha2::{Digest, Sha256};
use std::fmt::Debug;
use std::fs;
use std::hash::Hash;
use std::path::Path;

/// Outcome of checking a single model configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckResult {
    /// The states it reached; of a config that breaks a promise, the states of the run that does
    /// (`trace`): a shortest one, but for a liveness promise, whose run goes the shortest way to
    /// a cycle that need not be the shortest.
    pub distinct: usize,
    pub violated: Option<&'static str>,
    /// The run that broke `violated`, a state a line; empty if none did.
    pub trace: String,
}

/// A finite-state safety (and optional action-property) model.
pub trait Model: Sized {
    type State: Clone + Eq + Hash + Debug;

    fn init(&self) -> Vec<Self::State>;
    fn next(&self, state: &Self::State, out: &mut Vec<Self::State>);

    /// The state that stands for `state` and every state like it: two states of one canonical
    /// form are searched once, the first found. The search goes on from the state as it was made,
    /// so what this changes must be what no action or invariant can tell: nodes alike renamed, a
    /// field nothing reads any more cleared. A rule of the protocol belongs in `next`: one kept
    /// here alone is not a rule, and a form that forgets something still read hides the states
    /// behind it (`AUDIT=1` looks for one).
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

/// A model as klaw's machine: at `state`, or before the start (None, whose steps are the model's
/// initial states: klaw starts from one state). `next`: the model's steps, each with the fair
/// actions it is.
struct Walk<'m, M: Model> {
    model: &'m M,
    state: Option<M::State>,
    next: Next<M>,
}

type Next<M> = fn(&M, &<M as Model>::State, &mut Vec<(<M as Model>::State, u64)>);

/// A step to `0`, as the fair action `1` (`PLAIN`: none).
#[derive(Clone, Debug)]
struct To<S>(S, u8);

const PLAIN: u8 = 64;

impl<M: Model> Clone for Walk<'_, M> {
    fn clone(&self) -> Self {
        let state = self.state.clone();
        Self { state, ..*self }
    }
}

impl<M: Model> PartialEq for Walk<'_, M> {
    fn eq(&self, of: &Self) -> bool {
        self.state == of.state
    }
}

impl<M: Model> Eq for Walk<'_, M> {}

impl<M: Model> Hash for Walk<'_, M> {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.state.hash(h);
    }
}

impl<M: Model> klaw::Machine for Walk<'_, M> {
    type Event = To<M::State>;
    type Output = ();

    fn step(&mut self, to: To<M::State>, _: &mut Vec<()>) -> Result<(), klaw::Disabled> {
        self.state = Some(to.0);
        Ok(())
    }

    fn invariant(&self) -> Result<(), &'static str> {
        let Some(s) = &self.state else { return Ok(()) };
        self.model.check_inv(s, true)
    }
}

impl<M: Model> klaw::Explore for Walk<'_, M> {
    fn events(&self, out: &mut Vec<To<M::State>>) {
        let Some(at) = &self.state else {
            out.extend(self.model.init().into_iter().map(|s| To(s, PLAIN)));
            return;
        };
        let mut next = Vec::new();
        (self.next)(self.model, at, &mut next);
        for (s, fair) in next {
            // (a step that changes nothing is no fair action's: `WF_vars(A)`)
            let fair = if s == *at { 0 } else { fair };
            let mut of = (0..PLAIN).filter(|i| fair & 1 << i != 0);
            let first = of.next().unwrap_or(PLAIN);
            out.extend(of.map(|i| To(s.clone(), i)));
            out.push(To(s, first));
        }
    }

    fn transition(&self, to: &To<M::State>, _: &Self, _: &[()]) -> Result<(), &'static str> {
        let Some(s) = &self.state else { return Ok(()) };
        self.model.check_step(s, &to.0)
    }

    /// (a state with no step)
    fn quiet(&self) -> Result<(), &'static str> {
        let Some(s) = &self.state else { return Ok(()) };
        self.model.check_inv(s, false)
    }
}

impl<M: FairModel> klaw::Fair for Walk<'_, M> {
    type Class = u8;

    fn fairness(&self, to: &To<M::State>) -> Option<u8> {
        (to.1 < PLAIN).then_some(to.1)
    }

    fn strong(_: &u8) -> bool {
        false
    }
}

/// Whether a run also checks the models' own contracts (`AUDIT=1`, klaw's `audit`): that states
/// of one canonical form keep the same promises and go on alike. It keeps every state whole and
/// takes many times a check's time and memory. A panic is its finding: a form that hides
/// something, or one that is not the same for all states alike (`OwnedLists`: more states, none
/// missed).
fn audited<S, C, G, M: klaw::Machine>(
    c: klaw::Checker<M, S, C, G>,
    audit: bool,
) -> klaw::Checker<M, S, C, G> {
    match audit {
        true => c.audit(),
        false => c,
    }
}

/// `AUDIT=1` (the runner then keeps and takes no pass: a cached one audits nothing).
pub(crate) fn auditing() -> bool {
    std::env::var_os("AUDIT").is_some_and(|v| v == "1")
}

fn result<M: Model>(r: Result<klaw::Stats, klaw::Error<Walk<'_, M>>>) -> CheckResult {
    let v = match r {
        Ok(stats) => {
            return CheckResult {
                distinct: stats.distinct - 1, // (the one before the start)
                ..Default::default()
            };
        }
        Err(e) => e.into_violation().expect("no bound was set"),
    };
    let mut trace = String::new();
    let cycle = v.cycle.as_deref();
    for (i, to) in v.trace.events.iter().enumerate() {
        trace += &format!("  {i}: {:?}\n", to.0);
    }
    if let Some(cycle) = cycle {
        trace += "  then for ever:\n";
        cycle
            .iter()
            .for_each(|to| trace += &format!("  {:?}\n", to.0));
        if cycle.is_empty() {
            trace += "  (no step)\n";
        }
    }
    CheckResult {
        distinct: v.trace.events.len() + cycle.map_or(0, <[_]>::len),
        violated: Some(v.rule),
        trace,
    }
}

/// Checks the invariants in every state the model reaches, and the action properties on every
/// step, breadth first.
pub fn check_safety<M: Model>(model: &M) -> CheckResult {
    safety(model, auditing())
}

fn safety<M: Model>(model: &M, audit: bool) -> CheckResult {
    let walk = Walk {
        model,
        state: None,
        next: |model, state, out| {
            let mut next = Vec::new();
            model.next(state, &mut next);
            out.extend(next.into_iter().map(|s| (s, 0)));
        },
    };
    let form = |w: &Walk<'_, M>| w.state.clone().map(|s| w.model.canonicalize(s));
    result(audited(klaw::checker(walk), audit).canonical(form).check())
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

/// Checks the invariants and `<>[]goal` under weak fairness. Every state is one of its own: a
/// cycle of canonical forms need not be a cycle of states, so `canonicalize` is not used.
pub fn check_liveness<M: FairModel>(model: &M) -> CheckResult {
    let walk = Walk {
        model,
        state: None,
        next: |model, state, out| {
            model.next_fair(state, out);
            // (an action of its own for the search would be one more kind of run it lets off)
            let of = |fair: u64| fair.checked_shr(model.num_fair_actions() as u32);
            assert!(
                out.iter().all(|to| of(to.1).unwrap_or(0) == 0),
                "a fair action past the last"
            );
        },
    };
    // (before the start nothing is owed)
    let settles = klaw::Property::settles(model.property_name(), |w: &Walk<'_, M>| {
        w.state.as_ref().is_none_or(|s| w.model.goal(s))
    });
    result(audited(klaw::checker(walk), auditing()).live(&[settles]))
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

/// Compute a content-addressed cache key for `case` from `checker.rs` (this build's, which
/// `repo_root` need not hold: a crate that depends on this one has a repository of its own), the
/// model's source file, the modules it uses, its crate's `Cargo.toml` (leader0-models' or
/// leader0-models-private's, the crate `source_file` is in), the locked packages that crate
/// builds with (`Cargo.lock`'s entries for its dependencies and theirs: a bump of another
/// crate's keeps every pass), and `rust-toolchain.toml`. The sources of a dependency by path are
/// not in it (but this crate's `checker.rs`), nor is the workspace's build profile.
pub fn cache_key(repo_root: &Path, case: &Case) -> Option<String> {
    key_with(include_bytes!("checker.rs"), repo_root, case)
}

/// `cache_key`, of the checker whose source is `checker`.
fn key_with(checker: &[u8], repo_root: &Path, case: &Case) -> Option<String> {
    let mut hasher = Sha256::new();
    hasher.update(b"leader0-models-v4\n");
    hasher.update(checker);
    hasher.update(b"\0");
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
                    "FAIL  {} ({}): violated {} in {} states ({:.2}s)\n{}",
                    case.name, case.spec, inv, res.distinct, secs, res.trace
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
                    "FAIL  {} ({}): expected violation of {}, got {}\n{}",
                    case.name, case.spec, expected, inv, res.trace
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

/// A model held to its promises about steps alone: whether a config that breaks one about a
/// state first breaks one of these too (the tests').
pub struct Steps<M>(pub M);

impl<M: Model> Model for Steps<M> {
    type State = M::State;

    fn init(&self) -> Vec<M::State> {
        self.0.init()
    }

    fn next(&self, state: &M::State, out: &mut Vec<M::State>) {
        self.0.next(state, out);
    }

    fn check_inv(&self, _: &M::State, _: bool) -> Result<(), &'static str> {
        Ok(())
    }

    fn check_step(&self, prev: &M::State, next: &M::State) -> Result<(), &'static str> {
        self.0.check_step(prev, next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a pass is cached by what decides the case's result, and only that. A change to its
    /// own model, a module its model uses, or the checker makes it checked again; a change to
    /// another model or to the runner's registry (`main.rs`, edited by every new case) keeps
    /// the passes of the cases it did not change, so a PR adding a case runs that case alone.
    /// A module is used however it is named: `crate::b`, a group `crate::{d, e::{X}, g}` (and
    /// nothing after it), `super::f` (a model file's `super` is the crate). The checker is the
    /// one built in: a root without `checker.rs`, as this one and as a repository that depends
    /// on this crate, has its passes kept too.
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
                ..Default::default()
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
        ] {
            put(&format!("crates/models/src/{rel}.rs"), "changed");
            assert_eq!(key() == was, kept, "{rel}.rs changed");
            was = key();
        }
        let built = include_bytes!("checker.rs");
        assert_eq!(key_with(built, &root, &case).unwrap(), was);
        assert_ne!(key_with(b"another checker", &root, &case).unwrap(), was);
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
                ..Default::default()
            },
        };
        let key = || cache_key(&root, &private).unwrap();
        let mut was = key();
        for (rel, kept) in [
            ("crates/models/src/q.rs", true),
            ("crates/models/Cargo.toml", true),
            ("crates/models-private/src/q.rs", false),
            ("crates/models-private/Cargo.toml", false),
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
                ..Default::default()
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

    /// Why: a violation is found by whoever changed the model or the protocol, who needs the run
    /// that breaks the promise, not its name: every state of it, from the first to the one that
    /// breaks it, and no longer than it has to be.
    #[test]
    fn a_failing_case_prints_the_run_that_breaks_it() {
        let case = |expect, run| Case {
            name: "test/tiny",
            spec: "Tiny",
            source_file: file!(),
            expect,
            nightly: false,
            run,
        };
        for expect in [None, Some("Other")] {
            let safety = case(expect, || check_safety(&Tiny { fail_inv: true }));
            let (ok, msg) = run_case(&safety, Path::new(""), None);
            assert!(!ok && msg.ends_with("\n  0: 0\n  1: 1\n"), "{msg}");
        }
        // (one that never gets there: how it begins, then what it does for ever)
        let live = case(None, || {
            check_liveness(&FairTiny {
                fair: true,
                progress: false,
            })
        });
        let (ok, msg) = run_case(&live, Path::new(""), None);
        let run = "\n  0: 0\n  then for ever:\n  (no step)\n";
        assert!(!ok && msg.ends_with(run), "{msg}");
    }

    #[test]
    fn safety_pass_and_violation() {
        let ok = check_safety(&Tiny { fail_inv: false });
        assert_eq!(
            ok,
            CheckResult {
                distinct: 2,
                ..Default::default()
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

    /// From 0 to 4, which ends there, or to 5, which goes on to 1. `forgets`: a form that takes 5
    /// for 4.
    struct Forms {
        forgets: bool,
    }
    impl Model for Forms {
        type State = u8;
        fn init(&self) -> Vec<u8> {
            vec![0]
        }
        fn next(&self, &s: &u8, out: &mut Vec<u8>) {
            out.extend([[4, 5].as_slice(), &[], &[], &[], &[], &[1]][s as usize]);
        }
        fn canonicalize(&self, s: u8) -> u8 {
            if self.forgets && s == 5 { 4 } else { s }
        }
        fn check_inv(&self, &s: &u8, _has_next: bool) -> Result<(), &'static str> {
            if s == 1 { Err("NotOne") } else { Ok(()) }
        }
    }

    /// Why: a form that forgets what a step reads hides the states behind it, and the config
    /// passes. The audit is what finds that, and it must not refuse a form that is right.
    #[test]
    fn an_audit_finds_a_form_that_hides_states() {
        let sound = Forms { forgets: false };
        assert_eq!(safety(&sound, true).violated, Some("NotOne"));
        let hides = Forms { forgets: true };
        assert_eq!(safety(&hides, false).violated, None);
        assert!(std::panic::catch_unwind(|| safety(&hides, true)).is_err());
        // (it keeps the states it saw whole)
        let at = |s| Walk {
            model: &sound,
            state: Some(s),
            next: |_, _, _| {},
        };
        assert!(at(4) == at(4) && at(4) != at(5));
    }

    /// From 0 to 2 and back for ever, the step back a fair action's; the other fair action leaves
    /// for the goal, from 0 alone.
    struct Turns;
    impl Model for Turns {
        type State = u8;
        fn init(&self) -> Vec<u8> {
            vec![0]
        }
        fn next(&self, &s: &u8, out: &mut Vec<u8>) {
            out.extend([[1, 2].as_slice(), &[], &[0]][s as usize]);
        }
        fn check_inv(&self, _s: &u8, _has_next: bool) -> Result<(), &'static str> {
            Ok(())
        }
    }
    impl FairModel for Turns {
        fn property_name(&self) -> &'static str {
            "Leaves"
        }
        fn num_fair_actions(&self) -> usize {
            2
        }
        fn next_fair(&self, s: &u8, out: &mut Vec<(u8, u64)>) {
            let mut next = Vec::new();
            self.next(s, &mut next);
            out.extend(next.into_iter().map(|n| (n, [2, 1, 0][n as usize])));
        }
        fn goal(&self, &s: &u8) -> bool {
            s == 1
        }
    }

    /// Why: a fair action is one that is not possible for ever without being taken. One possible
    /// again and again, and never for good, may be left for ever; to call that unfair would hide
    /// the runs a protocol has to survive.
    #[test]
    fn an_action_possible_now_and_then_may_be_left_for_ever() {
        let r = check_liveness(&Turns);
        // (0, then 2 and 0 for ever)
        assert_eq!((r.violated, r.distinct), (Some("Leaves"), 3), "{}", r.trace);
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

//! Why: another binary of the workspace runs the cell's node with its own edition set first
//! (`edition::set`), so the node's `main` is a library function (`leader0_cell::bin::main`, which
//! the `leader0-node` binary calls and nothing else), and the suspend rules an edition's state
//! applies are the cell's own (`leader0_cell::suspensions::Suspensions`), not a copy of them.

/// The node's main is callable from another binary: it returns the process's exit status.
#[test]
fn the_nodes_main_is_a_library_function() {
    let _: fn() -> std::process::ExitCode = leader0_cell::bin::main;
}

/// A state that no operator suspended anything in is empty, and it keeps what it is given: the
/// rules of `Command::Suspend` (`apply`) are reachable from outside the crate.
#[test]
fn an_edition_applies_the_cells_own_suspend_rules() {
    use leader0_cell::suspensions::Suspensions;
    let s = Suspensions::default();
    assert_eq!(s.suspended_prefixes().count(), 0);
    assert_eq!(s.of("a/b"), None);
    assert_eq!(Suspensions::load(&s.encode()), Ok(s));
}

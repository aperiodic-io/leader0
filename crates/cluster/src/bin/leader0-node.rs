// mimalloc, where the build has it (the `mimalloc` feature, on by default; docs/MEMORY.md, finding 18)
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Core's node (`leader0-node` in a public export, scripts/core-strip.toml): the cluster's
/// commands, no tenant.
fn main() -> anyhow::Result<()> {
    leader0_cluster::cli::core(env!("CARGO_BIN_NAME"))
}

#[cfg(all(test, feature = "mimalloc"))]
mod model_allocator {
    /// Why: an earlier change merged without its `#[global_allocator]`: the node linked mimalloc and set its
    /// option, and allocated with glibc all the same (leader0-cluster's `cli::model_allocator` reads
    /// the option, which mimalloc answers either way). The node's own allocations are mimalloc's.
    #[test]
    #[allow(unsafe_code)]
    fn the_node_allocates_with_mimalloc() {
        let b = Box::new([7u8; 64]);
        // SAFETY: asks whether a live pointer lies in mimalloc's heap.
        let owned = unsafe { libmimalloc_sys::mi_check_owned((&*b as *const [u8; 64]).cast()) };
        assert!(owned, "a Box is not mimalloc's");
    }
}

//! `leader0-node`: the cell's node, `leader0_cell::bin::main`, with its allocator.
use std::process::ExitCode;

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    leader0_cell::bin::main()
}

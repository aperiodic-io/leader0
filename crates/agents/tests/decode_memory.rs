//! Why: a JSON-RPC body decoded into an untyped
//! `serde_json::Value` held ~100x its size (`{"":0},` repeated: 98x). MCP and A2A decode it into
//! a typed envelope, whose params stay as raw text until a field is read, so the peak stays near
//! the body's size. Measured here with a counting allocator, in a binary of its own.

// a counting allocator is a `GlobalAlloc`, an unsafe trait: it only counts and forwards to `System`
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let now = LIVE.fetch_add(l.size(), Relaxed) + l.size();
        PEAK.fetch_max(now, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// Peak bytes allocated above the live ones before `f`.
fn peak_of<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let out = f();
    (PEAK.load(Relaxed) - base, out)
}

/// A request of about `len` bytes with `unit` repeated in its params (the costliest JSON to decode).
fn body(method: &str, unit: &str, len: usize) -> Vec<u8> {
    let head = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{{"a":["#);
    let mut b = head.into_bytes();
    while b.len() < len {
        b.extend_from_slice(unit.as_bytes());
        b.push(b',');
    }
    b.extend_from_slice(br#"0]}}"#);
    b
}

/// Why: a tenant with any key sent 15 MiB of `{"":0},` and the door held it as 1.5 GB. The peak
/// of parsing a request is within a few times its size, whatever its params hold.
#[test]
fn a_request_parses_within_a_few_times_its_size() {
    for unit in [r#"{"":0}"#, r#"{"a":{}}"#, "[[]]"] {
        let b = body("ping", unit, 15 << 20);
        let (mcp, r) = peak_of(|| leader0_agents::mcp::parse(|_| None, &b));
        assert!(r.is_ok(), "{unit}");
        let (a2a, r) = peak_of(|| leader0_agents::a2a::parse(&b));
        assert!(r.is_ok(), "{unit}");
        eprintln!("{unit}: mcp {} MiB, a2a {} MiB", mcp >> 20, a2a >> 20);
        for (door, peak) in [("mcp", mcp), ("a2a", a2a)] {
            assert!(peak < 4 * b.len(), "{door} {unit}: {} MiB", peak >> 20);
        }
    }
}

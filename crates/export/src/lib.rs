//! What the cell and the old engine share of `leader0-node`, moved out of it so that the cell no
//! longer needs it (docs/SIMPLIFICATION.md, step E1).
#[cfg(not(target_os = "linux"))]
compile_error!("the leader0 node runs on Linux only (README.md); the client SDKs build anywhere");

/// An item public to leader0-node's tests (`test-util`, hidden), and as it is written otherwise.
macro_rules! test_pub {
    (@m [$($m:tt)*] #[$a:meta] $($rest:tt)*) => {
        test_pub!(@m [$($m)* #[$a]] $($rest)*);
    };
    (@m [$($m:tt)*] pub($($v:tt)+) $($item:tt)+) => {
        test_pub!(@e [$($m)*] [pub($($v)+)] $($item)+);
    };
    (@m [$($m:tt)*] $($item:tt)+) => {
        test_pub!(@e [$($m)*] [] $($item)+);
    };
    (@e [$($m:tt)*] [$($v:tt)*] $($item:tt)+) => {
        #[cfg(any(test, feature = "test-util"))]
        #[doc(hidden)]
        $($m)*
        pub $($item)+
        #[cfg(not(any(test, feature = "test-util")))]
        $($m)*
        $($v)* $($item)+
    };
    ($($t:tt)+) => {
        test_pub!(@m [] $($t)+);
    };
}

pub mod archive;
pub use leader0_storage::clock;
pub mod config;
pub mod disk;
#[cfg(feature = "export")]
pub mod export;
pub mod metrics;
pub mod obj;
pub mod pass;
pub mod recovery;
pub mod seed;
use leader0_wire::cursor::now_ms;
pub use leader0_wire::proto;
pub mod sigterm;
pub mod summary;

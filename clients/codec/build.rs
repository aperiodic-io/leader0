//! Says which build of the codec's file this is (`codec_standalone`, src/lib.rs).
fn main() {
    println!("cargo::rustc-cfg=codec_standalone");
    println!("cargo::rerun-if-changed=build.rs");
}

// The half crate inlines its conversion loop into the caller. Debug
// assertions can also be enabled in optimized builds, so use Cargo's level.
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(fyrr_unoptimized)");
    if std::env::var("OPT_LEVEL").as_deref() == Ok("0") {
        println!("cargo::rustc-cfg=fyrr_unoptimized");
    }
}

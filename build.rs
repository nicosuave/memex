fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // src/embed.rs bakes this ONNX Runtime library path into `ort-load-dynamic` builds.
    println!("cargo:rerun-if-env-changed=MEMEX_ORT_DYLIB_PATH");
    println!("cargo:rerun-if-env-changed=MEMEX_DUCKDB_DYLIB_PATH");

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = std::env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    let cuda_enabled = std::env::var_os("CARGO_FEATURE_CUDA").is_some();

    if target_os == "linux" && cuda_enabled {
        println!("cargo:rustc-link-arg-bin=memex=-Wl,-rpath,$ORIGIN");
        println!("cargo:rustc-link-arg-bin=memex=-Wl,-rpath,$ORIGIN/deps");
    }
    if target_os == "windows" && target_env == "msvc" {
        // The MSVC default is 1 MiB, which the CLI can exhaust in debug builds.
        println!("cargo:rustc-link-arg-bin=memex=/STACK:8388608");
    }
}

use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo::rerun-if-env-changed=DOCS_RS");
    println!("cargo::rerun-if-env-changed=NEUG_C_API_DIR");
    if env::var_os("DOCS_RS").is_some() {
        return;
    }

    let target = env::var("TARGET").expect("Cargo did not set TARGET");
    let (platform, link_file, runtime_file) = match target.as_str() {
        "x86_64-unknown-linux-gnu" => ("linux-x86_64", "lib/libneug.so", "lib/libneug.so"),
        "aarch64-unknown-linux-gnu" => ("linux-arm64", "lib/libneug.so", "lib/libneug.so"),
        "aarch64-apple-darwin" => ("osx-arm64", "lib/libneug.dylib", "lib/libneug.dylib"),
        "x86_64-pc-windows-msvc" => ("windows-x86_64", "lib/neug.lib", "bin/neug.dll"),
        "aarch64-pc-windows-msvc" => ("windows-arm64", "lib/neug.lib", "bin/neug.dll"),
        _ => panic!("NeuG has no prebuilt Lite C SDK for Rust target {target}"),
    };
    let version = "0.4.0";
    let sdk = env::var_os("NEUG_C_API_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            panic!(
                "Set NEUG_C_API_DIR to the extracted NeuG Lite C SDK v{version} for {platform}. \
             Download it from https://github.com/alibaba/neug/releases/tag/v{version}."
            )
        });
    let sdk = sdk.canonicalize().unwrap_or_else(|error| {
        panic!(
            "Could not resolve NEUG_C_API_DIR at {}: {error}",
            sdk.display()
        )
    });
    for file in [
        "manifest.json",
        "include/neug/c/neug.h",
        link_file,
        runtime_file,
    ] {
        let path = sdk.join(file);
        println!("cargo::rerun-if-changed={}", path.display());
        assert!(path.is_file(), "Missing NeuG SDK file {}", path.display());
    }
    let manifest_path = sdk.join("manifest.json");
    let manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(&manifest_path)
            .unwrap_or_else(|error| panic!("Could not read {}: {error}", manifest_path.display())),
    )
    .unwrap_or_else(|error| panic!("Invalid SDK manifest {}: {error}", manifest_path.display()));
    assert!(
        manifest["version"] == version
            && manifest["platform"] == platform
            && manifest["variant"] == "lite"
            && manifest["c_api_version"] == 1,
        "Expected NeuG Lite C SDK v{version} with C ABI 1 for {platform}. Check {}.",
        manifest_path.display()
    );
    let header = fs::read_to_string(sdk.join("include/neug/c/neug.h"))
        .expect("Could not read the NeuG C API header");
    assert!(
        header.lines().any(|line| {
            line.split_whitespace()
                .eq(["#define", "NEUG_C_API_VERSION", "1"])
        }),
        "Expected C ABI 1 in the NeuG C API header"
    );

    println!(
        "cargo::rustc-link-search=native={}",
        sdk.join("lib").display()
    );
    println!("cargo::rustc-link-lib=dylib=neug");
}

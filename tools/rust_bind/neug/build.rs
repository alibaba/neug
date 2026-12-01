use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn main() {
    println!("cargo::rerun-if-env-changed=DOCS_RS");
    println!("cargo::rerun-if-env-changed=NEUG_C_API_DIR");
    println!("cargo::rerun-if-env-changed=NEUG_BUILD_DIR");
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
    const SDK_VERSION: &str = env!("CARGO_PKG_VERSION");
    let (library_dir, version) = if let Some(sdk) = env::var_os("NEUG_C_API_DIR") {
        let sdk = resolve_directory("NEUG_C_API_DIR", sdk.into());
        check_sdk(&sdk, SDK_VERSION, platform, link_file, runtime_file);
        (sdk.join("lib"), SDK_VERSION.to_owned())
    } else if let Some(build) = env::var_os("NEUG_BUILD_DIR") {
        let build = resolve_directory("NEUG_BUILD_DIR", build.into());
        let link_name = link_file.split('/').next_back().unwrap();
        let runtime_name = runtime_file.split('/').next_back().unwrap();
        find_lite_build(&build, link_name, runtime_name)
    } else {
        panic!(
            "Set NEUG_C_API_DIR to the extracted NeuG Lite C SDK v{SDK_VERSION} for {platform}. \
             Download it from https://github.com/alibaba/neug/releases/tag/v{SDK_VERSION}."
        );
    };
    println!("cargo::rustc-link-search=native={}", library_dir.display());
    println!("cargo::rustc-link-lib=dylib=neug");
    println!("cargo::rustc-env=NEUG_EXPECTED_LIBRARY_VERSION={version}");
}

fn resolve_directory(variable: &str, path: PathBuf) -> PathBuf {
    path.canonicalize().unwrap_or_else(|error| {
        panic!(
            "Could not resolve {variable} at {}: {error}",
            path.display()
        )
    })
}

fn read_text(path: &Path) -> String {
    println!("cargo::rerun-if-changed={}", path.display());
    fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("Could not read {}: {error}", path.display()))
}

fn require_file(path: &Path) {
    println!("cargo::rerun-if-changed={}", path.display());
    assert!(path.is_file(), "Missing NeuG library {}", path.display());
}

fn check_sdk(sdk: &Path, version: &str, platform: &str, link_file: &str, runtime_file: &str) {
    require_file(&sdk.join(link_file));
    if link_file != runtime_file {
        require_file(&sdk.join(runtime_file));
    }
    let manifest_path = sdk.join("manifest.json");
    let manifest: serde_json::Value = serde_json::from_str(&read_text(&manifest_path))
        .unwrap_or_else(|error| {
            panic!("Invalid SDK manifest {}: {error}", manifest_path.display())
        });
    assert!(
        manifest["version"] == version
            && manifest["platform"] == platform
            && manifest["variant"] == "lite"
            && manifest["c_api_version"] == 1,
        "Expected NeuG Lite C SDK v{version} with C ABI 1 for {platform}. Check {}.",
        manifest_path.display()
    );
    check_header(&sdk.join("include/neug/c/neug.h"));
}

fn find_lite_build(build: &Path, link_name: &str, runtime_name: &str) -> (PathBuf, String) {
    let cache = read_text(&build.join("CMakeCache.txt"));
    assert!(
        cache.lines().any(|line| line == "NEUG_LITE:BOOL=ON"),
        "NEUG_BUILD_DIR must point to a NeuG build configured with NEUG_LITE=ON"
    );
    let source = cache
        .lines()
        .find_map(|line| line.strip_prefix("CMAKE_HOME_DIRECTORY:INTERNAL="))
        .map(Path::new)
        .expect("Missing CMAKE_HOME_DIRECTORY in the NeuG CMake cache");
    check_header(&source.join("include/neug/c/neug.h"));
    let version = read_text(&source.join("NEUG_VERSION")).trim().to_owned();
    let src = build.join("src");
    let library_dir = [src.clone(), src.join("Release"), src.join("Debug")]
        .into_iter()
        .find(|directory| directory.join(link_name).is_file())
        .unwrap_or_else(|| panic!("Could not find {link_name} under {}", src.display()));
    require_file(&library_dir.join(link_name));
    if link_name != runtime_name {
        require_file(&library_dir.join(runtime_name));
    }
    (library_dir, version)
}

fn check_header(path: &Path) {
    let header = read_text(path);
    assert!(
        header.lines().any(|line| {
            line.split_whitespace()
                .eq(["#define", "NEUG_C_API_VERSION", "1"])
        }),
        "Expected C ABI 1 in the NeuG C API header"
    );
    assert!(
        header.contains("neug_query_with_mode(") && header.contains("neug_value_format_date("),
        "Expected the extended NeuG C API in {}. Use the Lite SDK for the crate release or a current Lite build.",
        path.display()
    );
}

use std::{
    env,
    error::Error,
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "download-lib")]
mod sdk_download;

const SDK_VERSION: &str = env!("CARGO_PKG_VERSION");
const SDK_MANIFEST: &str = "manifest.json";
const SDK_HEADER: &str = "include/neug/c/neug.h";

#[derive(Clone, Copy)]
struct SdkTarget {
    platform: &'static str,
    link_file: &'static str,
    runtime_file: &'static str,
}

impl SdkTarget {
    fn files(self) -> impl Iterator<Item = &'static str> {
        [SDK_MANIFEST, SDK_HEADER, self.link_file]
            .into_iter()
            .chain((self.link_file != self.runtime_file).then_some(self.runtime_file))
    }

    fn validate(self, sdk: &Path) -> Result<serde_json::Value, Box<dyn Error>> {
        for file in self.files() {
            if !sdk.join(file).is_file() {
                return Err(format!("Missing SDK file {}", sdk.join(file).display()).into());
            }
        }
        let manifest_path = sdk.join(SDK_MANIFEST);
        let manifest: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&manifest_path)?).map_err(|error| {
                format!("Invalid SDK manifest {}: {error}", manifest_path.display())
            })?;
        if manifest["version"] != SDK_VERSION
            || manifest["platform"] != self.platform
            || manifest["variant"] != "lite"
            || manifest["c_api_version"] != 1
        {
            return Err(format!(
                "Expected NeuG Lite C SDK v{SDK_VERSION} with C ABI 1 for {}. Check {}.",
                self.platform,
                manifest_path.display()
            )
            .into());
        }
        validate_header(&sdk.join(SDK_HEADER))?;
        Ok(manifest)
    }

    fn link_directory(self, sdk: &Path) -> PathBuf {
        for file in self.files() {
            println!("cargo::rerun-if-changed={}", sdk.join(file).display());
        }
        if self.runtime_file.starts_with("bin/") {
            println!(
                "cargo::rustc-link-search=native={}",
                sdk.join("bin").display()
            );
        }
        sdk.join("lib")
    }
}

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
    let sdk_target = SdkTarget {
        platform,
        link_file,
        runtime_file,
    };
    let (library_dir, version) = if let Some(sdk) = env::var_os("NEUG_C_API_DIR") {
        let sdk = resolve_directory("NEUG_C_API_DIR", sdk.into());
        sdk_target
            .validate(&sdk)
            .unwrap_or_else(|error| panic!("Invalid NEUG_C_API_DIR: {error}"));
        (sdk_target.link_directory(&sdk), SDK_VERSION.to_owned())
    } else if let Some(build) = env::var_os("NEUG_BUILD_DIR") {
        let build = resolve_directory("NEUG_BUILD_DIR", build.into());
        let link_name = link_file.split('/').next_back().unwrap();
        let runtime_name = runtime_file.split('/').next_back().unwrap();
        find_lite_build(&build, link_name, runtime_name)
    } else {
        let sdk = download_sdk(sdk_target);
        (sdk_target.link_directory(&sdk), SDK_VERSION.to_owned())
    };
    println!("cargo::rustc-link-search=native={}", library_dir.display());
    println!("cargo::rustc-link-lib=dylib=neug");
    println!("cargo::rustc-env=NEUG_EXPECTED_LIBRARY_VERSION={version}");
}

#[cfg(feature = "download-lib")]
fn download_sdk(target: SdkTarget) -> PathBuf {
    sdk_download::resolve(target).unwrap_or_else(|error| {
        panic!(
            "Could not set up NeuG Lite C SDK v{SDK_VERSION} for {}: {error}\n\
             Set NEUG_C_API_DIR to a matching extracted SDK or NEUG_BUILD_DIR to a local Lite build.",
            target.platform
        )
    })
}

#[cfg(not(feature = "download-lib"))]
fn download_sdk(target: SdkTarget) -> PathBuf {
    panic!(
        "Enable the download-lib feature, set NEUG_C_API_DIR to the extracted NeuG Lite C SDK \
         v{SDK_VERSION} for {}, or set NEUG_BUILD_DIR to a local Lite build.",
        target.platform
    )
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
    let header = source.join(SDK_HEADER);
    println!("cargo::rerun-if-changed={}", header.display());
    validate_header(&header).unwrap_or_else(|error| panic!("Invalid NEUG_BUILD_DIR: {error}"));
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

fn validate_header(path: &Path) -> Result<(), Box<dyn Error>> {
    let header = fs::read_to_string(path)
        .map_err(|error| format!("Could not read {}: {error}", path.display()))?;
    if !header.lines().any(|line| {
        line.split_whitespace()
            .eq(["#define", "NEUG_C_API_VERSION", "1"])
    }) {
        return Err(format!("Expected C ABI 1 in {}", path.display()).into());
    }
    if !header.contains("neug_query_with_mode(") || !header.contains("neug_value_format_date(") {
        return Err(format!(
            "Expected the extended NeuG C API in {}. Use the Lite SDK for the crate release or a current Lite build.",
            path.display()
        )
        .into());
    }
    Ok(())
}

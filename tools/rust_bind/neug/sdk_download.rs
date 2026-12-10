use std::{
    env,
    error::Error,
    fs,
    io::{self, BufReader},
    path::{Path, PathBuf},
    time::Duration,
};

use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};

use crate::{SDK_MANIFEST, SDK_VERSION, SdkTarget};

pub(crate) fn resolve(target: SdkTarget) -> Result<PathBuf, Box<dyn Error>> {
    println!("cargo::rerun-if-env-changed=NEUG_DOWNLOAD_LIB");
    println!("cargo::rerun-if-env-changed=CARGO_NET_OFFLINE");

    // Cargo serializes builds in this output directory and includes native
    // search paths under it in the loader path used by cargo run and cargo test.
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("Cargo did not set OUT_DIR")?);
    let cache = out_dir.join("neug-sdk");
    let stem = format!("neug-c-api-{SDK_VERSION}-lite-{}", target.platform);
    let sdk = cache.join(&stem);
    let cache_error = if sdk.exists() {
        match verify_payload(&sdk, target) {
            Ok(()) => return Ok(sdk),
            Err(error) => Some(error),
        }
    } else {
        None
    };
    if env::var("NEUG_DOWNLOAD_LIB").as_deref() == Ok("0")
        || env::var("CARGO_NET_OFFLINE").as_deref() == Ok("true")
    {
        return Err(match cache_error {
            Some(error) => format!("SDK cache failed validation with downloads disabled: {error}"),
            None => format!(
                "SDK download is disabled and there is no cached SDK at {}",
                sdk.display()
            ),
        }
        .into());
    }

    fs::create_dir_all(&cache)?;
    let temporary = tempfile::tempdir_in(&cache)?;
    let archive = temporary.path().join(format!("{stem}.tar.gz"));
    let url =
        format!("https://github.com/alibaba/neug/releases/download/v{SDK_VERSION}/{stem}.tar.gz");
    download(&url, &archive)?;
    let extracted = temporary.path().join("sdk");
    extract(&archive, &stem, &extracted, target)?;
    verify_payload(&extracted, target)?;

    // Publish only a complete, validated SDK. On failure the temporary
    // directory is deleted and the next build can retry.
    if cache_error.is_some() {
        fs::remove_dir_all(&sdk)?;
    }
    fs::rename(extracted, &sdk)?;
    Ok(sdk)
}

fn download(url: &str, archive: &Path) -> Result<(), Box<dyn Error>> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .https_only(true)
        .timeout_global(Some(Duration::from_secs(120)))
        .build()
        .into();
    let checksum_url = format!("{url}.sha256");
    let checksum = agent
        .get(&checksum_url)
        .call()
        .map_err(|error| format!("GET {checksum_url}: {error}"))?
        .body_mut()
        .with_config()
        .limit(4096)
        .read_to_string()?;
    let expected = checksum
        .split_whitespace()
        .next()
        .filter(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .ok_or_else(|| format!("Invalid SHA256 checksum at {checksum_url}"))?;

    let mut response = agent
        .get(url)
        .call()
        .map_err(|error| format!("GET {url}: {error}"))?;
    io::copy(
        &mut response.body_mut().as_reader(),
        &mut fs::File::create(archive)?,
    )?;
    if !sha256(archive)?.eq_ignore_ascii_case(expected) {
        return Err(format!("Archive SHA256 mismatch for {url}").into());
    }
    Ok(())
}

fn extract(
    archive: &Path,
    stem: &str,
    destination: &Path,
    target: SdkTarget,
) -> Result<(), Box<dyn Error>> {
    let reader = GzDecoder::new(BufReader::new(fs::File::open(archive)?));
    let mut tar = tar::Archive::new(reader);
    for entry in tar.entries()? {
        let mut entry = entry?;
        let path = entry.path()?;
        let relative = path.strip_prefix(stem)?;
        // Use only the SDK paths defined by the crate. Never unpack a tar
        // pathname directly or follow an archive symlink or hard link.
        let Some(file) = target.files().find(|file| relative == Path::new(file)) else {
            continue;
        };
        if !entry.header().entry_type().is_file() {
            return Err(format!("Expected a regular file in the SDK archive: {file}").into());
        }
        let output = destination.join(file);
        fs::create_dir_all(output.parent().unwrap())?;
        let mut output = fs::File::create_new(output)?;
        io::copy(&mut entry, &mut output)?;
    }
    Ok(())
}

fn verify_payload(sdk: &Path, target: SdkTarget) -> Result<(), Box<dyn Error>> {
    let manifest = target.validate(sdk)?;
    for file in target.files().filter(|file| *file != SDK_MANIFEST) {
        let expected = manifest["files"][file]
            .as_str()
            .ok_or_else(|| format!("Missing payload hash for {file} in the SDK manifest"))?;
        if !sha256(&sdk.join(file))?.eq_ignore_ascii_case(expected) {
            return Err(format!("SDK payload SHA256 mismatch for {file}").into());
        }
    }
    Ok(())
}

fn sha256(path: &Path) -> io::Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut BufReader::new(fs::File::open(path)?), &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

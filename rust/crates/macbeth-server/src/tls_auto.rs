//! The certificate of `--http-tls-auto`: self-signed, made once and kept as `http.pem` and `http-key.pem`.
//! Clients trust the first file.

use std::io::{self, Write};
use std::path::Path;
use std::time::{Duration, SystemTime};

const DAYS: u64 = 825;
const DAY: Duration = Duration::from_secs(86_400);

/// The certificate and key, in PEM.
pub fn load_or_create(directory: &Path, names: &[String]) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let certificate_file = directory.join("http.pem");
    let key_file = directory.join("http-key.pem");
    if certificate_file.exists() && key_file.exists() {
        let age = std::fs::metadata(&certificate_file)?.modified()?.elapsed().unwrap_or_default();
        if age < DAY * (DAYS as u32 - 30) {
            return Ok((std::fs::read(certificate_file)?, std::fs::read(key_file)?));
        }
    }

    let failed = |e: rcgen::Error| io::Error::other(format!("cannot make the certificate: {e}"));
    let mut all = vec!["localhost".to_string(), "127.0.0.1".to_string(), "::1".to_string()];
    let machine = std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::fs::read_to_string("/etc/hostname"))
        .unwrap_or_default();
    for name in names.iter().map(String::as_str).chain([machine.as_str()]) {
        let name = name.trim();
        let valid = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || "-.:".contains(c));
        if valid && !all.iter().any(|n| n.eq_ignore_ascii_case(name)) {
            all.push(name.to_string());
        }
    }
    let mut params = rcgen::CertificateParams::new(all).map_err(failed)?;
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(rcgen::DnType::CommonName, "MACBETH");
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    params.not_before = (SystemTime::now() - DAY).into();
    params.not_after = (SystemTime::now() + DAY * (DAYS as u32 - 1)).into();
    let key = rcgen::KeyPair::generate().map_err(failed)?; // ECDSA P-256
    let certificate = params.self_signed(&key).map_err(failed)?.pem();

    std::fs::create_dir_all(directory)?;
    // Never a new certificate beside an old key.
    if certificate_file.exists() {
        std::fs::remove_file(&certificate_file)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(&key_file)?.write_all(key.serialize_pem().as_bytes())?;
    std::fs::write(&certificate_file, &certificate)?;
    Ok((certificate.into_bytes(), key.serialize_pem().into_bytes()))
}

//! Links OpenSSL's shared libraries by explicit path when present so `librdkafka`'s OpenSSL
//! symbols resolve cleanly alongside `aws-lc-sys`'s `-L /usr/lib/aws-lc` without library-name
//! shadowing.

use std::{path::PathBuf, process::Command};

fn main() {
    let mut dirs: Vec<PathBuf> = Vec::new();
    if let Ok(out) = Command::new("pkg-config")
        .args(["--variable=libdir", "openssl"])
        .output()
        && out.status.success()
    {
        let dir = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if !dir.is_empty() {
            dirs.push(PathBuf::from(dir));
        }
    }
    dirs.push(PathBuf::from("/usr/lib/x86_64-linux-gnu"));
    dirs.push(PathBuf::from("/usr/lib64"));
    dirs.push(PathBuf::from("/usr/lib"));

    for dir in dirs {
        let ssl = dir.join("libssl.so");
        let crypto = dir.join("libcrypto.so");
        if ssl.exists() && crypto.exists() {
            println!("cargo:rustc-link-arg=-Wl,--no-as-needed");
            println!("cargo:rustc-link-arg={}", ssl.display());
            println!("cargo:rustc-link-arg={}", crypto.display());
            return;
        }
    }
}

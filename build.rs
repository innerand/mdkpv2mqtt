//! Version stamping for the hub daemon
//! prefer the latest semver tag reachable from HEAD
//! (`git describe`), falling back to the crate version.
//! Available via `env!("MDKPV2MQTT_VERSION")`

use std::process::Command;

fn main() {
    let version = git_version().unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
    println!("cargo:rustc-env=MDKPV2MQTT_VERSION={version}");
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/refs/tags");
    println!("cargo:rerun-if-changed=.git/packed-refs");
    println!("cargo:rerun-if-changed=.git/refs/heads");
}

/// Best-effort `git describe --tags --abbrev=4` from HEAD
fn git_version() -> Option<String> {
    let out = Command::new("git")
        .args(["describe", "--tags", "--abbrev=4", "--match", "v[0-9]*"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

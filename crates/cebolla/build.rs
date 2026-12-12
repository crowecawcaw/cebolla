//! On macOS, compiles the Swift File Provider shim into a static library that
//! is linked into whatever binary depends on this crate.
use std::{env, path::PathBuf, process::Command};

fn xcrun(args: &[&str]) -> String {
    let out = Command::new("xcrun").args(args).output().expect("failed to run xcrun");
    if !out.status.success() {
        panic!("xcrun {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
    }
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn main() {
    println!("cargo:rerun-if-changed=src/macos/shim.swift");
    println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("macos") {
        return;
    }
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let arch = match env::var("CARGO_CFG_TARGET_ARCH").unwrap().as_str() {
        "aarch64" => "arm64".to_string(),
        other => other.to_string(),
    };
    let sdk = xcrun(&["--sdk", "macosx", "--show-sdk-path"]);
    let swiftc = xcrun(&["--find", "swiftc"]);
    let lib = out_dir.join("libcebolla_shim.a");

    let mut cmd = Command::new(&swiftc);
    cmd.args(["-parse-as-library", "-emit-library", "-static", "-wmo", "-O"])
        .args(["-module-name", "CebollaShim"])
        .args(["-target", &format!("{arch}-apple-macosx11.0")])
        .args(["-sdk", &sdk])
        .arg("src/macos/shim.swift")
        .arg("-o")
        .arg(&lib);
    let status = cmd.status().expect("failed to run swiftc");
    assert!(status.success(), "swiftc failed to compile the File Provider shim");

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static:+whole-archive=cebolla_shim");
    // Swift runtime: the system dylibs, via the SDK's stubs.
    println!("cargo:rustc-link-search=native={sdk}/usr/lib/swift");
    // The toolchain's static compatibility shims are autolinked too. Expose only
    // those: its directory also holds runtime stubs with @rpath install names,
    // which must not shadow the SDK's.
    let compat = out_dir.join("swift-compat");
    let _ = std::fs::remove_dir_all(&compat);
    std::fs::create_dir_all(&compat).unwrap();
    if let Some(bin) = PathBuf::from(&swiftc).parent() {
        for entry in std::fs::read_dir(bin.join("../lib/swift/macosx")).into_iter().flatten().flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("libswiftCompatibility") {
                #[cfg(unix)]
                let _ = std::os::unix::fs::symlink(entry.path(), compat.join(name));
            }
        }
    }
    println!("cargo:rustc-link-search=native={}", compat.display());
}

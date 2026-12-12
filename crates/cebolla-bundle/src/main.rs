//! Wraps a binary built on `cebolla` into the bundle macOS requires:
//!
//! ```text
//! Name.app/Contents/MacOS/<bin>                                    (registers the domain)
//! Name.app/Contents/PlugIns/NameFileProvider.appex/Contents/MacOS/<bin>   (serves files)
//! ```
//!
//! Both are the same executable; `cebolla::serve_if_needed` works out which role it has.
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{exit, Command},
};

const USAGE: &str = "\
usage: cebolla-bundle --bin <path> --name <Name> --bundle-id <com.example.app> --team <TEAMID>
                      --identity <codesign identity> [--out <dir>] [--sandbox-home-rw <relative dir>]...

  --identity         Name or SHA-1 of a signing identity (see `security find-identity -v -p codesigning`)
  --sandbox-home-rw  Let the sandboxed extension read and write a directory under the user's home
                     (a temporary-exception entitlement: fine for Developer ID, not for the App Store)";

struct Args {
    bin: PathBuf,
    name: String,
    bundle_id: String,
    team: String,
    identity: String,
    out: PathBuf,
    home_rw: Vec<String>,
}

fn parse() -> Result<Args, String> {
    let (mut bin, mut name, mut bundle_id, mut team, mut identity) = (None, None, None, None, None);
    let mut out = PathBuf::from(".");
    let mut home_rw = Vec::new();
    let mut it = env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or(format!("{flag} needs a value"));
        match flag.as_str() {
            "--bin" => bin = Some(PathBuf::from(value()?)),
            "--name" => name = Some(value()?),
            "--bundle-id" => bundle_id = Some(value()?),
            "--team" => team = Some(value()?),
            "--identity" => identity = Some(value()?),
            "--out" => out = PathBuf::from(value()?),
            "--sandbox-home-rw" => home_rw.push(value()?),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(Args {
        bin: bin.ok_or("--bin is required")?,
        name: name.ok_or("--name is required")?,
        bundle_id: bundle_id.ok_or("--bundle-id is required")?,
        team: team.ok_or("--team is required")?,
        identity: identity.ok_or("--identity is required")?,
        out,
        home_rw,
    })
}

fn xml(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn plist(body: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
         \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\">\n<dict>\n{body}</dict>\n</plist>\n"
    )
}

fn common_info(id: &str, name: &str, exe: &str, package_type: &str) -> String {
    format!(
        "  <key>CFBundleIdentifier</key><string>{}</string>\n  <key>CFBundleName</key><string>{}</string>\n  \
         <key>CFBundleDisplayName</key><string>{}</string>\n  <key>CFBundleExecutable</key><string>{}</string>\n  \
         <key>CFBundlePackageType</key><string>{package_type}</string>\n  <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>\n  \
         <key>CFBundleShortVersionString</key><string>0.0.1</string>\n  <key>CFBundleVersion</key><string>1</string>\n  \
         <key>LSMinimumSystemVersion</key><string>11.0</string>\n",
        xml(id),
        xml(name),
        xml(name),
        xml(exe)
    )
}

fn codesign(target: &Path, identity: &str, entitlements: &Path) -> Result<(), String> {
    let status = Command::new("codesign")
        .args(["--force", "--timestamp=none", "--sign", identity, "--entitlements"])
        .arg(entitlements)
        .arg(target)
        .status()
        .map_err(|e| format!("could not run codesign: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("codesign failed for {}", target.display()))
    }
}

fn run() -> Result<PathBuf, String> {
    let a = parse().map_err(|e| format!("{e}\n\n{USAGE}"))?;
    let io = |e: std::io::Error| e.to_string();
    let exe = a.bin.file_name().ok_or("--bin has no file name")?.to_string_lossy().into_owned();
    let group = format!("{}.{}", a.team, a.bundle_id);

    let app = a.out.join(format!("{}.app", a.name));
    if app.exists() {
        fs::remove_dir_all(&app).map_err(io)?;
    }
    let appex = app.join(format!("Contents/PlugIns/{}FileProvider.appex", a.name));
    fs::create_dir_all(app.join("Contents/MacOS")).map_err(io)?;
    fs::create_dir_all(appex.join("Contents/MacOS")).map_err(io)?;
    fs::copy(&a.bin, app.join("Contents/MacOS").join(&exe)).map_err(|e| format!("{}: {e}", a.bin.display()))?;
    fs::copy(&a.bin, appex.join("Contents/MacOS").join(&exe)).map_err(io)?;

    // Read at run time to find the container the app and the extension share.
    let group_key = format!("  <key>CebollaAppGroup</key><string>{}</string>\n", xml(&group));
    let app_info = common_info(&a.bundle_id, &a.name, &exe, "APPL") + "  <key>LSUIElement</key><true/>\n" + &group_key;
    fs::write(app.join("Contents/Info.plist"), plist(&app_info)).map_err(io)?;

    // SMAppService registers this only on explicit persistent start. The
    // executable resolves its containing bundle even when the app is moved.
    let agents = app.join("Contents/Library/LaunchAgents");
    fs::create_dir_all(&agents).map_err(io)?;
    let agent = plist(&format!(
        "  <key>Label</key><string>{}.cebolla</string>\n  \
         <key>BundleProgram</key><string>Contents/MacOS/{}</string>\n  \
         <key>ProgramArguments</key><array><string>{}</string><string>--cebolla-launch</string></array>\n  \
         <key>KeepAlive</key><true/>\n  <key>ThrottleInterval</key><integer>10</integer>\n",
        xml(&a.bundle_id),
        xml(&exe),
        xml(&exe)
    ));
    fs::write(agents.join("cebolla.plist"), agent).map_err(io)?;

    let ext_info = common_info(&format!("{}.fileprovider", a.bundle_id), &a.name, &exe, "XPC!")
        + &group_key
        + &format!(
            "  <key>NSExtension</key>\n  <dict>\n    <key>NSExtensionPointIdentifier</key><string>com.apple.fileprovider-nonui</string>\n    \
             <key>NSExtensionPrincipalClass</key><string>CebollaFileProviderExtension</string>\n    \
             <key>NSExtensionFileProviderSupportsEnumeration</key><true/>\n    \
             <key>NSExtensionFileProviderDocumentGroup</key><string>{}</string>\n  </dict>\n",
            xml(&group)
        );
    fs::write(appex.join("Contents/Info.plist"), plist(&ext_info)).map_err(io)?;

    let groups = format!(
        "  <key>com.apple.security.application-groups</key>\n  <array><string>{}</string></array>\n",
        xml(&group)
    );
    let mut ext_ent =
        String::from("  <key>com.apple.security.app-sandbox</key><true/>\n  <key>com.apple.security.network.client</key><true/>\n")
            + &groups;
    if !a.home_rw.is_empty() {
        ext_ent += "  <key>com.apple.security.temporary-exception.files.home-relative-path.read-write</key>\n  <array>\n";
        for dir in &a.home_rw {
            ext_ent += &format!("    <string>/{}/</string>\n", xml(dir.trim_matches('/')));
        }
        ext_ent += "  </array>\n";
    }

    let tmp = env::temp_dir().join(format!("cebolla-bundle-{}", std::process::id()));
    fs::create_dir_all(&tmp).map_err(io)?;
    let ext_ent_path = tmp.join("extension.entitlements");
    let app_ent_path = tmp.join("app.entitlements");
    fs::write(&ext_ent_path, plist(&ext_ent)).map_err(io)?;
    fs::write(&app_ent_path, plist(&groups)).map_err(io)?;
    // Inside out: the extension's signature is sealed into the app's.
    let signed = codesign(&appex, &a.identity, &ext_ent_path).and_then(|_| codesign(&app, &a.identity, &app_ent_path));
    let _ = fs::remove_dir_all(&tmp);
    signed?;
    Ok(app.join("Contents/MacOS").join(exe))
}

fn main() {
    match run() {
        Ok(exe) => println!("{}", exe.display()),
        Err(e) => {
            eprintln!("cebolla-bundle: {e}");
            exit(1)
        }
    }
}

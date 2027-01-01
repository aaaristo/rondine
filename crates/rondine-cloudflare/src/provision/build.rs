//! Building and packaging the Worker.
//!
//! 1. [`wrapper_crate`]: the files of a `cdylib` crate that links the app with this adapter
//!    (`rondine_cloudflare::entry!(app::app);`).
//! 2. [`build_worker`]: `worker-build --release` compiles it to `wasm32-unknown-unknown` and
//!    runs `wasm-bindgen`, producing `build/index.js` and `build/index_bg.wasm`.
//! 3. [`bundle`]: `wrangler deploy --dry-run --outdir` bundles that into the exact modules an
//!    upload sends (an ES module plus the WASM module), without contacting Cloudflare.
//!
//! Tools are installed project-locally under `<project>/.rondine/tools`, never globally:
//! `worker-build` and the `wasm-bindgen` CLI (the version in the wrapper's `Cargo.lock`)
//! with `cargo install --root`, and wrangler with `npm install --prefix` (pinned to
//! [`WRANGLER_VERSION`]). `worker-build` would otherwise download `wasm-bindgen` and
//! `wasm-opt` into the user's cache directory; `WASM_BINDGEN_BIN` points it at the local
//! one and the wrapper disables `wasm-opt`. wrangler runs with `HOME` set to a directory
//! under the tools root, so it never reads or writes the user's wrangler configuration or
//! credentials.

use super::api::Part;
use rondine::{Error, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;

pub const WORKER_BUILD_VERSION: &str = "0.10.0";
pub const WRANGLER_VERSION: &str = "4.170.0";
pub const CF_VERSION: &str = "1.4.0";
/// The oldest Node.js that runs `cf`.
const CF_NODE: (u32, u32) = (22, 19);
/// The `worker` crate version wrappers depend on (must match this crate's).
pub const WORKER_CRATE_VERSION: &str = "0.10.0";

/// Project-local tools.
#[derive(Debug, Clone)]
pub struct Tools {
    pub root: PathBuf,
}

fn run(cmd: &mut Command, what: &str) -> Result<()> {
    let out = cmd.output().map_err(|e| Error::unavailable(format!("{what}: cannot start: {e}")))?;
    if !out.status.success() {
        let tail = |b: &[u8]| {
            let s = String::from_utf8_lossy(b);
            let lines: Vec<&str> = s.lines().collect();
            lines[lines.len().saturating_sub(30)..].join("\n")
        };
        return Err(Error::unavailable(format!("{what} failed ({}):\n{}\n{}", out.status, tail(&out.stdout), tail(&out.stderr))));
    }
    Ok(())
}

impl Tools {
    /// Tools of the project at `project_root` (in `.rondine/tools`).
    pub fn for_project(project_root: &Path) -> Self {
        Tools { root: project_root.join(".rondine").join("tools") }
    }

    pub fn worker_build(&self) -> PathBuf {
        self.root.join(format!("worker-build-{WORKER_BUILD_VERSION}")).join("bin").join("worker-build")
    }

    pub fn wasm_bindgen(&self, version: &str) -> PathBuf {
        self.root.join(format!("wasm-bindgen-{version}")).join("bin").join("wasm-bindgen")
    }

    pub fn wrangler(&self) -> PathBuf {
        self.root.join(format!("wrangler-{WRANGLER_VERSION}")).join("node_modules").join(".bin").join("wrangler")
    }

    /// An isolated home directory for wrangler.
    pub fn wrangler_home(&self) -> PathBuf {
        self.root.join("wrangler-home")
    }

    fn cargo_install(&self, krate: &str, version: &str, dir: &Path) -> Result<()> {
        run(
            Command::new("cargo").args(["install", "--locked", "--quiet", &format!("{krate}@{version}"), "--root"]).arg(dir),
            &format!("cargo install {krate}@{version}"),
        )
    }

    pub fn ensure_worker_build(&self) -> Result<PathBuf> {
        let bin = self.worker_build();
        if !bin.exists() {
            self.cargo_install("worker-build", WORKER_BUILD_VERSION, &self.root.join(format!("worker-build-{WORKER_BUILD_VERSION}")))?;
        }
        Ok(bin)
    }

    pub fn ensure_wasm_bindgen(&self, version: &str) -> Result<PathBuf> {
        let bin = self.wasm_bindgen(version);
        if !bin.exists() {
            self.cargo_install("wasm-bindgen-cli", version, &self.root.join(format!("wasm-bindgen-{version}")))?;
        }
        Ok(bin)
    }

    pub fn cf(&self) -> PathBuf {
        self.root.join(format!("cf-{CF_VERSION}")).join("node_modules").join(".bin").join("cf")
    }

    /// Installs `cf`, Cloudflare's CLI, if Node.js is recent enough for it. Calls `installing` first if that takes a download.
    pub fn ensure_cf(&self, installing: impl FnOnce()) -> Result<PathBuf> {
        let out = Command::new("node").arg("--version").output().map_err(|e| Error::unavailable(format!("cf needs Node.js: {e}")))?;
        let version = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if node_version(&version).is_none_or(|v| v < CF_NODE) {
            return Err(Error::invalid(format!("cf needs Node.js {}.{} or later, this is {version}", CF_NODE.0, CF_NODE.1)));
        }
        if !self.cf().exists() {
            installing();
        }
        self.npm_install("cf", CF_VERSION, self.cf())
    }

    /// `cf <args>` as the user, with the login they made with `cf auth login`.
    pub fn users_cf(&self, account: &str) -> Command {
        let mut cmd = Command::new(self.cf());
        cmd.env("CF_SEND_TELEMETRY", "false").env("CLOUDFLARE_ACCOUNT_ID", account);
        for name in ["CLOUDFLARE_API_TOKEN", "CLOUDFLARE_API_KEY", "CLOUDFLARE_EMAIL"] {
            cmd.env_remove(name);
        }
        cmd
    }

    /// Whether `cf` is installed here and the user is signed in to it.
    pub fn cf_signed_in(&self, account: &str) -> bool {
        self.cf().exists() && super::cf::signed_in(self.users_cf(account))
    }

    /// Whether the user's `cf` login may create the temporary API tokens that Rondine works with.
    pub fn cf_creates_tokens(&self, account: &str) -> bool {
        super::cf::creates_tokens(self.users_cf(account))
    }

    pub fn ensure_wrangler(&self) -> Result<PathBuf> {
        self.npm_install("wrangler", WRANGLER_VERSION, self.wrangler())
    }

    /// Installs in a folder of its own and then moves it: another `rondine` may install the same at this moment, and an
    /// installation that was interrupted must not look finished.
    fn npm_install(&self, package: &str, version: &str, bin: PathBuf) -> Result<PathBuf> {
        // the targets of one command share the process, and so the folder
        static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
        if !bin.exists() {
            let staging = self.root.join(format!("{package}-{version}.{}", std::process::id()));
            std::fs::create_dir_all(&staging).map_err(|e| Error::internal(format!("{}: {e}", staging.display())))?;
            let done = run(
                Command::new("npm")
                    .args(["install", "--no-fund", "--no-audit", "--loglevel=error", "--prefix"])
                    .arg(&staging)
                    .arg("--cache")
                    .arg(self.root.join("npm-cache"))
                    .arg(format!("{package}@{version}")),
                &format!("npm install {package}@{version}"),
            )
            .and_then(|()| put_in_place(&staging, &self.root.join(format!("{package}-{version}")), &bin));
            let _ = std::fs::remove_dir_all(&staging);
            done?;
        }
        Ok(bin)
    }

    /// `wrangler <args>` as the user, with the login they made with `wrangler login`.
    pub fn users_wrangler(&self) -> Result<Command> {
        let mut cmd = Command::new(self.ensure_wrangler()?);
        cmd.env("WRANGLER_SEND_METRICS", "false");
        for name in ["CLOUDFLARE_API_TOKEN", "CLOUDFLARE_API_KEY", "CLOUDFLARE_EMAIL", "CLOUDFLARE_ACCOUNT_ID"] {
            cmd.env_remove(name);
        }
        Ok(cmd)
    }

    /// The token of the user's Wrangler login. Wrangler renews it first if it has expired.
    pub fn wrangler_token(&self) -> Result<String> {
        // two at once would both renew it, and only one of the new ones is valid
        static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
        let out = self
            .users_wrangler()?
            .args(["auth", "token", "--json"])
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|e| Error::unavailable(format!("cannot run wrangler: {e}")))?;
        parse_wrangler_token(&out.stdout)
            .ok_or_else(|| Error::invalid("not signed in to Cloudflare: run `rondine login <env>`, or set CLOUDFLARE_API_TOKEN"))
    }

    /// `wrangler <args>` with an isolated home, no telemetry and no update checks.
    pub fn wrangler_command(&self) -> Result<Command> {
        let bin = self.ensure_wrangler()?;
        let home = self.wrangler_home();
        std::fs::create_dir_all(&home).map_err(|e| Error::internal(format!("{}: {e}", home.display())))?;
        let mut cmd = Command::new(bin);
        // never the user's credentials: bundling and local dev need none
        cmd.env("HOME", &home)
            .env("XDG_CONFIG_HOME", home.join(".config"))
            .env("WRANGLER_SEND_METRICS", "false")
            .env("WRANGLER_LOG_PATH", home.join("logs"))
            .env_remove("CLOUDFLARE_API_TOKEN")
            .env_remove("CLOUDFLARE_ACCOUNT_ID");
        Ok(cmd)
    }
}

/// Major and minor of `v22.19.0`.
fn node_version(s: &str) -> Option<(u32, u32)> {
    let mut parts = s.strip_prefix('v')?.split('.');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// The token in the answer of `wrangler auth token --json`. An API key with an email address isn't one.
fn parse_wrangler_token(stdout: &[u8]) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(stdout).ok()?;
    let usable = matches!(v["type"].as_str(), Some("oauth" | "api_token"));
    v["token"].as_str().filter(|t| usable && !t.is_empty()).map(str::to_owned)
}

/// The `wasm-bindgen` version in a `Cargo.lock` (the CLI must match it exactly).
pub fn wasm_bindgen_version(lockfile: &str) -> Option<String> {
    let mut lines = lockfile.lines();
    while let Some(l) = lines.next() {
        if l.trim() == "name = \"wasm-bindgen\"" {
            let v = lines.next()?.trim().strip_prefix("version = \"")?.strip_suffix('"')?;
            return Some(v.to_owned());
        }
    }
    None
}

/// The files of a generated wrapper crate: `Cargo.toml` and `src/lib.rs`.
/// `rondine_cloudflare_dependency` is the dependency spec (`{ path = "..." }` or `"0.0.1"`).
pub fn wrapper_crate(app_package: &str, app_path: &Path, rondine_cloudflare_dependency: &str) -> Vec<(&'static str, String)> {
    vec![
        (
            "Cargo.toml",
            format!(
                "# generated by the rondine CLI; do not edit\n\
                 [package]\nname = \"rondine-cloudflare-wrapper\"\nversion = \"0.0.0\"\nedition = \"2021\"\npublish = false\n\n\
                 [lib]\ncrate-type = [\"cdylib\"]\n\n\
                 [dependencies]\napp = {{ package = {app_package:?}, path = {:?} }}\n\
                 rondine-cloudflare = {rondine_cloudflare_dependency}\n\
                 worker = {{ version = \"{WORKER_CRATE_VERSION}\", features = [\"d1\", \"queue\"] }}\n\n\
                 [package.metadata.wasm-pack.profile.release]\nwasm-opt = false\n\n\
                 [profile.release]\nopt-level = \"s\"\nlto = true\ncodegen-units = 1\n\n\
                 [workspace]\n",
                app_path.display().to_string()
            ),
        ),
        ("src/lib.rs", "// generated by the rondine CLI; do not edit\nrondine_cloudflare::entry!(app::app);\n".to_owned()),
    ]
}

/// Compiles a Worker crate with `worker-build --release`; returns its `build` directory.
pub fn build_worker(crate_dir: &Path, target_dir: &Path, tools: &Tools) -> Result<PathBuf> {
    let worker_build = tools.ensure_worker_build()?;
    let lock = crate_dir.join("Cargo.lock");
    // it may be a copy of the app's, which doesn't have what only the Worker needs; this adds what is
    // missing and keeps the versions of the rest
    run(Command::new("cargo").args(["metadata", "--format-version", "1", "--quiet"]).current_dir(crate_dir), "cargo metadata")?;
    let lock_text = std::fs::read_to_string(&lock).map_err(|e| Error::internal(format!("{}: {e}", lock.display())))?;
    let version = wasm_bindgen_version(&lock_text).ok_or_else(|| Error::invalid("the Worker crate does not depend on wasm-bindgen"))?;
    let wasm_bindgen = tools.ensure_wasm_bindgen(&version)?;
    run(
        Command::new(worker_build)
            .arg("--release")
            .current_dir(crate_dir)
            .env("WASM_BINDGEN_BIN", wasm_bindgen)
            .env("CARGO_TARGET_DIR", target_dir),
        "worker-build",
    )?;
    Ok(crate_dir.join("build"))
}

/// The file name of the containers' program next to the modules.
pub const PROGRAM: &str = "job";

/// The modules of a script upload.
#[derive(Debug, Clone)]
pub struct Bundle {
    pub main_module: String,
    pub modules: Vec<Part>,
    /// The program of the containers, for apps with jobs: a static executable for amd64.
    pub program: Option<Vec<u8>>,
    /// SHA-256 over every module and the program; stored in the script's deployment marker.
    pub hash: String,
}

impl Bundle {
    /// Reads a directory written by `wrangler deploy --dry-run --outdir`, and [`PROGRAM`] if it is there too.
    pub fn from_dir(dir: &Path) -> Result<Self> {
        let mut modules = Vec::new();
        let entries = std::fs::read_dir(dir).map_err(|e| Error::internal(format!("{}: {e}", dir.display())))?;
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let content_type = match Path::new(&name).extension().and_then(|x| x.to_str()) {
                Some("js" | "mjs") => "application/javascript+module",
                Some("wasm") => "application/wasm",
                _ => continue, // source maps, README
            };
            let bytes = std::fs::read(e.path()).map_err(|e| Error::internal(e.to_string()))?;
            modules.push(Part { name, content_type: content_type.to_owned(), bytes });
        }
        modules.sort_by(|a, b| a.name.cmp(&b.name));
        if !modules.iter().any(|m| m.name == "index.js") {
            return Err(Error::internal(format!("{} has no index.js", dir.display())));
        }
        let mut h = Sha256::new();
        for m in &modules {
            h.update(m.name.as_bytes());
            h.update([0]);
            h.update(&m.bytes);
        }
        let at = dir.join(PROGRAM);
        let program = if at.exists() { Some(std::fs::read(&at).map_err(|e| Error::internal(format!("{}: {e}", at.display())))?) } else { None };
        if let Some(p) = &program {
            h.update(PROGRAM);
            h.update([0]);
            h.update(p);
        }
        let hash = h.finalize().iter().take(16).map(|b| format!("{b:02x}")).collect();
        Ok(Bundle { main_module: "index.js".into(), modules, program, hash })
    }
}

/// Bundles a `build` directory into upload modules (in `out_dir`) with wrangler's bundler.
pub fn bundle(build_dir: &Path, out_dir: &Path, tools: &Tools) -> Result<Bundle> {
    let _ = std::fs::remove_dir_all(out_dir);
    run(
        tools
            .wrangler_command()?
            .args(["deploy", "--dry-run", "--name", "rondine-bundle", "--compatibility-date", super::script::COMPATIBILITY_DATE, "--outdir"])
            .arg(out_dir)
            .arg(build_dir.join("index.js")),
        "wrangler deploy --dry-run",
    )?;
    Bundle::from_dir(out_dir)
}

/// Builds and bundles a Worker crate.
pub fn build(crate_dir: &Path, target_dir: &Path, tools: &Tools) -> Result<Bundle> {
    let build_dir = build_worker(crate_dir, target_dir, tools)?;
    bundle(&build_dir, &crate_dir.join("dist"), tools)
}

/// Moves a finished installation from `staging` to `dir`. If another process was faster, its installation stays.
fn put_in_place(staging: &Path, dir: &Path, bin: &Path) -> Result<()> {
    if bin.exists() {
        return Ok(());
    }
    // what an older Rondine left unfinished
    let _ = std::fs::remove_dir_all(dir);
    match std::fs::rename(staging, dir) {
        Err(e) if !bin.exists() => Err(Error::internal(format!("{}: {e}", dir.display()))),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_installations_at_once_leave_one_that_works() {
        let root = std::env::temp_dir().join(format!("rondine-tools-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let make = |name: &str| {
            std::fs::create_dir_all(root.join(name)).unwrap();
            std::fs::write(root.join(name).join("bin"), name).unwrap();
            root.join(name)
        };
        let (dir, bin) = (root.join("cf-1"), root.join("cf-1").join("bin"));
        // left by an interrupted installation
        std::fs::create_dir_all(dir.join("half")).unwrap();
        put_in_place(&make("a"), &dir, &bin).unwrap();
        assert!(!dir.join("half").exists());
        put_in_place(&make("b"), &dir, &bin).unwrap();
        assert_eq!(std::fs::read_to_string(&bin).unwrap(), "a", "the first one stays");
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn wrangler_tokens() {
        assert_eq!(parse_wrangler_token(br#"{"type":"oauth","token":"abc"}"#).as_deref(), Some("abc"));
        assert_eq!(parse_wrangler_token(br#"{"type":"api_key","key":"k","email":"e"}"#), None);
        assert_eq!(parse_wrangler_token(b"Not logged in"), None);
    }

    #[test]
    fn node_versions() {
        assert!(node_version("v22.14.0").unwrap() < CF_NODE);
        assert!(node_version("v22.19.0").unwrap() >= CF_NODE);
        assert!(node_version("v26.1.0").unwrap() >= CF_NODE);
        assert_eq!(node_version(""), None);
    }

    #[test]
    fn lockfile_version() {
        let lock = "[[package]]\nname = \"wasm-bindgen\"\nversion = \"0.2.131\"\nsource = \"x\"\n\n[[package]]\nname = \"wasm-bindgen-futures\"\nversion = \"0.4.81\"\n";
        assert_eq!(wasm_bindgen_version(lock).as_deref(), Some("0.2.131"));
        assert_eq!(wasm_bindgen_version("[[package]]\nname = \"x\"\nversion = \"1\"\n"), None);
    }

    #[test]
    fn wrapper() {
        let files = wrapper_crate("orders", Path::new("/src/orders"), "{ path = \"/rn/cloudflare\" }");
        assert!(files[0].1.contains("crate-type = [\"cdylib\"]"));
        assert!(files[0].1.contains("worker = { version = \"0.10.0\""));
        assert!(files[0].1.contains("wasm-opt = false"));
        assert!(files[1].1.contains("rondine_cloudflare::entry!(app::app);"));
    }

    #[test]
    fn bundle_dir() {
        let dir = std::env::temp_dir().join(format!("rn-cf-bundle-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("index.js"), "export default {}").unwrap();
        std::fs::write(dir.join("abc-index_bg.wasm"), [0, 97, 115, 109]).unwrap();
        std::fs::write(dir.join("index.js.map"), "{}").unwrap();
        let b = Bundle::from_dir(&dir).unwrap();
        std::fs::write(dir.join(PROGRAM), "ELF").unwrap();
        let with = Bundle::from_dir(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!((b.program, with.program.as_deref()), (None, Some(&b"ELF"[..])));
        assert!(with.modules.len() == 2 && with.hash != b.hash);
        assert_eq!(b.modules.len(), 2);
        assert_eq!(b.modules[0].content_type, "application/wasm");
        assert_eq!(b.hash.len(), 32);
    }
}

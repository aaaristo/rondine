//! Compiles for Linux without a container: Rust's own musl target, and Zig as the C compiler and linker.
//!
//! cargo needs one program each to compile C, compile C++, pack a library and link. They are this program under other
//! names (see [`as_compiler`]), which pass the work on to Zig, without the arguments that Zig doesn't know.

use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::time::Duration;

/// Pinned like [`crate::build::IMAGE`], so that everybody gets the same program from the same code.
/// `RONDINE_BUILD_RUST` overrides it, for apps that need a newer one.
const RUST: &str = "1.100.1";
const ZIG: &str = "0.17.1";

/// Zig's downloads: this computer, the name in the address, SHA-256 from <https://ziglang.org/download/index.json>.
const ZIGS: [(&str, &str, &str, &str); 6] = [
    ("macos", "aarch64", "aarch64-macos", "75f1bc7a1e9852f17ec9a0c1895f767c4ec56d46bc8a834920eece1d0359dd8d"),
    ("macos", "x86_64", "x86_64-macos", "9af07b20319fbd0c92ee46ad23e81d6a782b1aaea2cfb8dcbff35f1d2c7ddbb7"),
    ("linux", "aarch64", "aarch64-linux", "a1546d5646eb184437918d6635ca6b762a0e889eac09cef720ee7a1ed3fe7795"),
    ("linux", "x86_64", "x86_64-linux", "3581863e3cbcfd0fce0efc682ce7e9e93da96668a977791d356a26d2a7e9b17a"),
    ("windows", "x86_64", "x86_64-windows", "b03f477a1943673e02aca0f570e8030dffd536ce1f45cbc4d3326ec31159562e"),
    ("windows", "aarch64", "aarch64-windows", "4789895bdb1e312a2ea73b2a7c0a0cc8d2ab62ba6976e834a7c54cf443377c15"),
];

const CC: &str = "rondine-cc";
const CXX: &str = "rondine-cxx";
const AR: &str = "rondine-ar";
/// What tells those programs where Zig is, what to compile for, and which folder's name to leave out of the result.
const ZIG_VAR: &str = "RONDINE_ZIG";
const TARGET_VAR: &str = "RONDINE_ZIG_TARGET";
const HOME_VAR: &str = "RONDINE_ZIG_CARGO_HOME";

/// Whether this computer can do it: Rust comes from rustup, which can add a target, and there is a Zig for it.
pub fn available() -> bool {
    zig_for_here().is_some() && Command::new("rustup").arg("--version").stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
}

fn zig_for_here() -> Option<(&'static str, &'static str)> {
    ZIGS.iter().find(|(os, arch, ..)| (*os, *arch) == (std::env::consts::OS, std::env::consts::ARCH)).map(|z| (z.2, z.3))
}

/// Compiles the crate in `dir` for `architecture` (`aarch64` or `x86_64`). Returns the folder with the program.
pub fn build(dir: &Path, root: &Path, target_dir: &Path, architecture: &str, what: &str) -> Result<PathBuf, String> {
    let rust = std::env::var("RONDINE_BUILD_RUST").unwrap_or_else(|_| RUST.to_owned());
    let target = format!("{architecture}-unknown-linux-musl");
    ensure_rust(&rust, &target)?;
    let cache = cache_dir()?;
    let zig = ensure_zig(&cache)?;
    let tools = ensure_names(&cache)?;
    let tool = |name: &str| tools.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    let cargo_home = cargo_home();

    eprintln!("rondine: building{what} ({target}, Rust {rust})…");
    let lower = target.replace('-', "_");
    let mut cmd = Command::new("rustup");
    cmd.args(["run", &rust, "cargo", "build", "--release", "--target", &target, "--config", &rustflags(&target, root, cargo_home.as_deref())]);
    // what somebody set for programs of this computer
    for var in ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CFLAGS", "CXXFLAGS", "CPPFLAGS", "LDFLAGS", "CPATH", "C_INCLUDE_PATH", "CPLUS_INCLUDE_PATH", "LIBRARY_PATH"] {
        cmd.env_remove(var);
    }
    let status = cmd
        .current_dir(dir)
        .env("CARGO_TARGET_DIR", target_dir)
        .env(format!("CC_{lower}"), tool(CC))
        .env(format!("CXX_{lower}"), tool(CXX))
        .env(format!("AR_{lower}"), tool(AR))
        .env(format!("CARGO_TARGET_{}_LINKER", lower.to_uppercase()), tool(CC))
        .env("ZIG_GLOBAL_CACHE_DIR", cache.join("zig-cache"))
        .env("ZIG_LOCAL_CACHE_DIR", cache.join("zig-cache"))
        .env(ZIG_VAR, &zig)
        .env(TARGET_VAR, format!("{architecture}-linux-musl"))
        .env(HOME_VAR, cargo_home.unwrap_or_default())
        .status()
        .map_err(|e| format!("cannot run rustup: {e}"))?;
    if !status.success() {
        return Err("if it lacks a tool or library that a dependency needs, `RONDINE_BUILD=docker` builds in a container".to_owned());
    }
    Ok(target_dir.join(target).join("release"))
}

/// Without these, the program would contain the names of this computer's folders, and two people would get different
/// programs from the same code. As a setting of cargo, which adds it to those that the project has for the same target.
fn rustflags(target: &str, root: &Path, cargo_home: Option<&Path>) -> String {
    let mut out = vec![format!("--remap-path-prefix={}=/project", root.display())];
    // the last one that fits counts
    out.extend(cargo_home.map(|h| format!("--remap-path-prefix={}=/cargo", h.display())));
    format!("target.{target}.rustflags={}", serde_json::json!(out))
}

fn home() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).filter(|h| !h.is_empty()).map(PathBuf::from)
}

fn cargo_home() -> Option<PathBuf> {
    std::env::var_os("CARGO_HOME").filter(|h| !h.is_empty()).map(PathBuf::from).or_else(|| Some(home()?.join(".cargo")))
}

/// Shared by all projects: Zig takes 400 MB.
pub fn cache_dir() -> Result<PathBuf, String> {
    let var = |name: &str| std::env::var_os(name).filter(|v| !v.is_empty()).map(PathBuf::from);
    let dir = var("RONDINE_CACHE_DIR").or_else(|| match std::env::consts::OS {
        "windows" => Some(var("LOCALAPPDATA")?.join("rondine")),
        "macos" => Some(home()?.join("Library/Caches/rondine")),
        _ => Some(var("XDG_CACHE_HOME").or_else(|| Some(home()?.join(".cache")))?.join("rondine")),
    });
    dir.ok_or_else(|| "there is no folder for downloads; set RONDINE_CACHE_DIR".to_owned())
}

fn ensure_rust(rust: &str, target: &str) -> Result<(), String> {
    let installed = Command::new("rustup").args(["target", "list", "--installed", "--toolchain", rust]).stderr(Stdio::null()).output();
    if installed.is_ok_and(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).lines().any(|l| l.trim() == target)) {
        return Ok(());
    }
    eprintln!("rondine: installing Rust {rust} for {target} with rustup (once)…");
    let args = ["toolchain", "install", rust, "--profile", "minimal", "--target", target, "--no-self-update"];
    match Command::new("rustup").args(args).status() {
        Ok(s) if s.success() => Ok(()),
        _ => Err(format!("rustup could not install Rust {rust} for {target}")),
    }
}

fn ensure_zig(cache: &Path) -> Result<PathBuf, String> {
    let (here, sha256) = zig_for_here().ok_or("there is no Zig for this computer")?;
    let name = format!("zig-{here}-{ZIG}");
    let program = format!("zig{}", std::env::consts::EXE_SUFFIX);
    let zig = cache.join(&name).join(&program);
    if zig.exists() {
        return Ok(zig);
    }
    eprintln!("rondine: downloading Zig {ZIG}, which compiles and links C (once, 50 to 100 MB)…");
    // in a folder of its own, so that nobody finds half of it
    let new = cache.join(format!("new-{}", std::process::id()));
    std::fs::create_dir_all(&new).map_err(|e| format!("cannot create {}: {e}", new.display()))?;
    let done = (|| {
        let file = format!("{name}.{}", if cfg!(windows) { "zip" } else { "tar.xz" });
        download(&format!("https://ziglang.org/download/{ZIG}/{file}"), sha256, &new.join(&file))?;
        let out = Command::new(tar()).args(["-xf", &file]).current_dir(&new).output().map_err(|e| format!("cannot run tar: {e}"))?;
        if !out.status.success() {
            return Err(format!("cannot unpack Zig (on Linux, tar needs `xz` for it): {}", String::from_utf8_lossy(&out.stderr).trim()));
        }
        match std::fs::rename(new.join(&name), cache.join(&name)) {
            Err(e) if !zig.exists() => Err(format!("cannot move Zig to {}: {e}", cache.display())),
            _ => Ok(()),
        }
    })();
    let _ = std::fs::remove_dir_all(&new);
    done.map(|()| zig)
}

/// The one of Windows can unpack a zip file; that of Git, which may come first, can't.
fn tar() -> PathBuf {
    std::env::var_os("SystemRoot").filter(|_| cfg!(windows)).map_or_else(|| "tar".into(), |w| Path::new(&w).join("System32").join("tar.exe"))
}

fn download(url: &str, sha256: &str, to: &Path) -> Result<(), String> {
    let (at, url, sha256, to) = (url.to_owned(), url.to_owned(), sha256.to_owned(), to.to_owned());
    let work = async move {
        let req = rondine::fetch::FetchRequest {
            method: rondine::http::Method::GET,
            url,
            headers: Default::default(),
            body: Default::default(),
            timeout: Duration::from_secs(60),
            follow_redirects: true,
            service: None,
            confidential: false,
            public_only: false,
        };
        let silent = || "no answer for a minute".to_owned();
        let minute = Duration::from_secs(60);
        let mut res = tokio::time::timeout(minute, rondine_fetch::fetch_stream(req)).await.map_err(|_| silent())?.map_err(|e| e.to_string())?;
        if !res.status.is_success() {
            return Err(format!("the server answered {}", res.status));
        }
        let mut file = std::fs::File::create(&to).map_err(|e| e.to_string())?;
        let mut hash = Sha256::new();
        while let Some(chunk) = tokio::time::timeout(minute, res.body.next()).await.map_err(|_| silent())? {
            let chunk = chunk.map_err(|e| e.to_string())?;
            hash.update(&chunk);
            file.write_all(&chunk).map_err(|e| e.to_string())?;
        }
        let got: String = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        if got != sha256 {
            return Err(format!("its SHA-256 is {got}, but should be {sha256}"));
        }
        Ok(())
    };
    // on a thread of its own, as the caller may be inside a runtime
    let run = || tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?.block_on(work);
    let done = std::thread::scope(|s| s.spawn(run).join().unwrap_or_else(|_| Err("it stopped".to_owned())));
    done.map_err(|e| format!("cannot download {at}: {e}"))
}

/// This program under the names of the compilers. Always at the same place, as cargo compiles C again when that changes.
fn ensure_names(cache: &Path) -> Result<PathBuf, String> {
    let dir = cache.join("compilers");
    let this = std::env::current_exe().and_then(std::fs::canonicalize).map_err(|e| format!("cannot find this program: {e}"))?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    for name in [CC, CXX, AR] {
        let (new, to) = (dir.join(format!("{name}-{}", std::process::id())), dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)));
        let _ = std::fs::remove_file(&new);
        let made = std::fs::hard_link(&this, &new).or_else(|_| std::fs::copy(&this, &new).map(drop));
        let placed = made.and_then(|()| std::fs::rename(&new, &to));
        let _ = std::fs::remove_file(&new);
        // another `rondine` may be using it right now, which Windows doesn't allow to replace
        if let Err(e) = placed {
            if !to.exists() {
                return Err(format!("cannot write {}: {e}", to.display()));
            }
        }
    }
    Ok(dir)
}

/// Does the work of a compiler if this program was started as one.
pub fn as_compiler() -> Option<ExitCode> {
    let mut args = std::env::args_os();
    let name = PathBuf::from(args.next()?).file_stem()?.to_str()?.to_owned();
    let tool = match name.as_str() {
        CC => "cc",
        CXX => "c++",
        AR => "ar",
        _ => return None,
    };
    let (Some(zig), Ok(target)) = (std::env::var_os(ZIG_VAR), std::env::var(TARGET_VAR)) else {
        eprintln!("{name} is only for builds of `rondine`");
        return Some(ExitCode::FAILURE);
    };
    let args: Vec<String> = args.map(|a| a.to_string_lossy().into_owned()).collect();
    let mut cmd = Command::new(zig);
    cmd.arg(tool);
    if tool == "ar" {
        cmd.args(args);
    } else {
        cmd.args(["-target", &target, "-fno-sanitize=undefined"]);
        if let Some(home) = std::env::var_os(HOME_VAR).filter(|h| !h.is_empty()) {
            cmd.arg(format!("-ffile-prefix-map={}=/cargo", Path::new(&home).display()));
        }
        for a in for_zig(args) {
            // rustc puts long lists of arguments into a file, one in each line
            let listed = a.strip_prefix('@').and_then(|f| Some((format!("{f}.zig"), std::fs::read_to_string(f).ok()?)));
            match listed {
                Some((file, list)) => {
                    if let Err(e) = std::fs::write(&file, for_zig(list.lines().map(str::to_owned)).join("\n")) {
                        eprintln!("{name}: cannot write {file}: {e}");
                        return Some(ExitCode::FAILURE);
                    }
                    cmd.arg(format!("@{file}"))
                }
                None => cmd.arg(a),
            };
        }
    }
    Some(match cmd.status() {
        Ok(s) => ExitCode::from(s.code().and_then(|c| u8::try_from(c).ok()).unwrap_or(1)),
        Err(e) => {
            eprintln!("{name}: cannot run Zig: {e}");
            ExitCode::FAILURE
        }
    })
}

/// The arguments of rustc and of C build scripts, as Zig understands them.
fn for_zig(args: impl IntoIterator<Item = String>) -> Vec<String> {
    /// Zig brings the C library and its start files itself.
    const OWN: [&str; 10] = ["crt1.o", "rcrt1.o", "Scrt1.o", "crti.o", "crtn.o", "crtbegin.o", "crtbeginS.o", "crtend.o", "crtendS.o", "crtbeginT.o"];
    let mut out = Vec::new();
    let mut args = args.into_iter();
    while let Some(a) = args.next() {
        let file = a.rsplit(['/', '\\']).next().unwrap_or_default();
        match a.as_str() {
            // Zig has its own names for targets, and gets it from us
            "-target" => drop(args.next()),
            _ if a.starts_with("--target=") || OWN.contains(&file) => {}
            "-lc" | "-nostartfiles" => {}
            // only for the first 64-bit ARM processors, which no cloud runs
            "-Wl,--fix-cortex-a53-843419" | "-Wl,--fix-cortex-a53-835769" => {}
            // Zig has one level, and warns
            "-Wl,-O1" | "-Wl,-O2" => {}
            // the C++ library of GCC; Zig has Clang's
            "-lstdc++" => out.push("-lc++".to_owned()),
            _ => out.push(a),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arguments_for_zig() {
        let of = |args: &[&str]| for_zig(args.iter().map(|a| a.to_string())).join(" ");
        assert_eq!(of(&["-O3", "--target=aarch64-unknown-linux-musl", "-c", "a.c", "-o", "a.o"]), "-O3 -c a.c -o a.o");
        assert_eq!(of(&["-target", "x86_64-linux-musl", "a.c"]), "a.c");
        let link = ["-Wl,--fix-cortex-a53-843419", "/r/self-contained/crt1.o", r"C:\\r\\crti.o", "main.o", "my_crt1.o", "-lunwind", "-lc", "-lstdc++", "-nostartfiles", "-nodefaultlibs"];
        assert_eq!(of(&link), "main.o my_crt1.o -lunwind -lc++ -nodefaultlibs");
    }

    #[test]
    fn the_program_has_no_names_of_folders_here() {
        let flags = rustflags("x-linux", Path::new("/Users/me/my shop"), Some(Path::new("/Users/me/.cargo")));
        assert_eq!(flags, r#"target.x-linux.rustflags=["--remap-path-prefix=/Users/me/my shop=/project","--remap-path-prefix=/Users/me/.cargo=/cargo"]"#);
    }

    #[test]
    fn every_supported_computer_has_a_checksum() {
        assert!(ZIGS.iter().all(|z| z.3.len() == 64 && z.3.chars().all(|c| c.is_ascii_hexdigit())));
        assert!(zig_for_here().is_some());
    }
}

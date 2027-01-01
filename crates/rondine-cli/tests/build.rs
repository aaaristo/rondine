//! `rondine build` without Docker: real programs for Lambda and Cloud Run, with C and C++ in them. It downloads Zig and
//! compiles for some minutes, so it only runs with `RONDINE_TEST_BUILD=1`.

mod common;

use common::{app, TestProject};
use std::path::{Path, PathBuf};

fn files(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    entries.flat_map(|p| if p.is_dir() { files(&p) } else { vec![p] }).collect()
}

#[test]
fn programs_for_linux_without_docker() {
    if std::env::var("RONDINE_TEST_BUILD").is_err() {
        eprintln!("skipped: set RONDINE_TEST_BUILD=1");
        return;
    }
    let source = app("shop", "I am shop", &[]) + "\nextern \"C\" { fn words(s: *const std::ffi::c_char) -> i32; }\npub fn count() -> i32 { unsafe { words(c\"a b\".as_ptr()) } }\n";
    let source = source.replace("\"I am shop\".to_owned()", "format!(\"{} words\", count())");
    let project = TestProject::new(
        "build",
        &[("shop", source)],
        r#".env("prod", Env::new()
            .target(aws::target("aws").account("000000000000").region("eu-north-1"))
            .target(rondine_deploy::gcp::target("gcp").project("no-project").region("europe-west1")))"#,
    );
    let manifest = std::fs::read_to_string(project.root.join(project.app_file("shop", "Cargo.toml"))).unwrap();
    project.write(&project.app_file("shop", "Cargo.toml"), &format!("{manifest}\n[build-dependencies]\ncc = \"1\"\n"));
    project.write(&project.app_file("shop", "build.rs"), "fn main() {\n    cc::Build::new().cpp(true).file(\"src/words.cpp\").compile(\"words\");\n}\n");
    project.write(
        &project.app_file("shop", "src/words.cpp"),
        "#include <sstream>\n#include <string>\nextern \"C\" int words(const char* s) {\n  std::istringstream in(s);\n  std::string w;\n  int n = 0;\n  while (in >> w) n++;\n  return n;\n}\n",
    );
    let done = project.command(&["build", "prod"]).env("RONDINE_BUILD", "").status().unwrap();
    assert!(done.success());

    let built = files(&project.root.join(".rondine/releases"));
    // the processor is at a fixed place of the file
    for (cloud, processor) in [("aws", 0xb7), ("gcp", 0x3e)] {
        let program = built.iter().find(|p| p.parent().is_some_and(|d| d.ends_with(cloud))).unwrap_or_else(|| panic!("nothing for {cloud}: {built:#?}"));
        let bytes = std::fs::read(program).unwrap();
        assert_eq!((&bytes[..4], bytes[18]), (&b"\x7fELF"[..], processor), "{}", program.display());
        let has = |text: &[u8]| bytes.windows(text.len()).any(|w| w == text);
        assert!(!has(b"/ld-musl"), "{cloud}: needs a library of the system");
        assert!(!has(project.root.to_str().unwrap().as_bytes()), "{cloud}: contains the name of a folder here");
    }
}

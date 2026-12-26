//! `rondine init`: a workspace with an app crate and a deploy crate.

use crate::project::Source;
use std::path::{Path, PathBuf};

fn valid_name(name: &str) -> bool {
    (3..=40).contains(&name.len())
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && !name.ends_with('-')
        && !name.contains("--")
}

/// `core` is where the `rondine` crate sits when this CLI was built from a checkout.
fn default_source(core: &Path) -> Source {
    match std::fs::canonicalize(core) {
        Ok(core) if core.join("Cargo.toml").exists() => Source::Path(core),
        _ => Source::Registry(env!("CARGO_PKG_VERSION").to_owned()),
    }
}

pub fn init(dir: &Path, name: Option<String>, path: Option<PathBuf>, git: Option<String>) -> Result<(), String> {
    let name = match name {
        Some(n) => n,
        None => dir
            .file_name()
            .map(|n| n.to_string_lossy().to_lowercase().replace('_', "-"))
            .ok_or("cannot derive an app name from the directory; pass --name")?,
    };
    if !valid_name(&name) {
        return Err(format!(
            "app name `{name}` must be 3-40 characters of [a-z0-9-] starting with a letter (pass --name)"
        ));
    }
    if dir.exists() && std::fs::read_dir(dir).map(|mut d| d.next().is_some()).unwrap_or(true) {
        return Err(format!("{} already exists and is not empty", dir.display()));
    }
    let source = match (path, git) {
        (_, Some(url)) => Source::Git { url, reference: None },
        (Some(p), None) => {
            let p = std::fs::canonicalize(&p).map_err(|e| format!("{}: {e}", p.display()))?;
            Source::Path(p.join("crates").join("rondine"))
        }
        (None, None) => {
            // the checkout this CLI was built from, or crates.io if it was installed from there
            let core = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join("rondine");
            default_source(&core)
        }
    };
    let dep = |c: &str| -> Result<String, String> {
        match &source {
            Source::Path(core) if c == "rondine" => Ok(format!("{{ path = {:?} }}", core.display().to_string())),
            other => other.dependency(c),
        }
    };
    let ident = name.replace('-', "_");
    let files: Vec<(&str, String)> = vec![
        ("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"app\", \"deploy\"]\n".to_owned()),
        (".gitignore", "/target\n/.rondine\n".to_owned()),
        (
            "app/Cargo.toml",
            format!(
                "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\npublish = false\n\n\
                 # The app depends on rondine only: no provider SDKs, no web framework, no async runtime.\n\
                 [dependencies]\nrondine = {}\nserde = {{ version = \"1\", features = [\"derive\"] }}\n\n\
                 [dev-dependencies]\nrondine-local = {}\ntokio = {{ version = \"1\", features = [\"macros\", \"rt-multi-thread\"] }}\nserde_json = \"1\"\n",
                dep("rondine")?,
                dep("rondine-local")?
            ),
        ),
        ("app/src/lib.rs", APP_LIB.replace("{name}", &name)),
        ("app/tests/notes.rs", APP_TEST.replace("{ident}", &ident)),
        (
            "deploy/Cargo.toml",
            format!(
                "[package]\nname = \"{name}-deploy\"\nversion = \"0.1.0\"\nedition = \"2021\"\npublish = false\n\n\
                 [dependencies]\n{name} = {{ path = \"../app\" }}\nrondine-deploy = {}\n",
                dep("rondine-deploy")?
            ),
        ),
        ("deploy/src/main.rs", DEPLOY_MAIN.replace("{ident}", &ident)),
    ];
    for (rel, contents) in &files {
        let path = dir.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
        }
        std::fs::write(&path, contents).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    println!("created `{name}` in {}", dir.display());
    println!("\n  cd {}\n  rondine start        # run it locally on http://127.0.0.1:8700", dir.display());
    println!("  rondine test         # in-process tests\n  rondine describe     # resources and environments");
    Ok(())
}

const APP_LIB: &str = r#"//! A rondine app. Everything here is logical; where it runs lives in the deploy crate.

use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = owner, sort_key = id)]
pub struct Note {
    pub owner: String,
    pub id: Ulid,
    pub text: String,
    pub created_at: Timestamp,
}

#[derive(Debug, Deserialize)]
pub struct NewNote {
    pub text: String,
}

#[endpoint(POST "/notes/{owner}")]
pub async fn add_note(ctx: Ctx, Path(owner): Path<String>, Json(req): Json<NewNote>) -> ApiResult<Created<Note>> {
    let note = Note { owner, id: ctx.ulid(), text: req.text, created_at: ctx.now() };
    ctx.table::<Note>().insert(&note).await?;
    Ok(Created(note))
}

#[endpoint(GET "/notes/{owner}")]
pub async fn list_notes(ctx: Ctx, Path(owner): Path<String>, Query(p): Query<PageParams>) -> ApiResult<Json<Page<Note>>> {
    let page = ctx.table::<Note>().query(Note::partition(&owner)).desc().page(p).await?;
    Ok(Json(page.map(Doc::into_inner)))
}

pub fn app() -> App {
    App::new("{name}").endpoints(endpoints![add_note, list_notes]).tables(tables![Note])
}
"#;

const APP_TEST: &str = r#"use rondine::prelude::*;
use rondine_local::LocalRuntime;

#[tokio::test]
async fn add_and_list() {
    let rt = LocalRuntime::in_memory({ident}::app()).unwrap();
    let res = rt.call(RawRequest::post("/notes/ada").json(&serde_json::json!({"text": "hello"}))).await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    let res = rt.call(RawRequest::get("/notes/ada")).await;
    let page: Page<{ident}::Note> = res.body_json().unwrap();
    assert_eq!(page.items.len(), 1);
}
"#;

const DEPLOY_MAIN: &str = r#"//! Where the app runs. The rondine CLI builds and asks this binary.

use rondine_deploy::{local, prelude::*};

fn main() {
    rondine_deploy::run({ident}::app(), environments())
}

fn environments() -> Environments {
    Environments::new()
        .env("dev", Env::new().target(local::target()))
        // two local regions replicating with each other: `rondine start --env dev-multi`
        .env("dev-multi", Env::new().target(local::target().regions(2)))
        .default_env("dev")
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_source_is_the_checkout_or_crates_io() {
        let core = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join("rondine");
        assert!(matches!(default_source(&core), Source::Path(_)));
        let dep = default_source(Path::new("/no/such/checkout")).dependency("rondine").unwrap();
        assert_eq!(dep, format!("\"={}\"", env!("CARGO_PKG_VERSION")));
    }
}

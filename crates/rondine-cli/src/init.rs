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

/// The full guide for coding agents, for the version of Rondine the app uses.
fn guide_url(source: &Source) -> String {
    let reference = match source {
        Source::Registry(version) => format!("v{version}"),
        _ => "main".to_owned(),
    };
    format!("https://raw.githubusercontent.com/aaaristo/rondine/{reference}/AGENTS.md")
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
        ("AGENTS.md", AGENTS.replace("{name}", &name).replace("{guide}", &guide_url(&source))),
        // Claude Code reads this name; the line includes the other file
        ("CLAUDE.md", "@AGENTS.md\n".to_owned()),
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

const AGENTS: &str = r#"# {name}: guide for coding agents

A backend built with Rondine, a Rust framework: the same app runs locally and on AWS, Azure,
Google Cloud and Cloudflare. Rondine is new, so don't write its API from memory. **Before writing
code, read the full guide**, which has a complete example, the API reference, the limits and what
doesn't exist: {guide}

## Layout

- `app/`: the app, with its entities, handlers and tests. Knows nothing about clouds.
- `deploy/`: where the app runs: environments, targets and their settings.

## Rules

1. In `app/`, depend only on `rondine`, `serde`, pure-logic crates, and Rondine's own crates for what the app
   needs: `rondine-workflows` (steps that must all happen, long waits), `rondine-jobs` (long or large work),
   `rondine-models` (AI models), `rondine-mcp` (MCP tools), `rondine-sandbox` (code written by a model) and
   `rondine-email`. Never add a cloud SDK, a web framework, an HTTP client or `tokio` there, except as
   dev-dependencies for tests.
2. Register every handler, table, bucket and queue in `app()`.
3. Get the time, IDs, outbound HTTP, variables and secrets from `Ctx`, never from the system.
4. Message, change, upload and schedule handlers can run more than once. Make them idempotent.
5. Never put a secret value in code. Declare its name with `.secret("NAME")`.
6. Don't run `rondine up`, `rondine down` or `rondine secret set` unless the user asks: they change
   real cloud accounts. `rondine down --delete-data` destroys data. Never add `.allow_data_deletion()`
   unless the user asks for the data to be deleted.

## Check your work

```sh
cargo check         # keys, routes and field names are checked here
rondine test        # in-process tests
rondine describe    # fails if the app or its environments have problems
rondine start       # http://127.0.0.1:8700 (runs until stopped; use --no-watch in scripts)
```

Install the command with `cargo install rondine-cli --locked`.
"#;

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

#[endpoint(POST "/users/{owner}/notes")]
pub async fn add_note(ctx: Ctx, Path(owner): Path<String>, Json(req): Json<NewNote>) -> ApiResult<Created<Note>> {
    let note = Note { owner, id: ctx.ulid(), text: req.text, created_at: ctx.now() };
    ctx.table::<Note>().insert(&note).await?;
    Ok(Created(note))
}

#[endpoint(GET "/users/{owner}/notes")]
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
    let res = rt.call(RawRequest::post("/users/ada/notes").json(&serde_json::json!({"text": "hello"}))).await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    let res = rt.call(RawRequest::get("/users/ada/notes")).await;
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
    #[test]
    fn a_new_app_has_a_guide_for_agents() {
        let dir = std::env::temp_dir().join(format!("rondine-init-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        init(&dir, Some("my-app".into()), None, None).unwrap();
        let guide = std::fs::read_to_string(dir.join("AGENTS.md")).unwrap();
        assert_eq!(std::fs::read_to_string(dir.join("CLAUDE.md")).unwrap(), "@AGENTS.md\n");
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(guide.starts_with("# my-app: guide for coding agents"));
        // no placeholder left behind
        assert!(!guide.contains("{name}") && !guide.contains("{guide}"));
    }

    #[test]
    fn the_guide_matches_the_version_the_app_uses() {
        let url = guide_url(&Source::Registry("1.2.3".into()));
        assert_eq!(url, "https://raw.githubusercontent.com/aaaristo/rondine/v1.2.3/AGENTS.md");
        assert!(guide_url(&Source::Path("/x".into())).contains("/main/"));
    }
}

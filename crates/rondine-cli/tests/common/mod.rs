//! A small project with several apps, outside of this workspace, and the real `rondine` command in it.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

pub struct TestProject {
    pub root: PathBuf,
    name: String,
}

/// Each app answers `GET /text` with its own text, and `GET /through` with that of the app it calls.
pub fn app(name: &str, text: &str, calls: &[&str]) -> String {
    let declared: String = calls.iter().map(|c| format!(".calls({c:?})")).collect();
    let called = calls.first().unwrap_or(&"nobody");
    format!(
        r#"use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "visits", partition_key = id, replicate = none)]
pub struct Visit {{
    pub id: String,
    pub count: i64,
}}

#[endpoint(GET "/text")]
async fn text(_ctx: Ctx) -> ApiResult<Json<String>> {{
    Ok(Json("{text}".to_owned()))
}}

#[endpoint(GET "/through")]
async fn through(ctx: Ctx) -> ApiResult<Json<String>> {{
    Ok(Json(ctx.app("{called}").get("/text").await?.error_for_status()?.json()?))
}}

/// Counts in the app's own table.
#[endpoint(POST "/visits")]
async fn visit(ctx: Ctx) -> ApiResult<Json<i64>> {{
    let table = ctx.table::<Visit>();
    let before = table.get(&Visit::key(&"all".to_owned())).await?.map_or(0, |v| v.count);
    table.put(&Visit {{ id: "all".into(), count: before + 1 }}).await?;
    Ok(Json(before + 1))
}}

pub fn app() -> App {{
    App::new("{name}").endpoints(endpoints![text, through, visit]).tables(tables![Visit]){declared}
}}
"#
    )
}

impl TestProject {
    /// `apps`: name and source of each.
    pub fn new(name: &str, apps: &[(&str, String)], environments: &str) -> Self {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = std::fs::remove_dir_all(&root);
        let p = TestProject { root, name: name.to_owned() };
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(2).unwrap();
        let krate = |name: &str| format!("{name} = {{ path = {:?} }}\n", repo.join("crates").join(name).display().to_string());
        let package = |name: &str, deps: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n\n[dependencies]\n{deps}");
        p.write("Cargo.toml", "[workspace]\nresolver = \"3\"\nmembers = [\"*-app\", \"*-deploy\"]\n");
        // the same versions as in the repository
        std::fs::copy(repo.join("Cargo.lock"), p.root.join("Cargo.lock")).unwrap();
        for (name, source) in apps {
            p.write(&p.app_file(name, "Cargo.toml"), &package(name, &format!("{}serde = {{ version = \"1\", features = [\"derive\"] }}\n", krate("rondine"))));
            p.write(&p.app_file(name, "src/lib.rs"), source);
        }
        let deps: String = apps.iter().map(|(name, _)| format!("{name} = {{ path = {:?} }}\n", p.root.join(p.app_file(name, "")).display().to_string())).collect();
        p.write(&p.deploy_file("Cargo.toml"), &package(&format!("{}-deploy", p.name), &format!("{}{deps}", krate("rondine-deploy"))));
        let list: String = apps.iter().map(|(name, _)| format!(".app({name}::app())")).collect();
        p.write(
            &p.deploy_file("src/main.rs"),
            &format!("#[allow(unused_imports)]\nuse rondine_deploy::{{aws, local, prelude::*}};\n\nfn main() {{\n    rondine_deploy::run(Project::new(){list}, Environments::new(){environments})\n}}\n"),
        );
        p
    }

    /// The projects share a target folder, where Cargo tells crates apart by their path in the workspace. So the folders
    /// have the project's name.
    pub fn app_file(&self, app: &str, file: &str) -> String {
        format!("{}-{app}-app/{file}", self.name)
    }

    pub fn deploy_file(&self, file: &str) -> String {
        format!("{}-deploy/{file}", self.name)
    }

    pub fn write(&self, file: &str, text: &str) {
        let path = self.root.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    pub fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rondine"));
        // what is compiled already is used again
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).parent().unwrap();
        cmd.args(args).current_dir(&self.root).env("CARGO_TARGET_DIR", target);
        cmd
    }

    #[allow(dead_code)]
    pub fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }
}

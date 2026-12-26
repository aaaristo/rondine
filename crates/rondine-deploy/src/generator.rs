use crate::topology::{Environments, Target};
use rondine::app::Manifest;
use serde::{Serialize, Serializer};
use std::fmt;
use std::path::Path;
use std::sync::Arc;

/// A file produced by a generator.
#[derive(Debug, Clone, Serialize)]
pub struct GeneratedFile {
    pub path: String,
    #[serde(skip)]
    pub contents: String,
}

/// Collects the files a generator writes.
#[derive(Debug, Default)]
pub struct Output {
    files: Vec<GeneratedFile>,
}

impl Output {
    /// Adds a file at a path relative to the target's output directory.
    pub fn file(&mut self, path: impl Into<String>, contents: impl Into<String>) {
        self.files.push(GeneratedFile { path: path.into(), contents: contents.into() });
    }
    pub fn files(&self) -> &[GeneratedFile] {
        &self.files
    }
}

/// Replaces or extends the infrastructure generated for a target, for example to fit an
/// enterprise landing zone (private endpoints through a hub network, pre-made roles).
/// Whatever it generates must still deliver the bindings the adapter expects.
pub trait Generator: Send + Sync {
    fn name(&self) -> &str;
    fn generate(&self, manifest: &Manifest, target: &Target, out: &mut Output) -> Result<(), String>;
}

/// A generator attached to a target; serialized as its name.
#[derive(Clone)]
pub struct GeneratorRef(Arc<dyn Generator>);

impl GeneratorRef {
    pub(crate) fn new(g: impl Generator + 'static) -> Self {
        GeneratorRef(Arc::new(g))
    }
    pub fn name(&self) -> &str {
        self.0.name()
    }
}

impl fmt::Debug for GeneratorRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Generator({})", self.0.name())
    }
}

impl Serialize for GeneratorRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.0.name())
    }
}

/// Runs the custom generator of `target` in `env`, writing its files under `out_dir`.
pub(crate) fn run_generator(
    app: &rondine::App,
    envs: &Environments,
    env: &str,
    target: &str,
    out_dir: &Path,
) -> Result<Vec<String>, String> {
    let e = envs.get(env).ok_or_else(|| format!("no environment named `{env}`"))?;
    let t = e
        .targets
        .iter()
        .find(|t| t.name() == target)
        .ok_or_else(|| format!("environment `{env}` has no target named `{target}`"))?;
    let Some(g) = t.generator() else { return Ok(Vec::new()) };
    let mut out = Output::default();
    g.0.generate(&app.manifest(), t, &mut out)?;
    let mut written = Vec::new();
    for f in out.files {
        let rel = Path::new(&f.path);
        if rel.is_absolute() || rel.components().any(|c| matches!(c, std::path::Component::ParentDir)) {
            return Err(format!("generator `{}` tried to write outside its directory: {}", g.name(), f.path));
        }
        let path = out_dir.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(&path, f.contents).map_err(|e| e.to_string())?;
        written.push(f.path);
    }
    Ok(written)
}

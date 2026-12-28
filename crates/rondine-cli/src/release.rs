//! A release: the programs built for each provider plus the manifest (tables, queues, …) that was
//! described with them, saved together in `.rondine/releases/<id>`. The id is a hash of all of it,
//! so the release that was previewed or tested is exactly the one that gets deployed. Accounts,
//! regions and variables are not part of a release; they come from the deploy crate.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const FORMAT: u64 = 1;
const INDEX: &str = "release.json";
/// Hex digits of the id: enough to be unique, short enough to type.
const ID_LEN: usize = 16;

/// File name → contents.
pub type Files = BTreeMap<String, Vec<u8>>;

pub struct Release {
    pub id: String,
    pub manifest: Value,
    /// Provider name → its files.
    pub providers: BTreeMap<String, Files>,
}

pub fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// `release.json`: the manifest and the hash of every file. Its own hash is the release id.
fn index(manifest: &Value, providers: &BTreeMap<String, Files>) -> String {
    let hashes: BTreeMap<&String, BTreeMap<&String, String>> =
        providers.iter().map(|(p, files)| (p, files.iter().map(|(n, b)| (n, sha(b))).collect())).collect();
    serde_json::to_string_pretty(&json!({ "format": FORMAT, "manifest": manifest, "files": hashes })).unwrap_or_default()
}

fn id_of(index: &str) -> String {
    sha(index.as_bytes())[..ID_LEN].to_owned()
}

fn is_plain_name(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\'])
}

pub fn store(root: &Path) -> PathBuf {
    root.join(".rondine").join("releases")
}

impl Release {
    pub fn new(manifest: Value, providers: BTreeMap<String, Files>) -> Self {
        let id = id_of(&index(&manifest, &providers));
        Release { id, manifest, providers }
    }

    /// Saves the release under its id. It is written to a temporary folder and renamed, so an
    /// interrupted save never leaves half a release behind.
    pub fn save(&self, store: &Path) -> Result<PathBuf, String> {
        let dir = store.join(&self.id);
        if load_dir(&dir).is_ok_and(|r| r.id == self.id) {
            return Ok(dir);
        }
        if dir.exists() {
            return Err(format!("{} is damaged; delete it and build again", dir.display()));
        }
        let io = |e: std::io::Error| format!("cannot save the release in {}: {e}", store.display());
        let tmp = store.join(format!(".{}-{}", self.id, std::process::id()));
        for (provider, files) in &self.providers {
            std::fs::create_dir_all(tmp.join(provider)).map_err(io)?;
            for (name, bytes) in files {
                std::fs::write(tmp.join(provider).join(name), bytes).map_err(io)?;
            }
        }
        std::fs::write(tmp.join(INDEX), index(&self.manifest, &self.providers)).map_err(io)?;
        std::fs::rename(&tmp, &dir).map_err(io)?;
        Ok(dir)
    }
}

/// Finds a release by folder, or by id or unique id prefix in the store.
pub fn load(root: &Path, artifact: &str) -> Result<(Release, PathBuf), String> {
    if Path::new(artifact).join(INDEX).is_file() {
        return Ok((load_dir(Path::new(artifact))?, PathBuf::from(artifact)));
    }
    let store = store(root);
    let mut found: Vec<PathBuf> = std::fs::read_dir(&store)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| !artifact.is_empty() && e.file_name().to_string_lossy().starts_with(artifact))
        .map(|e| e.path())
        .filter(|p| p.join(INDEX).is_file())
        .collect();
    match (found.pop(), found.is_empty()) {
        (Some(dir), true) => {
            let release = load_dir(&dir)?;
            if dir.file_name().is_some_and(|n| *n == *release.id) {
                Ok((release, dir))
            } else {
                Err(format!("{} does not hold the release it is named after", dir.display()))
            }
        }
        (Some(_), false) => Err(format!("several releases start with `{artifact}`; give more of the id")),
        (None, _) => Err(format!("no release `{artifact}` in {} (create one with `rondine build`)", store.display())),
    }
}

/// Reads a release and checks every file against the recorded hashes.
fn load_dir(dir: &Path) -> Result<Release, String> {
    let bad = |what: String| format!("release {}: {what}", dir.display());
    let text = std::fs::read_to_string(dir.join(INDEX)).map_err(|e| bad(format!("cannot read {INDEX}: {e}")))?;
    let v: Value = serde_json::from_str(&text).map_err(|e| bad(format!("{INDEX}: {e}")))?;
    if v["format"].as_u64() != Some(FORMAT) {
        return Err(bad(format!("format {} is not supported by this CLI", v["format"])));
    }
    let mut providers = BTreeMap::new();
    for (provider, hashes) in v["files"].as_object().into_iter().flatten() {
        let mut files = Files::new();
        for (name, want) in hashes.as_object().into_iter().flatten() {
            // names come from a file that may have been passed around: never leave the folder
            if !is_plain_name(provider) || !is_plain_name(name) {
                return Err(bad(format!("invalid file name `{provider}/{name}`")));
            }
            let bytes = std::fs::read(dir.join(provider).join(name)).map_err(|e| bad(format!("{provider}/{name}: {e}")))?;
            if want.as_str() != Some(sha(&bytes).as_str()) {
                return Err(bad(format!("{provider}/{name} was changed after the build")));
            }
            files.insert(name.clone(), bytes);
        }
        providers.insert(provider.clone(), files);
    }
    Ok(Release { id: id_of(&text), manifest: v["manifest"].clone(), providers })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Tmp(PathBuf);
    impl Tmp {
        fn new(name: &str) -> Self {
            let d = std::env::temp_dir().join(format!("rn-release-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&d);
            Tmp(d)
        }
    }
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn release(code: &[u8], app: &str) -> Release {
        let files = Files::from([("app".to_owned(), code.to_vec())]);
        Release::new(json!({ "app": app, "tables": [] }), BTreeMap::from([("aws".to_owned(), files)]))
    }

    #[test]
    fn the_id_covers_code_and_manifest() {
        assert_eq!(release(b"a", "x").id, release(b"a", "x").id);
        assert_ne!(release(b"a", "x").id, release(b"b", "x").id);
        assert_ne!(release(b"a", "x").id, release(b"a", "y").id);
    }

    #[test]
    fn saves_and_loads_by_id_prefix_and_folder() {
        let root = Tmp::new("load");
        let r = release(b"code", "x");
        let dir = r.save(&store(&root.0)).unwrap();
        assert_eq!(r.save(&store(&root.0)).unwrap(), dir, "saving again is fine");
        for how in [r.id.as_str(), &r.id[..6], dir.to_str().unwrap()] {
            let (back, _) = load(&root.0, how).unwrap();
            assert_eq!((&back.id, &back.manifest), (&r.id, &r.manifest));
            assert_eq!(back.providers["aws"]["app"], b"code");
        }
        assert!(load(&root.0, "zzz").is_err());
        assert!(load(&root.0, "").is_err());
    }

    #[test]
    fn refuses_changed_files() {
        let root = Tmp::new("tamper");
        let r = release(b"code", "x");
        let dir = r.save(&store(&root.0)).unwrap();
        std::fs::write(dir.join("aws").join("app"), b"other").unwrap();
        assert!(load(&root.0, &r.id).err().unwrap().contains("changed after the build"));
        // an edited index is a different release than the folder says
        std::fs::write(dir.join("aws").join("app"), b"code").unwrap();
        let text = std::fs::read_to_string(dir.join(INDEX)).unwrap();
        std::fs::write(dir.join(INDEX), text.replace("\"x\"", "\"y\"")).unwrap();
        assert!(load(&root.0, &r.id).is_err());
        std::fs::write(dir.join(INDEX), text.replace("\"app\": \"", "\"../app\": \"")).unwrap();
        assert!(load(&root.0, &r.id).err().unwrap().contains("invalid file name"));
    }
}

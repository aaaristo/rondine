//! The web app's static files: from the folder the deploy crate names into a release, and from a
//! release to what the provisioners upload.

use crate::release::{sha, Files};
use rondine::assets::{content_type, is_public, Asset, AssetSet, Index, MAX_FILE_BYTES};
use std::collections::BTreeMap;
use std::path::Path;

/// Their name among a release's providers.
pub const PROVIDER: &str = "web";
const INDEX: &str = "index.json";

fn walk(dir: &Path, prefix: &str, index: &mut Index, files: &mut Files) -> Result<(), String> {
    let io = |e: std::io::Error| format!("cannot read {}: {e}", dir.display());
    for entry in std::fs::read_dir(dir).map_err(io)? {
        let entry = entry.map_err(io)?;
        let at = entry.path();
        let name = entry.file_name().into_string().map_err(|_| format!("{}: the name is not UTF-8", at.display()))?;
        if !is_public(&name) {
            continue;
        }
        let path = format!("{prefix}{name}");
        let kind = entry.file_type().map_err(io)?;
        if kind.is_symlink() {
            // it may point at something that was never meant to be public
            return Err(format!("{} is a link; the assets folder may only hold files and folders", at.display()));
        }
        if kind.is_dir() {
            walk(&at, &format!("{path}/"), index, files)?;
            continue;
        }
        let bytes = std::fs::read(&at).map_err(|e| format!("cannot read {}: {e}", at.display()))?;
        if bytes.len() > MAX_FILE_BYTES {
            return Err(format!("{} is larger than 6 MB; put it in a bucket and link to it instead", at.display()));
        }
        let hash = sha(&bytes);
        index.insert(path.clone(), Asset { hash: hash.clone(), content_type: content_type(&path).to_owned() });
        files.insert(hash, bytes);
    }
    Ok(())
}

/// The folder as files of a release: every content under its hash, plus the index.
pub fn read(root: &Path, dir: &str) -> Result<Files, String> {
    let full = root.join(dir);
    if !full.is_dir() {
        return Err(format!("the assets folder {} does not exist; build the web app first", full.display()));
    }
    let (mut index, mut files) = (Index::new(), Files::new());
    walk(&full, "", &mut index, &mut files)?;
    if index.is_empty() {
        return Err(format!("the assets folder {} is empty; build the web app first", full.display()));
    }
    files.insert(INDEX.to_owned(), serde_json::to_vec(&index).map_err(|e| e.to_string())?);
    Ok(files)
}

pub fn from_release(files: &Files) -> Result<AssetSet, String> {
    let bad = || "the release's static files are incomplete".to_owned();
    let text = files.get(INDEX).ok_or_else(bad)?;
    let index: Index = serde_json::from_slice(text).map_err(|e| format!("{}: {e}", bad()))?;
    let mut out = BTreeMap::new();
    for a in index.values() {
        out.insert(a.hash.clone(), files.get(&a.hash).ok_or_else(bad)?.clone().into());
    }
    Ok(AssetSet { id: sha(text)[..16].to_owned(), index, files: out })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_becomes_a_set() {
        let root = std::env::temp_dir().join(format!("rn-assets-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("dist/.well-known")).unwrap();
        std::fs::create_dir_all(root.join("dist/.git")).unwrap();
        let write = |p: &str, b: &[u8]| std::fs::write(root.join("dist").join(p), b).unwrap();
        assert!(read(&root, "nope").unwrap_err().contains("build the web app first"));
        assert!(read(&root, "dist").unwrap_err().contains("is empty"));
        for (p, b) in [("index.html", "hi"), ("copy.html", "hi"), (".env", "SECRET=1"), (".git/config", "x"), (".well-known/a.txt", "ok")] {
            write(p, b.as_bytes());
        }
        let set = from_release(&read(&root, "dist").unwrap()).unwrap();
        assert_eq!(set.index.keys().collect::<Vec<_>>(), [".well-known/a.txt", "copy.html", "index.html"]);
        assert_eq!(set.files.len(), 2, "equal contents are stored once");
        write("index.html", b"new");
        assert_ne!(from_release(&read(&root, "dist").unwrap()).unwrap().id, set.id);
        write("big.bin", &vec![0; MAX_FILE_BYTES + 1]);
        assert!(read(&root, "dist").unwrap_err().contains("larger than 6 MB"));
        std::fs::remove_file(root.join("dist/big.bin")).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("/etc/hosts", root.join("dist/hosts")).unwrap();
            assert!(read(&root, "dist").unwrap_err().contains("is a link"));
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}

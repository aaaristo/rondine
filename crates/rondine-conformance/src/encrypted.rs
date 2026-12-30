//! Encrypted fields.

use super::fixtures::{seen, Login};
use super::{e2s, ensure, Harness, Outcome, R};
use rondine::prelude::*;
use std::sync::Arc;

/// The table of [`Login`] as it is stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-logins", partition_key = customer, sort_key = site)]
struct StoredLogin {
    customer: String,
    site: String,
    password: serde_json::Value,
    recovery: serde_json::Value,
}

/// The app reads what it wrote, the table never has it in plain text, and change handlers get the values too.
pub(super) async fn docs_encrypted(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let (t, raw) = (ctx.table::<Login>(), ctx.table::<StoredLogin>());
    let login = |site: &str, password: &str| Login { customer: "ada".into(), site: site.into(), password: password.into(), recovery: Some(vec!["blue-fish".to_owned()].into()) };
    let (a, b) = (login("a", "hunter2"), login("b", "hunter2"));
    t.insert(&a).await.map_err(e2s)?;
    t.batch(Login::partition(&a.customer)).insert(&b).insert(&Login { recovery: None, ..login("c", "third") }).commit().await.map_err(e2s)?;

    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(*read == a, "read back something else");
    let all = t.query(Login::partition(&a.customer)).await.map_err(e2s)?;
    ensure!(all.items.len() == 3 && *all.items[1] == b && all.items[2].recovery.is_none(), "the query returned something else");
    let many = t.get_many(&[b.key(), a.key()]).await.map_err(e2s)?;
    ensure!(many.iter().flatten().map(|d| d.site.as_str()).eq(["b", "a"]) && many.iter().flatten().all(|d| d.password.expose() == "hunter2"), "get_many");

    let stored = async |l: &Login| raw.get(&StoredLogin::key(&l.customer, &l.site)).await.map_err(e2s)?.ok_or("missing".to_owned());
    let (sa, sb) = (stored(&a).await?, stored(&b).await?);
    let text = serde_json::to_string(&*sa).unwrap_or_default();
    ensure!(!text.contains("hunter2") && !text.contains("blue-fish"), "stored in plain text: {text}");
    ensure!(sa.password != sb.password, "the same value has to look different each time");

    // patches, alone and in a batch, with a new document too
    let field = || rondine::field!(Login::password);
    let patched = t.patch(&a.key()).when(field().exists()).set(field(), &"second".into()).await.map_err(e2s)?;
    ensure!(patched.password.expose() == "second" && patched.recovery == a.recovery, "after a patch");
    let d = login("d", "first");
    t.batch(Login::partition(&a.customer)).patch(&d.key(), |p| p.or_insert(&d).set(field(), &"fourth".into())).commit().await.map_err(e2s)?;
    let read = t.get(&d.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.password.expose() == "fourth" && read.recovery == d.recovery, "after a patch in a batch");
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "login", "a-second").await.map_err(e2s)?.is_some(), "a change handler has to get the value");

    // what was stored before the field was encrypted stays readable, and is encrypted when it is written again
    raw.put(&StoredLogin { password: "old".into(), recovery: serde_json::Value::Null, ..(*sb).clone() }).await.map_err(e2s)?;
    let old = t.get(&b.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(old.password.expose() == "old", "a value from before");
    t.replace(&old).await.map_err(e2s)?;
    ensure!(stored(&b).await?.password.is_object(), "not encrypted after a new write");
    Ok(Outcome::Passed)
}

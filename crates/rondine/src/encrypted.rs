//! Encrypted fields: values that only the app can read, such as a customer's access token.
//!
//! ```ignore
//! #[derive(Entity, Serialize, Deserialize)]
//! #[entity(table = "connections", partition_key = customer)]
//! pub struct Connection {
//!     pub customer: CustomerId,
//!     pub token: Encrypted<String>,
//! }
//! let c = Connection { customer, token: token.into() };
//! ctx.table::<Connection>().put(&c).await?;       // the table only sees ciphertext
//! call_them(c.token.expose()).await?;
//! ```
//!
//! Each value is encrypted on its own (XChaCha20-Poly1305) and bound to its table, key and field, so a
//! ciphertext copied elsewhere can't be read. The key is in the cloud's secret store: `rondine up` creates it,
//! and nobody has to see it. **Without the key, the values are lost, in backups too.** Rondine never replaces
//! one, and only deletes it together with all data.
//!
//! - It has to be a field of the document itself: `Encrypted<T>` or `Option<Encrypted<T>>`.
//! - It can't be part of a key or an index, and a patch can set it but not compare it. Neither compiles.
//! - It never shows up in logs, in `Debug` or in a response: serializing it anywhere but in a table fails.
//! - An existing field can become encrypted. Values stored before stay readable, and are encrypted the next
//!   time their document is written.
//! - A new key for new values: `Env::new().encryption_keys(2)`. Values from before keep needing the old one.

use crate::ctx::Platform;
use crate::entity::Meta;
use crate::error::{Error, Result};
use crate::limits::MAX_DOC_BYTES;
use crate::store::{DocStore, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteKind, WriteOp};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Map, Value};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// The variable with the number of keys; new values use the last one.
#[doc(hidden)]
pub const KEYS_VAR: &str = "RONDINE_ENCRYPTION_KEYS";
/// The most keys an environment can have.
pub const MAX_KEYS: u32 = 50;
const FIRST_KEY: &str = "RONDINE_ENCRYPTION_KEY";
/// Around a value that is about to be encrypted.
const PLAIN: &str = "_rn_plain";
/// Around an encrypted one, next to the number of its key.
const SEALED: &str = "_rn_sealed";
const NONCE_BYTES: usize = 24;

/// The secret that holds key `n`, starting at 1.
#[doc(hidden)]
pub fn key_name(n: u32) -> String {
    if n <= 1 { FIRST_KEY.to_owned() } else { format!("{FIRST_KEY}_{n}") }
}

/// Whether a secret holds an encryption key.
#[doc(hidden)]
pub fn is_key_name(name: &str) -> bool {
    name.starts_with(FIRST_KEY)
}

/// A new key's text: 32 random bytes in Base64.
#[doc(hidden)]
pub fn key_text(random: [u8; 32]) -> String {
    STANDARD.encode(random)
}

/// Checks a key's text without repeating it in the error.
#[doc(hidden)]
pub fn parse_key(text: &str) -> std::result::Result<[u8; 32], String> {
    STANDARD.decode(text.trim()).ok().and_then(|b| b.try_into().ok()).ok_or_else(|| "an encryption key is 32 random bytes in Base64, as from `openssl rand -base64 32`".to_owned())
}

/// A field that is stored encrypted; see [the module](self).
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Encrypted<T>(T);

impl<T> Encrypted<T> {
    pub const fn new(value: T) -> Self {
        Encrypted(value)
    }
    /// The value itself. The name makes the places that use it easy to find.
    pub const fn expose(&self) -> &T {
        &self.0
    }
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> From<T> for Encrypted<T> {
    fn from(value: T) -> Self {
        Encrypted(value)
    }
}
impl From<&str> for Encrypted<String> {
    fn from(value: &str) -> Self {
        Encrypted(value.to_owned())
    }
}

impl<T> fmt::Debug for Encrypted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Encrypted(..)")
    }
}

thread_local! {
    /// While a document is being prepared for its table: how many encrypted fields it has so far.
    static FOR_TABLE: Cell<Option<usize>> = const { Cell::new(None) };
}

impl<T: Serialize> Serialize for Encrypted<T> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let Some(n) = FOR_TABLE.get() else {
            return Err(serde::ser::Error::custom("an encrypted field can only be written to its table; for anything else, copy what is needed with `expose()`"));
        };
        FOR_TABLE.set(Some(n + 1));
        BTreeMap::from([(PLAIN, &self.0)]).serialize(s)
    }
}
/// From plain data, such as a request; what a table returns has been decrypted before.
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Encrypted<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        T::deserialize(d).map(Encrypted)
    }
}

/// JSON for a table, and the number of encrypted fields in it.
pub(crate) fn to_table_value<T: Serialize + ?Sized>(value: &T) -> (serde_json::Result<Value>, usize) {
    struct Reset(Option<usize>);
    impl Drop for Reset {
        fn drop(&mut self) {
            FOR_TABLE.set(self.0);
        }
    }
    let _reset = Reset(FOR_TABLE.replace(Some(0)));
    let done = serde_json::to_value(value);
    (done, FOR_TABLE.get().unwrap_or(0))
}

/// Checks that all `count` encrypted values of a document are in the fields that will be encrypted.
pub(crate) fn check_fields(table: &str, body: &Map<String, Value>, fields: &[&str], count: usize) -> Result<()> {
    if fields.iter().filter(|f| body.get(**f).is_some_and(|v| marked(v, PLAIN).is_some())).count() == count {
        return Ok(());
    }
    Err(Error::invalid(format!("{table}: an encrypted value has to be a field of the document itself, written as `Encrypted<..>` or `Option<Encrypted<..>>`")))
}

fn marked<'a>(v: &'a Value, mark: &str) -> Option<&'a Value> {
    v.as_object().and_then(|o| o.get(mark))
}

/// The documents of one table, decrypted. What is below, logs included, only sees ciphertext.
pub(crate) struct Sealed {
    inner: Arc<dyn DocStore>,
    seal: Seal,
}

/// Encrypts and decrypts the fields of one table.
#[derive(Clone)]
pub(crate) struct Seal {
    platform: Arc<dyn Platform>,
    fields: &'static [&'static str],
}

impl Seal {
    pub(crate) fn new(platform: Arc<dyn Platform>, fields: &'static [&'static str]) -> Self {
        Seal { platform, fields }
    }

    pub(crate) fn over(self, inner: Arc<dyn DocStore>) -> Arc<dyn DocStore> {
        if self.fields.is_empty() { inner } else { Arc::new(Sealed { inner, seal: self }) }
    }

    async fn cipher(&self, n: u32) -> Result<XChaCha20Poly1305> {
        let name = key_name(n);
        let key = parse_key(&self.platform.secret(&name).await?).map_err(|e| Error::internal(format!("secret `{name}`: {e}")))?;
        Ok(XChaCha20Poly1305::new(&key.into()))
    }

    /// The number of the key for new values.
    fn current(&self) -> Result<u32> {
        match self.platform.var(KEYS_VAR) {
            None => Ok(1),
            Some(v) => v.parse().ok().filter(|n| (1..=MAX_KEYS).contains(n)).ok_or_else(|| Error::internal(format!("{KEYS_VAR} is not a number of keys"))),
        }
    }

    /// Encrypts the fields that `values` finds in documents.
    async fn seal(&self, docs: &mut [Doc<'_>]) -> Result<()> {
        let mut cipher = None;
        for doc in docs {
            for (field, value) in doc.values.iter_mut().filter(|(f, _)| self.fields.contains(f)) {
                let Some(plain) = marked(value, PLAIN) else { continue };
                if cipher.is_none() {
                    let n = self.current()?;
                    cipher = Some((n, self.cipher(n).await?));
                }
                let (n, cipher) = cipher.as_ref().expect("just set");
                let random = [self.platform.random_u128().to_le_bytes(), self.platform.random_u128().to_le_bytes()].concat();
                let nonce = &random[..NONCE_BYTES];
                let text = serde_json::to_vec(plain)?;
                let about = about(doc.table, doc.pk, doc.sk, field);
                let sealed = cipher.encrypt(XNonce::from_slice(nonce), Payload { msg: &text, aad: &about }).map_err(|_| Error::internal("encryption failed"))?;
                **value = json!({ SEALED: STANDARD.encode([nonce, &sealed].concat()), "key": n });
            }
        }
        Ok(())
    }

    /// Decrypts documents that were read from the table.
    pub(crate) async fn open(&self, table: &str, docs: impl IntoIterator<Item = &mut StoredDoc>) -> Result<()> {
        let mut ciphers: BTreeMap<u32, XChaCha20Poly1305> = BTreeMap::new();
        for doc in docs {
            let Some(body) = doc.body.as_mut().and_then(Value::as_object_mut) else { continue };
            for field in self.fields {
                let Some(value) = body.get_mut(*field) else { continue };
                let Some(sealed) = marked(value, SEALED) else { continue }; // absent, or stored before it was encrypted
                let bad = || Error::internal(format!("{table} {}/{}: `{field}` can't be decrypted; it was changed, or belongs to another document or key", doc.pk, doc.sk));
                let n = value["key"].as_u64().and_then(|n| u32::try_from(n).ok()).filter(|n| (1..=MAX_KEYS).contains(n)).ok_or_else(bad)?;
                if let std::collections::btree_map::Entry::Vacant(e) = ciphers.entry(n) {
                    e.insert(self.cipher(n).await?);
                }
                let bytes = sealed.as_str().and_then(|s| STANDARD.decode(s).ok()).filter(|b| b.len() > NONCE_BYTES).ok_or_else(bad)?;
                let (nonce, text) = bytes.split_at(NONCE_BYTES);
                let about = about(table, &doc.pk, &doc.sk, field);
                let plain = ciphers[&n].decrypt(XNonce::from_slice(nonce), Payload { msg: text, aad: &about }).map_err(|_| bad())?;
                *value = serde_json::from_slice(&plain).map_err(|_| bad())?;
            }
        }
        Ok(())
    }

    /// For an import: encrypts what is in the encrypted fields of a stored body and isn't encrypted yet, as in
    /// data from elsewhere.
    pub(crate) async fn seal_stored(&self, table: &str, pk: &str, sk: &str, body: &mut Value) -> Result<()> {
        let mut values = Vec::new();
        for (field, value) in fields_of(body) {
            if self.fields.contains(&field) && !value.is_null() && marked(value, SEALED).is_none() {
                *value = json!({ PLAIN: value.take() });
                values.push((field, value));
            }
        }
        self.seal(&mut [Doc { table, pk, sk, values }]).await
    }

    /// A fingerprint of each key, by its number: enough to see that two targets have the same keys, and nothing
    /// to find a key with.
    pub(crate) async fn fingerprints(&self) -> Result<BTreeMap<u32, String>> {
        use sha2::{Digest, Sha256};
        let mut out = BTreeMap::new();
        for n in 1..=self.current()? {
            let name = key_name(n);
            let key = parse_key(&self.platform.secret(&name).await?).map_err(|e| Error::internal(format!("secret `{name}`: {e}")))?;
            let hash = Sha256::new().chain_update(b"rondine key fingerprint 1").chain_update(key).finalize();
            out.insert(n, hash[..8].iter().map(|b| format!("{b:02x}")).collect());
        }
        Ok(out)
    }

    async fn seal_op(&self, op: &mut WriteOp) -> Result<()> {
        let WriteOp { table, pk, sk, kind, .. } = op;
        let mut docs = Vec::new();
        let doc = |values| Doc { table, pk, sk, values };
        match kind {
            WriteKind::Delete => {}
            WriteKind::Put(body) => docs.push(doc(fields_of(body))),
            WriteKind::Patch { patch, or_insert } => {
                docs.push(doc(patch.set.iter_mut().map(|(f, v)| (f.as_str(), v)).collect()));
                docs.extend(or_insert.as_mut().map(|b| doc(fields_of(b))));
            }
        }
        self.seal(&mut docs).await?;
        if let WriteKind::Put(body) | WriteKind::Patch { or_insert: Some(body), .. } = &op.kind {
            let size = serde_json::to_vec(body)?.len() + op.pk.len() + op.sk.len();
            if size > MAX_DOC_BYTES {
                return Err(Error::limit_exceeded(format!("{}: encrypted, the document is {size} bytes, the portable limit is {MAX_DOC_BYTES}", op.table)));
            }
        }
        Ok(())
    }
}

/// Values that go into one document.
struct Doc<'a> {
    table: &'a str,
    pk: &'a str,
    sk: &'a str,
    values: Vec<(&'a str, &'a mut Value)>,
}

fn fields_of(body: &mut Value) -> Vec<(&str, &mut Value)> {
    body.as_object_mut().into_iter().flatten().map(|(f, v)| (f.as_str(), v)).collect()
}

/// Where a value belongs, authenticated with it. The lengths keep two places from looking the same.
fn about(table: &str, pk: &str, sk: &str, field: &str) -> Vec<u8> {
    let mut out = b"rondine field 1".to_vec();
    for part in [table, pk, sk, field] {
        out.extend((part.len() as u64).to_le_bytes());
        out.extend(part.as_bytes());
    }
    out
}

#[async_trait::async_trait]
impl DocStore for Sealed {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        let mut doc = self.inner.get(table, pk, sk).await?;
        self.seal.open(table, &mut doc).await?;
        Ok(doc)
    }
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        let mut docs = self.inner.get_many(table, keys).await?;
        self.seal.open(table, docs.iter_mut().flatten()).await?;
        Ok(docs)
    }
    async fn write(&self, mut op: WriteOp) -> Result<Meta> {
        self.seal.seal_op(&mut op).await?;
        self.inner.write(op).await
    }
    async fn batch(&self, mut ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        for op in &mut ops {
            self.seal.seal_op(op).await?;
        }
        self.inner.batch(ops).await
    }
    async fn patch(&self, mut op: PatchOp) -> Result<StoredDoc> {
        let (table, pk, sk) = (op.table.clone(), op.pk.clone(), op.sk.clone());
        let values = op.set.iter_mut().map(|(f, v)| (f.as_str(), v)).collect();
        self.seal.seal(&mut [Doc { table: &table, pk: &pk, sk: &sk, values }]).await?;
        let mut doc = self.inner.patch(op).await?;
        self.seal.open(&table, [&mut doc]).await?;
        Ok(doc)
    }
    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let table = q.table.clone();
        let mut page = self.inner.query(q).await?;
        self.seal.open(&table, &mut page.items).await?;
        Ok(page)
    }
    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        self.inner.apply_replicated(w).await // as it is: every region has the same keys
    }
    async fn scan(&self, req: crate::store::ScanRequest) -> Result<crate::store::ScanPage> {
        self.inner.scan(req).await // as it is: an export has the ciphertext
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_have_one_format() {
        let text = key_text([7; 32]);
        assert_eq!((text.len(), parse_key(&format!(" {text}\n"))), (44, Ok([7; 32])));
        for bad in ["", "secret", &text[4..]] {
            let e = parse_key(bad).unwrap_err();
            assert!(bad.is_empty() || !e.contains(bad), "{e}");
        }
        assert_eq!((key_name(1).as_str(), key_name(2).as_str()), ("RONDINE_ENCRYPTION_KEY", "RONDINE_ENCRYPTION_KEY_2"));
    }

    #[test]
    fn places_never_look_the_same() {
        assert_ne!(about("t", "ab", "c", "f"), about("t", "a", "bc", "f"));
        assert_ne!(about("t", "a", "", "f"), about("t", "", "a", "f"));
    }

    #[test]
    fn only_a_table_gets_the_value() {
        let secret = Encrypted::new("hunter2".to_owned());
        assert_eq!(format!("{secret:?}"), "Encrypted(..)");
        assert!(serde_json::to_value(&secret).is_err());
        let (value, count) = to_table_value(&Some(secret));
        assert_eq!((value.unwrap(), count), (json!({ PLAIN: "hunter2" }), 1));
        assert!(serde_json::to_string(&Encrypted::new(1)).is_err(), "refused again afterwards");
        assert_eq!(serde_json::from_str::<Encrypted<String>>("\"x\"").unwrap().expose(), "x");
    }
}

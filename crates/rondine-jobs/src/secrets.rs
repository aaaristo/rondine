//! How secrets get from the app into a container, over files that others might read.
//!
//! The container makes a key pair when it starts and sends the public key with its first report. The app encrypts
//! every value for that key: X25519 with a new key pair for each value, SHA-256 of the shared secret and both public
//! keys, and ChaCha20-Poly1305, bound to the run and the name of the secret. The private key never leaves the
//! container's memory, so what lies in the bucket is of no use to anybody else.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rondine::{Error, Result};
use sha2::{Digest, Sha256};
use x25519_dalek::{PublicKey, StaticSecret};

const LABEL: &[u8] = b"rondine job secret v1";

/// The keys of a container.
pub(crate) struct Keys(StaticSecret);

fn cipher(secret: &StaticSecret, other: &PublicKey, sender: &PublicKey, receiver: &PublicKey) -> Result<ChaCha20Poly1305> {
    let shared = secret.diffie_hellman(other);
    // a public key that gives everybody the same result
    if !shared.was_contributory() {
        return Err(Error::invalid("a container sent a key that protects nothing"));
    }
    let key = Sha256::new().chain_update(LABEL).chain_update(shared.as_bytes()).chain_update(sender.as_bytes()).chain_update(receiver.as_bytes()).finalize();
    Ok(ChaCha20Poly1305::new(&key))
}

/// What a value belongs to. The run's name can't contain a line break.
fn about(run: &str, name: &str) -> Vec<u8> {
    format!("{run}\n{name}").into_bytes()
}

fn public(text: &str) -> Result<PublicKey> {
    let bytes: Option<[u8; 32]> = STANDARD.decode(text).ok().and_then(|b| b.try_into().ok());
    bytes.map(PublicKey::from).ok_or_else(|| Error::invalid("a container sent something that is no key"))
}

/// Encrypts a value for the container with this public key. `random` is used for nothing else.
pub(crate) fn seal(random: [u8; 32], container: &str, run: &str, name: &str, value: &str) -> Result<String> {
    let (own, container) = (StaticSecret::from(random), public(container)?);
    let sender = PublicKey::from(&own);
    // the key is new for every value, so the nonce can always be the same
    let sealed = cipher(&own, &container, &sender, &container)?
        .encrypt(&Nonce::default(), Payload { msg: value.as_bytes(), aad: &about(run, name) })
        .map_err(|_| Error::internal("encryption failed"))?;
    Ok(STANDARD.encode([sender.as_bytes().as_slice(), &sealed].concat()))
}

impl Keys {
    pub fn new(random: [u8; 32]) -> Self {
        Keys(StaticSecret::from(random))
    }

    pub fn public(&self) -> String {
        STANDARD.encode(PublicKey::from(&self.0).as_bytes())
    }

    pub fn open(&self, run: &str, name: &str, sealed: &str) -> Result<String> {
        let bad = || Error::internal(format!("the secret `{name}` can't be decrypted; it was changed, or meant for another container"));
        let bytes = STANDARD.decode(sealed).map_err(|_| bad())?;
        let (sender, sealed) = bytes.split_first_chunk::<32>().ok_or_else(bad)?;
        let sender = PublicKey::from(*sender);
        let plain = cipher(&self.0, &sender, &sender, &PublicKey::from(&self.0))
            .and_then(|c| c.decrypt(&Nonce::default(), Payload { msg: sealed, aad: &about(run, name) }).map_err(|_| bad()))
            .map_err(|_| bad())?;
        String::from_utf8(plain).map_err(|_| bad())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_container_can_read_it() {
        let keys = Keys::new([1; 32]);
        let sealed = seal([2; 32], &keys.public(), "login/a", "shop", "pa$$wörd").unwrap();
        assert_eq!(keys.open("login/a", "shop", &sealed).unwrap(), "pa$$wörd");
        assert_ne!(sealed, seal([3; 32], &keys.public(), "login/a", "shop", "pa$$wörd").unwrap());

        // another container, run or name
        assert!(Keys::new([4; 32]).open("login/a", "shop", &sealed).is_err());
        assert!(keys.open("login/b", "shop", &sealed).is_err() && keys.open("login/a", "mail", &sealed).is_err());
        // any changed byte
        let bytes = STANDARD.decode(&sealed).unwrap();
        for i in 0..bytes.len() {
            let mut changed = bytes.clone();
            changed[i] ^= 1;
            let e = keys.open("login/a", "shop", &STANDARD.encode(changed)).unwrap_err();
            assert!(!e.message().contains("pa$$"), "{e}");
        }
        assert!(keys.open("login/a", "shop", "").is_err() && keys.open("login/a", "shop", "%").is_err());
    }

    #[test]
    fn keys_that_protect_nothing() {
        for key in [[0u8; 32], { let mut one = [0; 32]; one[0] = 1; one }] {
            assert!(seal([2; 32], &STANDARD.encode(key), "r", "n", "v").is_err());
        }
        assert!(seal([2; 32], "short", "r", "n", "v").is_err());
    }

    /// RFC 7748, section 6.1: the library does what it says.
    #[test]
    fn a_known_key_pair() {
        let hex = |s: &str| -> [u8; 32] { std::array::from_fn(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()) };
        let keys = Keys::new(hex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a"));
        assert_eq!(keys.public(), STANDARD.encode(hex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a")));
    }
}

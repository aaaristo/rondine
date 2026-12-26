//! Test-only helpers: a throwaway RSA key generated at run time (never stored).

#![allow(dead_code)]

use rsa::pkcs8::EncodePrivateKey;
use rsa::traits::PublicKeyParts;
use std::sync::OnceLock;

pub struct TestKey {
    /// PKCS#8 DER private key.
    pub der: Vec<u8>,
    pub n: Vec<u8>,
    pub e: Vec<u8>,
}

pub fn test_key() -> &'static TestKey {
    static KEY: OnceLock<TestKey> = OnceLock::new();
    KEY.get_or_init(|| {
        let key = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048).expect("RSA key generation");
        TestKey {
            der: key.to_pkcs8_der().expect("PKCS#8").as_bytes().to_vec(),
            n: key.n().to_bytes_be(),
            e: key.e().to_bytes_be(),
        }
    })
}

//! # rondine-s3
//!
//! Files in Amazon S3, and in the many servers and services that speak its protocol. `rondine-aws` uses it, and so do
//! the targets that run on any provider. [`S3BlobStore`] is the storage of an app, [`Storage`] says how to reach one
//! outside AWS. With the feature `provision`, [`buckets`] changes the settings of buckets and [`check`](check::check)
//! finds out what a server can do.

mod blobs;
#[cfg(feature = "provision")]
pub mod buckets;
#[cfg(feature = "provision")]
pub mod check;

pub use blobs::{BucketNames, S3BlobStore};

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation};
use aws_sdk_s3::{Client, Config};
use aws_smithy_http_client::tls::{rustls_provider::CryptoMode, Provider, TlsContext, TrustStore};
use base64::Engine;

/// A storage outside AWS.
#[derive(Clone, PartialEq, Eq)]
pub struct Storage {
    /// Such as `https://s3.example.com`. Links to files start with it, so browsers have to reach it too.
    pub endpoint: String,
    /// What the server calls its region. Signatures contain it.
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    /// Whether the bucket is in the path (`https://s3.example.com/bucket`) and not in the host name, which needs a DNS entry and a
    /// certificate for every bucket.
    pub path_style: bool,
}

impl Storage {
    pub fn new(endpoint: impl Into<String>, region: impl Into<String>, access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Storage { endpoint: endpoint.into(), region: region.into(), access_key: access_key.into(), secret_key: secret_key.into(), path_style: true }
    }

    pub fn client(&self) -> Client {
        Client::from_conf(
            Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .endpoint_url(&self.endpoint)
                .region(Region::new(self.region.clone()))
                .credentials_provider(Credentials::new(&self.access_key, &self.secret_key, None, None, "rondine"))
                .force_path_style(self.path_style)
                // some servers refuse the SDK's own checksums, or answer with ones that don't match
                .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
                .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
                .http_client(aws_smithy_http_client::Builder::new().tls_provider(Provider::Rustls(CryptoMode::AwsLc)).tls_context(trusted()).build_https())
                .build(),
        )
    }
}

/// The public authorities, and one's own. The SDK would take those of the operating system, and the image of an app has none.
fn trusted() -> TlsContext {
    let pem = |der: &[u8]| format!("-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n", base64::engine::general_purpose::STANDARD.encode(der));
    let all: String = webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().map(|c| pem(c)).chain(rondine_fetch::authority()).collect();
    TlsContext::builder().with_trust_store(TrustStore::empty().with_pem_certificate(all)).build().expect("the trust store is complete")
}

/// Without the secret key.
impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Storage({} in {})", self.endpoint, self.region)
    }
}

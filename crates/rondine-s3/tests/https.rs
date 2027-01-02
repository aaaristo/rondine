//! In a file of its own, because it changes variables of the whole process.

use rondine_s3::Storage;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::{rustls, TlsAcceptor};

#[tokio::test]
async fn storages_with_a_certificate() {
    // as in the image of an app
    std::env::set_var("SSL_CERT_FILE", "/nowhere");
    std::env::set_var("SSL_CERT_DIR", "/nowhere");
    let made = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let key = rustls::pki_types::PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap().with_no_client_auth().with_single_cert(vec![made.cert.der().clone()], key).unwrap();
    let (tls, listener) = (TlsAcceptor::from(Arc::new(config)), tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let tls = tls.clone();
            tokio::spawn(async move {
                let mut s = tls.accept(s).await.ok()?;
                let _ = s.read(&mut [0; 8192]).await.ok()?;
                s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.ok()?;
                s.shutdown().await.ok()
            });
        }
    });
    let ask = async || Storage::new(format!("https://localhost:{port}"), "here", "a", "b").client().head_bucket().bucket("b").send().await;
    let e = format!("{:?}", ask().await.unwrap_err());
    assert!(e.contains("UnknownIssuer"), "{e}");
    rondine_fetch::trust(&made.cert.pem()).unwrap();
    ask().await.unwrap();
}

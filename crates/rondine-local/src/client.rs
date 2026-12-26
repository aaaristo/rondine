//! A minimal HTTP/1 client for talking to peer regions on the local network.

use bytes::Bytes;
use rondine::http::{Method, StatusCode};
use rondine::{Error, Result};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::net::TcpStream;

pub async fn request(method: Method, url: &str, headers: &[(&str, String)], body: Bytes) -> Result<(StatusCode, Bytes)> {
    let fut = async {
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| Error::invalid(format!("peer URL `{url}` must start with http://")))?;
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, "/"),
        };
        let unavailable = |e: &dyn std::fmt::Display| Error::unavailable(format!("{url}: {e}"));
        let stream = TcpStream::connect(authority).await.map_err(|e| unavailable(&e))?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| unavailable(&e))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut req = hyper::Request::builder().method(method).uri(path).header("host", authority);
        for (k, v) in headers {
            req = req.header(*k, v.as_str());
        }
        let req = req.body(Full::new(body)).map_err(|e| Error::internal(e.to_string()))?;
        let res = sender.send_request(req).await.map_err(|e| unavailable(&e))?;
        let status = res.status();
        let bytes = res.into_body().collect().await.map_err(|e| unavailable(&e))?.to_bytes();
        Ok((status, bytes))
    };
    tokio::time::timeout(Duration::from_secs(10), fut)
        .await
        .map_err(|_| Error::unavailable(format!("{url}: timed out")))?
}

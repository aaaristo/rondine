//! A fake of Cloudflare's API.

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Gives method, path, query and body of every request to `answer`, which returns the status and the `result`. Returns the address.
pub(crate) async fn serve(mut answer: impl FnMut(&str, &str, &str, &str) -> (u16, Value) + Send + 'static) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut got = String::new();
            let mut buf = [0u8; 8192];
            loop {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                got.push_str(&String::from_utf8_lossy(&buf[..n]));
                let whole = got.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                    let length = head.to_ascii_lowercase().lines().find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok()).unwrap_or(0usize);
                    body.len() >= length
                });
                if whole || n == 0 {
                    break;
                }
            }
            let (head, body) = got.split_once("\r\n\r\n").unwrap_or((&got, ""));
            let mut first = head.split(' ');
            let (method, at) = (first.next().unwrap_or_default(), first.next().unwrap_or_default());
            let (path, query) = at.split_once('?').unwrap_or((at, ""));
            let (status, result) = answer(method, path, query, body);
            let body = json!({ "success": status == 200, "result": result }).to_string();
            let _ = socket.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
        }
    });
    base
}

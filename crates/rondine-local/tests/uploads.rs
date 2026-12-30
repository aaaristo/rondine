//! Uploads in parts through the local HTTP server, as a client does them.

use rondine::prelude::*;
use rondine::{ErrorKind, PresignedRequest};
use rondine_local::LocalRuntime;
use std::time::Duration;

#[derive(Bucket)]
#[bucket(name = "videos")]
struct Videos;

async fn send(link: &PresignedRequest, url: &str, bytes: Vec<u8>) -> u16 {
    let (host, path) = url.strip_prefix("http://").unwrap().split_once('/').unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(host).await.unwrap();
    let head = format!("{} /{path} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n", link.method, bytes.len());
    s.write_all(head.as_bytes()).await.unwrap();
    let _ = s.write_all(&bytes).await; // a refused request may be closed before its end
    let mut answer = Vec::new();
    let _ = s.read_to_end(&mut answer).await;
    String::from_utf8_lossy(&answer).split(' ').nth(1).unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn parts_through_links() {
    let rt = LocalRuntime::builder(App::new("videos").bucket::<Videos>()).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let videos = rt.ctx().bucket::<Videos>();
    // a part is larger than the 6 MB that a request to the app can have
    let part = 8 * 1024 * 1024;
    let upload = videos.upload("a b.mov").size(part + 3).part_size(part).start().await.unwrap();
    let link = upload.presign_part(1, Duration::from_secs(60)).await.unwrap();
    assert_eq!(send(&link, &link.url.replace("part=1", "part=2"), b"abc".to_vec()).await, 403, "the link is for part 1");
    let whole: String = link.url.split('&').filter(|p| !p.starts_with("upload=") && !p.starts_with("part=")).collect::<Vec<_>>().join("&");
    assert_eq!(send(&link, &whole, b"abc".to_vec()).await, 403, "and not for the file");
    assert_eq!(send(&link, &link.url, vec![1; part as usize]).await, 200);
    let last = upload.presign_part(2, Duration::from_secs(60)).await.unwrap();
    assert_eq!(send(&last, &last.url, b"ab".to_vec()).await, 200);
    let e = upload.complete().await.unwrap_err();
    assert!(e.kind() == ErrorKind::Invalid && e.message().contains("part 2 has the wrong size"), "{e:?}");
    assert_eq!(send(&last, &last.url, b"abc".to_vec()).await, 200);
    let video = upload.complete().await.unwrap();
    assert_eq!(videos.head(&video).await.unwrap().unwrap().size, part + 3);
    assert_eq!(send(&last, &last.url, b"abc".to_vec()).await, 404, "the upload is over");
}

#[tokio::test]
async fn unfinished_uploads_expire() {
    let rt = LocalRuntime::builder(App::new("videos").bucket::<Videos>()).manual_clock(rondine::Timestamp::from_millis(1_800_000_000_000)).build().unwrap();
    let videos = rt.ctx().bucket::<Videos>();
    let old = videos.upload("old").start().await.unwrap();
    old.put_part(1, "x").await.unwrap();
    rt.advance(Duration::from_secs(8 * 24 * 3600));
    videos.upload("new").start().await.unwrap();
    assert_eq!(old.parts().await.unwrap_err().kind(), ErrorKind::NotFound);
}

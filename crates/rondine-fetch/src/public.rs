//! Refuses names that lead to addresses which aren't public. The client connects to exactly the addresses that were
//! checked here, so a name can't have another one a moment later.

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use rondine::public_address::{is_public, NOT_PUBLIC};
use rondine::Error;
use std::net::SocketAddr;

#[derive(Debug)]
struct NotPublic;
impl std::fmt::Display for NotPublic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(NOT_PUBLIC)
    }
}
impl std::error::Error for NotPublic {}

/// One wrong address is enough to refuse all: the others are only there to get past a check.
fn checked(all: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, NotPublic> {
    if all.iter().all(|a| is_public(a.ip())) { Ok(all) } else { Err(NotPublic) }
}

pub(crate) struct Resolver;

impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let all = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            Ok(Box::new(checked(all)?.into_iter()) as Addrs)
        })
    }
}

/// The error for the app, if the resolver refused the name.
pub(crate) fn refused(e: &reqwest::Error) -> Option<Error> {
    let mut next = std::error::Error::source(e);
    while let Some(cause) = next {
        if cause.is::<NotPublic>() {
            return Some(Error::invalid(NOT_PUBLIC));
        }
        next = cause.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::ErrorKind;

    #[test]
    fn one_private_address_is_enough() {
        let at = |ip: &str| SocketAddr::new(ip.parse().unwrap(), 0);
        assert_eq!(checked(vec![at("1.1.1.1"), at("2606:4700::1111")]).unwrap().len(), 2);
        assert!(checked(vec![at("1.1.1.1"), at("10.0.0.1")]).is_err());
        assert!(checked(vec![at("::ffff:169.254.169.254")]).is_err());
    }

    /// `localhost` stands for any name that leads to a private address: here it gets past the check of the name,
    /// which is a request of its own. Something listens there, so without the resolver it would be reached.
    #[tokio::test]
    async fn a_name_is_checked_after_it_is_resolved() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://localhost:{}/", listener.local_addr().unwrap().port());
        let e = crate::client_of(crate::Kind::PublicOnly).get(&url).send().await.unwrap_err();
        let e = refused(&e).unwrap_or_else(|| panic!("another error: {e:?}"));
        assert_eq!((e.kind(), e.message()), (ErrorKind::Invalid, NOT_PUBLIC));
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept()).await;
        assert!(waiting.is_err(), "nothing may connect");
        // the other clients do reach it
        let (_, seen) = tokio::join!(crate::client(false).get(&url).timeout(std::time::Duration::from_millis(500)).send(), tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept()));
        seen.unwrap().unwrap();
    }
}

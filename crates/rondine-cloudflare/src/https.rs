//! Cloudflare hands requests without TLS to the Worker, unless the zone is set up otherwise. The other clouds don't.

/// Where to send a visitor who came without TLS. Local addresses have none.
pub(crate) fn redirect(url: &str) -> Option<String> {
    let rest = url.strip_prefix("http://")?;
    let host = rest.split(['/', '?', '#']).next()?;
    let name = host.split(':').next()?;
    let local = host.starts_with('[') || name == "localhost" || name.ends_with(".localhost") || name.parse::<std::net::Ipv4Addr>().is_ok();
    (!local).then(|| format!("https://{name}{}", &rest[host.len()..]))
}

#[cfg(test)]
mod tests {
    use super::redirect;

    #[test]
    fn only_visitors_from_outside() {
        assert_eq!(redirect("http://app.example.com/a?b=http://c").as_deref(), Some("https://app.example.com/a?b=http://c"));
        assert_eq!(redirect("http://app.example.com:80/").as_deref(), Some("https://app.example.com/"));
        for stays in ["https://app.example.com/", "http://localhost:8787/a", "http://a.localhost/", "http://127.0.0.1:8787/", "http://[::1]:8787/"] {
            assert_eq!(redirect(stays), None, "{stays}");
        }
    }
}

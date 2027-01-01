//! Which addresses are on the public internet: for requests to an address that a user entered, which must not
//! lead into the cloud's own network. See [`Fetch::public_only`](crate::fetch::Fetch::public_only).

use crate::error::{Error, Result};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// What every refusal says. It doesn't repeat the address.
pub const NOT_PUBLIC: &str = "the address is not on the public internet";

/// What an adapter adds to the reason why such an address can't be reached, if the system has a proxy.
pub const PROXY_IGNORED: &str = "a proxy is set up, and ignored for addresses that users add, because it would resolve the name itself and nobody could check where that leads";

/// Names that only mean something in a private network, or on this computer.
const PRIVATE_NAMES: [&str; 9] = ["localhost", "localdomain", "local", "internal", "intranet", "lan", "home", "corp", "arpa"];

/// Whether an IP address can belong to anybody on the internet. Everything with a special meaning is refused, and
/// addresses that wrap another one are as public as that one.
pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => is_public_v6(ip),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let special = match ip.octets() {
        // this network, private, loopback, multicast, reserved and broadcast
        [0 | 10 | 127 | 224..=255, ..] => true,
        // carriers and cloud services
        [100, 64..=127, ..] => true,
        // link-local: the services that hand out credentials
        [169, 254, ..] => true,
        [172, 16..=31, ..] | [192, 168, ..] => true,
        // protocol assignments, documentation, old 6to4 relays
        [192, 0, 0 | 2, _] | [198, 51, 100, _] | [203, 0, 113, _] | [192, 88, 99, _] => true,
        // measurements
        [198, 18 | 19, ..] => true,
        // looks public, but is Azure's own service inside of every network there
        [168, 63, 129, 16] => true,
        _ => false,
    };
    !special
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    let wrapped = || is_public_v4(Ipv4Addr::from((u32::from(s[6]) << 16) | u32::from(s[7])));
    match s {
        // ::ffff:10.0.0.1
        [0, 0, 0, 0, 0, 0xffff, ..] => wrapped(),
        // NAT64, which networks without IPv4 use for everything
        [0x64, 0xff9b, 0, 0, 0, 0, ..] => wrapped(),
        // Teredo, benchmarks, ORCHID and others; documentation; 6to4, which wraps an IPv4 address too
        [0x2001, 0..=0x1ff, ..] | [0x2001, 0xdb8, ..] | [0x2002, ..] | [0x3fff, 0..=0xfff, ..] => false,
        // all that has been given out so far
        [first, ..] => first & 0xe000 == 0x2000,
    }
}

/// Checks an address as far as that is possible without resolving its name. Only one way to write each host is
/// accepted, because HTTP clients also understand others, such as `0x7f.1` for `127.0.0.1`.
pub fn check_url(url: &str) -> Result<()> {
    let wrong = |why: &str| Err(Error::invalid(format!("the address {why}")));
    let Some(rest) = url.strip_prefix("https://") else { return wrong("must start with https://") };
    if url.contains(|c: char| c.is_whitespace() || c.is_control() || c == '\\' || c == '#') {
        return wrong("contains a character that isn't allowed");
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    if authority.contains('@') {
        return wrong("can't contain credentials");
    }
    let not_public = || Err(Error::invalid(NOT_PUBLIC));
    let (host, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let Some((ip, port)) = rest.split_once(']') else { return wrong("has no valid host") };
            let Ok(ip) = ip.parse::<Ipv6Addr>() else { return wrong("has no valid host") };
            if !is_public_v6(ip) {
                return not_public();
            }
            ("", port)
        }
        None => authority.split_at(authority.find(':').unwrap_or(authority.len())),
    };
    if !port.is_empty() && !port.strip_prefix(':').is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|p| p > 0)) {
        return wrong("has no valid port");
    }
    if authority.starts_with('[') {
        return Ok(());
    }
    let name = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    let labels: Vec<&str> = name.split('.').collect();
    let plain = |l: &&str| !l.is_empty() && l.len() <= 63 && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if name.len() > 253 || !labels.iter().all(plain) {
        return wrong("has no valid host; write an international name in its `xn--` form");
    }
    let last = labels[labels.len() - 1];
    if last.starts_with(|c: char| c.is_ascii_digit()) {
        // no domain ends like this, so it is an IP address, in the usual form or another one
        return match name.parse::<Ipv4Addr>() {
            Ok(ip) if is_public_v4(ip) => Ok(()),
            Ok(_) => not_public(),
            Err(_) => wrong("has no valid host"),
        };
    }
    if labels.len() < 2 || PRIVATE_NAMES.contains(&last) {
        return not_public();
    }
    Ok(())
}

/// Whether an address leads to this computer, by one of its usual names: `http://localhost:9000/mcp`. For
/// [`Platform::allows_localhost`](crate::Platform::allows_localhost).
pub fn is_localhost(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://").or_else(|| url.strip_prefix("https://")) else { return false };
    if url.contains(|c: char| c.is_whitespace() || c.is_control() || c == '\\' || c == '#') {
        return false;
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    ["localhost", "127.0.0.1", "[::1]"].iter().filter_map(|host| authority.strip_prefix(host)).any(|port| {
        port.is_empty() || port.strip_prefix(':').is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|p| p > 0))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn special_addresses_are_not_public() {
        for ok in ["1.1.1.1", "8.8.8.8", "100.63.0.1", "100.128.0.1", "172.15.0.1", "172.32.0.1", "192.0.1.1", "168.63.129.17", "2606:4700::1111", "2001:4860:4860::8888", "::ffff:8.8.8.8", "64:ff9b::808:808"] {
            assert!(is_public(ok.parse().unwrap()), "{ok}");
        }
        for special in [
            "0.0.0.0", "10.0.0.1", "100.64.0.1", "100.100.100.200", "127.0.0.1", "127.9.9.9", "169.254.169.254", "169.254.170.2", "172.16.0.1", "172.31.255.255", "192.168.1.1", "192.0.0.192", "192.0.2.1",
            "198.18.0.1", "198.51.100.1", "203.0.113.1", "224.0.0.1", "240.0.0.1", "255.255.255.255", "168.63.129.16", "::", "::1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::127.0.0.1", "64:ff9b::a00:1",
            "64:ff9b:1::1", "fe80::1", "fc00::1", "fd00:ec2::254", "ff02::1", "fec0::1", "2001::1", "2001:db8::1", "2002:7f00:1::", "3fff::1", "100::1",
        ] {
            assert!(!is_public(special.parse().unwrap()), "{special}");
        }
    }

    #[test]
    fn this_computer() {
        for ok in ["http://localhost:9000/mcp", "http://127.0.0.1", "https://[::1]:1/x?y"] {
            assert!(is_localhost(ok), "{ok}");
        }
        for no in [
            "http://localhost.evil.example/", "http://localhost@evil.example/", "http://127.0.0.1.evil.example", "http://localhost:x", "http://localhost:80@evil.example/", "http://localhost:0", "http://127.0.0.2/",
            "http://LOCALHOST/", "ftp://localhost/", "http://localhost\\@evil.example", "http://localhost#@evil.example", "http://10.0.0.1/", "localhost", "",
        ] {
            assert!(!is_localhost(no), "{no}");
        }
    }

    #[test]
    fn urls() {
        for ok in ["https://a.example/mcp", "https://A.example.:8443/x?y=1", "https://xn--bcher-kva.example", "https://1.1.1.1/", "https://[2606:4700::1111]:443/", "https://1.a.example", "https://my_app.a.example"] {
            check_url(ok).unwrap_or_else(|e| panic!("{ok}: {e}"));
        }
        for private in ["https://localhost/", "https://x.localhost", "https://intranet/", "https://metadata.google.internal/", "https://db.local.", "https://10.0.0.1/", "https://169.254.169.254", "https://127.0.0.1:443", "https://[::1]/", "https://[::ffff:7f00:1]/"] {
            assert_eq!(check_url(private).unwrap_err().message(), NOT_PUBLIC, "{private}");
        }
        for wrong in [
            "", "http://a.example", "HTTPS://a.example", "ftp://a.example", "https://", "https:///x", "https://?x", "https://u:p@a.example", "https://a.example@10.0.0.1", "https://a.example#x", "https://a.example\\@b.example",
            "https://a b.example", "https://\ta.example", "https://2130706433/", "https://0x7f.1/", "https://0x7f000001", "https://127.1/", "https://0177.0.0.1", "https://127.0.0.1.", "https://1.1.1.1.1", "https://a..example",
            "https://.example", "https://１２７.0.0.1/", "https://%31%32%37.0.0.1/", "https://bücher.example", "https://a.example:", "https://a.example:0", "https://a.example:99999", "https://a.example:+80", "https://[::1", "https://[fe80::1%25eth0]/", "https://[1.1.1.1]/",
        ] {
            assert!(check_url(wrong).is_err(), "{wrong}");
        }
    }
}

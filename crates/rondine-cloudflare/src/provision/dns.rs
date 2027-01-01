//! A small DNS client that asks the name servers of a zone itself. The computer's resolver remembers for up to 30
//! minutes that a name doesn't exist, so a record that was just added would still look missing.
//!
//! Answers come from strangers: their size is limited, and every text has only printable ASCII characters.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{timeout, timeout_at, Instant};

/// The longest answer over TCP.
const MAX_ANSWER: usize = 16 * 1024;
/// How long one name server has for its answer, before the next one is asked.
const PATIENCE: Duration = Duration::from_millis(800);
/// Of how many name servers of a zone one is asked after the other.
const SERVERS: usize = 3;
/// How many delegations and aliases a name can have.
const MAX_HOPS: usize = 12;
/// How often finding a name server can need another one that has to be found first.
const MAX_DEPTH: u8 = 3;
/// Some of the [root servers](https://www.iana.org/domains/root/servers): c, f, k and l.
const ROOTS: [[u8; 4]; 4] = [[192, 33, 4, 12], [192, 5, 5, 241], [193, 0, 14, 129], [199, 7, 83, 42]];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    A = 1,
    Ns = 2,
    Cname = 5,
    Mx = 15,
    Txt = 16,
}

/// What a record says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Data {
    A(Ipv4Addr),
    /// Where an alias leads.
    Cname(String),
    Ns(String),
    Mx(u16, String),
    /// Its strings in one text.
    Txt(String),
    /// Anything else.
    Other,
}

/// The records in one part of an answer, with their names.
type Records = Vec<(String, Data)>;

#[derive(Debug)]
struct Answer {
    /// The server speaks for the zone, and doesn't only repeat what it heard.
    authoritative: bool,
    truncated: bool,
    /// 0 is fine, 3 means that the name doesn't exist.
    code: u8,
    records: Records,
    /// The part "authority": where a zone is delegated to.
    authority: Records,
    /// The addresses of these name servers, often.
    additional: Records,
}

// --------------------------------------------------------------- messages

/// One question of class IN. It doesn't ask the server to ask others.
fn question(id: [u8; 2], name: &str, kind: Kind) -> Option<Vec<u8>> {
    let mut out = vec![id[0], id[1], 0, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    for label in name.split('.') {
        let length = u8::try_from(label.len()).ok().filter(|n| (1..=63).contains(n))?;
        out.push(length);
        out.extend(label.as_bytes());
    }
    out.extend([0, 0, kind as u8, 0, 1]);
    (out.len() <= 12 + 255 + 4).then_some(out)
}

/// Only what a terminal can show as it is.
fn printable(bytes: &[u8]) -> String {
    bytes.iter().map(|b| if (0x20..0x7f).contains(b) { *b as char } else { '?' }).collect()
}

fn number(msg: &[u8], at: usize) -> Option<usize> {
    Some(usize::from(*msg.get(at)?) << 8 | usize::from(*msg.get(at + 1)?))
}

/// The name at `at` in lower case, and where it ends. Its end can be written somewhere before it.
fn name_at(msg: &[u8], mut at: usize) -> Option<(String, usize)> {
    let (mut name, mut end) = (String::new(), None);
    loop {
        match usize::from(*msg.get(at)?) {
            0 => return Some((name, end.unwrap_or(at + 1))),
            length @ 1..=63 => {
                let label = msg.get(at + 1..at + 1 + length)?;
                if !name.is_empty() {
                    name.push('.');
                }
                name.push_str(&printable(label).replace('.', "?").to_ascii_lowercase());
                // this also ends a name that leads back to itself
                if name.len() > 253 {
                    return None;
                }
                at += 1 + length;
            }
            high @ 192.. => {
                end.get_or_insert(at + 2);
                let to = (high & 63) << 8 | usize::from(*msg.get(at + 1)?);
                if to >= at {
                    return None;
                }
                at = to;
            }
            _ => return None,
        }
    }
}

fn data(msg: &[u8], kind: usize, at: usize, length: usize) -> Option<Data> {
    let raw = msg.get(at..at + length)?;
    Some(match kind {
        1 => Data::A(<[u8; 4]>::try_from(raw).ok()?.into()),
        2 => Data::Ns(name_at(msg, at)?.0),
        5 => Data::Cname(name_at(msg, at)?.0),
        15 => Data::Mx(number(raw, 0)? as u16, name_at(msg, at + 2)?.0),
        16 => {
            let (mut text, mut rest) = (Vec::new(), raw);
            while let Some((n, more)) = rest.split_first() {
                let (string, after) = more.split_at_checked(usize::from(*n))?;
                text.extend(string);
                rest = after;
            }
            Data::Txt(printable(&text))
        }
        _ => Data::Other,
    })
}

fn records(msg: &[u8], count: usize, at: &mut usize) -> Option<Records> {
    let mut out = Vec::new();
    for _ in 0..count {
        let (name, end) = name_at(msg, *at)?;
        let (kind, class, length) = (number(msg, end)?, number(msg, end + 2)?, number(msg, end + 8)?);
        let data = data(msg, kind, end + 10, length)?;
        if class == 1 {
            out.push((name, data));
        }
        *at = end + 10 + length;
    }
    Some(out)
}

/// `None` if it isn't an answer to this question.
fn answer(msg: &[u8], question: &[u8]) -> Option<Answer> {
    let head = msg.get(..12)?;
    let end = question.len();
    let same = head[..2] == question[..2] && head[2] & 0x80 != 0 && msg.get(12..end)?.eq_ignore_ascii_case(&question[12..]);
    if !same || number(msg, 4)? != 1 {
        return None;
    }
    let (authoritative, truncated, code) = (head[2] & 4 != 0, head[2] & 2 != 0, head[3] & 15);
    if truncated {
        return Some(Answer { authoritative, truncated, code, records: Vec::new(), authority: Vec::new(), additional: Vec::new() });
    }
    let mut at = end;
    let records_ = records(msg, number(msg, 6)?, &mut at)?;
    let authority = records(msg, number(msg, 8)?, &mut at)?;
    let additional = records(msg, number(msg, 10)?, &mut at)?;
    Some(Answer { authoritative, truncated, code, records: records_, authority, additional })
}

// -------------------------------------------------------------- one server

/// Asks one name server by UDP, and by TCP if the answer is too long for that.
async fn ask(server: SocketAddr, name: &str, kind: Kind, patience: Duration) -> Option<Answer> {
    // hard to guess for whoever wants to answer in the server's place
    let id = (RandomState::new().build_hasher().finish() as u16).to_be_bytes();
    let question = question(id, name, kind)?;
    let any: SocketAddr = if server.is_ipv4() { ([0, 0, 0, 0], 0).into() } else { ([0u16; 8], 0).into() };
    let by_udp = async {
        let socket = tokio::net::UdpSocket::bind(any).await.ok()?;
        socket.connect(server).await.ok()?;
        socket.send(&question).await.ok()?;
        let mut buf = [0; 4096];
        loop {
            let n = socket.recv(&mut buf).await.ok()?;
            if let Some(a) = answer(&buf[..n], &question) {
                return Some(a);
            }
        }
    };
    let heard = timeout(patience, by_udp).await.ok()??;
    if !heard.truncated {
        return Some(heard);
    }
    let by_tcp = async {
        let mut stream = tokio::net::TcpStream::connect(server).await.ok()?;
        let mut all = (question.len() as u16).to_be_bytes().to_vec();
        all.extend(&question);
        stream.write_all(&all).await.ok()?;
        let length = usize::from(stream.read_u16().await.ok()?);
        if length > MAX_ANSWER {
            return None;
        }
        let mut buf = vec![0; length];
        stream.read_exact(&mut buf).await.ok()?;
        answer(&buf, &question).filter(|a| !a.truncated)
    };
    timeout(patience * 2, by_tcp).await.ok()?
}

/// Asks one name server whether `domain` has an address. `None` without an answer.
pub(super) async fn knows(server: SocketAddr, domain: &str) -> Option<bool> {
    for _ in 0..2 {
        if let Some(a) = ask(server, domain, Kind::A, Duration::from_secs(3)).await {
            return Some(!a.records.is_empty());
        }
    }
    None
}

// --------------------------------------------------------------- all zones

/// Finds the name servers of a name, from the root down, and asks them. Everything together has one time limit.
pub struct Dns {
    until: Instant,
    /// The servers of each zone that was found.
    zones: Mutex<HashMap<String, Vec<SocketAddr>>>,
}

struct Found {
    exists: bool,
    records: Vec<Data>,
}

fn is_in(name: &str, zone: &str) -> bool {
    zone.is_empty() || name == zone || name.strip_suffix(zone).is_some_and(|n| n.ends_with('.'))
}

impl Dns {
    pub fn new(limit: Duration) -> Self {
        Self::starting_at("", ROOTS.map(|ip| (ip, 53).into()).to_vec(), limit)
    }

    /// Starts at the servers of this zone instead of the root. Servers of zones below it have the same port.
    pub fn starting_at(zone: &str, servers: Vec<SocketAddr>, limit: Duration) -> Self {
        Dns { until: Instant::now() + limit, zones: Mutex::new(HashMap::from([(zone.to_owned(), servers)])) }
    }

    /// The records of this type at `name`, also where an alias leads to; none if there is nothing. An error says why
    /// nobody could tell.
    pub async fn records(&self, name: &str, kind: Kind) -> Result<Vec<Data>, String> {
        let found = self.look_up(name, kind).await?;
        Ok(found.records)
    }

    async fn look_up(&self, name: &str, kind: Kind) -> Result<Found, String> {
        let found = timeout_at(self.until, self.follow(name.trim_end_matches('.').to_ascii_lowercase(), kind, 0)).await;
        found.unwrap_or_else(|_| Err("the name servers took too long to answer".to_owned()))
    }

    /// The closest zone that contains `name`, and whether `name` itself exists. A zone without a dot, such as `com`,
    /// means that nobody has the domain.
    pub async fn zone(&self, name: &str) -> Result<(String, bool), String> {
        let found = self.look_up(name, Kind::Ns).await?;
        Ok((self.closest(name).0, found.exists))
    }

    fn closest(&self, name: &str) -> (String, Vec<SocketAddr>) {
        let zones = self.zones.lock().unwrap_or_else(|e| e.into_inner());
        let best = zones.iter().filter(|(z, _)| is_in(name, z)).max_by_key(|(z, _)| z.len());
        best.map(|(z, s)| (z.clone(), s.clone())).unwrap_or_default()
    }

    /// `depth` grows when this is about a name server that another question needs.
    fn follow<'a>(&'a self, mut name: String, kind: Kind, depth: u8) -> Pin<Box<dyn Future<Output = Result<Found, String>> + Send + 'a>> {
        Box::pin(async move {
            for _ in 0..MAX_HOPS {
                let (zone, servers) = self.closest(&name);
                let (port, a) = self.ask_any(&zone, &servers, &name, kind).await?;
                if let Some((below, hosts)) = delegated(&a, &name, &zone) {
                    let servers = self.addresses(&hosts, &zone, &a.additional, port, depth).await;
                    if servers.is_empty() {
                        return Err(format!("the name servers of {below} can't be found"));
                    }
                    self.zones.lock().unwrap_or_else(|e| e.into_inner()).insert(below, servers);
                    continue;
                }
                let exists = a.code == 0;
                let here: Vec<Data> = a.records.into_iter().filter(|(n, _)| *n == name).map(|(_, d)| d).collect();
                let alias = here.iter().find_map(|d| match d {
                    Data::Cname(to) if kind != Kind::Cname => Some(to.clone()),
                    _ => None,
                });
                match alias {
                    Some(to) => name = to,
                    None => return Ok(Found { exists, records: here }),
                }
            }
            Err("there are too many aliases or delegations".to_owned())
        })
    }

    /// One address of each of the first servers. `zone` sent them, and can only speak for names of its own. The
    /// computer's resolver isn't asked: waiting for it can't be stopped.
    async fn addresses(&self, hosts: &[String], zone: &str, sent: &Records, port: u16, depth: u8) -> Vec<SocketAddr> {
        let address = |d: &Data| if let Data::A(ip) = d { Some(SocketAddr::from((*ip, port))) } else { None };
        let known = hosts.iter().filter(|h| is_in(h, zone)).filter_map(|h| sent.iter().filter(|(n, _)| n == h).find_map(|(_, d)| address(d)));
        let mut out: Vec<SocketAddr> = known.take(SERVERS).collect();
        if out.is_empty() && depth < MAX_DEPTH {
            for host in hosts.iter().take(SERVERS) {
                if let Ok(found) = self.follow(host.clone(), Kind::A, depth + 1).await {
                    out.extend(found.records.iter().find_map(address));
                }
            }
        }
        out
    }

    /// The first useful answer of a zone's servers, and the port it came from.
    async fn ask_any(&self, zone: &str, servers: &[SocketAddr], name: &str, kind: Kind) -> Result<(u16, Answer), String> {
        let of = if zone.is_empty() { "the root name servers".to_owned() } else { format!("the name servers of {zone}") };
        let mut why = format!("{of} don't answer; this network may block DNS, which is port 53");
        for server in servers.iter().take(SERVERS) {
            let Some(a) = ask(*server, name, kind, PATIENCE).await else { continue };
            if delegated(&a, name, zone).is_some() || (a.authoritative && matches!(a.code, 0 | 3)) {
                return Ok((server.port(), a));
            }
            // such as the "doesn't exist" of a network that answers every question itself
            why = match a.code {
                0 | 3 => format!("something in this network answers in place of {of}"),
                code => format!("{of} answer with error {code}"),
            };
        }
        Err(why)
    }
}

/// The zone below `zone` that the answer refers to, and its name servers.
fn delegated(a: &Answer, name: &str, zone: &str) -> Option<(String, Vec<String>)> {
    if a.authoritative || a.code != 0 || !a.records.is_empty() {
        return None;
    }
    let below = a.authority.iter().find(|(n, d)| matches!(d, Data::Ns(_)) && n.len() > zone.len() && is_in(name, n) && is_in(n, zone))?.0.clone();
    let hosts = a.authority.iter().filter(|(n, _)| *n == below).filter_map(|(_, d)| match d {
        Data::Ns(host) => Some(host.clone()),
        _ => None,
    });
    let hosts = hosts.collect();
    Some((below, hosts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn asks_a_name_server() {
        for (answers, want) in [(0u8, Some(false)), (2, Some(true))] {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let at = server.local_addr().unwrap();
            tokio::spawn(async move {
                let mut buf = [0; 512];
                let (n, from) = server.recv_from(&mut buf).await.unwrap();
                assert_eq!(&buf[12..n], b"\x03app\x07example\x03com\0\0\x01\0\x01");
                (buf[2], buf[7]) = (0x84, answers);
                let mut all = buf[..n].to_vec();
                for _ in 0..answers {
                    all.extend(b"\xc0\x0c\0\x01\0\x01\0\0\0\x3c\0\x04\xc0\0\x02\x01");
                }
                // somebody else's answer is not ours
                let other = [&[all[0] ^ 1], &all[1..]].concat();
                server.send_to(&other, from).await.unwrap();
                server.send_to(&all, from).await.unwrap();
            });
            assert_eq!(knows(at, "app.example.com").await, want);
        }
    }

    fn reply(question: &[u8], records: &[u8], count: u8) -> Vec<u8> {
        let mut msg = [question, records].concat();
        (msg[2], msg[7]) = (0x84, count);
        msg
    }

    #[test]
    fn reads_records() {
        let q = question([1, 2], "example.com", Kind::Txt).unwrap();
        let txt = b"\xc0\x0c\0\x10\0\x01\0\0\0\0\0\x09\x03v=s\x04p\x1b\xff1";
        let mx = b"\xc0\x0c\0\x0f\0\x01\0\0\0\0\0\x07\0\x0a\x02mX\xc0\x0c";
        let a = answer(&reply(&q, &[&txt[..], &mx[..]].concat(), 2), &q).unwrap();
        // several strings are one text, without what would change the terminal
        assert_eq!(a.records, [("example.com".into(), Data::Txt("v=sp??1".into())), ("example.com".into(), Data::Mx(10, "mx.example.com".into()))]);
        let other = question([1, 2], "example.org", Kind::Txt).unwrap();
        assert!(answer(&reply(&q, b"", 0), &other).is_none() && answer(&q, &q).is_none());
    }

    #[test]
    fn a_broken_answer_is_none() {
        let q = question([1, 2], "example.com", Kind::Txt).unwrap();
        let bad: [&[u8]; 6] = [
            b"", b"\xc0\x0c\0\x10",
            // longer than the message, and a string longer than its record
            b"\xc0\x0c\0\x10\0\x01\0\0\0\0\xff\xff\x01a", b"\xc0\x0c\0\x10\0\x01\0\0\0\0\0\x02\x09a",
            // names that lead to themselves
            b"\xc0\x1d\0\x10\0\x01\0\0\0\0\0\0", b"\x01a\xc0\x1d\0\x10\0\x01\0\0\0\0\0\0",
        ];
        for records in bad {
            assert!(answer(&reply(&q, records, 1), &q).is_none(), "{records:?}");
        }
        // any single wrong byte, and any end, must not panic
        let good = reply(&q, b"\xc0\x0c\0\x0f\0\x01\0\0\0\0\0\x07\0\x0a\x02mx\xc0\x0c", 1);
        for i in 0..good.len() {
            let _ = answer(&good[..i], &q);
            for b in 0..=255 {
                let mut msg = good.clone();
                msg[i] = b;
                let _ = answer(&msg, &q);
            }
        }
    }

    #[test]
    fn a_name_has_limits() {
        assert!(question([0, 0], "a..b", Kind::A).is_none() && question([0, 0], &"a".repeat(64), Kind::A).is_none());
        assert!(question([0, 0], &["a"; 130].join("."), Kind::A).is_none());
        assert!(is_in("a.example.com", "example.com") && is_in("com", "") && !is_in("badexample.com", "example.com"));
    }
}

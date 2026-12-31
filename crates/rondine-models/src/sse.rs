//! Reads server-sent events from chunks that may be cut anywhere. `rondine-mcp` uses it too.

#[derive(Default)]
pub struct Reader {
    /// What has arrived of the current line.
    line: Vec<u8>,
    data: Option<String>,
}

impl Reader {
    /// The data of every event that is complete with `chunk`.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        let mut events = Vec::new();
        for piece in chunk.split_inclusive(|b| *b == b'\n') {
            self.line.extend_from_slice(piece);
            if !piece.ends_with(b"\n") {
                break;
            }
            let line = String::from_utf8_lossy(&self.line).trim_end_matches(['\r', '\n']).to_owned();
            self.line.clear();
            if line.is_empty() {
                events.extend(self.data.take());
            } else if let Some(text) = line.strip_prefix("data:") {
                let text = text.strip_prefix(' ').unwrap_or(text);
                match &mut self.data {
                    Some(d) => {
                        d.push('\n');
                        d.push_str(text);
                    }
                    None => self.data = Some(text.to_owned()),
                }
            }
        }
        events
    }

    /// What is left when the answer ends without an empty line.
    pub fn end(&mut self) -> Vec<String> {
        self.push(b"\n\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_cut_gives_the_same_events() {
        let text = "event: a\r\ndata: {\"t\":\"però 🦅\"}\r\n\r\n: ping\n\ndata:one\ndata: two\n\ndata: last";
        let want = ["{\"t\":\"però 🦅\"}", "one\ntwo", "last"];
        for size in 1..text.len() {
            let mut r = Reader::default();
            let mut got: Vec<String> = text.as_bytes().chunks(size).flat_map(|c| r.push(c)).collect();
            got.extend(r.end());
            assert_eq!(got, want, "in pieces of {size}");
        }
    }
}

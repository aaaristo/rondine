//! Makes text from a server smaller and harmless to look at.

use serde_json::Value;

/// Characters that a person doesn't see but a model reads: control characters, the "tag" copies of ASCII, and
/// those that change the direction of text, and the rare variants of a character, which can carry any text. Joiners
/// stay, because scripts and emoji need them.
fn hidden(c: char) -> bool {
    (c.is_control() && !matches!(c, '\n' | '\t' | '\r'))
        || matches!(c, '\u{ad}' | '\u{61c}' | '\u{180e}' | '\u{200b}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2069}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}' | '\u{e0000}'..='\u{e007f}' | '\u{e0100}'..='\u{e01ef}')
}

/// The longest start of `text` with at most `max` bytes.
fn start(text: &str, max: usize) -> &str {
    let mut end = max.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

pub(crate) fn visible(text: &str) -> String {
    text.chars().filter(|c| !hidden(*c)).collect()
}

/// Without hidden characters, and cut off after `max` bytes.
pub(crate) fn short(text: &str, max: usize) -> String {
    let text = visible(text);
    if text.len() <= max { text } else { format!("{}…", start(&text, max)) }
}

/// The same, with the middle left out: the end of a long answer often says how it went.
pub(crate) fn ends(text: &str, max: usize) -> String {
    let text = visible(text);
    if text.len() <= max {
        return text;
    }
    let mut from = text.len() - max / 2;
    while !text.is_char_boundary(from) {
        from += 1;
    }
    let first = start(&text, max / 2);
    format!("{first}\n\n[{} bytes left out]\n\n{}", from - first.len(), &text[from..])
}

/// Cleans the descriptions inside a schema. Names and values have to stay as they are.
pub(crate) fn schema(v: &mut Value, max: usize) {
    match v {
        Value::Object(o) => {
            for (k, v) in o.iter_mut() {
                match v {
                    Value::String(s) if k == "description" || k == "title" || k == "$comment" => *s = short(s, max),
                    _ => schema(v, max),
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|v| schema(v, max)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text() {
        assert_eq!(short("a\u{e0041}\u{202e}b\u{0}\u{200b}\u{e0141}\u{ad}\u{61c}\nc 👩‍🚀 però", 100), "ab\nc 👩‍🚀 però");
        assert_eq!(short("però", 4), "per…");
        assert_eq!(ends("aaaaèbbbbbbbbbèzz", 6), "aaa\n\n[14 bytes left out]\n\nzz");
        assert_eq!(ends("short", 6), "short");
    }
}

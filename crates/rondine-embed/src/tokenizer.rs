//! Splits text into the pieces the model knows, like Hugging Face's tokenizer for it (SentencePiece's
//! unigram model): normalize, split before spaces, then the most likely pieces of each word.

use crate::file::File;
use unicode_segmentation::UnicodeSegmentation;

pub const BEGIN: u32 = 0;
pub const END: u32 = 2;
const UNKNOWN: u32 = 3;
const SPACE: char = '\u{2581}';

/// The replacement of the shortest beginning of `text` that has one. The trie is a double array as in
/// darts-clone.
fn replacement<'a>(file: &'a File, text: &str) -> Option<&'a str> {
    let offset = |unit: u32| ((unit >> 10) << ((unit & (1 << 9)) >> 6)) as usize;
    let mut at = offset(*file.trie.first()?);
    for byte in text.bytes().take_while(|b| *b != 0) {
        at ^= byte as usize;
        let unit = *file.trie.get(at)?;
        if unit & (1 << 31 | 0xff) != u32::from(byte) {
            return None;
        }
        at ^= offset(unit);
        if (unit >> 8) & 1 == 1 {
            let from = (*file.trie.get(at)? & 0x7fff_ffff) as usize;
            let rest = file.data[file.texts.clone()].get(from..)?;
            return std::str::from_utf8(&rest[..rest.iter().position(|b| *b == 0)?]).ok();
        }
    }
    None
}

fn normalize(file: &File, text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    let mut push = |s: &str| {
        for c in s.chars() {
            // one space instead of several
            if c != ' ' || !out.ends_with(' ') {
                out.push(c);
            }
        }
    };
    for g in text.graphemes(true) {
        if let Some(r) = Some(g).filter(|g| g.len() < 6).and_then(|g| replacement(file, g)) {
            push(r);
            continue;
        }
        for (i, c) in g.char_indices() {
            let c = &g[i..i + c.len_utf8()];
            push(replacement(file, c).unwrap_or(c));
        }
    }
    out
}

/// Calls `f` with the length, id and score of every piece that `text` begins with.
fn pieces(file: &File, text: &[u8], mut f: impl FnMut(usize, u32, f32)) {
    let piece = |i: usize| {
        let from = if i == 0 { 0 } else { file.piece_ends[i - 1] as usize };
        &file.data[file.piece_text.clone()][from..file.piece_ends[i] as usize]
    };
    // the pieces are sorted: those that begin with the first n bytes are next to each other
    let (mut low, mut high) = (0, file.piece_ends.len());
    for (n, byte) in text.iter().enumerate() {
        let find = |low: usize, high: usize, after: bool| {
            let (mut a, mut b) = (low, high);
            while a < b {
                let mid = (a + b) / 2;
                let less = match piece(mid).get(n) {
                    None => true,
                    Some(x) => x < byte || (after && x == byte),
                };
                if less { a = mid + 1 } else { b = mid }
            }
            a
        };
        (low, high) = (find(low, high, false), find(low, high, true));
        if low >= high {
            return;
        }
        if piece(low).len() == n + 1 {
            f(n + 1, file.piece_ids[low], file.piece_scores[low]);
        }
    }
}

fn word(file: &File, text: &str, out: &mut Vec<u32>) {
    #[derive(Clone, Copy)]
    struct Best {
        score: f64,
        from: usize,
        id: u32,
    }
    let unknown = f64::from(file.lowest_score) - 10.0;
    let mut best: Vec<Option<Best>> = vec![None; text.len() + 1];
    best[0] = Some(Best { score: 0.0, from: 0, id: UNKNOWN });
    for (at, c) in text.char_indices() {
        let Some(here) = best[at] else { continue };
        let mut offer = |to: usize, id: u32, score: f64| {
            let score = here.score + score;
            if best[to].is_none_or(|b| score > b.score) {
                best[to] = Some(Best { score, from: at, id });
            }
        };
        let mut whole = false;
        pieces(file, &text.as_bytes()[at..], |n, id, score| {
            whole |= n == c.len_utf8();
            offer(at + n, id, f64::from(score));
        });
        if !whole {
            offer(at + c.len_utf8(), UNKNOWN, unknown);
        }
    }
    let start = out.len();
    let mut at = text.len();
    while at > 0 {
        let b = best[at].expect("every character has a piece or is unknown");
        // several unknown characters in a row are one
        if b.id != UNKNOWN || out.len() == start || out.last() != Some(&UNKNOWN) {
            out.push(b.id);
        }
        at = b.from;
    }
    out[start..].reverse();
}

pub fn tokenize(file: &File, text: &str, out: &mut Vec<u32>) {
    let text = normalize(file, text).replace(' ', "\u{2581}");
    let text = if text.starts_with(SPACE) { text } else { format!("{SPACE}{text}") };
    let mut starts: Vec<usize> = text.match_indices(SPACE).map(|(i, _)| i).collect();
    starts.push(text.len());
    for w in starts.windows(2) {
        // the model doesn't read more
        if out.len() > file.header.positions {
            break;
        }
        word(file, &text[w[0]..w[1]], out);
    }
}


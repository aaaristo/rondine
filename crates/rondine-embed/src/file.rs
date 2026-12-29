//! The model file, as `scripts/embedding-model.py` writes it. All numbers are little-endian.
//!
//! Header: `RNEM`, then `u32`s: version, vocabulary, hidden, layers, heads, inner, positions, length of the
//! normalization trie and of its texts, length of the pieces' text, where the words begin.
//! Then the tokenizer (trie, texts, pieces in the order of their bytes: end, id, score), the encoder, and
//! one row per word: its scale, then `hidden` bytes.

use crate::Error;
use std::ops::Range;

pub const HEADER: usize = 48;

pub struct Header {
    pub vocab: usize,
    pub hidden: usize,
    pub layers: usize,
    pub heads: usize,
    pub inner: usize,
    pub positions: usize,
    trie: usize,
    texts: usize,
    pieces: usize,
    pub words_at: usize,
}

impl Header {
    pub fn read(data: &[u8]) -> Result<Self, Error> {
        if data.len() < HEADER {
            return Err(Error::TooShort(HEADER as u64));
        }
        if &data[..4] != b"RNEM" {
            return Err(Error::NotAModel("it doesn't begin with RNEM"));
        }
        let n = |i: usize| u32::from_le_bytes(data[4 + i * 4..8 + i * 4].try_into().expect("4 bytes")) as usize;
        if n(0) != 1 {
            return Err(Error::NotAModel("this version of Rondine can't read its format"));
        }
        let h = Header { vocab: n(1), hidden: n(2), layers: n(3), heads: n(4), inner: n(5), positions: n(6), trie: n(7), texts: n(8), pieces: n(9), words_at: n(10) };
        let sane = h.heads > 0 && h.hidden > 0 && h.hidden % h.heads == 0 && h.positions > 1 && h.hidden <= 4096 && h.inner <= 16384 && h.layers <= 64 && h.trie % 4 == 0;
        sane.then_some(h).ok_or(Error::NotAModel("its header makes no sense"))
    }

    /// Bytes of a word: scale and values.
    pub fn row(&self) -> usize {
        4 + self.hidden
    }
}

/// `weights` has a row of `inputs` bytes per output.
pub struct Linear {
    pub inputs: usize,
    pub weights: Range<usize>,
    pub scales: Vec<f32>,
    pub bias: Vec<f32>,
}
pub struct Norm {
    pub weight: Vec<f32>,
    pub bias: Vec<f32>,
}
pub struct Layer {
    pub query: Linear,
    pub key: Linear,
    pub value: Linear,
    pub out: Linear,
    pub out_norm: Norm,
    pub up: Linear,
    pub down: Linear,
    pub down_norm: Norm,
}

/// Only small parts are copied out of `data`, so a model takes hardly more memory than its bytes.
pub struct File {
    pub header: Header,
    pub data: Vec<u8>,
    pub trie: Vec<u32>,
    pub texts: Range<usize>,
    pub piece_text: Range<usize>,
    pub piece_ends: Vec<u32>,
    pub piece_ids: Vec<u32>,
    pub piece_scores: Vec<f32>,
    pub lowest_score: f32,
    /// Position and token type, already added.
    pub positions: Vec<f32>,
    pub input_norm: Norm,
    pub layers: Vec<Layer>,
}

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}
impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<Range<usize>, Error> {
        let r = self.at..self.at + n;
        if r.end > self.data.len() {
            return Err(Error::NotAModel("a part is longer than the file"));
        }
        self.at = r.end;
        Ok(r)
    }
    fn u32s(&mut self, n: usize) -> Result<Vec<u32>, Error> {
        let r = self.take(n * 4)?;
        Ok(self.data[r].chunks_exact(4).map(|b| u32::from_le_bytes(b.try_into().expect("4 bytes"))).collect())
    }
    fn f32s(&mut self, n: usize) -> Result<Vec<f32>, Error> {
        Ok(self.u32s(n)?.into_iter().map(f32::from_bits).collect())
    }
    fn norm(&mut self, n: usize) -> Result<Norm, Error> {
        Ok(Norm { weight: self.f32s(n)?, bias: self.f32s(n)? })
    }
    fn linear(&mut self, inputs: usize, outputs: usize) -> Result<Linear, Error> {
        Ok(Linear { inputs, scales: self.f32s(outputs)?, bias: self.f32s(outputs)?, weights: self.take(inputs * outputs)? })
    }
}

impl File {
    pub fn read(data: Vec<u8>) -> Result<Self, Error> {
        let h = Header::read(&data)?;
        if data.len() < h.words_at {
            return Err(Error::TooShort(h.words_at as u64));
        }
        let mut r = Reader { data: &data[..h.words_at], at: HEADER };
        let trie = r.u32s(h.trie / 4)?;
        let texts = r.take(h.texts)?;
        let piece_text = r.take(h.pieces)?;
        let count = r.u32s(1)?[0] as usize;
        let (piece_ends, piece_ids, piece_scores) = (r.u32s(count)?, r.u32s(count)?, r.f32s(count)?);
        if !piece_ends.is_sorted() || piece_ends.last().is_some_and(|e| *e as usize != h.pieces) || piece_ids.iter().any(|id| *id as usize >= h.vocab) {
            return Err(Error::NotAModel("its words don't fit together"));
        }
        let lowest_score = piece_scores.iter().copied().fold(0.0, f32::min);
        let positions = r.f32s(h.positions * h.hidden)?;
        let input_norm = r.norm(h.hidden)?;
        let layer = |r: &mut Reader<'_>| {
            Ok(Layer {
                query: r.linear(h.hidden, h.hidden)?,
                key: r.linear(h.hidden, h.hidden)?,
                value: r.linear(h.hidden, h.hidden)?,
                out: r.linear(h.hidden, h.hidden)?,
                out_norm: r.norm(h.hidden)?,
                up: r.linear(h.hidden, h.inner)?,
                down: r.linear(h.inner, h.hidden)?,
                down_norm: r.norm(h.hidden)?,
            })
        };
        let layers = (0..h.layers).map(|_| layer(&mut r)).collect::<Result<_, Error>>()?;
        if r.at != h.words_at {
            return Err(Error::NotAModel("the words don't begin where the encoder ends"));
        }
        Ok(File { trie, texts, piece_text, piece_ends, piece_ids, piece_scores, lowest_score, positions, input_norm, layers, header: h, data })
    }

    pub fn word(&self, id: u32) -> Option<&[u8]> {
        let row = self.header.row();
        let at = self.header.words_at + id as usize * row;
        self.data.get(at..at + row).filter(|_| (id as usize) < self.header.vocab)
    }
}

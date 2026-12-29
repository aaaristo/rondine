//! Turns text into vectors inside your app, with multilingual-e5-small: about 100 languages, 384 numbers
//! per vector, no key and no service that sees the text.
//!
//! The same text gives the same vector, bit for bit, on every processor and in wasm. Products of matrices
//! are computed in integers, everything else with operations that IEEE 754 defines exactly, in a fixed
//! order. So vectors can move between clouds.
//!
//! The model is a file of 126 MB, of which 97 MB are the words, most frequent first. [`Model::new`] takes
//! the beginning of the file, with as many words as fit in memory; [`Model::missing`] says where the
//! others are.

mod encoder;
mod file;
mod math;
mod tokenizer;

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

/// The model compares questions with passages, and has to know which one a text is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// What someone searches for.
    Query,
    /// What is found.
    Passage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The bytes are not a model file, or not one this version can read.
    NotAModel(&'static str),
    /// The beginning of the file must have at least this many bytes.
    TooShort(u64),
    /// This word is neither in memory nor among the rows, see [`Model::missing`].
    MissingWord(u32),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotAModel(why) => write!(f, "not an embedding model: {why}"),
            Error::TooShort(n) => write!(f, "the first {n} bytes of the embedding model are needed"),
            Error::MissingWord(id) => write!(f, "word {id} of the embedding model was not loaded"),
        }
    }
}
impl std::error::Error for Error {}

/// A text as the model reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tokens {
    pub ids: Vec<u32>,
    /// The text was longer than the model can read (512 tokens), and its end is left out.
    pub truncated: bool,
}

/// Words that are not in memory, by id.
pub type Rows = BTreeMap<u32, Vec<u8>>;

pub struct Model {
    file: file::File,
}

impl Model {
    /// How many bytes to read for a model with the `words` most frequent words in memory, given the first
    /// [`Model::HEADER`] bytes of the file.
    pub fn len_with(header: &[u8], words: u32) -> Result<u64, Error> {
        let h = file::Header::read(header)?;
        Ok(h.words_at as u64 + words.min(h.vocab as u32) as u64 * h.row() as u64)
    }

    pub const HEADER: usize = file::HEADER;

    /// The file, or its beginning (see [`Model::len_with`]).
    pub fn new(data: Vec<u8>) -> Result<Self, Error> {
        Ok(Model { file: file::File::read(data)? })
    }

    pub fn dimensions(&self) -> usize {
        self.file.header.hidden
    }

    pub fn tokens(&self, text: &str, kind: Kind) -> Tokens {
        let prefix = match kind {
            Kind::Query => "query: ",
            Kind::Passage => "passage: ",
        };
        let mut ids = vec![tokenizer::BEGIN];
        tokenizer::tokenize(&self.file, &format!("{prefix}{text}"), &mut ids);
        let max = self.file.header.positions - 1;
        let truncated = ids.len() > max;
        ids.truncate(max);
        ids.push(tokenizer::END);
        Tokens { ids, truncated }
    }

    /// Where in the file the words are that this text needs and that are not in memory.
    pub fn missing(&self, tokens: &Tokens) -> BTreeMap<u32, Range<u64>> {
        let h = &self.file.header;
        let rare = tokens.ids.iter().filter(|id| self.file.word(**id).is_none());
        rare.map(|id| (*id, h.words_at as u64 + *id as u64 * h.row() as u64)).map(|(id, at)| (id, at..at + h.row() as u64)).collect()
    }

    /// The vector, of length 1. `rows` has the bytes of the [`Model::missing`] words.
    pub fn embed(&self, tokens: &Tokens, rows: &Rows) -> Result<Vec<f32>, Error> {
        encoder::encode(&self.file, &tokens.ids, rows)
    }
}

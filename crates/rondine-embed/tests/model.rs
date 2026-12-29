//! With `tiny.rnem`: random weights, and 1,221 words of the real model's tokenizer. The expected ids are
//! Hugging Face's.

use rondine_embed::{Error, Kind, Model, Rows};

const TINY: &[u8] = include_bytes!("tiny.rnem");

fn with_words(n: u32) -> Model {
    Model::new(TINY[..Model::len_with(TINY, n).unwrap() as usize].to_vec()).unwrap()
}
fn all() -> Model {
    with_words(u32::MAX)
}
fn ids(text: &str) -> Vec<u32> {
    all().tokens(text, Kind::Query).ids
}

#[test]
fn splits_like_the_original() {
    assert_eq!(ids("How do I pay an invoice?"), [0, 41, 1200, 12, 1207, 54, 87, 1204, 142, 23, 965, 1201, 32, 2]);
    assert_eq!(ids("Come posso pagare una fattura?"), [0, 41, 1200, 12, 1206, 1211, 1209, 13, 220, 1220, 32, 2]);
    assert_eq!(ids("猫がソファで寝ています。"), [0, 41, 1200, 12, 6, 1210, 281, 1213, 1218, 507, 1215, 1208, 30, 2]);
    assert_eq!(ids("القطة تنام"), [0, 41, 1200, 12, 1219, 250, 746, 1212, 2]);
    // ligatures, circled numbers and combined accents are normalized, several spaces are one
    assert_eq!(ids("\u{fb01}ne ①②  e\u{301} Å"), [0, 41, 1200, 12, 1202, 427, 393, 1205, 2]);
    assert_eq!(ids(""), [0, 41, 1200, 12, 6, 2]);
    // unknown characters in a row are one unknown word
    assert_eq!(ids("xyzzy 🦀🦀 qq"), [0, 41, 1200, 12, 1022, 53, 169, 169, 53, 6, 3, 6, 864, 864, 2]);
}

#[test]
fn words_that_are_not_in_memory() {
    let (all, few) = (all(), with_words(500));
    let text = few.tokens("How do I pay an invoice?", Kind::Query);
    let missing = few.missing(&text);
    assert_eq!(missing.keys().copied().collect::<Vec<_>>(), [965, 1200, 1201, 1204, 1207]);
    assert!(all.missing(&text).is_empty());
    assert_eq!(few.embed(&text, &Rows::new()), Err(Error::MissingWord(1200)));
    let rows = missing.into_iter().map(|(id, r)| (id, TINY[r.start as usize..r.end as usize].to_vec())).collect();
    assert_eq!(few.embed(&text, &rows).unwrap(), all.embed(&text, &Rows::new()).unwrap());
}

#[test]
fn the_same_bits_everywhere() {
    let m = all();
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for text in ["How do I pay an invoice?", "Come posso pagare una fattura?", "猫がソファで寝ています。", ""] {
        for kind in [Kind::Query, Kind::Passage] {
            let v = m.embed(&m.tokens(text, kind), &Rows::new()).unwrap();
            assert_eq!(v.len(), m.dimensions());
            assert!((v.iter().map(|x| x * x).sum::<f32>() - 1.0).abs() < 1e-6);
            for b in v.iter().flat_map(|x| x.to_bits().to_le_bytes()) {
                hash = (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            }
        }
    }
    // a change here means that vectors apps have stored no longer fit
    assert_eq!(format!("{hash:016x}"), "21da02d6aae03f92");
}

#[test]
fn long_texts_are_cut() {
    let m = all();
    let t = m.tokens(&"pay ".repeat(500), Kind::Passage);
    assert!(t.truncated && t.ids.len() == 32 && t.ids.last() == Some(&2));
    assert!(m.embed(&t, &Rows::new()).is_ok());
    assert!(!m.tokens("pay", Kind::Passage).truncated);
}

#[test]
fn files_that_are_no_models() {
    assert_eq!(Model::new(vec![0; 100]).err(), Some(Error::NotAModel("it doesn't begin with RNEM")));
    assert!(matches!(Model::new(TINY[..1000].to_vec()), Err(Error::TooShort(_))));
    assert_eq!(Model::len_with(&TINY[..10], 1).err(), Some(Error::TooShort(48)));
    // broken files are an error, never a panic
    for at in (0..TINY.len()).step_by(997).chain(0..48) {
        let mut data = TINY.to_vec();
        data[at] ^= 0xff;
        if let Ok(m) = Model::new(data) {
            let t = m.tokens("How do I pay ﬁve invoices?", Kind::Query);
            let _ = m.embed(&t, &Rows::new());
        }
    }
}

//! `embed <model> [words in memory]`: reads a JSON list of texts, prints ids and vectors as JSON.
use rondine_embed::{Kind, Model};
use std::io::{Read, Seek, SeekFrom};
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let mut file = std::fs::File::open(args.next().expect("a model file")).unwrap();
    let words = args.next().map_or(u32::MAX, |n| n.parse().unwrap());
    let mut header = vec![0; Model::HEADER];
    file.read_exact(&mut header).unwrap();
    let mut data = vec![0; Model::len_with(&header, words).unwrap() as usize];
    file.rewind().unwrap();
    file.read_exact(&mut data).unwrap();
    let start = Instant::now();
    let model = Model::new(data).unwrap();
    eprintln!("ready after {:?}", start.elapsed());
    let texts: Vec<String> = serde_json::from_reader(std::io::stdin()).unwrap();
    for t in texts {
        let start = Instant::now();
        let tokens = model.tokens(&t, Kind::Query);
        let split = start.elapsed();
        let read = |r: std::ops::Range<u64>| {
            let mut row = vec![0; (r.end - r.start) as usize];
            (&file).seek(SeekFrom::Start(r.start)).unwrap();
            (&file).read_exact(&mut row).unwrap();
            row
        };
        let rows = model.missing(&tokens).into_iter().map(|(id, r)| (id, read(r))).collect();
        let vector = model.embed(&tokens, &rows).unwrap();
        eprintln!("{} tokens, {} words read, split in {split:?}, all in {:?}", tokens.ids.len(), rows.len(), start.elapsed());
        println!("{}", serde_json::json!({ "ids": tokens.ids, "truncated": tokens.truncated, "vector": vector }));
    }
}

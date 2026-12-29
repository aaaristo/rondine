//! A few short requests to a real model. Costs a little, so it only runs when asked to:
//!
//! ```sh
//! RONDINE_TEST_MODEL=anthropic:claude-opus-5-6 RONDINE_TEST_MODEL_KEY_FILE=~/key \
//!     cargo test -p rondine-models --test live -- --nocapture
//! ```

use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use rondine_models::prelude::*;
use serde_json::json;
use std::time::Instant;

const M: Model = Model::new("live", "anthropic:claude-opus-5-6").key("KEY");

fn runtime(key: &str) -> Option<LocalRuntime> {
    let setting = std::env::var("RONDINE_TEST_MODEL").ok()?;
    Some(LocalRuntime::builder(App::new("live").models([M])).var("MODEL_LIVE", setting).secret("KEY", key).build().unwrap())
}

#[derive(Debug, Deserialize)]
struct City {
    city: String,
    country: String,
}

#[tokio::test]
async fn a_real_model() {
    let Ok(file) = std::env::var("RONDINE_TEST_MODEL_KEY_FILE") else { return eprintln!("skipped: set RONDINE_TEST_MODEL_KEY_FILE") };
    let rt = runtime(&std::fs::read_to_string(file).unwrap()).expect("RONDINE_TEST_MODEL");
    let ask = || rt.ctx().model(M).effort(Effort::Low).max_tokens(4000);

    // a wrong key first: it costs nothing, and must not be repeated
    let wrong = runtime("wrong").unwrap();
    let e = wrong.ctx().model(M).user("Hi").await.unwrap_err();
    println!("wrong key: {e}");
    assert_eq!(e.kind(), ErrorKind::Internal);

    let answer = ask().system("Answer with one word.").user("What is the capital of Italy?").await.unwrap();
    println!("text: {:?} {:?}", answer.text().unwrap(), answer.usage);
    assert!(answer.text().unwrap().contains("Rom") && answer.usage.input > 0 && answer.usage.output > 0);

    // continues, and arrives in pieces
    let started = Instant::now();
    let question = Turn::user("What is the capital of Italy?");
    let mut pieces = ask().turns([question, answer.turn]).user("Now write four sentences about it.").stream().await.unwrap();
    let (mut times, mut text, mut done) = (Vec::new(), String::new(), None);
    while let Some(piece) = pieces.next().await {
        match piece.unwrap() {
            Piece::Text(t) => {
                times.push(started.elapsed().as_millis());
                text += &t;
            }
            Piece::Done(a) => done = Some(a),
            _ => {}
        }
    }
    println!("stream: {} pieces, first after {} ms, last after {} ms", times.len(), times[0], times[times.len() - 1]);
    assert_eq!(done.unwrap().text().unwrap(), text);
    assert!(times.len() > 1 && times[times.len() - 1] > times[0], "all at once");

    let schema = json!({"type": "object", "properties": {"city": {"type": "string"}, "country": {"type": "string"}}, "required": ["city", "country"], "additionalProperties": false});
    let city: City = ask().user("I flew from Milan to Lisbon. Where did I land?").schema(schema).await.unwrap().json().unwrap();
    println!("json: {city:?}");
    assert!(city.city.contains("Lisb") && city.country.contains("Portugal"));

    let tool = Tool::new(
        "weather",
        "The weather in one city now",
        json!({"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"], "additionalProperties": false}),
    );
    let calls = std::sync::Mutex::new(Vec::new());
    let ask = ask().effort(Effort::Medium).system("Use the tool for every city.").user("Is it warmer in Rome or in Oslo now? Answer with the city.").tool(tool.strict());
    let run = ask.run(5, |c| {
        let city = c.input["city"].to_string();
        calls.lock().unwrap().push(city.clone());
        async move { Ok(if city.contains("Rom") { "28 degrees" } else { "4 degrees" }.to_owned()) }
    });
    let (answer, turns) = run.await.unwrap();
    println!("tools: {:?}, {} turns, {:?}", calls.lock().unwrap(), turns.len(), answer.text().unwrap());
    assert!(calls.lock().unwrap().len() >= 2 && answer.text().unwrap().contains("Rom"));

    // what is left out of an answer that is cut off
    let cut = rt.ctx().model(M).user("Count from 1 to 500.").max_tokens(30).await.unwrap();
    println!("cut off: {:?} {:?}", cut.stop, cut.usage);
    assert_eq!((cut.stop.clone(), cut.text().unwrap_err().kind()), (Stop::Length, ErrorKind::LimitExceeded));
}

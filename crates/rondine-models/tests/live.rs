//! A few short requests to a real model. Costs a little, so it only runs when asked to:
//!
//! ```sh
//! RONDINE_TEST_MODEL=anthropic:claude-opus-5-6 RONDINE_TEST_MODEL_KEY_FILE=~/key \
//!     cargo test -p rondine-models --test live -- --nocapture
//! AWS_PROFILE=mine RONDINE_TEST_MODEL=bedrock:openai.gpt-oss-20b-1:0 \
//!     cargo test -p rondine-models --test live -- --nocapture
//! RONDINE_GCP_PROJECT=mine RONDINE_GCP_LOCATION=europe-west1 RONDINE_TEST_MODEL=vertex:eu/gemini-3.8-flash \
//!     cargo test -p rondine-models --test live -- --nocapture   # with gcloud's login
//! RONDINE_TEST_MODEL=foundry:my-resource/my-deployment \
//!     cargo test -p rondine-models --test live -- --nocapture   # with az's login
//! ```

use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_aws::AwsPlatform;
use rondine_gcp::{Bindings, GcpPlatform, Services};
use rondine_local::LocalRuntime;
use rondine_models::prelude::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Instant;

const M: Model = Model::new("live", "anthropic:claude-opus-5-6").key("KEY");

fn runtime(setting: &str, key: &str) -> LocalRuntime {
    LocalRuntime::builder(App::new("live").models([M])).var("MODEL_LIVE", setting).secret("KEY", key).build().unwrap()
}

fn with_key(setting: &str) -> LocalRuntime {
    let file = std::env::var("RONDINE_TEST_MODEL_KEY_FILE").expect("RONDINE_TEST_MODEL_KEY_FILE");
    runtime(setting, &std::fs::read_to_string(file).unwrap())
}

#[derive(Debug, Deserialize)]
struct City {
    city: String,
    country: String,
}

/// The app in the model's own cloud, with the login of this computer. `None` for a provider with a key.
async fn hosted(setting: &str) -> Option<Ctx> {
    Some(if setting.starts_with("bedrock:") {
        std::env::set_var(M.var(), setting);
        Ctx::new(Arc::new(AwsPlatform::new(&rondine_aws::sdk_config().await, Default::default())))
    } else if setting.starts_with("vertex:") {
        std::env::set_var(M.var(), setting);
        let b = Bindings::from_env();
        let services = Services { auth: rondine_gcp::provision::gcloud_token(), ..Services::production(&b) };
        Ctx::new(Arc::new(GcpPlatform::new(b, services)))
    } else if setting.starts_with("foundry:") {
        use rondine_azure::{auth::DefaultCredential, http_client, AzurePlatform, SecretSource};
        let http = http_client();
        let credential = Arc::new(DefaultCredential::developer(http.clone(), None));
        let vars = [(M.var(), setting.to_owned())].into_iter().collect();
        Ctx::new(Arc::new(AzurePlatform::with_parts(http, Default::default(), credential, SecretSource::Fixed(Default::default())).unwrap().with_vars(vars)))
    } else {
        return None;
    })
}

/// Set `RONDINE_TEST_EMBED` to an embedding model of a cloud. Two or three short texts.
#[tokio::test]
async fn real_vectors() {
    let Ok(setting) = std::env::var("RONDINE_TEST_EMBED") else { return eprintln!("skipped: set RONDINE_TEST_EMBED") };
    let ctx = hosted(&setting).await.expect("a model of a cloud");
    let v = ctx.embed(M, &["The cat sleeps on the sofa.", "A kitten is napping on the couch.", "Interest rates rose in March."]).await.unwrap();
    let cosine = |a: &[f32], b: &[f32]| {
        let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
        dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()
    };
    let (near, far) = (cosine(&v[0], &v[1]), cosine(&v[0], &v[2]));
    println!("{} dimensions, similar {near:.2}, different {far:.2}", v[0].len());
    assert!(near > far);
}

/// Set `RONDINE_TEST_FILES` to a model that can read files; each request says what came back, so that a model
/// that takes only images is no failure of the others.
#[tokio::test]
async fn real_files() {
    let Ok(setting) = std::env::var("RONDINE_TEST_FILES") else { return eprintln!("skipped: set RONDINE_TEST_FILES") };
    let ctx = match hosted(&setting).await {
        Some(ctx) => ctx,
        None => with_key(&setting).ctx().clone(),
    };
    let image = File::new("image/png", include_bytes!("files/red-circle.png"));
    let pdf = File::new("application/pdf", include_bytes!("files/invoice.pdf")).named("invoice.pdf");
    let csv = File::new("text/csv", "item,euros\nbooks,86\n").named("invoice.csv");
    let mut failed = Vec::new();
    for (file, question, expected) in [(image, "Which color and shape is this? Two words.", "red"), (pdf, "What is the total of the invoice?", "86"), (csv, "How much are the books?", "86")] {
        let kind = file.media_type().to_owned();
        let said = ctx.model(M).effort(Effort::Low).max_tokens(2000).user(question).attach(file).await.and_then(|a| Ok((a.text()?, a.usage)));
        println!("{kind}: {said:?}");
        if !said.is_ok_and(|(text, _)| text.to_lowercase().contains(expected)) {
            failed.push(kind);
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}

#[tokio::test]
async fn a_real_model() {
    let Ok(setting) = std::env::var("RONDINE_TEST_MODEL") else { return eprintln!("skipped: set RONDINE_TEST_MODEL") };
    let ctx = if let Some(ctx) = hosted(&setting).await {
        ctx
    } else {
        // a wrong key first: it costs nothing, and must not be repeated
        let e = runtime(&setting, "wrong").ctx().model(M).user("Hi").await.unwrap_err();
        println!("wrong key: {e}");
        assert_eq!(e.kind(), ErrorKind::Internal);
        with_key(&setting).ctx().clone()
    };
    let ask = || ctx.model(M).effort(Effort::Low).max_tokens(4000);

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
    // small models may ask for one city and guess the other
    assert!(!calls.lock().unwrap().is_empty() && answer.text().unwrap().contains("Rom"));

    // what is left out of an answer that is cut off
    let cut = ctx.model(M).user("Count from 1 to 500.").max_tokens(30).await.unwrap();
    println!("cut off: {:?} {:?}", cut.stop, cut.usage);
    assert_eq!((cut.stop.clone(), cut.text().unwrap_err().kind()), (Stop::Length, ErrorKind::LimitExceeded));
}

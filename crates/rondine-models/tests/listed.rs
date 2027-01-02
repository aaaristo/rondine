//! Models that an environment lists.

use rondine::{App, ErrorKind};
use rondine_local::LocalRuntime;
use rondine_models::prelude::*;
use rondine_models::testing::{self, Say};
use std::sync::{Arc, Mutex};

const TEAM: ModelList = ModelList::new("team", "strong = anthropic:claude-opus-5-6").key("MODEL_KEY");
const QUICK: Model = Model::new("quick", "anthropic:claude-haiku-5-5").key("MODEL_KEY");

#[tokio::test]
async fn an_environment_lists_its_models() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (log, say) = (seen.clone(), testing::model(|q| Say::text(format!("I am {}", q.model))));
    let list = "strong = anthropic:claude-fable-5-2, open = openai:qwen/qwen3:free@https://router.example/api/v1 (ROUTER_KEY), fake:any";
    let rt = LocalRuntime::builder(App::new("team").models([QUICK]).model_list(TEAM))
        .var("MODELS_TEAM", list)
        .secret("MODEL_KEY", "own")
        .secret("ROUTER_KEY", "theirs")
        .fetch_handler(move |req| {
            let key = ["x-api-key", "authorization"].iter().find_map(|h| req.headers.get(*h)).map(|v| v.to_str().unwrap().to_owned());
            log.lock().unwrap().push((req.url.clone(), key.unwrap_or_default()));
            say(req)
        })
        .build()
        .unwrap();
    let ctx = rt.ctx();
    let all = ctx.models(TEAM).list().await.unwrap();
    let shown: Vec<_> = all.iter().map(|m| (m.name().to_owned(), m.is())).collect();
    let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(shown, [pair("strong", "anthropic:claude-fable-5-2"), pair("open", "openai:qwen/qwen3:free"), pair("fake:any", "fake:any")]);

    for m in &all {
        let answer = ctx.model(m).user("Who are you?").await.unwrap().text().unwrap();
        assert!(answer.contains("I am") || m.name() == "fake:any", "{answer}");
    }
    let open = ctx.models(TEAM).get("open").await.unwrap();
    assert_eq!(ctx.model(open).user("Who?").await.unwrap().text().unwrap(), "I am qwen/qwen3:free");
    // each gets its own key, and no other
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    assert_eq!(seen[0], pair("https://api.anthropic.com/v1/messages", "own"));
    assert_eq!(seen[1], pair("https://router.example/api/v1/chat/completions", "Bearer theirs"));

    // it was taken out, or somebody made it up
    for gone in ["quick", "anthropic:claude-opus-5-6", ""] {
        assert_eq!(ctx.models(TEAM).get(gone).await.unwrap_err().kind(), ErrorKind::NotFound, "{gone}");
    }
    assert_eq!(QUICK.name(), "quick");
}

#[tokio::test]
async fn a_wrong_list_is_an_error_when_it_is_read() {
    let of = |list: &str| LocalRuntime::builder(App::new("team").model_list(TEAM)).var("MODELS_TEAM", list).build().unwrap();
    assert!(of("").ctx().models(TEAM).list().await.unwrap().is_empty());
    assert_eq!(of("a = openai:x y").ctx().models(TEAM).list().await.unwrap_err().kind(), ErrorKind::Internal);
    let rt = LocalRuntime::builder(App::new("other")).build().unwrap();
    assert!(rt.ctx().models(TEAM).list().await.unwrap_err().to_string().contains("not registered"));
}

#[test]
#[should_panic(expected = "the list of models `team`")]
fn a_wrong_default() {
    let _ = App::new("team").model_list(ModelList::new("team", "strong = gemini:x"));
}

/// Which secrets the app needs is known from the manifest.
#[test]
fn a_shared_key_is_declared_once() {
    for app in [App::new("a").models([QUICK]).model_list(TEAM), App::new("a").model_list(TEAM).models([QUICK])] {
        let m = app.manifest();
        assert_eq!(m.secrets.iter().map(|s| s.name).collect::<Vec<_>>(), ["MODEL_KEY"]);
        assert!(m.models.iter().any(|m| m.list && m.var == "MODELS_TEAM") && m.models.iter().any(|m| m.key.is_some()));
    }
}

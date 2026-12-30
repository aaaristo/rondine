//! What is sent to each provider and what is made of its answer, against recorded formats.

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use rondine_models::prelude::*;
use rondine_models::testing::{answers, Say};
use rondine_models::{Part, Usage};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const CLAUDE: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("ANTHROPIC_API_KEY");
const GPT: Model = Model::new("other", "openai:gpt").key("OPENAI_API_KEY");
const VECTORS: Model = Model::new("to-vectors", "openai:small").key("OPENAI_API_KEY");

type Seen = Arc<Mutex<Vec<FetchRequest>>>;

fn app() -> App {
    App::new("models").models([CLAUDE, GPT, VECTORS])
}

/// Gives these answers in turn and remembers the requests.
fn with(replies: Vec<(u16, String)>) -> (LocalRuntime, Seen) {
    let seen = Seen::default();
    let (requests, replies) = (seen.clone(), Arc::new(Mutex::new(replies.into_iter())));
    let rt = LocalRuntime::builder(app())
        .secret("ANTHROPIC_API_KEY", "a-key\n")
        .secret("OPENAI_API_KEY", "o-key")
        .fetch_handler(move |req| {
            requests.lock().unwrap().push(req);
            let (status, body) = replies.lock().unwrap().next().expect("one more answer");
            async move { Ok(FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers: HeaderMap::new(), body: body.into() }) }
        })
        .build()
        .unwrap();
    (rt, seen)
}

fn events(events: &[Value]) -> (u16, String) {
    (200, events.iter().map(|e| format!("event: x\ndata: {e}\n\n")).collect())
}

fn body(seen: &Seen, i: usize) -> Value {
    serde_json::from_slice(&seen.lock().unwrap()[i].body).unwrap()
}

fn claude_wants_weather(stop: &str) -> (u16, String) {
    events(&[
        json!({"type": "message_start", "message": {"id": "m", "usage": {"input_tokens": 10, "cache_read_input_tokens": 90, "cache_creation_input_tokens": 5, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": "", "signature": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "ping"}),
        json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "Let me "}}),
        json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "look."}}),
        json!({"type": "content_block_stop", "index": 1}),
        json!({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "t1", "name": "weather", "input": {}}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "{\"city\": \"Ro"}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "ma\"}"}}),
        json!({"type": "content_block_stop", "index": 2}),
        json!({"type": "message_delta", "delta": {"stop_reason": stop}, "usage": {"output_tokens": 42}}),
        json!({"type": "message_stop"}),
    ])
}

fn claude_says(text: &str) -> (u16, String) {
    events(&[
        json!({"type": "message_start", "message": {"usage": {"input_tokens": 1, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 3}}),
        json!({"type": "message_stop"}),
    ])
}

fn weather() -> Tool {
    Tool::new("weather", "The weather in a city", json!({"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"], "additionalProperties": false})).strict()
}

#[tokio::test]
async fn anthropic_with_tools() {
    let (rt, seen) = with(vec![claude_wants_weather("tool_use"), claude_says("Sunny.")]);
    let ask = rt.ctx().model(CLAUDE).system("Be brief.").user("Weather in Rome?").tool(weather()).effort(Effort::Low);
    let ask = ask.option("anthropic", "cache_control", json!({"type": "ephemeral"})).option("openai", "seed", json!(1));
    let (answer, turns) = ask
        .run(3, |call| async move {
            assert_eq!((call.name.as_str(), &call.input), ("weather", &json!({"city": "Roma"})));
            Ok("28 degrees".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(answer.text().unwrap(), "Sunny.");
    assert_eq!(turns.len(), 3, "the call, its result, the answer");

    let req = seen.lock().unwrap()[0].clone();
    assert_eq!(req.url, "https://api.anthropic.com/v1/messages");
    assert_eq!((&req.headers["x-api-key"], &req.headers["anthropic-version"]), (&"a-key".parse().unwrap(), &"2026-10-21".parse().unwrap()));
    let first = body(&seen, 0);
    assert_eq!(
        first,
        json!({
            "model": "claude-opus-5-6", "max_tokens": 64000, "stream": true, "system": "Be brief.",
            "messages": [{"role": "user", "content": [{"type": "text", "text": "Weather in Rome?"}]}],
            "tools": [{"name": "weather", "description": "The weather in a city", "strict": true, "input_schema": weather_schema()}],
            "output_config": {"effort": "low"}, "cache_control": {"type": "ephemeral"},
        })
    );
    // the model's reasoning goes back exactly as it came, and in the same place
    assert_eq!(
        body(&seen, 1)["messages"].as_array().unwrap()[1..],
        [
            json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "", "signature": "sig"},
                {"type": "text", "text": "Let me look."},
                {"type": "tool_use", "id": "t1", "name": "weather", "input": {"city": "Roma"}},
            ]}),
            json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "28 degrees", "is_error": false}]}),
        ]
    );
}

fn weather_schema() -> Value {
    json!({"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"], "additionalProperties": false})
}

#[tokio::test]
async fn a_stream_has_the_text_and_then_the_answer() {
    let (rt, _) = with(vec![claude_wants_weather("tool_use")]);
    let pieces: Vec<Piece> = rt.ctx().model(CLAUDE).user("?").stream().await.unwrap().map(|p| p.unwrap()).collect().await;
    let [Piece::Text(a), Piece::Text(b), Piece::Done(answer)] = &pieces[..] else { panic!("{pieces:?}") };
    assert_eq!((a.as_str(), b.as_str()), ("Let me ", "look."));
    assert_eq!(answer.usage, Usage { input: 105, cached: 90, output: 42 });
    assert_eq!((answer.stop.clone(), answer.model.as_str()), (Stop::Tools, "anthropic:claude-opus-5-6"));
}

#[tokio::test]
async fn a_cut_off_answer_runs_no_tools() {
    for (why, stop, kind) in [("max_tokens", Stop::Length, ErrorKind::LimitExceeded), ("refusal", Stop::Refused, ErrorKind::Invalid), ("new_reason", Stop::Other("new_reason".into()), ErrorKind::Unavailable)] {
        let (rt, _) = with(vec![claude_wants_weather(why)]);
        let answer = rt.ctx().model(CLAUDE).user("?").tool(weather()).await.unwrap();
        assert_eq!(answer.stop, stop);
        assert!(answer.tool_calls().is_empty() && !answer.turn.parts.iter().any(|p| matches!(p, Part::ToolCall(_))));
        assert_eq!(answer.text().unwrap_err().kind(), kind);
        assert_eq!(answer.turn.text(), "Let me look.");
    }
}

#[tokio::test]
async fn openai_with_tools() {
    let call = |i: u8, v: Value| {
        let mut v = v;
        v["index"] = i.into();
        json!({"choices": [{"index": 0, "delta": {"tool_calls": [v]}, "finish_reason": null}]})
    };
    let (status, mut first) = events(&[
        json!({"choices": [{"index": 0, "delta": {"role": "assistant", "content": null}, "finish_reason": null}]}),
        call(0, json!({"id": "c1", "type": "function", "function": {"name": "weather", "arguments": ""}})),
        call(0, json!({"function": {"arguments": "{\"city\":"}})),
        call(0, json!({"function": {"arguments": "\"Roma\"}"}})),
        call(1, json!({"id": "c2", "type": "function", "function": {"name": "weather", "arguments": "{\"city\":\"Bari\"}"}})),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]}),
        json!({"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 5}}}),
    ]);
    first += "data: [DONE]\n\n";
    let second = events(&[json!({"choices": [{"index": 0, "delta": {"content": "Warm."}, "finish_reason": "stop"}]})]);
    let (rt, seen) = with(vec![(status, first), second]);
    let (answer, turns) = rt
        .ctx()
        .model(GPT)
        .system("Be brief.")
        .user("Weather?")
        .tool(weather())
        .max_tokens(500)
        .run(2, |c| async move { if c.input["city"] == "Bari" { Err(Error::not_found("no such city")) } else { Ok("28".into()) } })
        .await
        .unwrap();
    // a server that doesn't send `[DONE]` or the usage is fine
    assert_eq!((answer.text().unwrap().as_str(), answer.usage), ("Warm.", Usage::default()));
    assert_eq!(turns[0].parts.len(), 2);

    let req = seen.lock().unwrap()[0].clone();
    assert_eq!((req.url.as_str(), &req.headers["authorization"]), ("https://api.openai.com/v1/chat/completions", &"Bearer o-key".parse().unwrap()));
    assert_eq!(body(&seen, 0)["max_completion_tokens"], 500);
    let c = |id: &str, args: &str| json!({"id": id, "type": "function", "function": {"name": "weather", "arguments": args}});
    assert_eq!(
        body(&seen, 1)["messages"],
        json!([
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "Weather?"},
            {"role": "assistant", "content": null, "tool_calls": [c("c1", r#"{"city":"Roma"}"#), c("c2", r#"{"city":"Bari"}"#)]},
            {"role": "tool", "tool_call_id": "c1", "content": "28"},
            {"role": "tool", "tool_call_id": "c2", "content": "NotFound: no such city"},
        ])
    );
}

#[derive(Debug, PartialEq, Deserialize)]
struct City {
    name: String,
}

#[tokio::test]
async fn json_answers() {
    let schema = json!({"type": "object", "properties": {"name": {"type": "string"}}, "required": ["name"], "additionalProperties": false});
    let (rt, seen) = with(vec![claude_says(r#"{"name": "Roma"}"#), claude_says("Roma"), claude_says(r#"You{ "name": "Roma" }"#), claude_says("} no {")]);
    let ask = || rt.ctx().model(CLAUDE).user("Capital of Italy?").schema(schema.clone());
    assert_eq!(ask().await.unwrap().json::<City>().unwrap(), City { name: "Roma".into() });
    assert_eq!(body(&seen, 0)["output_config"], json!({"format": {"type": "json_schema", "schema": schema}}));
    assert_eq!(ask().await.unwrap().json::<City>().unwrap_err().kind(), ErrorKind::Unavailable);
    assert_eq!(ask().await.unwrap().json::<City>().unwrap(), City { name: "Roma".into() }, "as gpt-oss wrote it on Bedrock");
    assert_eq!(ask().await.unwrap().json::<City>().unwrap_err().kind(), ErrorKind::Unavailable);
}

#[tokio::test]
async fn a_conversation_can_be_saved_and_go_on_with_another_model() {
    let (rt, seen) = with(vec![claude_wants_weather("tool_use"), events(&[json!({"choices": [{"delta": {"content": "ok"}, "finish_reason": "stop"}]})])]);
    let answer = rt.ctx().model(CLAUDE).user("?").await.unwrap();
    let saved = serde_json::to_string(&[Turn::user("?"), answer.turn.clone(), Turn::results([answer.tool_calls()[0].result("28")])]).unwrap();
    let turns: Vec<Turn> = serde_json::from_str(&saved).unwrap();
    assert_eq!(turns[1], answer.turn);
    rt.ctx().model(GPT).turns(turns).await.unwrap();
    assert!(!body(&seen, 1).to_string().contains("sig"), "another provider doesn't get the reasoning");
}

#[tokio::test]
async fn errors_of_the_provider() {
    let error = |status, kind: &str| (status, json!({"type": "error", "error": {"type": kind, "message": "because"}}).to_string());
    // worth another try
    let (rt, seen) = with(vec![error(529, "overloaded_error"), claude_says("hi")]);
    assert_eq!(rt.ctx().model(CLAUDE).user("?").await.unwrap().text().unwrap(), "hi");
    assert_eq!(seen.lock().unwrap().len(), 2);
    // a wrong key is not, and users of the app don't get to see it
    let (rt, seen) = with(vec![error(401, "authentication_error")]);
    let e = rt.ctx().model(CLAUDE).user("?").await.unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Internal, "anthropic:claude-opus-5-6 answered 401: authentication_error: because"));
    assert_eq!(seen.lock().unwrap().len(), 1);
    // after the answer has started
    let (rt, seen) = with(vec![events(&[json!({"type": "message_start", "message": {}}), json!({"type": "error", "error": {"type": "overloaded_error", "message": "x"}})])]);
    assert_eq!(rt.ctx().model(CLAUDE).user("?").await.unwrap_err().kind(), ErrorKind::Unavailable);
    assert_eq!(seen.lock().unwrap().len(), 1);
    // it just ends
    let (rt, _) = with(vec![events(&[json!({"type": "message_start", "message": {}})])]);
    assert!(rt.ctx().model(CLAUDE).user("?").await.unwrap_err().message().contains("ended early"));
}

#[tokio::test]
async fn repeating_a_request_is_logged() {
    let (lines, n) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(0)));
    let (seen, fake) = (lines.clone(), answers([Say::text("hi")]));
    let rt = LocalRuntime::builder(app())
        .secret("ANTHROPIC_API_KEY", "x")
        .secret("OPENAI_API_KEY", "x")
        .on_log(move |l| seen.lock().unwrap().push(l.json()))
        .fetch_handler(move |r| {
            *n.lock().unwrap() += 1;
            let busy = *n.lock().unwrap() == 1;
            let answer = (!busy).then(|| fake(r));
            async move {
                match answer {
                    Some(a) => a.await,
                    None => Err(Error::unavailable("connection reset")),
                }
            }
        })
        .build()
        .unwrap();
    assert_eq!(rt.ctx().model(CLAUDE).user("?").await.unwrap().text().unwrap(), "hi");
    let lines = lines.lock().unwrap();
    assert!(lines.iter().any(|l| l.contains("asking the model again") && l.contains("connection reset")), "{lines:?}");
}

#[tokio::test]
async fn bedrock() {
    const HOSTED: Model = Model::new("hosted", "bedrock:openai.gpt-oss-20b-1:0").key("UNUSED_KEY");
    let text = |t: &str| json!({ "choices": [{ "index": 0, "delta": { "content": t } }] });
    let end = json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }] });
    // the first texts of an answer → what the app sees
    let cases: [(&[&str], &str); 5] = [
        (&["", "<reasoning>Need: Rome.</reasoning>", "Rome", "."], "Rome."),
        (&["<reas", "oning>a < b</reas", "oning><reasoning>more</reasoning>Ro", "me"], "Rome"),
        (&["<b>", "Rome"], "<b>Rome"),
        (&["<rea"], "<rea"),
        (&["<reasoning>and nothing else"], ""),
    ];
    let seen = Seen::default();
    for (pieces, shown) in cases {
        let (requests, all) = (seen.clone(), pieces.iter().map(|t| text(t)).chain([end.clone()]).collect::<Vec<_>>());
        let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED]))
            .fetch_handler(move |req| {
                requests.lock().unwrap().push(req);
                let body = events(&all).1;
                async move { Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: body.into() }) }
            })
            .build()
            .unwrap();
        let mut answer = rt.ctx().model(HOSTED).user("?").max_tokens(50).stream().await.unwrap();
        let mut streamed = String::new();
        while let Some(piece) = answer.next().await {
            match piece.unwrap() {
                Piece::Text(t) => streamed += &t,
                Piece::Done(a) => assert_eq!((a.text().unwrap().as_str(), a.model.as_str()), (shown, HOSTED_NAME)),
                _ => {}
            }
        }
        assert_eq!(streamed, shown);
    }
    let first = seen.lock().unwrap()[0].clone();
    assert_eq!(first.url, "https://bedrock.test/openai/v1/chat/completions");
    assert!(first.headers.get("authorization").is_none(), "signing is the adapter's part");
    assert_eq!((&body(&seen, 0)["model"], &body(&seen, 0)["max_completion_tokens"]), (&json!("openai.gpt-oss-20b-1:0"), &json!(50)));

    // Claude has its own format there as well, and without a handler there is no Bedrock on this computer
    let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED]))
        .var("MODEL_HOSTED", "bedrock:eu.anthropic.claude-opus-5-5")
        .fetch_handler(answers([Say::text("hi")]))
        .build()
        .unwrap();
    assert_eq!(rt.ctx().model(HOSTED).user("?").await.unwrap().text().unwrap(), "hi");
    let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED])).build().unwrap();
    assert!(rt.ctx().model(HOSTED).user("?").await.unwrap_err().to_string().contains("only works in its own cloud"));
}

/// Gemini refuses a conversation in which the signature of a tool call is missing.
#[tokio::test]
async fn vertex() {
    const HOSTED: Model = Model::new("hosted", "vertex:eu/gemini-3.8-flash");
    let signature = json!({ "google": { "thought_signature": "c2ln" } });
    let call = |i: u32, id: &str, city: &str| json!({ "index": i, "id": id, "type": "function", "function": { "name": "weather", "arguments": json!({ "city": city }).to_string() } });
    let mut first = call(0, "c1", "Rome");
    first["extra_content"] = signature.clone();
    let wants = events(&[
        json!({ "choices": [{ "index": 0, "delta": { "tool_calls": [first, call(1, "c2", "Oslo")] } }] }),
        json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": "tool_calls" }] }),
    ]);
    let used = json!({ "prompt_tokens": 12, "completion_tokens": 1, "total_tokens": 43 });
    let says = events(&[json!({ "choices": [{ "index": 0, "delta": { "content": "Rome" }, "finish_reason": "stop" }], "usage": used })]);
    let run = |setting: &'static str, replies: Vec<(u16, String)>| {
        let seen = Seen::default();
        let (requests, replies) = (seen.clone(), Arc::new(Mutex::new(replies.into_iter())));
        let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED]))
            .var("MODEL_HOSTED", setting)
            .fetch_handler(move |req| {
                requests.lock().unwrap().push(req);
                let (status, body) = replies.lock().unwrap().next().expect("one more answer");
                async move { Ok(FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers: HeaderMap::new(), body: body.into() }) }
            })
            .build()
            .unwrap();
        (rt, seen)
    };

    let (rt, seen) = run("vertex:eu/gemini-3.8-flash", vec![wants, says.clone()]);
    let tool = Tool::new("weather", "The weather", json!({ "type": "object" }));
    let (answer, turns) = rt.ctx().model(HOSTED).user("Where is it warmer?").tool(tool).run(3, |_| async { Ok("28".to_owned()) }).await.unwrap();
    assert_eq!((answer.text().unwrap().as_str(), answer.model.as_str()), ("Rome", "vertex:google/gemini-3.8-flash"));
    assert_eq!((answer.usage.input, answer.usage.output), (12, 31), "with its thinking");
    assert_eq!(seen.lock().unwrap()[0].url, "https://vertex.test/locations/eu/endpoints/openapi/chat/completions");
    assert_eq!(body(&seen, 0)["model"], "google/gemini-3.8-flash");
    let calls = &body(&seen, 1)["messages"][1]["tool_calls"];
    assert_eq!((&calls[0]["extra_content"], calls[1].get("extra_content")), (&signature, None));

    // the conversation is stored, and another provider goes on with it
    let turns: Vec<Turn> = serde_json::from_str(&serde_json::to_string(&turns).unwrap()).unwrap();
    let (rt, seen) = run("openai:gpt", vec![says]);
    rt.ctx().model(HOSTED).turns(turns).user("Sure?").await.unwrap();
    let sent = body(&seen, 0);
    let calls = sent["messages"].as_array().unwrap().iter().find_map(|m| m.get("tool_calls")).unwrap();
    assert!(calls[0]["id"] == "c1" && calls[0].get("extra_content").is_none(), "{calls}");

    // Claude: the model is in the address, the version in the body
    let (rt, seen) = run("vertex:claude-opus-5-6", vec![claude_says("hi")]);
    assert_eq!(rt.ctx().model(HOSTED).user("?").await.unwrap().text().unwrap(), "hi");
    let sent = seen.lock().unwrap()[0].clone();
    let b = body(&seen, 0);
    assert_eq!(sent.url, "https://vertex.test/publishers/anthropic/models/claude-opus-5-6:streamRawPredict");
    assert!(sent.headers.get("anthropic-version").is_none() && b.get("model").is_none());
    assert_eq!((&b["anthropic_version"], &b["stream"]), (&json!("2026-10-21"), &json!(true)));

    // Google puts some errors in a list
    let (rt, _) = run("vertex:gemini-x", vec![(404, json!([{ "error": { "code": 404, "message": "no such model" } }]).to_string())]);
    let e = rt.ctx().model(HOSTED).user("?").await.unwrap_err().to_string();
    assert!(e.contains("404: no such model"), "{e}");
}

/// As a real Worker got it: usage in every event, but only the last one has all of it.
#[tokio::test]
async fn workers_ai() {
    const HOSTED: Model = Model::new("hosted", "workers-ai:@cf/google/gemma");
    let chunk = |delta: Value, why: Value, read: u32, wrote: u32| {
        json!({ "choices": [{ "index": 0, "delta": delta, "finish_reason": why }], "usage": { "prompt_tokens": read, "completion_tokens": wrote, "total_tokens": read + wrote } })
    };
    let says = events(&[
        chunk(json!({ "role": "assistant", "content": "", "reasoning_content": null }), Value::Null, 23, 0),
        chunk(json!({ "reasoning_content": "*" }), Value::Null, 0, 4),
        chunk(json!({ "content": "Rome", "reasoning_content": null }), Value::Null, 0, 1),
        chunk(json!({}), json!("stop"), 0, 0),
        json!({ "choices": [], "usage": { "prompt_tokens": 0, "completion_tokens": 1, "total_tokens": 1 } }),
        json!({ "response": "", "usage": { "prompt_tokens": 23, "completion_tokens": 57, "total_tokens": 80, "prompt_tokens_details": { "cached_tokens": 0 } } }),
    ]);
    let refused = json!({ "name": "AiError", "internalCode": 5007, "httpCode": 400, "message": "AiError: No such model" }).to_string();
    let vectors = json!({ "data": [[1.0, 0.0], [0.0, 1.0]], "meta": {} }).to_string();
    let seen = Seen::default();
    let replies = Arc::new(Mutex::new(vec![says.clone(), (400, refused), says, (200, vectors.clone()), (200, vectors)].into_iter()));
    let requests = seen.clone();
    let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED]))
        .fetch_handler(move |req| {
            requests.lock().unwrap().push(req);
            let (status, body) = replies.lock().unwrap().next().expect("one more answer");
            async move { Ok(FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers: HeaderMap::new(), body: body.into() }) }
        })
        .build()
        .unwrap();

    let answer = rt.ctx().model(HOSTED).user("?").await.unwrap();
    assert_eq!((answer.text().unwrap().as_str(), answer.usage.input, answer.usage.output), ("Rome", 23, 57));
    let sent = seen.lock().unwrap()[0].clone();
    assert_eq!((sent.url.as_str(), sent.service), ("https://workers-ai.test/@cf/google/gemma", Some("workers-ai")));
    let e = rt.ctx().model(HOSTED).user("?").await.unwrap_err().to_string();
    assert!(e.contains("answered 400: AiError: No such model"), "{e}");
    let call = Turn { role: rondine_models::Role::Assistant, parts: vec![rondine_models::Part::ToolCall(ToolCall { id: "c1".into(), name: "weather".into(), input: json!({}) })] };
    rt.ctx().model(HOSTED).user("?").turns([call]).user("!").await.unwrap();
    assert_eq!(body(&seen, 2)["messages"][1]["content"], "", "gpt-oss there refuses null");
    assert_eq!(rt.ctx().embed(HOSTED, &["a", "b"]).await.unwrap(), [[1.0, 0.0], [0.0, 1.0]]);
    assert_eq!(body(&seen, 3), json!({ "text": ["a", "b"] }));
    assert_eq!(rt.ctx().embed(HOSTED, &["a"]).await.unwrap_err().kind(), ErrorKind::Unavailable);
}

const HOSTED_NAME: &str = "bedrock:openai.gpt-oss-20b-1:0";

#[tokio::test]
async fn embeddings() {
    let answer = json!({"data": [{"index": 1, "embedding": [0.0, 1.0]}, {"index": 0, "embedding": [1.0, 0.0]}]}).to_string();
    let (rt, seen) = with(vec![(200, answer.clone()), (200, answer)]);
    assert_eq!(rt.ctx().embed(VECTORS, &["a", "b"]).await.unwrap(), [[1.0, 0.0], [0.0, 1.0]]);
    assert_eq!(body(&seen, 0), json!({"model": "small", "input": ["a", "b"], "encoding_format": "float"}));
    assert_eq!(rt.ctx().embed(VECTORS, &["a", "b", "c"]).await.unwrap_err().kind(), ErrorKind::Unavailable, "one is missing");
    assert_eq!(rt.ctx().embed(CLAUDE, &["a"]).await.unwrap_err().kind(), ErrorKind::Internal);
    assert!(rt.ctx().embed::<&str>(VECTORS, &[]).await.unwrap().is_empty());
}

/// One text in a request, and the vectors in the order of the texts.
#[tokio::test]
async fn embeddings_of_bedrock_and_vertex() {
    const HOSTED: Model = Model::new("hosted", "bedrock:amazon.titan-embed-text-v2:0");
    let run = |setting: &'static str| {
        let urls = Seen::default();
        let seen = urls.clone();
        let rt = LocalRuntime::builder(App::new("hosted").models([HOSTED]))
            .var("MODEL_HOSTED", setting)
            .fetch_handler(move |req| {
                let b: Value = serde_json::from_slice(&req.body).unwrap();
                seen.lock().unwrap().push(req);
                let answer = match (b["inputText"].as_str(), b["instances"][0]["content"].as_str()) {
                    (Some(t), _) => json!({ "embedding": [t.len()], "inputTextTokenCount": 1 }),
                    (_, Some(t)) => json!({ "predictions": [{ "embeddings": { "values": [t.len()] } }] }),
                    _ => json!({}),
                };
                async move { Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: answer.to_string().into() }) }
            })
            .build()
            .unwrap();
        (rt, urls)
    };
    let texts: Vec<String> = (1..30).map(|n| "x".repeat(n)).collect();
    let want: Vec<Vec<f32>> = (1..30).map(|n| vec![n as f32]).collect();
    for (setting, url) in [
        ("bedrock:amazon.titan-embed-text-v2:0", "https://bedrock.test/model/amazon.titan-embed-text-v2%3A0/invoke"),
        ("vertex:gemini-embedding-001", "https://vertex.test/publishers/google/models/gemini-embedding-001:predict"),
        ("vertex:eu/gemini-embedding-001", "https://vertex.test/locations/eu/publishers/google/models/gemini-embedding-001:predict"),
    ] {
        let (rt, seen) = run(setting);
        assert_eq!(rt.ctx().embed(HOSTED, &texts).await.unwrap(), want, "{setting}");
        assert_eq!(seen.lock().unwrap()[0].url, url);
    }
    let e = run("bedrock:cohere.embed-v4:0").0.ctx().embed(HOSTED, &["a"]).await.unwrap_err().to_string();
    assert!(e.contains("Titan"), "{e}");
}

#[tokio::test]
async fn an_environment_chooses_the_model() {
    for (setting, max) in [("openai:llama@http://localhost:11434/v1", "max_tokens"), ("openai:gpt-next", "max_completion_tokens"), ("openai:mine@https://x.openai.azure.com/openai/v1", "max_completion_tokens")] {
        let urls = Seen::default();
        let (seen, fake) = (urls.clone(), answers([Say::text("ciao")]));
        let rt = LocalRuntime::builder(app())
            .secret("ANTHROPIC_API_KEY", "x")
            .secret("OPENAI_API_KEY", "x")
            .var("MODEL_ASSISTANT", setting)
            .fetch_handler(move |r| {
                seen.lock().unwrap().push(r.clone());
                fake(r)
            })
            .build()
            .unwrap();
        assert_eq!(rt.ctx().model(CLAUDE).user("?").max_tokens(9).await.unwrap().text().unwrap(), "ciao");
        assert_eq!(body(&urls, 0)[max], 9);
    }
}

#[tokio::test]
async fn test_answers_work_for_both_providers() {
    for model in [CLAUDE, GPT] {
        let fake = answers([Say::tool("weather", json!({"city": "Roma"})).and_tool("weather", json!({"city": "Bari"})), Say::text("Warm.")]);
        let rt = LocalRuntime::builder(app()).secret("ANTHROPIC_API_KEY", "x").secret("OPENAI_API_KEY", "x").fetch_handler(fake).build().unwrap();
        let cities = Mutex::new(Vec::new());
        let done = rt.ctx().model(model).user("?").tool(weather()).run(2, |c| {
            cities.lock().unwrap().push(c.input["city"].clone());
            async { Ok("28".into()) }
        });
        assert_eq!(done.await.unwrap().0.text().unwrap(), "Warm.");
        assert_eq!(*cities.lock().unwrap(), ["Roma", "Bari"]);
        assert_eq!(rt.ctx().model(model).user("?").await.unwrap_err().kind(), ErrorKind::Internal, "no more answers");
    }
}

#[tokio::test]
async fn mistakes_in_the_app() {
    let (rt, _) = with(vec![]);
    assert_eq!(rt.ctx().model(CLAUDE).await.unwrap_err().kind(), ErrorKind::Invalid, "no question");
    let other = Model::new("unknown", "openai:x");
    assert!(rt.ctx().model(other).user("?").await.unwrap_err().message().contains("not registered"));
    assert!(std::panic::catch_unwind(|| App::new("x").models([Model::new("a", "gpt")])).is_err());
    assert!(std::panic::catch_unwind(|| App::new("x").models([CLAUDE, CLAUDE])).is_err());
}

#[tokio::test]
async fn images_and_files() {
    const GEMINI: &str = "openai:gemini@https://generativelanguage.googleapis.com/v1beta/openai";
    let hi = |media_type: &str| File::new(media_type, "hi");
    let ask = |ctx: &Ctx, m| ctx.model(m).user("What is it?").attach(hi("image/jpg; q=1")).attach(hi("application/pdf").named("a.pdf")).attach(hi("text/csv").named("a.csv"));
    let csv = json!({"type": "text", "text": "File `a.csv`:\n\nhi\n\nEnd of file `a.csv`."});
    let text = json!({"type": "text", "text": "What is it?"});
    let (jpeg, pdf) = ("data:image/jpeg;base64,aGk=", "data:application/pdf;base64,aGk=");

    let (rt, seen) = with(vec![claude_says("A cat."), claude_says("A cat.")]);
    ask(rt.ctx(), CLAUDE).await.unwrap();
    assert_eq!(
        body(&seen, 0)["messages"],
        json!([{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": "aGk="}},
            {"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": "aGk="}},
            csv, text,
        ]}])
    );
    // a tool shows something: the results stay in front
    let shown = Turn::results([Part::ToolResult { id: "t1".into(), content: "see the image".into(), failed: false }]).attach(hi("image/png"));
    let saved: Turn = serde_json::from_value(serde_json::to_value(&shown).unwrap()).unwrap();
    assert_eq!(saved, shown);
    rt.ctx().model(CLAUDE).turn(saved).await.unwrap();
    let content = body(&seen, 1)["messages"][0]["content"].clone();
    assert_eq!((&content[0]["type"], &content[1]["type"]), (&json!("tool_result"), &json!("image")));

    for (setting, pdf) in [
        ("openai:gpt", json!({"type": "file", "file": {"filename": "a.pdf", "file_data": pdf}})),
        (GEMINI, json!({"type": "image_url", "image_url": {"url": pdf}})),
    ] {
        let seen = Seen::default();
        let requests = seen.clone();
        let reply = answers([Say::text("A cat."), Say::text("A cat.")]);
        let rt = LocalRuntime::builder(app()).var("MODEL_OTHER", setting).secret("ANTHROPIC_API_KEY", "k").secret("OPENAI_API_KEY", "k");
        let rt = rt.fetch_handler(move |req| { requests.lock().unwrap().push(req.clone()); reply(req) }).build().unwrap();
        ask(rt.ctx(), GPT).await.unwrap();
        assert_eq!(body(&seen, 0)["messages"], json!([{"role": "user", "content": [{"type": "image_url", "image_url": {"url": jpeg}}, pdf, csv, text]}]));
        rt.ctx().model(GPT).turn(shown.clone()).await.unwrap();
        let messages = body(&seen, 1)["messages"].clone();
        assert_eq!((&messages[0]["role"], &messages[1]["role"], &messages[1]["content"][0]["type"]), (&json!("tool"), &json!("user"), &json!("image_url")));
    }

    // refused before anything is sent
    for wrong in [File::new("application/zip", "x"), File::new("text/plain", [0xff])] {
        assert_eq!(rt.ctx().model(GPT).user("?").attach(wrong).await.unwrap_err().kind(), ErrorKind::Invalid);
    }
    for setting in ["bedrock:some.model", "workers-ai:@cf/some/model"] {
        let rt = LocalRuntime::builder(app()).var("MODEL_OTHER", setting).secret("ANTHROPIC_API_KEY", "k").secret("OPENAI_API_KEY", "k").build().unwrap();
        let e = rt.ctx().model(GPT).user("?").attach(hi("application/pdf")).await.unwrap_err();
        assert_eq!((e.kind(), e.message()), (ErrorKind::Invalid, "this model can't read PDFs"), "{setting}");
    }
    let e = rt.ctx().model(CLAUDE).turn(Turn::assistant("x").attach(hi("image/png"))).user("?").await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Invalid);
    assert!(!format!("{:?}", hi("image/png")).contains("aGk"), "no file contents in logs");
}

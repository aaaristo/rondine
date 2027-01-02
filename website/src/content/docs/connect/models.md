---
title: Language models
description: "Ask a language model or make embeddings, with the provider chosen per environment."
---

Add the crate `rondine-models` to ask a language model, or to turn texts into vectors:

```rust
use rondine_models::prelude::*;

const ASSISTANT: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("MODEL_KEY");

App::new("shop").models([ASSISTANT])

// in any handler
let answer = ctx.model(ASSISTANT).system("Answer in one sentence.").user(&text).await?;
answer.text()?;
```

Every environment can use another model, without a change to the app:

```rust
Env::new().var("MODEL_ASSISTANT", "openai:<model>").secret("MODEL_KEY")
```

The setting is `provider:model`. The provider is `anthropic` or `openai`, and
`openai:<model>@https://example.com/v1` is any service with the same API as OpenAI, such as a model on your own
computer.

On AWS, `bedrock:<model>` is a model on Amazon Bedrock. It needs no key: `rondine up` allows the app's role to use
the model that the environment chose, and no other. If AWS asks you to accept a model's terms, do that first.

On Google Cloud, `vertex:<model>` is a model on Vertex AI, such as `vertex:eu/gemini-3.8-flash`, also without a key.
`eu` is the location; without one, the request goes to the target's region, which often doesn't have the newer
models. The newer Claude models are only in `eu`, `us` and `global`. Enable Claude models in Google's Model Garden first. Google has no
access control for single models, so `rondine up` allows the app to use all that the project has.

On Azure, `foundry:<resource>/<deployment>` is a model you deployed in Microsoft Foundry or Azure OpenAI, again
without a key. `rondine up` doesn't create the deployment, because that has its own capacity and price; it only
allows the app to use the resource. The name of a Claude deployment has to contain `claude`.

On Cloudflare, `workers-ai:<model>` is a model on Workers AI, such as `workers-ai:@cf/openai/gpt-oss-20b`, also without
a key: `rondine up` gives the Worker a binding to it. It works with the models whose answers have `choices` in
Cloudflare's documentation, and with embedding models.

These models only work on their own cloud, so give your local environment another one. In an environment with
several clouds, a target can have its own: `aws::target("aws-eu").var("MODEL_ASSISTANT", "bedrock:<model>")`.

## A list of models

If whoever deploys the app should decide how many models there are, declare a list instead. The environment fills it:

```rust
const TEAM: ModelList = ModelList::new("team", "strong = anthropic:claude-opus-5-6").key("MODEL_KEY");

App::new("helper").model_list(TEAM)

// the environment
Env::new()
    .var("MODELS_TEAM", "strong = bedrock:eu.anthropic.claude-opus-5-5, open = openai:<model>@https://openrouter.ai/api/v1 (OPENROUTER_KEY)")
    .secret("OPENROUTER_KEY")

// in a handler
let all = ctx.models(TEAM).list().await?;                 // to choose from: `name()`, and `is()` for what it is now
let chosen = ctx.models(TEAM).get(&role.model).await?;    // by a name that you stored
let answer = ctx.model(chosen).user(&text).await?;
```

- There are commas or line breaks between the models. Each has the settings from above, with a name in front. Without a name, it is called like its
  setting. A target can have a list of its own.
- In parentheses is the secret with its key, if it isn't the one that the app declared. Only the environment provides it: the app's code doesn't change.
- `rondine up` allows the app to use each listed model of the cloud, and no other.
- If a later deployment takes a model out of the list, `get` is a `NotFound` for its name. Only you know what is right then: take another one,
  or ask somebody to choose again. The same name can stand for another model after a deployment.

## What a question can have

- `.stream()` gives the answer while the model writes it; `examples/chat` sends it on to the browser. When the
  reader goes away, the request to the model ends too.
- `.schema(json_schema)` and `answer.json::<T>()` for answers with a fixed structure.
- `.tool(Tool::new(..))` and `.run(max, |call| ..)` let the model call your code until it has the answer.
- `.turns(saved)` continues a conversation. A `Turn` can be saved in a table.
- `.attach(File::new("image/png", bytes))` shows the model an image, a PDF or a text file. The model has to be able to
  read it: Claude, Gemini and OpenAI's newer models read images and PDFs, others often only images, or
  neither. On Bedrock only Claude gets PDFs.
- `ctx.embed(MODEL, &texts)` gives one vector for each text. Vectors of different models can't be compared,
  so a cloud's own embedding model isn't portable: on another cloud you would have to compute all vectors again.
- Without a key, while you develop: `.var("MODEL_ASSISTANT", "fake:any")` on a local environment repeats the question, gives the
  smallest JSON that fits a schema, and calls a tool for a line such as `/find_order {"id": 7}` in the question.

## In tests

`testing::model` answers instead of a model. It sees the question, so the order doesn't matter when several agents ask:

```rust
use rondine_models::testing::{self, Say};

LocalRuntime::builder(app())
    .secret("MODEL_KEY", "test")
    .fetch_handler(testing::model(|q| match q.results().next() {
        Some(found) => Say::text(format!("It is {found}.")).usage(900, 50),   // tokens, if your app has a limit
        None => Say::tool("find_order", json!({ "id": 7 })),
    }))
```

`q` has the model's name, the system prompt, the whole conversation, the tools and the schema. `testing::answers([..])` is shorter if the order is
known. To play other services as well, add `.fetch_handler_at("https://api.acme.com/", |req| ..)` for each address.

## Time and tokens

An answer may take up to 14 minutes, but a handler has its own [limit](/look-up/limits/): stream it, give the
endpoint a `timeout`, or ask in a message handler or a workflow step. How many tokens each answer took is in
`answer.usage` and in the log at the level `debug`. The code is the same with every model; the answers are not, so
try your prompts with each one you use.

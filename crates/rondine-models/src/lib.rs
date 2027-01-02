//! # rondine-models
//!
//! Language and embedding models for Rondine apps. The app says what it needs a model for; every
//! environment can choose another provider for it, without a change to the code.
//!
//! ```ignore
//! use rondine_models::prelude::*;
//!
//! const ASSISTANT: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("ANTHROPIC_API_KEY");
//!
//! pub fn app() -> App {
//!     App::new("shop").models([ASSISTANT]).endpoints(endpoints![summary])
//! }
//!
//! // in any handler
//! let answer = ctx.model(ASSISTANT).system("Answer in one sentence.").user(&text).await?;
//! answer.text()?;
//! ```
//!
//! **Choosing a model.** The setting is `provider:model`, or `provider:model@address` for another server
//! that speaks the same protocol:
//!
//! | Setting | |
//! |---|---|
//! | `anthropic:claude-opus-5-6` | Anthropic's Messages API |
//! | `openai:<model>` | OpenAI's Chat Completions and embeddings |
//! | `openai:<model>@https://example.com/v1` | any service with the same API, such as a model on your own computer |
//! | `bedrock:<model>` | a model on Amazon Bedrock, on AWS targets; needs no key |
//! | `vertex:<model>`, `vertex:<location>/<model>` | a model on Google's Vertex AI, on Google Cloud targets; needs no key |
//! | `foundry:<resource>/<deployment>` | a model you deployed in Microsoft Foundry or Azure OpenAI, on Azure targets; needs no key |
//! | `workers-ai:<model>` | a model on Workers AI, on Cloudflare targets; needs no key |
//! | `fake:any` | no model at all, on local targets; needs no key |
//!
//! **Models of the cloud itself** need no key: `rondine up` allows the app to use the ones its environment
//! chose. They only work on that cloud, so other environments, such as the local one, choose another model.
//! On Bedrock the model is its ID or the ID of an inference profile, `eu.anthropic.claude-opus-5-5`; a
//! profile may send requests to other Regions. Set [`Ask::max_tokens`] there: without it, every request
//! counts with the model's maximum against your quota.
//!
//! On Vertex AI the model is `gemini-3.8-flash`, `claude-opus-5-6`, or `publisher/model` for others. Without
//! a location the request goes to the target's region, which doesn't have every model: `gemini-3.8-flash`
//! isn't in `europe-west1`, for example, and the newer Claude models need `eu`, `us` or `global`. `global` may process a request anywhere. Google can't limit an app to
//! single models, so there `rondine up` allows it to use all that the project has.
//!
//! On Azure you deploy the model yourself, because a deployment has its own capacity and price. The setting has
//! the subdomain of the Azure AI resource and the name of the deployment. The name of a Claude deployment has
//! to contain `claude`. The app can use the whole resource; Azure has no access control for single deployments.
//!
//! On Cloudflare the model has its full name, `@cf/openai/gpt-oss-20b`. It has to be one whose answers have
//! `choices` in Cloudflare's documentation; the older format isn't supported.
//!
//! **Without a model,** to try an app with `rondine start`: `fake:any` repeats the question, or gives the smallest JSON that fits the
//! [schema](Ask::schema). If the last message has a line such as `/find_order {"id": 7}` and the app offers this tool, the fake model
//! calls it. It has no vectors. For tests see [`testing`].
//!
//! **Embedding models of a cloud** are not portable: vectors of different models can't be compared, so to move the
//! data to another cloud you have to compute all of them again. A model that you can reach from everywhere, with
//! `openai:`, avoids that. On Bedrock only Amazon's Titan text models work, on Vertex AI those with `predict`, such as
//! `gemini-embedding-001`. Both take one text in a request, so many texts are many requests.
//!
//! [`Model::new`] has the default. An environment replaces it with the variable `MODEL_<NAME>`, here
//! `.var("MODEL_ASSISTANT", "openai:..")`, and has its own value of the secret.
//!
//! **As many models as an environment lists.** A [`ModelList`] is for apps in which somebody picks a model for each purpose: whoever
//! deploys the app says which ones there are, and `ctx.models(TEAM).list()` and `.get(name)` read them.
//!
//! **Images and files.** `.user("What does it cost?").attach(File::new("application/pdf", bytes))`. The model has to
//! be able to read them: see [`File`]. They are part of the request, and of every later one in the same
//! conversation, so they cost time and tokens again each time, and providers limit their size: some clouds take
//! 5 MB for an image. To save a conversation, keep the files in a bucket rather than with the turns in a table.
//!
//! **What is the same everywhere** is the code. The answers are not: models differ in what they can do, so
//! try your prompts with each one you use.
//!
//! **Time.** Answers are always read while they arrive, so they may take up to 14 minutes. A handler has its
//! own limit: give an endpoint a `timeout`, return [`Ask::stream`] to the browser, or work in a message
//! handler or a workflow step. A request that fails before the answer starts is repeated twice.
//!
//! **Costs.** When the reader of a stream goes away, the request to the model ends as well. [`Usage`] is in
//! every answer, and in a log line at the level `debug`.

mod ask;
mod fake;
mod file;
mod listed;
mod provider;
#[doc(hidden)]
pub mod sse;
pub mod testing;
mod turn;

pub use ask::{Answer, Answers, Ask, Effort, Piece, Stop, Usage};
pub use file::File;
pub use listed::{AnyModel, ListedModel, ModelList, Models};
pub use turn::{Part, Role, ToolCall, Turn};

pub use rondine::Tool;

use rondine::hosted::ModelInfo;
use rondine::{App, Ctx, Result};

pub mod prelude {
    pub use crate::{Answer, AppModels, Effort, File, ListedModel, Model, ModelCtx, ModelList, Piece, Stop, Tool, ToolCall, Turn};
}

/// Something the app uses a model for. Make it a constant, and register it with [`AppModels::models`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Model {
    pub(crate) name: &'static str,
    pub(crate) default: &'static str,
    pub(crate) key: Option<&'static str>,
}

impl Model {
    /// `name` is what the app uses it for, such as `assistant`; `default` is the setting (see the
    /// [crate]) for environments that don't choose another one.
    pub const fn new(name: &'static str, default: &'static str) -> Self {
        Model { name, default, key: None }
    }

    /// The secret with the provider's API key. Several models can share one.
    pub const fn key(mut self, secret: &'static str) -> Self {
        self.key = Some(secret);
        self
    }

    /// What the app uses it for.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// The variable an environment sets to choose another model: `MODEL_ASSISTANT`.
    pub fn var(&self) -> String {
        format!("MODEL_{}", self.name.replace('-', "_").to_ascii_uppercase())
    }
}

/// `App::new("shop").models([ASSISTANT])`.
pub trait AppModels {
    /// Registers all models of the app, in one call. Declares a variable for each one, and their secrets.
    ///
    /// # Panics
    /// If a default setting is not valid, or two models have the same name.
    fn models(self, models: impl IntoIterator<Item = Model>) -> Self;
    /// Registers a list of models, which the environment sets.
    ///
    /// # Panics
    /// If its default is not valid, or there is another one with this name.
    fn model_list(self, list: ModelList) -> Self;
}

impl AppModels for App {
    fn models(mut self, models: impl IntoIterator<Item = Model>) -> Self {
        let mut keys = Vec::new();
        for m in models {
            if let Err(e) = provider::Setting::parse(m.default) {
                panic!("model `{}`: {}", m.name, e.message());
            }
            let var = m.var();
            assert!(!self.var_descriptors().iter().any(|v| v.name == var), "two models are named `{}`", m.name);
            // an app is built once per process
            let var: &'static str = Box::leak(var.into_boxed_str());
            self = self.var_or(var, m.default);
            if let Some(key) = m.key.filter(|k| !self.secret_descriptors().iter().any(|s| s.name == *k)) {
                self = self.secret(key);
                keys.push(key);
            }
            // a secret that the app uses for something else, too, is always needed
            let info = ModelInfo { var, key: m.key.filter(|k| keys.contains(k)), list: false };
            self = self.model_info(info);
        }
        self
    }
    fn model_list(mut self, list: ModelList) -> Self {
        if let Err(e) = list.read(list.default) {
            panic!("the list of models `{}`: {}", list.name, e.message());
        }
        let var = list.var();
        assert!(!self.var_descriptors().iter().any(|v| v.name == var), "two lists of models are named `{}`", list.name);
        let var: &'static str = Box::leak(var.into_boxed_str());
        self = self.var_or(var, list.default);
        // as above; a secret that a model has too is needed if either needs it
        let manifest = self.manifest();
        let known = manifest.secrets.iter().any(|s| Some(s.name) == list.key);
        let of_models = manifest.models.iter().any(|m| m.key == list.key);
        if let Some(key) = list.key.filter(|_| !known) {
            self = self.secret(key);
        }
        self.model_info(ModelInfo { var, key: list.key.filter(|_| !known || of_models), list: true })
    }
}

/// `ctx.model(ASSISTANT)`.
pub trait ModelCtx {
    /// Starts a question to a model.
    fn model(&self, model: impl Into<AnyModel>) -> Ask;
    /// The models that this environment lists: `ctx.models(TEAM).list().await?`.
    fn models(&self, list: ModelList) -> Models<'_>;
    /// Turns texts into vectors, one for each text and in the same order. Only vectors of the same model can
    /// be compared, so keep the model's name with them.
    fn embed<S: AsRef<str>>(&self, model: impl Into<AnyModel>, texts: &[S]) -> impl std::future::Future<Output = Result<Vec<Vec<f32>>>> + Send;
}

impl ModelCtx for Ctx {
    fn model(&self, model: impl Into<AnyModel>) -> Ask {
        Ask::new(self.clone(), model.into())
    }
    fn models(&self, list: ModelList) -> Models<'_> {
        Models { ctx: self, list }
    }
    fn embed<S: AsRef<str>>(&self, model: impl Into<AnyModel>, texts: &[S]) -> impl std::future::Future<Output = Result<Vec<Vec<f32>>>> + Send {
        let model = model.into();
        let texts: Vec<String> = texts.iter().map(|t| t.as_ref().to_owned()).collect();
        let ctx = self.clone();
        async move { provider::embed(&ctx, model, texts).await }
    }
}

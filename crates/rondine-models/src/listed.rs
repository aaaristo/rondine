use crate::provider::Setting;
use crate::Model;
use rondine::{Ctx, Error, Result};

/// Models that are chosen when deploying, however many there are: for an app in which an admin picks one of them for each purpose. Make it
/// a constant, register it with [`AppModels::model_list`](crate::AppModels::model_list), and read it with
/// [`ModelCtx::models`](crate::ModelCtx::models).
///
/// The environment sets the variable `MODELS_<NAME>`, with commas or line breaks between the models:
///
/// ```ignore
/// Env::new()
///     .var("MODELS_TEAM", "strong = anthropic:claude-opus-5-6, open = openai:qwen/qwen3@https://openrouter.ai/api/v1 (OPENROUTER_KEY)")
///     .secret("MODEL_KEY")
///     .secret("OPENROUTER_KEY")
/// ```
///
/// Each one is a [setting](crate) with the app's name for it in front; without a name it is called like its setting. A model with a key of its own
/// has the name of the secret in parentheses. Only the environment provides that secret; the app doesn't need to know it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelList {
    pub(crate) name: &'static str,
    pub(crate) default: &'static str,
    pub(crate) key: Option<&'static str>,
}

impl ModelList {
    /// `default` is for environments that don't set the variable, and may be empty.
    pub const fn new(name: &'static str, default: &'static str) -> Self {
        ModelList { name, default, key: None }
    }

    /// The secret with the key of all models that don't name another one. Environments in which none needs it don't need to provide it.
    pub const fn key(mut self, secret: &'static str) -> Self {
        self.key = Some(secret);
        self
    }

    /// The variable with the list: `MODELS_TEAM`.
    pub fn var(&self) -> String {
        format!("MODELS_{}", self.name.replace('-', "_").to_ascii_uppercase())
    }

    pub(crate) fn read(&self, text: &str) -> Result<Vec<ListedModel>> {
        let one = |m: &rondine::hosted::Listed<'_>| {
            Setting::parse(m.setting)?;
            Ok(ListedModel { name: m.name.to_owned(), setting: m.setting.to_owned(), key: m.key.or(self.key).map(str::to_owned) })
        };
        rondine::hosted::list(text)?.iter().map(one).collect()
    }
}

/// A model of a [`ModelList`], for [`ctx.model(..)`](crate::ModelCtx::model). Store its [`name`](Self::name), and get it again with
/// [`Models::get`], so that a model that is no longer in the list isn't used any more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedModel {
    name: String,
    setting: String,
    key: Option<String>,
}

impl ListedModel {
    /// What the list calls it: to show, and to store.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What it is now, such as `anthropic:claude-opus-5-6`, without an address.
    pub fn is(&self) -> String {
        Setting::parse(&self.setting).map(|s| s.name()).unwrap_or_default()
    }
}

/// The models of a [`ModelList`] in this environment.
pub struct Models<'a> {
    pub(crate) ctx: &'a Ctx,
    pub(crate) list: ModelList,
}

impl Models<'_> {
    /// All of them, in the order of the list.
    pub async fn list(&self) -> Result<Vec<ListedModel>> {
        let var = self.list.var();
        let text = self.ctx.var(&var).ok_or_else(|| Error::internal(format!("the list of models `{}` is not registered: add it with `App::model_list`", self.list.name)))?;
        self.list.read(&text).map_err(|e| Error::internal(format!("{var}: {}", e.message())))
    }

    /// The one with this name. `NotFound` if there is none, for example because a later deployment took it out.
    pub async fn get(&self, name: &str) -> Result<ListedModel> {
        let found = self.list().await?.into_iter().find(|m| m.name == name);
        found.ok_or_else(|| Error::not_found(format!("the model `{name}` is not in the list `{}`", self.list.name)))
    }
}

/// What [`ctx.model(..)`](crate::ModelCtx::model) takes: a [`Model`] or a [`ListedModel`].
#[derive(Debug, Clone)]
pub struct AnyModel(Which);

#[derive(Debug, Clone)]
enum Which {
    Declared(Model),
    Listed(ListedModel),
}

impl From<Model> for AnyModel {
    fn from(m: Model) -> Self {
        AnyModel(Which::Declared(m))
    }
}
impl From<ListedModel> for AnyModel {
    fn from(m: ListedModel) -> Self {
        AnyModel(Which::Listed(m))
    }
}
impl From<&ListedModel> for AnyModel {
    fn from(m: &ListedModel) -> Self {
        m.clone().into()
    }
}

impl AnyModel {
    /// For errors: where its setting is.
    pub(crate) fn var(&self) -> String {
        match &self.0 {
            Which::Declared(m) => m.var(),
            Which::Listed(m) => format!("model `{}`", m.name),
        }
    }
    pub(crate) fn key(&self) -> Option<&str> {
        match &self.0 {
            Which::Declared(m) => m.key,
            Which::Listed(m) => m.key.as_deref(),
        }
    }
    pub(crate) fn setting(&self, ctx: &Ctx) -> Result<Setting> {
        let text = match &self.0 {
            Which::Declared(m) => ctx.var(&m.var()).ok_or_else(|| Error::internal(format!("model `{}` is not registered: add it to `App::models`", m.name)))?,
            Which::Listed(m) => m.setting.clone(),
        };
        Setting::parse(&text).map_err(|e| Error::internal(format!("{}: {}", self.var(), e.message())))
    }
}

//! The input of a tool: one object, made of everything that the endpoint takes. `#[endpoint(.., mcp)]` uses this.

use rondine::app::{EndpointTool, Inputs};
use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde_json::{json, Map, Value};

/// Collects the schemas of one endpoint. They share their definitions.
pub struct Schemas {
    generator: SchemaGenerator,
    inputs: Inputs,
}

impl Default for Schemas {
    fn default() -> Self {
        Schemas { generator: SchemaSettings::draft2020_12().into_generator(), inputs: Inputs::default() }
    }
}

impl Schemas {
    /// `kind` is a type of JSON Schema.
    pub fn path(mut self, name: &'static str, kind: &str) -> Self {
        self.inputs.path.push((name, json!({ "type": kind })));
        self
    }
    pub fn query<T: JsonSchema>(mut self) -> Self {
        self.inputs.query = Some(T::json_schema(&mut self.generator).into());
        self
    }
    pub fn body<T: JsonSchema>(mut self) -> Self {
        self.inputs.body = Some(T::json_schema(&mut self.generator).into());
        self
    }
    pub fn done(mut self) -> Inputs {
        self.inputs.definitions = self.generator.take_definitions(true);
        self.inputs
    }
}

/// Where the inputs of a call go.
pub(crate) struct Request {
    pub path: Vec<(String, String)>,
    pub query: Option<String>,
    pub body: Option<Value>,
}

/// The fields of a struct's schema.
fn fields<'a>(part: &'a Option<Value>, what: &str) -> Result<Option<&'a Map<String, Value>>, String> {
    let Some(schema) = part else { return Ok(None) };
    if schema["type"] != "object" {
        return Err(format!("its {what} has to be a struct with named fields"));
    }
    if ["oneOf", "anyOf", "allOf", "$ref"].iter().any(|k| schema.get(k).is_some()) {
        return Err(format!("its {what} has to be a plain struct. Put an enum into a field of its own"));
    }
    static NONE: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);
    Ok(Some(schema["properties"].as_object().unwrap_or(&NONE)))
}

/// Whether fields that the schema doesn't name are fine: a flattened map takes them.
fn open(body: &Option<Value>) -> bool {
    body.as_ref().and_then(|b| b.get("additionalProperties")).is_some_and(|a| *a != false)
}

/// The JSON Schema of the whole input, or what is wrong with it.
pub(crate) fn schema(tool: &EndpointTool) -> Result<Value, String> {
    let inputs = (tool.inputs)();
    let (mut properties, mut required) = (Map::new(), Vec::new());
    let mut add = |name: &str, schema: &Value, must: bool| {
        if must {
            required.push(Value::from(name));
        }
        match properties.insert(name.to_owned(), schema.clone()) {
            None => Ok(()),
            Some(_) => Err(format!("it has two inputs named `{name}`")),
        }
    };
    for (name, schema) in &inputs.path {
        add(name, schema, true)?;
    }
    for (part, what) in [(&inputs.query, "query"), (&inputs.body, "JSON body")] {
        let must = |name: &str| part.as_ref().and_then(|p| p["required"].as_array()).is_some_and(|r| r.iter().any(|n| n == name));
        for (name, schema) in fields(part, what)?.into_iter().flatten() {
            add(name, schema, must(name))?;
        }
    }
    for (name, text) in tool.described {
        let input = properties.get_mut(*name).ok_or_else(|| format!("`inputs(..)` describes `{name}`, which is no input"))?;
        // a field of any kind has `true` as its schema
        match input {
            Value::Object(o) => drop(o.insert("description".to_owned(), (*text).into())),
            other => *other = json!({ "description": text }),
        }
    }
    let mut all = json!({ "type": "object", "properties": properties, "additionalProperties": open(&inputs.body) });
    if !required.is_empty() {
        all["required"] = required.into();
    }
    if !inputs.definitions.is_empty() {
        all["$defs"] = inputs.definitions.into();
    }
    Ok(all)
}

/// Sorts the input of a call. The endpoint checks the values. The error is for the model.
pub(crate) fn split(tool: &EndpointTool, mut input: Map<String, Value>) -> Result<Request, String> {
    let inputs = (tool.inputs)();
    let text = |name: &str, v: Value| match v {
        Value::String(s) => Ok(s),
        Value::Number(_) | Value::Bool(_) => Ok(v.to_string()),
        _ => Err(format!("the input `{name}` must be text, a number or true/false")),
    };
    let mut path = Vec::new();
    for (name, _) in &inputs.path {
        let value = text(name, input.remove(*name).ok_or_else(|| format!("the input `{name}` is missing"))?)?;
        if value.is_empty() {
            return Err(format!("the input `{name}` is empty"));
        }
        path.push(((*name).to_owned(), value));
    }
    let mut query = None;
    if let Some(known) = fields(&inputs.query, "query")? {
        let mut pairs = Vec::new();
        for name in known.keys() {
            match input.remove(name) {
                None | Some(Value::Null) => {}
                Some(v) => pairs.push((name, text(name, v)?)),
            }
        }
        query = Some(serde_urlencoded::to_string(pairs).map_err(|e| e.to_string())?).filter(|q| !q.is_empty());
    }
    let known = fields(&inputs.body, "JSON body")?;
    if let Some(name) = input.keys().find(|k| known.is_none_or(|o| !o.contains_key(*k)) && !open(&inputs.body)) {
        return Err(format!("there is no input `{}`", crate::clean::short(name, 100)));
    }
    Ok(Request { path, query, body: known.map(|_| input.into()) })
}

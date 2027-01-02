//! Signing in with `cf`, Cloudflare's CLI.
//!
//! `cf` has no command that prints the token of its login, so Rondine asks it to create an API
//! token: for one account, with the permissions in [`REQUIRED`] and [`OPTIONAL`], valid for an
//! hour at most. It is kept in memory, shared by the targets of a command, and deleted when the
//! last of them is done. After a Ctrl-C it stays until it expires, except in `rondine logs --follow`.

use super::build::Tools;
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

/// Permission groups a deployment can't do without.
const REQUIRED: [&str; 5] = ["Account Settings Read", "Workers Scripts Write", "D1 Write", "Queues Write", "Workers R2 Storage Write"];
/// Only `rondine metrics`, `rondine logs` and apps with jobs need these.
const OPTIONAL: [&str; 3] = ["Account Analytics Read", "Workers Observability Read", "Workers Containers Write"];

/// For the whole zones of the account: only targets with a domain need these.
const ON_ZONES: [&str; 1] = ["Zone Read"];
/// Also for the zones, and only in the token of [`Temporary::for_emails`].
const EMAIL_RULES: &str = "Email Routing Rules Write";

const LIFETIME: Duration = Duration::from_secs(3600);
/// A new token replaces one that is older than this, so that none expires in use.
const REPLACE_AFTER: Duration = Duration::from_secs(50 * 60);
/// Cloudflare may refuse a new token for a moment.
const SETTLING: Duration = Duration::from_secs(15);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Created {
    id: String,
    value: String,
    at: Instant,
}

/// A temporary API token, replaced when it gets old and deleted on drop.
pub(crate) struct Temporary {
    tools: Tools,
    account: String,
    now: Mutex<Created>,
    /// May also change email rules.
    with_rules: bool,
    /// The one that may, once something needed it. It goes with this one.
    emails: Mutex<Option<Arc<Temporary>>>,
}

impl Temporary {
    /// The temporary token for `account`, created if this process has none yet.
    pub fn shared(tools: &Tools, account: &str) -> Result<Arc<Self>> {
        static ALL: Mutex<Option<HashMap<String, Weak<Temporary>>>> = Mutex::new(None);
        // held while creating, so that two targets don't create two
        let mut all = lock(&ALL);
        let all = all.get_or_insert_with(HashMap::new);
        if let Some(t) = all.get(account).and_then(Weak::upgrade) {
            return Ok(t);
        }
        let t = Arc::new(Self::new(tools, account, false)?);
        all.insert(account.to_owned(), Arc::downgrade(&t));
        Ok(t)
    }

    fn new(tools: &Tools, account: &str, with_rules: bool) -> Result<Self> {
        let now = Mutex::new(create(tools, account, with_rules)?);
        Ok(Temporary { tools: tools.clone(), account: account.to_owned(), now, with_rules, emails: Mutex::default() })
    }

    /// Another token, which may also change the email rules of the account's domains: most apps have no mailboxes, and theirs
    /// shouldn't be able to.
    pub fn for_emails(&self) -> Result<Arc<Self>> {
        let mut emails = lock(&self.emails);
        if let Some(t) = &*emails {
            return Ok(t.clone());
        }
        let t = Arc::new(Self::new(&self.tools, &self.account, true)?);
        *emails = Some(t.clone());
        Ok(t)
    }

    pub fn token(&self) -> Result<String> {
        let mut now = lock(&self.now);
        if now.at.elapsed() > REPLACE_AFTER {
            let old = std::mem::replace(&mut *now, create(&self.tools, &self.account, self.with_rules)?);
            delete(&self.tools, &self.account, &old.id);
        }
        Ok(now.value.clone())
    }

    /// Whether a refusal may only mean that Cloudflare doesn't know the token everywhere yet.
    pub fn settling(&self) -> bool {
        lock(&self.now).at.elapsed() < SETTLING
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        let id = lock(&self.now).id.clone();
        delete(&self.tools, &self.account, &id);
    }
}

fn create(tools: &Tools, account: &str, with_rules: bool) -> Result<Created> {
    let groups = cf_json(tools.users_cf(account).args(["accounts", "tokens", "permission-groups", "list"]))?;
    let policies = policies(account, &groups, with_rules)?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let expires = expiry((now + LIFETIME).as_secs());
    let made = cf_json(tools.users_cf(account).args([
        "accounts", "tokens", "create", "--name", "rondine (temporary)", "--expires-on", &expires, "--policies", &policies.to_string(),
    ]))?;
    match (made["id"].as_str(), made["value"].as_str()) {
        (Some(id), Some(value)) => Ok(Created { id: id.to_owned(), value: value.to_owned(), at: Instant::now() }),
        // never print the answer: it may hold the token
        _ => Err(Error::unavailable("cf created an API token, but did not return it")),
    }
}

/// Seconds since 1970 as Cloudflare wants them: it refuses a time with milliseconds.
fn expiry(secs: u64) -> String {
    Timestamp::from_millis(secs as i64 * 1000).to_string().replace(".000Z", "Z")
}

/// Best effort: the token expires by itself.
fn delete(tools: &Tools, account: &str, id: &str) {
    if let Err(e) = cf_json(tools.users_cf(account).args(["accounts", "tokens", "delete", id, "--force"])) {
        eprintln!("warning: the temporary Cloudflare API token {id} was not deleted; it expires within an hour: {}", e.message());
    }
}

/// Everything the token may do, on one account.
fn policies(account: &str, groups: &Value, with_rules: bool) -> Result<Value> {
    let find_on = |name: &str, scope: &str| {
        groups.as_array()?.iter().find(|g| {
            let fits = g["scopes"].as_array().is_some_and(|s| s.iter().any(|s| s == scope));
            g["name"] == name && fits && g["is_selectable"] != Value::Bool(false)
        })?["id"]
            .as_str()
    };
    let find = |name: &str| find_on(name, "com.cloudflare.api.account");
    let missing: Vec<&str> = REQUIRED.into_iter().filter(|n| find(n).is_none()).collect();
    if !missing.is_empty() {
        return Err(Error::invalid(format!("your Cloudflare role cannot give a token these permissions: {}", missing.join(", "))));
    }
    let ids: Vec<Value> = REQUIRED.into_iter().chain(OPTIONAL).filter_map(find).map(|id| json!({ "id": id })).collect();
    let resource = format!("com.cloudflare.api.account.{account}");
    let mut policies = vec![json!({ "effect": "allow", "permission_groups": ids, "resources": { (resource.as_str()): "*" } })];
    let zones: Vec<Value> = ON_ZONES.into_iter().chain(with_rules.then_some(EMAIL_RULES)).filter_map(|n| find_on(n, "com.cloudflare.api.account.zone")).map(|id| json!({ "id": id })).collect();
    if !zones.is_empty() {
        policies.push(json!({ "effect": "allow", "permission_groups": zones, "resources": { (resource): { "com.cloudflare.api.account.zone.*": "*" } } }));
    }
    Ok(Value::Array(policies))
}

/// Runs `cf` and parses what it prints. Errors never contain its standard output.
fn cf_json(cmd: &mut Command) -> Result<Value> {
    let out = cmd.stdin(Stdio::null()).output().map_err(|e| Error::unavailable(format!("cannot run cf: {e}")))?;
    if !out.status.success() {
        return Err(Error::invalid(format!("cf: {}", failure(&String::from_utf8_lossy(&out.stderr)))));
    }
    serde_json::from_slice(&out.stdout).map_err(|_| Error::unavailable("cf did not answer with JSON"))
}

/// The message in what `cf` prints when it fails: `{"error":{"message":..}}`, or text.
fn failure(stderr: &str) -> String {
    let message = stderr.lines().find_map(|l| {
        let v: Value = serde_json::from_str(l.trim()).ok()?;
        v["error"]["message"].as_str().map(str::to_owned)
    });
    let text = message.unwrap_or_else(|| stderr.trim().to_owned());
    // a refused request is repeated on the first line, and the reasons follow as a list
    let reasons: Vec<&str> = text.lines().filter_map(|l| l.strip_prefix("  - ")).collect();
    let short = if reasons.is_empty() { text.lines().next().unwrap_or("failed").to_owned() } else { reasons.join("; ") };
    short.chars().take(300).collect()
}

/// Whether the user is signed in to `cf`.
pub(super) fn signed_in(mut whoami: Command) -> bool {
    cf_json(whoami.args(["auth", "whoami", "--json"])).is_ok_and(|v| v["authenticated"] == true)
}

/// Whether the login has the permission to create API tokens, which is off unless the user turns it on.
pub(super) fn creates_tokens(mut whoami: Command) -> bool {
    cf_json(whoami.args(["auth", "whoami", "--json"])).is_ok_and(|v| has_token_scope(&v))
}

fn has_token_scope(whoami: &Value) -> bool {
    whoami["scopes"].as_array().is_some_and(|s| s.iter().any(|s| s == "account_api_tokens:create"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(name: &str, selectable: bool) -> Value {
        json!({ "id": format!("id of {name}"), "name": name, "scopes": ["com.cloudflare.api.account"], "is_selectable": selectable })
    }

    #[test]
    fn a_token_is_for_one_account_and_only_what_rondine_needs() {
        let mut all: Vec<Value> = REQUIRED.into_iter().map(|n| group(n, true)).collect();
        all.push(group("Billing Write", true));
        all.push(group("Account Analytics Read", false));
        let p = policies("acc", &json!(all), false).unwrap();
        assert_eq!(p[0]["resources"], json!({ "com.cloudflare.api.account.acc": "*" }));
        assert_eq!(p[0]["permission_groups"].as_array().unwrap().len(), REQUIRED.len());
        assert!(!p.to_string().contains("Billing"));
        assert_eq!(p.as_array().unwrap().len(), 1);

        // zones need a policy of their own
        let zone = |name: &str| json!({ "id": format!("id of {name}"), "name": name, "scopes": ["com.cloudflare.api.account.zone"] });
        all.extend([zone("Zone Read"), zone("DNS Write")]);
        let p = policies("acc", &json!(all), false).unwrap();
        assert_eq!(p[1], json!({ "effect": "allow", "permission_groups": [{ "id": "id of Zone Read" }], "resources": { "com.cloudflare.api.account.acc": { "com.cloudflare.api.account.zone.*": "*" } } }));

        all.push(zone(EMAIL_RULES));
        let zones = |with_rules| policies("acc", &json!(all), with_rules).unwrap()[1]["permission_groups"].as_array().unwrap().len();
        assert_eq!((zones(false), zones(true)), (1, 2), "only for apps with mailboxes");

        all[2] = group("D1 Write", false);
        assert!(policies("acc", &json!(all), false).unwrap_err().message().contains("D1 Write"));
    }

    #[test]
    fn expiry_has_no_milliseconds() {
        assert_eq!(expiry(1_136_073_600), "2006-01-01T00:00:00Z");
    }

    #[test]
    fn token_scope() {
        assert!(has_token_scope(&json!({ "scopes": ["d1:write", "account_api_tokens:create"] })));
        assert!(!has_token_scope(&json!({ "scopes": ["d1:write"] })));
        assert!(!has_token_scope(&json!({})));
    }

    #[test]
    fn failures() {
        assert_eq!(failure("\n{\"error\":{\"kind\":\"command\",\"message\":\"No token.\\n\\nPlease\"}}\n"), "No token.");
        assert_eq!(failure("boom\nmore"), "boom");
        assert_eq!(failure(r#"{"error":{"message":"- These rules must pass for `{ .. }`\n  - expires_on must be a valid date/time"}}"#), "expires_on must be a valid date/time");
        assert_eq!(failure(""), "failed");
    }

    /// A stand-in for `cf` that writes down its arguments.
    #[cfg(unix)]
    #[test]
    fn one_token_per_command_deleted_at_the_end() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("rn-cf-cli-{}", std::process::id()));
        let tools = Tools { root: root.clone() };
        let bin = tools.cf();
        std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
        let groups = json!(REQUIRED.into_iter().map(|n| group(n, true)).collect::<Vec<_>>());
        let script = format!(
            "#!/bin/sh\necho \"$CLOUDFLARE_ACCOUNT_ID $3 $4\" >> '{}/log'\ncase $3 in\npermission-groups) echo '{groups}';;\ncreate) echo '{{\"id\":\"t1\",\"value\":\"secret\"}}';;\n*) echo '{{}}';;\nesac\n",
            root.display()
        );
        std::fs::write(&bin, script).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let a = Temporary::shared(&tools, "acc").unwrap();
        let b = Temporary::shared(&tools, "acc").unwrap();
        assert_eq!((a.token().unwrap(), b.token().unwrap()), ("secret".to_owned(), "secret".to_owned()));
        assert!(a.settling());
        drop(a);
        let log = || std::fs::read_to_string(root.join("log")).unwrap();
        assert_eq!(log(), "acc permission-groups list\nacc create --name\n");
        // one more for emails, however many rules there are, and it goes too
        b.for_emails().unwrap();
        b.for_emails().unwrap();
        assert_eq!(log().matches("create").count(), 2);
        drop(b);
        assert_eq!(log().matches("acc delete t1\n").count(), 2);
        std::fs::remove_dir_all(&root).unwrap();
    }
}

//! Who may call a private app, and how this app calls others.
//!
//! By default the called app asks for a function key: every caller gets its own, which its deploy
//! creates on the called app and stores in the caller's Key Vault. With an app registration the
//! called app accepts Entra ID tokens instead, from the managed identities of its callers only
//! (App Service authentication). A tag on the called function app says which of the two it is, so
//! callers need no configuration.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, tag_map, Clients, Ids, API_WEB};
use crate::util::{pct, transport};
use base64::Engine;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

const GRAPH: &str = "https://graph.microsoft.com/v1.0";
const GRAPH_SCOPE: &str = "https://graph.microsoft.com/.default";
/// On the function app: the client ID of the registration whose tokens it accepts.
pub(super) const REGISTRATION_TAG: &str = "rondine:registration";
/// App Service's limit for the list of accepted identities.
const MAX_IDENTITIES_LEN: usize = 500;

/// How an app is called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Access {
    /// With a function key from the caller's Key Vault.
    Key,
    /// With a token for the app registration with this client ID.
    Registration(String),
}

impl Access {
    /// What the app's tag says.
    fn of(site: &Value) -> Access {
        tag_map(site).get(REGISTRATION_TAG).map_or(Access::Key, |id| Access::Registration(id.clone()))
    }
    /// The address the running app gets; see [`crate::platform`].
    pub(super) fn address(&self, app: &str, host: &str) -> String {
        match self {
            Access::Key => format!("key:{}@https://{host}", key_secret(app)),
            Access::Registration(id) => format!("entra:{id}@https://{host}"),
        }
    }
}

/// The caller's Key Vault secret with the key of `app`.
pub(super) fn key_secret(app: &str) -> String {
    format!("rondine-call-{app}")
}

/// The caller's key on the called app.
fn key_name(caller: &Names) -> String {
    format!("rondine-{}", caller.base)
}

/// An app this one calls, as it is deployed now.
pub(super) struct CalledApp {
    pub name: String,
    /// Its function app.
    pub site_name: String,
    site: String,
    pub access: Access,
}

/// The apps `m` calls that Rondine deploys; `None` for one that is not deployed yet.
pub(super) async fn called_apps(c: &Clients, t: &TargetSpec, m: &ManifestSpec, sub: &str) -> Result<Vec<(String, TargetSpec, Option<CalledApp>)>> {
    let mut out = Vec::new();
    for (name, at) in t.deployed_callees(&m.calls) {
        let n = Names::new(&at);
        let site = Ids::new(sub, &n).site(&n);
        let found = match c.arm.get(&site, API_WEB).await? {
            Some(s) => {
                check_owner("function app", &n.function_app(), &tag_map(&s), &at)?;
                Some(CalledApp { name: name.clone(), site_name: n.function_app(), site, access: Access::of(&s) })
            }
            None => None,
        };
        out.push((name, at, found));
    }
    Ok(out)
}

pub(super) fn access_of<'a>(apps: impl IntoIterator<Item = &'a CalledApp>) -> BTreeMap<String, Access> {
    apps.into_iter().map(|a| (a.name.clone(), a.access.clone())).collect()
}

/// The key everyone with access to the function app can read.
pub(super) async fn default_key(c: &Clients, site: &str) -> Result<String> {
    let keys = c.arm.post(&format!("{site}/host/default/listKeys"), API_WEB, None).await?;
    keys["functionKeys"]["default"].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable("the function app has no default key"))
}

/// The caller's key on the called app, if it has one.
pub(super) async fn find_key(c: &Clients, app: &CalledApp, caller: &Names) -> Result<Option<String>> {
    let keys = c.arm.post(&format!("{}/host/default/listKeys", app.site), API_WEB, None).await?;
    Ok(keys["functionKeys"][key_name(caller)].as_str().map(str::to_owned))
}

/// The caller's key on the called app; Azure generates it the first time.
pub(super) async fn ensure_key(c: &Clients, app: &CalledApp, caller: &Names) -> Result<String> {
    if let Some(k) = find_key(c, app, caller).await? {
        return Ok(k);
    }
    let name = key_name(caller);
    c.arm.put_plain(&format!("{}/host/default/functionKeys/{name}", app.site), API_WEB, &json!({ "properties": { "name": name } })).await?;
    for _ in 0..12 {
        if let Some(k) = find_key(c, app, caller).await? {
            return Ok(k);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    Err(Error::unavailable(format!("function app `{}` did not accept a key for this app; run `rondine up` again", app.site_name)))
}

fn auth_path(site: &str) -> String {
    format!("{site}/config/authsettingsV2")
}

/// The identities the called app accepts.
fn identities(auth: &Value) -> Vec<String> {
    auth["properties"]["identityProviders"]["azureActiveDirectory"]["validation"]["defaultAuthorizationPolicy"]["allowedPrincipals"]["identities"]
        .as_array()
        .map(|l| l.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
        .unwrap_or_default()
}

/// Authentication that lets in `identities` only. The list must never be empty: App Service would
/// then accept every identity of the tenant.
fn auth_body(tenant: &str, client_id: &str, uri: Option<&str>, identities: &[String]) -> Result<Value> {
    if identities.is_empty() {
        return Err(Error::internal("a private app needs at least one accepted identity"));
    }
    if identities.iter().map(|i| i.len() + 1).sum::<usize>() > MAX_IDENTITIES_LEN {
        return Err(Error::limit_exceeded("too many apps call this private app: App Service accepts about 13 identities with an app registration; use function keys instead"));
    }
    let mut audiences = vec![client_id.to_owned(), format!("api://{client_id}")];
    audiences.extend(uri.map(str::to_owned));
    Ok(json!({ "properties": {
        "platform": { "enabled": true },
        "globalValidation": { "requireAuthentication": true, "unauthenticatedClientAction": "Return401",
            // the app itself checks these requests
            "excludedPaths": [rondine::operate::ROUTE, rondine::fan_out::ROUTE] },
        "httpSettings": { "requireHttps": true },
        "login": { "tokenStore": { "enabled": false } },
        "identityProviders": { "azureActiveDirectory": {
            "enabled": true,
            "registration": { "openIdIssuer": format!("https://sts.windows.net/{tenant}/v2.0"), "clientId": client_id },
            "validation": {
                "allowedAudiences": audiences,
                "defaultAuthorizationPolicy": { "allowedPrincipals": { "identities": identities } }
            }
        }}
    }}))
}

/// Makes the function app accept tokens for `reg` from its callers (and itself), or turns this off.
pub(super) async fn protect(c: &Clients, site: &str, own: &str, tenant: &str, reg: Option<&Registration>) -> Result<bool> {
    let have = c.arm.get(&auth_path(site), API_WEB).await?.unwrap_or(Value::Null);
    let on = have["properties"]["platform"]["enabled"] == true;
    let body = match reg {
        None if !on => return Ok(false),
        None => json!({ "properties": { "platform": { "enabled": false } } }),
        Some(r) => {
            // callers were added by their own deploys
            let mut who = if on { identities(&have) } else { Vec::new() };
            if !who.iter().any(|i| i == own) {
                who.push(own.to_owned());
            }
            auth_body(tenant, &r.client_id, r.uri.as_deref(), &who)?
        }
    };
    c.arm.put_plain(&auth_path(site), API_WEB, &body).await?;
    Ok(true)
}

pub(super) async fn accepts(c: &Clients, app: &CalledApp, principal: &str) -> Result<bool> {
    let auth = c.arm.get(&auth_path(&app.site), API_WEB).await?.unwrap_or(Value::Null);
    Ok(identities(&auth).iter().any(|i| i == principal))
}

/// Adds the caller's identity to those the called app accepts, or takes it out.
async fn set_accepted(c: &Clients, app: &CalledApp, principal: &str, accept: bool) -> Result<()> {
    let mut auth = c.arm.get(&auth_path(&app.site), API_WEB).await?.unwrap_or(Value::Null);
    let mut who = identities(&auth);
    if who.iter().any(|i| i == principal) == accept {
        return Ok(());
    }
    if who.is_empty() {
        return Err(Error::conflict(format!("the authentication of function app `{}` was changed; deploy `{}` again first", app.site_name, app.name)));
    }
    if accept {
        who.push(principal.to_owned());
    } else {
        who.retain(|i| i != principal);
    }
    if who.is_empty() || who.iter().map(|i| i.len() + 1).sum::<usize>() > MAX_IDENTITIES_LEN {
        return Err(Error::limit_exceeded(format!("app `{}` cannot accept this many callers with an app registration (about 13)", app.name)));
    }
    auth["properties"]["identityProviders"]["azureActiveDirectory"]["validation"]["defaultAuthorizationPolicy"]["allowedPrincipals"]["identities"] = json!(who);
    c.arm.put_plain(&auth_path(&app.site), API_WEB, &json!({ "properties": auth["properties"] })).await?;
    Ok(())
}

pub(super) async fn accept(c: &Clients, app: &CalledApp, principal: &str) -> Result<()> {
    set_accepted(c, app, principal, true).await
}

/// Takes back what the caller's deploys set up on the called app.
pub(super) async fn revoke(c: &Clients, app: &CalledApp, caller: &Names, principal: Option<&str>) -> Result<()> {
    match (&app.access, principal) {
        (Access::Key, _) => c.arm.delete(&format!("{}/host/default/functionKeys/{}", app.site, key_name(caller)), API_WEB).await,
        (Access::Registration(_), Some(p)) => set_accepted(c, app, p, false).await,
        (Access::Registration(_), None) => Ok(()),
    }
}

// ------------------------------------------------------- app registrations

/// An Entra ID app registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Registration {
    pub client_id: String,
    /// Its Application ID URI, if it was found by name.
    pub uri: Option<String>,
}

pub(super) fn is_client_id(v: &str) -> bool {
    v.len() == 36 && v.char_indices().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() })
}

/// The Application ID URI for a name. Unlike display names, these are unique in a tenant.
pub(super) fn registration_uri(tenant: &str, name: &str) -> String {
    format!("api://{tenant}/{name}")
}

/// Marks the registrations Rondine created for this target.
fn owner_mark(t: &TargetSpec) -> String {
    format!("rondine:{}", Names::new(t).base)
}

async fn graph(c: &Clients, tenant: &str, method: reqwest::Method, path: &str, body: Option<&Value>) -> Result<(u16, Value)> {
    let token = c.credential.token(GRAPH_SCOPE).await?.token;
    // whoever is signed in may work in several tenants: never touch another one
    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token.split('.').nth(1).unwrap_or_default().trim_end_matches('='))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .unwrap_or(Value::Null);
    let signed_in = claims["tid"].as_str().unwrap_or("unknown");
    if !signed_in.eq_ignore_ascii_case(tenant) {
        return Err(Error::invalid(format!(
            "signed in to Entra ID tenant {signed_in}, but the subscription belongs to {tenant}; add `.tenant(\"{tenant}\")` to the target"
        )));
    }
    let mut req = c.http.request(method, format!("{GRAPH}{path}")).bearer_auth(token).timeout(Duration::from_secs(30));
    if let Some(b) = body {
        req = req.header("content-type", "application/json").body(b.to_string());
    }
    let res = req.send().await.map_err(transport("Microsoft Graph"))?;
    let status = res.status().as_u16();
    let body = res.bytes().await.ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
    Ok((status, body))
}

fn graph_error(what: &str, status: u16, body: &Value) -> Error {
    Error::unavailable(format!("{what}: HTTP {status}: {}", body["error"]["message"].as_str().unwrap_or("no details")))
}

fn ask_an_admin(name: &str, uri: &str) -> Error {
    Error::invalid(format!(
        "you may not create the app registration `{name}`. Ask an administrator of the tenant to create one with the Application ID URI \
         `{uri}` and its enterprise application, then run this again; or give its client ID to `.app_registration(..)`"
    ))
}

async fn find(c: &Clients, tenant: &str, uri: &str) -> Result<Option<Value>> {
    let filter = pct(&format!("identifierUris/any(u:u eq '{uri}')"), false);
    let (status, body) = graph(c, tenant, reqwest::Method::GET, &format!("/applications?$select=id,appId,tags&$filter={filter}"), None).await?;
    match status {
        200 => Ok(body["value"].as_array().and_then(|l| l.first()).cloned()),
        _ => Err(graph_error("look for the app registration", status, &body)),
    }
}

/// The registration `wanted` names: a client ID as it is, a name if it exists.
pub(super) async fn find_registration(c: &Clients, tenant: &str, wanted: &str) -> Result<Option<Registration>> {
    if is_client_id(wanted) {
        return Ok(Some(Registration { client_id: wanted.to_owned(), uri: None }));
    }
    let uri = registration_uri(tenant, wanted);
    let found = find(c, tenant, &uri).await?;
    Ok(found.and_then(|a| Some(Registration { client_id: a["appId"].as_str()?.to_owned(), uri: Some(uri) })))
}

/// Like [`find_registration`], and creates what is missing.
pub(super) async fn ensure_registration(c: &Clients, t: &TargetSpec, tenant: &str, wanted: &str) -> Result<Registration> {
    let found = find_registration(c, tenant, wanted).await?;
    if is_client_id(wanted) {
        return found.ok_or_else(|| Error::internal("a client ID names itself"));
    }
    let uri = registration_uri(tenant, wanted);
    let reg = match found {
        Some(r) => r,
        None => {
            let body = json!({
                "displayName": wanted,
                "identifierUris": [uri],
                "signInAudience": "AzureADMyOrg",
                "api": { "requestedAccessTokenVersion": 2 },
                "tags": [owner_mark(t)]
            });
            let (status, body) = graph(c, tenant, reqwest::Method::POST, "/applications", Some(&body)).await?;
            match status {
                200 | 201 => {}
                403 => return Err(ask_an_admin(wanted, &uri)),
                _ => return Err(graph_error("create the app registration", status, &body)),
            }
            let id = body["appId"].as_str().ok_or_else(|| Error::unavailable("the new app registration has no client ID"))?;
            Registration { client_id: id.to_owned(), uri: Some(uri.clone()) }
        }
    };
    // tokens are only issued for a registration with a service principal ("enterprise application")
    let by_app = format!("/servicePrincipals(appId='{}')?$select=id", reg.client_id);
    let (status, body) = graph(c, tenant, reqwest::Method::GET, &by_app, None).await?;
    match status {
        200 => return Ok(reg),
        404 => {}
        _ => return Err(graph_error("look for the enterprise application", status, &body)),
    }
    // the directory takes some seconds to see a new registration everywhere
    for attempt in 1.. {
        let (status, body) = graph(c, tenant, reqwest::Method::POST, "/servicePrincipals", Some(&json!({ "appId": reg.client_id }))).await?;
        match status {
            200 | 201 | 409 => break,
            403 => return Err(ask_an_admin(wanted, &uri)),
            400 | 404 if attempt < 12 => tokio::time::sleep(Duration::from_secs(5)).await,
            _ => return Err(graph_error("create the enterprise application", status, &body)),
        }
    }
    Ok(reg)
}

/// Deletes the registration if Rondine created it for this target; one from an administrator stays.
pub(super) async fn delete_registration(c: &Clients, t: &TargetSpec, tenant: &str, wanted: &str) -> Result<bool> {
    if is_client_id(wanted) {
        return Ok(false);
    }
    let Some(app) = find(c, tenant, &registration_uri(tenant, wanted)).await? else { return Ok(false) };
    let mark = owner_mark(t);
    let ours = app["tags"].as_array().is_some_and(|l| l.iter().any(|v| *v == *mark));
    let Some(id) = app["id"].as_str().filter(|_| ours) else { return Ok(false) };
    let (status, body) = graph(c, tenant, reqwest::Method::DELETE, &format!("/applications/{id}"), None).await?;
    match status {
        200..=299 | 404 => Ok(true),
        _ => Err(graph_error("delete the app registration", status, &body)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_apps_never_accept_the_whole_tenant() {
        assert!(auth_body("tid", "cid", None, &[]).is_err());
        let body = auth_body("tid", "cid", Some("api://tid/billing"), &["me".into()]).unwrap();
        assert_eq!(identities(&body), ["me"]);
        assert_eq!(body["properties"]["globalValidation"]["requireAuthentication"], true);
        let aad = &body["properties"]["identityProviders"]["azureActiveDirectory"];
        assert_eq!(aad["validation"]["allowedAudiences"], json!(["cid", "api://cid", "api://tid/billing"]));
        let many: Vec<String> = (0..14).map(|i| format!("{i:0>36}")).collect();
        assert!(auth_body("tid", "cid", None, &many[..13]).is_ok());
        assert!(auth_body("tid", "cid", None, &many).is_err());
    }

    #[test]
    fn the_tag_decides_how_an_app_is_called() {
        assert_eq!(Access::of(&json!({ "tags": {} })).address("billing", "b.net"), "key:rondine-call-billing@https://b.net");
        assert_eq!(Access::of(&json!({ "tags": { REGISTRATION_TAG: "cid" } })).address("billing", "b.net"), "entra:cid@https://b.net");
    }

    #[test]
    fn names_and_client_ids() {
        assert!(is_client_id("0f8fad5b-d9cb-469f-a165-70867728950e"));
        assert!(!is_client_id("billing-prod") && !is_client_id("0f8fad5b-d9cb-469f-a165-7086772895zz"));
        assert_eq!(registration_uri("tid", "billing"), "api://tid/billing");
    }
}

//! `FakeSourceFhir`: a FHIR server a `fhir_server` source pulls from. Per-type
//! search with `_lastUpdated=gt`, `_sort=(-)_lastUpdated`, `_count` and `next`
//! links, `_summary=count`, `/metadata`, controlled `lastUpdated` values (ties
//! included), and its own token endpoint for client credentials. Requests are
//! journaled before a fault applies.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde_json::{Value, json};

use super::{Faults, Reply, Req, Server, handler, with_fault};

/// How the server wants to be called.
#[derive(Clone, Debug)]
pub enum SourceAuth {
    Open,
    /// One fixed bearer token.
    Bearer(String),
    /// Tokens from `POST /token` (client credentials).
    ClientCredentials {
        client_id: String,
        client_secret: String,
        expires_in: u64,
    },
}

#[derive(Default)]
pub struct SourceFhirState {
    pub resources: BTreeMap<String, Vec<Value>>,
    /// Whether a search page carries `total` (HFS's does not).
    pub totals: bool,
    pub issued: Vec<String>,
    pub revoked: BTreeSet<String>,
}

#[derive(Clone)]
pub struct FakeSourceFhir {
    pub server: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<SourceFhirState>>,
    pub auth: Arc<Mutex<SourceAuth>>,
}

fn instant(s: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(s).ok()
}

impl FakeSourceFhir {
    pub async fn start(bind: &str, engine_host: &str, auth: SourceAuth) -> Result<FakeSourceFhir> {
        let state = Arc::new(Mutex::new(SourceFhirState {
            totals: true,
            ..Default::default()
        }));
        let faults = Faults::default();
        let auth = Arc::new(Mutex::new(auth));
        let base = Arc::new(Mutex::new(String::new()));
        let (st, f, a, b) = (state.clone(), faults.clone(), auth.clone(), base.clone());
        let server = Server::start(
            "source-fhir",
            bind,
            engine_host,
            handler(move |req: Req| {
                let (st, f, a, b) = (st.clone(), f.clone(), a.clone(), b.clone());
                async move {
                    let base = b.lock().unwrap().clone();
                    with_fault(&f, &req, || async { serve(&st, &a, &base, &req) }).await
                }
            }),
        )
        .await?;
        *base.lock().unwrap() = server.engine_url();
        Ok(FakeSourceFhir {
            server,
            faults,
            state,
            auth,
        })
    }

    /// The base URL the engine is configured with.
    pub fn engine_url(&self) -> String {
        self.server.engine_url()
    }

    pub fn token_url(&self) -> String {
        format!("{}/token", self.server.engine_url())
    }

    /// Adds a resource of `rtype` with `id` and `meta.lastUpdated = at`.
    pub fn add(&self, rtype: &str, id: &str, at: &str) {
        self.add_resource(json!({
            "resourceType": rtype, "id": id,
            "meta": {"lastUpdated": at},
            "identifier": [{"system": "urn:hv:source-fhir", "value": id}]
        }));
    }

    pub fn add_resource(&self, r: Value) {
        let rtype = r["resourceType"].as_str().unwrap_or("Basic").to_string();
        self.state
            .lock()
            .unwrap()
            .resources
            .entry(rtype)
            .or_default()
            .push(r);
    }

    pub fn set_totals(&self, on: bool) {
        self.state.lock().unwrap().totals = on;
    }

    pub fn set_auth(&self, auth: SourceAuth) {
        *self.auth.lock().unwrap() = auth;
    }

    /// Tokens the token endpoint issued.
    pub fn issued(&self) -> Vec<String> {
        self.state.lock().unwrap().issued.clone()
    }

    /// Refuses a token issued earlier from now on.
    pub fn revoke(&self, token: &str) {
        self.state.lock().unwrap().revoked.insert(token.to_string());
    }

    /// Search requests for `rtype`, in order.
    pub fn searches(&self, rtype: &str) -> Vec<Req> {
        self.server
            .journal
            .matching(|r| r.method == "GET" && r.path == format!("/{rtype}"))
    }

    pub fn token_requests(&self) -> Vec<Req> {
        self.server
            .journal
            .matching(|r| r.method == "POST" && r.path == "/token")
    }
}

fn outcome(status: u16, code: &str, text: &str) -> Reply {
    Reply::outcome(status, code, text)
}

fn serve(state: &Mutex<SourceFhirState>, auth: &Mutex<SourceAuth>, base: &str, req: &Req) -> Reply {
    let auth = auth.lock().unwrap().clone();
    if req.method == "POST" && req.path == "/token" {
        let SourceAuth::ClientCredentials {
            client_id,
            client_secret,
            expires_in,
        } = &auth
        else {
            return Reply::json(404, &json!({"error": "not_found"}));
        };
        let form: BTreeMap<String, String> = url::form_urlencoded::parse(&req.body)
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        if form.get("grant_type").map(String::as_str) != Some("client_credentials")
            || form.get("client_id") != Some(client_id)
            || form.get("client_secret") != Some(client_secret)
        {
            return Reply::json(401, &json!({"error": "invalid_client"}));
        }
        let token = format!("srctok{:016x}", rand::random::<u64>());
        state.lock().unwrap().issued.push(token.clone());
        return Reply::json(
            200,
            &json!({"access_token": token, "token_type": "Bearer", "expires_in": expires_in}),
        );
    }
    // Every FHIR request is authorised as configured.
    let authorised = match &auth {
        SourceAuth::Open => true,
        SourceAuth::Bearer(t) => req.bearer() == Some(t.as_str()),
        SourceAuth::ClientCredentials { .. } => {
            let st = state.lock().unwrap();
            req.bearer()
                .is_some_and(|b| st.issued.iter().any(|t| t == b) && !st.revoked.contains(b))
        }
    };
    if !authorised {
        return outcome(401, "login", "a valid bearer token is required")
            .header("www-authenticate", "Bearer");
    }
    if req.method != "GET" {
        return outcome(405, "not-supported", "read only");
    }
    if req.path == "/metadata" {
        return Reply::fhir(
            200,
            &json!({"resourceType": "CapabilityStatement", "status": "active", "kind": "instance",
                    "fhirVersion": "4.0.1", "format": ["json"],
                    "date": "2026-11-20T00:00:00Z"}),
        );
    }
    let rtype = req.path.trim_start_matches('/').to_string();
    if rtype.is_empty() || rtype.contains('/') {
        return outcome(404, "not-found", "unknown path");
    }
    let q: Vec<(String, String)> = req.query_pairs();
    let get = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let st = state.lock().unwrap();
    let mut items: Vec<Value> = st.resources.get(&rtype).cloned().unwrap_or_default();
    if let Some(lu) = get("_lastUpdated") {
        let Some(bound) = lu.strip_prefix("gt").and_then(instant) else {
            return outcome(400, "invalid", "_lastUpdated must be gt<instant>");
        };
        items.retain(|r| {
            r["meta"]["lastUpdated"]
                .as_str()
                .and_then(instant)
                .is_some_and(|at| at > bound)
        });
    }
    let key = |r: &Value| {
        (
            r["meta"]["lastUpdated"].as_str().and_then(instant),
            r["id"].as_str().unwrap_or_default().to_string(),
        )
    };
    match get("_sort").as_deref() {
        Some("_lastUpdated") | None => items.sort_by_key(key),
        Some("-_lastUpdated") => {
            items.sort_by_key(key);
            items.reverse();
        }
        Some(other) => return outcome(400, "not-supported", &format!("_sort={other}")),
    }
    let total = items.len();
    if get("_summary").as_deref() == Some("count") {
        return Reply::fhir(
            200,
            &json!({"resourceType": "Bundle", "type": "searchset", "total": total}),
        );
    }
    let count: usize = get("_count")
        .and_then(|c| c.parse().ok())
        .unwrap_or(50)
        .max(1);
    let offset: usize = get("_hv_offset").and_then(|c| c.parse().ok()).unwrap_or(0);
    let page: Vec<Value> = items.iter().skip(offset).take(count).cloned().collect();
    let mut links = vec![json!({"relation": "self", "url": format!("{base}{}", req.target())})];
    if offset + count < total {
        let mut next: Vec<(String, String)> = q
            .iter()
            .filter(|(k, _)| k != "_hv_offset")
            .cloned()
            .collect();
        next.push(("_hv_offset".into(), (offset + count).to_string()));
        let qs: String = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(next)
            .finish();
        links.push(json!({"relation": "next", "url": format!("{base}/{rtype}?{qs}")}));
    }
    let mut bundle = json!({
        "resourceType": "Bundle", "type": "searchset", "link": links,
        "entry": page.iter().map(|r| json!({
            "fullUrl": format!("{base}/{rtype}/{}", r["id"].as_str().unwrap_or_default()),
            "resource": r, "search": {"mode": "match"}
        })).collect::<Vec<_>>()
    });
    if st.totals {
        bundle["total"] = json!(total);
    }
    Reply::fhir(200, &bundle)
}

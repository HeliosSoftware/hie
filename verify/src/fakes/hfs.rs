//! `FakeHfs`: the FHIR server the engine delivers to. Batch Bundles (`PUT
//! Type/id` and conditional `PUT Type?identifier=`), per-entry outcomes,
//! whole-batch refusals, `/metadata`, and `$bulk-submit` with status paging and
//! receipts served from a third origin. It keeps a request journal and a
//! resource ledger (the writes it applied), and logs every request's origin
//! and whether it carried `Authorization`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde_json::{Value, json};

use super::{Faults, Journal, Reply, Req, Server, handler, with_fault};

/// What the ledger holds for one resource.
#[derive(Clone, Debug)]
pub struct Stored {
    pub resource: Value,
    /// Every write applied, oldest first.
    pub writes: Vec<Value>,
}

/// A per-entry decision: `None` stores the entry normally.
pub type EntryRule = Arc<dyn Fn(&Value) -> Option<(u16, Option<Value>)> + Send + Sync>;

#[derive(Default)]
pub struct State {
    /// `Type/id` → stored resource.
    pub ledger: BTreeMap<String, Stored>,
    /// `Type|system|value` → id.
    pub identifiers: BTreeMap<String, String>,
    pub entry_rule: Option<EntryRule>,
    pub next_id: u64,
    pub bulk: super::hfs_bulk::BulkState,
}

/// The FHIR server stand-in. Three origins: the base, the status host of
/// `$bulk-submit`, and the receipts host.
#[derive(Clone)]
pub struct FakeHfs {
    pub base: Server,
    pub status: Server,
    pub receipts: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<State>>,
    /// Requests to every origin, in order.
    pub all: Journal,
}

impl FakeHfs {
    pub async fn start(bind: &str, engine_host: &str) -> Result<FakeHfs> {
        let faults = Faults::default();
        let state = Arc::new(Mutex::new(State::default()));
        let all = Journal::default();
        // The three listeners share one handler that knows which origin it is.
        let cell: Arc<Mutex<Option<FakeHfs>>> = Arc::new(Mutex::new(None));
        let mk = |which: &'static str| {
            let cell = cell.clone();
            let all = all.clone();
            handler(move |req: Req| {
                let cell = cell.clone();
                let all = all.clone();
                async move {
                    all.push(req.clone());
                    let me = cell.lock().unwrap().clone();
                    match me {
                        Some(me) => me.handle(which, req).await,
                        None => Reply::status(503),
                    }
                }
            })
        };
        let base = Server::start("hfs", bind, engine_host, mk("base")).await?;
        let status = Server::start("hfs-status", bind, engine_host, mk("status")).await?;
        let receipts = Server::start("hfs-receipts", bind, engine_host, mk("receipts")).await?;
        let me = FakeHfs {
            base,
            status,
            receipts,
            faults,
            state,
            all,
        };
        *cell.lock().unwrap() = Some(me.clone());
        Ok(me)
    }

    /// The base URL the engine is configured with (`fhir_base_url`).
    pub fn engine_url(&self) -> String {
        self.base.engine_url()
    }

    pub fn url(&self) -> String {
        self.base.url()
    }

    async fn handle(&self, which: &'static str, req: Req) -> Reply {
        let faults = self.faults.clone();
        let me = self.clone();
        let r = req.clone();
        with_fault(&faults, &req, || async move {
            match which {
                "base" => me.handle_base(&r).await,
                _ => super::hfs_bulk::handle_bulk_origin(&me, which, &r).await,
            }
        })
        .await
    }

    async fn handle_base(&self, req: &Req) -> Reply {
        let path = req.path.trim_end_matches('/');
        match (req.method.as_str(), path) {
            ("GET", "/metadata") => Reply::fhir(
                200,
                &json!({"resourceType": "CapabilityStatement", "status": "active", "kind": "instance",
                        "fhirVersion": "4.0.1", "format": ["json"]}),
            ),
            ("POST", "") => self.batch(req),
            ("POST", p) if p.ends_with("/$bulk-submit") || p.ends_with("/$bulk-submit-status") => {
                super::hfs_bulk::handle_bulk_base(self, req).await
            }
            ("GET", p) if p.starts_with("/status/") || p.starts_with("/receipts/") => {
                super::hfs_bulk::handle_bulk_origin(self, "base", req).await
            }
            ("GET", p) => self.read(p),
            _ => Reply::outcome(404, "not-found", "unknown route"),
        }
    }

    fn read(&self, path: &str) -> Reply {
        let key = path.trim_start_matches('/');
        let st = self.state.lock().unwrap();
        match st.ledger.get(key) {
            Some(s) => Reply::fhir(200, &s.resource),
            None => Reply::outcome(404, "not-found", "no such resource"),
        }
    }

    fn batch(&self, req: &Req) -> Reply {
        let Some(bundle) = req.json() else {
            return Reply::outcome(400, "invalid", "body is not JSON");
        };
        if bundle["resourceType"] != "Bundle" || bundle["type"] != "batch" {
            return Reply::outcome(400, "invalid", "expected a batch Bundle");
        }
        let entries = bundle["entry"].as_array().cloned().unwrap_or_default();
        let mut out = Vec::new();
        for entry in &entries {
            out.push(self.apply_entry(entry));
        }
        Reply::fhir(
            200,
            &json!({"resourceType": "Bundle", "type": "batch-response", "entry": out}),
        )
    }

    fn apply_entry(&self, entry: &Value) -> Value {
        let rule = self.state.lock().unwrap().entry_rule.clone();
        if let Some(rule) = rule
            && let Some((status, outcome)) = rule(entry)
        {
            let mut resp = json!({"status": format!("{status} {}", reason(status))});
            if let Some(o) = outcome {
                resp["outcome"] = o;
            }
            return json!({"response": resp});
        }
        let method = entry["request"]["method"].as_str().unwrap_or_default();
        let url = entry["request"]["url"].as_str().unwrap_or_default();
        let resource = entry["resource"].clone();
        if method != "PUT" {
            return json!({"response": {"status": "400 Bad Request",
                "outcome": {"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "not-supported", "diagnostics": "only PUT"}]}}});
        }
        match self.put(url, resource) {
            Ok((key, created)) => json!({"response": {
                "status": if created { "201 Created" } else { "200 OK" },
                "location": format!("{key}/_history/1")
            }}),
            Err(msg) => json!({"response": {"status": "400 Bad Request",
                "outcome": {"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "invalid", "diagnostics": msg}]}}}),
        }
    }

    /// Applies a `PUT` by id or by identifier. Returns the key and whether it
    /// created the resource.
    pub fn put(
        &self,
        url: &str,
        mut resource: Value,
    ) -> std::result::Result<(String, bool), String> {
        let mut st = self.state.lock().unwrap();
        let (rtype, id) = if let Some((rtype, query)) = url.split_once('?') {
            let ident = query
                .strip_prefix("identifier=")
                .ok_or_else(|| "unsupported conditional".to_string())?;
            let ident = percent_encoding::percent_decode_str(ident)
                .decode_utf8_lossy()
                .into_owned();
            let key = format!("{rtype}|{ident}");
            let id = match st.identifiers.get(&key) {
                Some(id) => id.clone(),
                None => {
                    st.next_id += 1;
                    let id = format!("hfs-{}", st.next_id);
                    st.identifiers.insert(key, id.clone());
                    id
                }
            };
            (rtype.to_string(), id)
        } else {
            let (rtype, id) = url
                .split_once('/')
                .ok_or_else(|| format!("bad request url {url}"))?;
            (rtype.to_string(), id.to_string())
        };
        if resource["resourceType"] != rtype.as_str() {
            return Err("resourceType does not match the URL".into());
        }
        resource["id"] = json!(id);
        let key = format!("{rtype}/{id}");
        let created = !st.ledger.contains_key(&key);
        let e = st.ledger.entry(key.clone()).or_insert_with(|| Stored {
            resource: Value::Null,
            writes: Vec::new(),
        });
        e.writes.push(resource.clone());
        e.resource = resource;
        Ok((key, created))
    }

    /// Sets a rule that decides some entries (per-entry outcomes).
    pub fn set_entry_rule(
        &self,
        f: impl Fn(&Value) -> Option<(u16, Option<Value>)> + Send + Sync + 'static,
    ) {
        self.state.lock().unwrap().entry_rule = Some(Arc::new(f));
    }

    pub fn clear_entry_rule(&self) {
        self.state.lock().unwrap().entry_rule = None;
    }

    /// The resources the server holds, by `Type/id`.
    pub fn ledger(&self) -> BTreeMap<String, Stored> {
        self.state.lock().unwrap().ledger.clone()
    }

    pub fn ledger_len(&self) -> usize {
        self.state.lock().unwrap().ledger.len()
    }

    pub fn resource(&self, key: &str) -> Option<Value> {
        self.state
            .lock()
            .unwrap()
            .ledger
            .get(key)
            .map(|s| s.resource.clone())
    }

    /// Batch Bundles received (whether answered or not).
    pub fn batches(&self) -> Vec<Req> {
        self.base
            .journal
            .matching(|r| r.method == "POST" && r.path.trim_end_matches('/').is_empty())
    }

    /// The entries of every batch received, in order.
    pub fn batch_entries(&self) -> Vec<Value> {
        self.batches()
            .iter()
            .filter_map(|r| r.json())
            .flat_map(|b| b["entry"].as_array().cloned().unwrap_or_default())
            .collect()
    }
}

pub fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        408 => "Request Timeout",
        409 => "Conflict",
        412 => "Precondition Failed",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Status",
    }
}

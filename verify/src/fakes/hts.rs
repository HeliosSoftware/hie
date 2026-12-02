//! `FakeHts`: the terminology server a transform asks through `hie.lookup`
//! and `hie.translate`. `CodeSystem/$lookup`, `ConceptMap/$translate` and the
//! `CodeSystem?url=` count, over a small synthetic code system and concept map;
//! an optional bearer it requires (`401` without it); and the shared fault
//! queue (`503`, hang, close). Like every stand-in it journals each request
//! before it applies a fault, so the request counter shows what the worker's
//! cache saved.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde_json::{Value, json};

use super::{Faults, Reply, Req, Server, handler, with_fault};

/// The code system and concept map the stand-in serves.
#[derive(Default)]
pub struct HtsState {
    /// `(system, code)` → display.
    pub codes: BTreeMap<(String, String), String>,
    /// `(source system, code, target system)` → `(target code, display)`.
    pub maps: BTreeMap<(String, String, String), (String, String)>,
    /// The bearer every request must carry, when set.
    pub token: Option<String>,
}

#[derive(Clone)]
pub struct FakeHts {
    pub server: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<HtsState>>,
}

impl FakeHts {
    pub async fn start(bind: &str, engine_host: &str) -> Result<FakeHts> {
        let faults = Faults::default();
        let state = Arc::new(Mutex::new(HtsState::default()));
        let (f2, s2) = (faults.clone(), state.clone());
        let server = Server::start(
            "hts",
            bind,
            engine_host,
            handler(move |req: Req| {
                let (faults, state) = (f2.clone(), s2.clone());
                async move {
                    let r = req.clone();
                    with_fault(&faults, &req, || async move { answer(&r, &state) }).await
                }
            }),
        )
        .await?;
        Ok(FakeHts {
            server,
            faults,
            state,
        })
    }

    /// The base URL the engine hands its workers (`HIE_TERMINOLOGY_SERVER`).
    pub fn engine_url(&self) -> String {
        self.server.engine_url()
    }

    /// A code the server knows.
    pub fn code(&self, system: &str, code: &str, display: &str) -> &Self {
        self.state
            .lock()
            .unwrap()
            .codes
            .insert((system.to_string(), code.to_string()), display.to_string());
        self
    }

    /// A concept-map entry: `code` of `source` maps to `target_code` of `target`.
    pub fn map(&self, source: &str, code: &str, target: &str, target_code: &str, display: &str) {
        self.state.lock().unwrap().maps.insert(
            (source.to_string(), code.to_string(), target.to_string()),
            (target_code.to_string(), display.to_string()),
        );
    }

    /// Requires `Authorization: Bearer <token>` on every request.
    pub fn require_token(&self, token: &str) {
        self.state.lock().unwrap().token = Some(token.to_string());
    }

    /// Every request received, in order.
    pub fn requests(&self) -> Vec<Req> {
        self.server.journal.all()
    }

    /// `$lookup` requests for `code`.
    pub fn lookups(&self, code: &str) -> usize {
        self.server.journal.count(|r| {
            r.path.ends_with("/CodeSystem/$lookup")
                && r.query_param("code").as_deref() == Some(code)
        })
    }

    /// `$translate` requests for `code`.
    pub fn translates(&self, code: &str) -> usize {
        self.server.journal.count(|r| {
            r.path.ends_with("/ConceptMap/$translate")
                && r.query_param("code").as_deref() == Some(code)
        })
    }
}

fn parameters(params: Vec<Value>) -> Reply {
    Reply::fhir(
        200,
        &json!({"resourceType": "Parameters", "parameter": params}),
    )
}

fn answer(req: &Req, state: &Arc<Mutex<HtsState>>) -> Reply {
    let st = state.lock().unwrap();
    if let Some(t) = &st.token
        && req.bearer() != Some(t.as_str())
    {
        return Reply::outcome(401, "login", "a bearer token is required");
    }
    if req.method != "GET" {
        return Reply::outcome(405, "not-supported", "only GET");
    }
    let q = |k: &str| req.query_param(k).unwrap_or_default();
    let path = req.path.trim_end_matches('/');
    if path.ends_with("/CodeSystem/$lookup") {
        return match st.codes.get(&(q("system"), q("code"))) {
            Some(display) => parameters(vec![
                json!({"name": "name", "valueString": "synthetic"}),
                json!({"name": "display", "valueString": display}),
            ]),
            None => Reply::outcome(404, "not-found", "unknown code"),
        };
    }
    if path.ends_with("/ConceptMap/$translate") {
        return match st.maps.get(&(q("system"), q("code"), q("targetsystem"))) {
            Some((code, display)) => parameters(vec![
                json!({"name": "result", "valueBoolean": true}),
                json!({"name": "match", "part": [
                    {"name": "relationship", "valueCode": "equivalent"},
                    {"name": "concept", "valueCoding": {"system": q("targetsystem"), "code": code, "display": display}}
                ]}),
            ]),
            None => parameters(vec![json!({"name": "result", "valueBoolean": false})]),
        };
    }
    if path.ends_with("/CodeSystem") {
        let url = q("url");
        let total = st.codes.keys().filter(|(s, _)| *s == url).count().min(1);
        return Reply::fhir(
            200,
            &json!({"resourceType": "Bundle", "type": "searchset", "total": total}),
        );
    }
    Reply::outcome(404, "not-found", "unknown route")
}

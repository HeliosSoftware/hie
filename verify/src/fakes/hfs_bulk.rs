//! `$bulk-submit` on `FakeHfs`: the kick-off, the status manifest pages on the
//! status origin, and the receipt files on the receipts origin. Like HFS, the
//! stand-in fetches the manifest and the files it names itself, applies the
//! resources to its ledger by `Type/id`, and publishes one `{"reference"}`
//! line per resource it stored and one `OperationOutcome` per line it could
//! not.
//!
//! Also here: `FakeProvider`, the third party that serves a Bulk Data export
//! (a manifest and its NDJSON files) for a `manifest` source.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use serde_json::{Value, json};

use super::hfs::FakeHfs;
use super::{Faults, Reply, Req, Server, handler, with_fault};

/// One of the stand-in's three origins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// `fhir_base_url`.
    Base,
    /// Where the status manifest is served (`Content-Location`).
    Status,
    /// The third origin, where receipt files are served by default.
    Receipts,
}

/// What a submission's resource becomes: `None` stores it; `Some((severity,
/// code, text))` publishes an outcome. An outcome of severity `warning` or
/// `information` still stores the resource.
pub type BulkRule = Arc<dyn Fn(&Value) -> Option<(String, String, String)> + Send + Sync>;

/// How `$bulk-submit` behaves. Defaults: settle at the first status poll,
/// one status page, status on the status origin, receipts on the third.
#[derive(Clone)]
pub struct BulkCfg {
    /// `202` answers per submission before its final status.
    pub polls_in_progress: u32,
    /// `Retry-After` on a `202`.
    pub retry_after: Option<u64>,
    /// While true, every status poll answers `202`.
    pub hold: bool,
    /// Entries (output, outcome, deleted) per status page.
    pub entries_per_page: usize,
    pub status_at: Origin,
    pub receipts_at: Origin,
    /// Leave `count` out of the output entries.
    pub omit_counts: bool,
    /// `deleted` entries listed on the last page: (type, count).
    pub deleted: Vec<(String, i64)>,
    /// The status URL's origin answers `307` to the same path on this origin.
    pub status_redirect: Option<Origin>,
    /// Receipt files answer `307` to the same path on this origin.
    pub receipts_redirect: Option<Origin>,
    /// The next kick-offs register the submission without its manifest,
    /// then drop the connection (a kick-off cut after registering).
    pub register_only: u32,
    /// Decides resources (outcomes); `None` stores every resource with an id.
    pub rule: Option<BulkRule>,
    /// The status page carries a member that makes it larger than 4 MiB.
    pub oversize_status: bool,
    /// The outcome file carries one line longer than 1 MiB.
    pub oversize_line: bool,
    /// Members merged into every status page (to shape a bad one).
    pub status_extra: Option<Value>,
    /// Output receipt files come untidy and in fragments of a few bytes: a
    /// byte-order mark, CRLF, blank and unreadable lines, each reference
    /// after a decoy under the same key, and no newline at the end.
    pub receipts_fragmented: bool,
    /// References whose only receipt lines are unreadable (with
    /// `receipts_fragmented`).
    pub receipts_unreadable: Vec<String>,
}

impl Default for BulkCfg {
    fn default() -> Self {
        BulkCfg {
            polls_in_progress: 0,
            retry_after: None,
            hold: false,
            entries_per_page: usize::MAX,
            status_at: Origin::Status,
            receipts_at: Origin::Receipts,
            omit_counts: false,
            deleted: Vec::new(),
            status_redirect: None,
            receipts_redirect: None,
            register_only: 0,
            rule: None,
            oversize_status: false,
            oversize_line: false,
            status_extra: None,
            receipts_fragmented: false,
            receipts_unreadable: Vec::new(),
        }
    }
}

/// One file the stand-in fetched while it ingested a submission.
#[derive(Clone, Debug)]
pub struct Fetch {
    pub url: String,
    /// `0` when no answer came.
    pub status: u16,
    pub content_type: String,
    pub body: Bytes,
}

/// A submission the stand-in knows, by `submissionId`.
#[derive(Clone, Debug, Default)]
pub struct Submission {
    pub id: String,
    pub submitter: String,
    pub manifest_url: Option<String>,
    pub fhir_base_url: Option<String>,
    pub oauth_metadata_url: Option<String>,
    /// Completed (`submissionStatus: completed` with a manifest taken).
    pub completed: bool,
    /// Kick-offs that carried a manifest.
    pub kickoffs: u32,
    pub polls: u32,
    /// The manifest as fetched, when it was.
    pub manifest: Option<Value>,
    pub fetches: Vec<Fetch>,
    /// `(type, "Type/id")` of every resource stored, in order.
    pub references: Vec<(String, String)>,
    /// The `OperationOutcome` lines it publishes.
    pub outcomes: Vec<Value>,
}

/// Submissions the stand-in knows, and how it behaves.
#[derive(Default)]
pub struct BulkState {
    pub cfg: BulkCfg,
    pub subs: BTreeMap<String, Submission>,
}

fn param<'a>(body: &'a Value, name: &str) -> Option<&'a Value> {
    body["parameter"]
        .as_array()?
        .iter()
        .find(|p| p["name"] == name)
}

fn param_str(body: &Value, name: &str) -> Option<String> {
    let p = param(body, name)?;
    for k in ["valueString", "valueUrl", "valueUri", "valueCode"] {
        if let Some(s) = p[k].as_str() {
            return Some(s.to_string());
        }
    }
    None
}

impl FakeHfs {
    fn origin_server(&self, o: Origin) -> &Server {
        match o {
            Origin::Base => &self.base,
            Origin::Status => &self.status,
            Origin::Receipts => &self.receipts,
        }
    }

    fn which_origin(which: &str) -> Origin {
        match which {
            "base" => Origin::Base,
            "status" => Origin::Status,
            _ => Origin::Receipts,
        }
    }

    /// Changes how `$bulk-submit` behaves.
    pub fn bulk(&self, f: impl FnOnce(&mut BulkCfg)) {
        f(&mut self.state.lock().unwrap().bulk.cfg);
    }

    /// Lets held status polls finish (`BulkCfg::hold`).
    pub fn release(&self) {
        self.bulk(|c| c.hold = false);
    }

    /// The submissions the stand-in knows, by `submissionId`.
    pub fn submissions(&self) -> BTreeMap<String, Submission> {
        self.state.lock().unwrap().bulk.subs.clone()
    }

    pub fn submission(&self, id: &str) -> Option<Submission> {
        self.state.lock().unwrap().bulk.subs.get(id).cloned()
    }

    /// `POST $bulk-submit` requests received, answered or not.
    pub fn kickoffs(&self) -> Vec<Req> {
        self.base.journal.matching(|r| {
            r.method == "POST" && r.path.trim_end_matches('/').ends_with("/$bulk-submit")
        })
    }

    /// Kick-offs that carried a manifest (not status-only probes).
    pub fn manifest_kickoffs(&self) -> Vec<Req> {
        self.kickoffs()
            .into_iter()
            .filter(|r| r.json().is_some_and(|b| param(&b, "manifestUrl").is_some()))
            .collect()
    }

    /// Status-only kick-offs (`submissionStatus: in-progress`, no manifest).
    pub fn probes(&self) -> Vec<Req> {
        self.kickoffs()
            .into_iter()
            .filter(|r| r.json().is_some_and(|b| param(&b, "manifestUrl").is_none()))
            .collect()
    }

    /// `POST $bulk-submit-status` requests received.
    pub fn status_requests(&self) -> Vec<Req> {
        self.base.journal.matching(|r| {
            r.method == "POST"
                && r.path
                    .trim_end_matches('/')
                    .ends_with("/$bulk-submit-status")
        })
    }

    /// Status page polls, on any origin.
    pub fn status_polls(&self) -> Vec<Req> {
        self.all
            .matching(|r| r.method == "GET" && r.path.starts_with("/status/"))
    }

    /// Receipt file reads, on any origin.
    pub fn receipt_reads(&self) -> Vec<Req> {
        self.all
            .matching(|r| r.method == "GET" && r.path.starts_with("/receipts/"))
    }

    fn engine_url_of(&self, o: Origin) -> String {
        self.origin_server(o).engine_url()
    }

    fn http(&self) -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .expect("HTTP client")
    }

    async fn fetch(&self, url: &str, accept: &str) -> Fetch {
        match self.http().get(url).header("Accept", accept).send().await {
            Ok(r) => {
                let status = r.status().as_u16();
                let content_type = r
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let body = r.bytes().await.unwrap_or_default();
                Fetch {
                    url: url.to_string(),
                    status,
                    content_type,
                    body,
                }
            }
            Err(_) => Fetch {
                url: url.to_string(),
                status: 0,
                content_type: String::new(),
                body: Bytes::new(),
            },
        }
    }

    /// Ingests a submission's manifest as HFS does: fetches the manifest,
    /// then every output file, storing each resource by `Type/id`.
    async fn ingest(&self, id: &str, manifest_url: &str) {
        let fetched = self.fetch(manifest_url, "application/json").await;
        let manifest: Option<Value> = (fetched.status == 200)
            .then(|| serde_json::from_slice(&fetched.body).ok())
            .flatten();
        let mut outcomes = Vec::new();
        let mut references = Vec::new();
        let mut fetches = vec![fetched.clone()];
        match &manifest {
            None => outcomes.push(outcome(
                "error",
                "not-found",
                &format!(
                    "could not fetch the manifest at {manifest_url}: HTTP {}",
                    fetched.status
                ),
            )),
            Some(m) => {
                let rule = self.state.lock().unwrap().bulk.cfg.rule.clone();
                for entry in m["output"].as_array().cloned().unwrap_or_default() {
                    let Some(url) = entry["url"].as_str() else {
                        continue;
                    };
                    let f = self
                        .fetch(url, "application/fhir+ndjson, application/x-ndjson, */*")
                        .await;
                    fetches.push(f.clone());
                    if f.status != 200 {
                        outcomes.push(outcome(
                            "error",
                            "not-found",
                            &format!("could not fetch {url}: HTTP {}", f.status),
                        ));
                        continue;
                    }
                    // As HFS reads a submitted file: each line must be UTF-8
                    // and only whitespace is trimmed, so a byte-order mark
                    // stays in the first line, which then does not parse, and
                    // a line that is not UTF-8 fails the rest of the file.
                    for (n, bytes) in f.body.split(|b| *b == b'\n').enumerate() {
                        let Ok(line) = std::str::from_utf8(bytes) else {
                            outcomes.push(outcome(
                                "error",
                                "invalid",
                                &format!("line {} is not valid UTF-8", n + 1),
                            ));
                            break;
                        };
                        let line = line.trim();
                        if line.is_empty() {
                            continue;
                        }
                        let Ok(v) = serde_json::from_str::<Value>(line) else {
                            outcomes.push(outcome("error", "invalid", "a line is not JSON"));
                            continue;
                        };
                        let (Some(rt), Some(rid)) = (v["resourceType"].as_str(), v["id"].as_str())
                        else {
                            outcomes.push(outcome(
                                "error",
                                "required",
                                "the resource has no resourceType or no id",
                            ));
                            continue;
                        };
                        if let Some(rule) = &rule
                            && let Some((sev, code, text)) = rule(&v)
                        {
                            let stores = matches!(sev.as_str(), "warning" | "information");
                            outcomes.push(outcome(&sev, &code, &text));
                            if !stores {
                                continue;
                            }
                        }
                        let key = format!("{rt}/{rid}");
                        match self.put(&key, v.clone()) {
                            Ok(_) => references.push((rt.to_string(), key)),
                            Err(msg) => outcomes.push(outcome("error", "invalid", &msg)),
                        }
                    }
                }
            }
        }
        let mut st = self.state.lock().unwrap();
        if let Some(sub) = st.bulk.subs.get_mut(id) {
            sub.manifest = manifest;
            sub.fetches.append(&mut fetches);
            sub.references.extend(references);
            sub.outcomes.extend(outcomes);
            sub.completed = true;
        }
    }
}

fn outcome(severity: &str, code: &str, text: &str) -> Value {
    json!({"resourceType": "OperationOutcome",
           "issue": [{"severity": severity, "code": code, "diagnostics": text}]})
}

/// `$bulk-submit` and `$bulk-submit-status` on the base origin.
pub async fn handle_bulk_base(hfs: &FakeHfs, req: &Req) -> Reply {
    let Some(body) = req.json() else {
        return Reply::outcome(400, "invalid", "the body is not JSON");
    };
    if body["resourceType"] != "Parameters" {
        return Reply::outcome(400, "invalid", "expected Parameters");
    }
    let Some(id) = param_str(&body, "submissionId") else {
        return Reply::outcome(400, "required", "submissionId is required");
    };
    let path = req.path.trim_end_matches('/');
    if path.ends_with("$bulk-submit-status") {
        let known = hfs.state.lock().unwrap().bulk.subs.contains_key(&id);
        if !known {
            return Reply::outcome(404, "not-found", "no such submission");
        }
        let (at, _) = {
            let st = hfs.state.lock().unwrap();
            (st.bulk.cfg.status_at, ())
        };
        let location = format!("{}/status/{id}", hfs.engine_url_of(at));
        return Reply::outcome(202, "informational", "see Content-Location")
            .header("content-location", &location);
    }
    let submitter = param(&body, "submitter")
        .and_then(|p| p["valueIdentifier"]["value"].as_str())
        .unwrap_or_default()
        .to_string();
    let status = param(&body, "submissionStatus")
        .and_then(|p| p["valueCoding"]["code"].as_str())
        .unwrap_or("completed")
        .to_string();
    let manifest_url = param_str(&body, "manifestUrl");
    let Some(manifest_url) = manifest_url else {
        // A status-only kick-off: it changes nothing, but tells an open
        // submission (200) from a completed one (409). Unknown: it makes one.
        let mut st = hfs.state.lock().unwrap();
        let sub = st
            .bulk
            .subs
            .entry(id.clone())
            .or_insert_with(|| Submission {
                id: id.clone(),
                submitter: submitter.clone(),
                ..Default::default()
            });
        if sub.completed {
            return Reply::outcome(409, "conflict", "the submission is completed");
        }
        let _ = status;
        return Reply::outcome(200, "informational", "the submission is open");
    };
    let register_only = {
        let mut st = hfs.state.lock().unwrap();
        if st.bulk.subs.get(&id).is_some_and(|s| s.completed) {
            if let Some(s) = st.bulk.subs.get_mut(&id) {
                s.kickoffs += 1;
            }
            return Reply::outcome(
                409,
                "conflict",
                "this submission is already completed; send a new submissionId",
            );
        }
        let ro = st.bulk.cfg.register_only > 0;
        if ro {
            st.bulk.cfg.register_only -= 1;
        }
        let sub = st
            .bulk
            .subs
            .entry(id.clone())
            .or_insert_with(|| Submission {
                id: id.clone(),
                submitter: submitter.clone(),
                ..Default::default()
            });
        sub.kickoffs += 1;
        if !ro {
            sub.manifest_url = Some(manifest_url.clone());
            sub.fhir_base_url = param_str(&body, "fhirBaseUrl");
            sub.oauth_metadata_url = param_str(&body, "oauthMetadataUrl");
        }
        ro
    };
    if register_only {
        return Reply::Close;
    }
    hfs.ingest(&id, &manifest_url).await;
    Reply::outcome(200, "informational", &format!("submission {id} accepted"))
}

/// Status pages and receipt files, on whichever origin is asked.
pub async fn handle_bulk_origin(hfs: &FakeHfs, which: &str, req: &Req) -> Reply {
    let here = FakeHfs::which_origin(which);
    if req.method != "GET" {
        return Reply::outcome(405, "not-supported", "GET only");
    }
    let cfg = hfs.state.lock().unwrap().bulk.cfg.clone();
    if let Some(id) = req.path.strip_prefix("/status/") {
        if let Some(to) = cfg.status_redirect
            && to != here
        {
            return redirect(hfs, to, req);
        }
        return status_page(hfs, id, req, &cfg);
    }
    if let Some(rest) = req.path.strip_prefix("/receipts/") {
        if let Some(to) = cfg.receipts_redirect
            && to != here
        {
            return redirect(hfs, to, req);
        }
        return receipt_file(hfs, rest, &cfg);
    }
    Reply::outcome(404, "not-found", "unknown status or receipt")
}

fn redirect(hfs: &FakeHfs, to: Origin, req: &Req) -> Reply {
    let location = format!("{}{}", hfs.engine_url_of(to), req.target());
    Reply::status(307).header("location", &location)
}

fn status_page(hfs: &FakeHfs, id: &str, req: &Req, cfg: &BulkCfg) -> Reply {
    let page: usize = req
        .query_param("page")
        .and_then(|p| p.parse().ok())
        .unwrap_or(1);
    let sub = {
        let mut st = hfs.state.lock().unwrap();
        let Some(sub) = st.bulk.subs.get_mut(id) else {
            return Reply::outcome(404, "not-found", "no such submission");
        };
        if page == 1 {
            sub.polls += 1;
        }
        sub.clone()
    };
    if cfg.hold || (page == 1 && sub.polls <= cfg.polls_in_progress) {
        let mut r = Reply::json(202, &json!({})).header("x-progress", "in progress");
        if let Some(s) = cfg.retry_after {
            r = r.header("retry-after", &s.to_string());
        }
        return r;
    }
    let receipts = hfs.engine_url_of(cfg.receipts_at);
    let mut entries: Vec<(&str, Value)> = Vec::new();
    let mut by_type: BTreeMap<String, usize> = BTreeMap::new();
    let mut order: Vec<String> = Vec::new();
    for (t, _) in &sub.references {
        if !by_type.contains_key(t) {
            order.push(t.clone());
        }
        *by_type.entry(t.clone()).or_default() += 1;
    }
    for t in &order {
        let mut e = json!({"type": t, "url": format!("{receipts}/receipts/{id}/output/{t}")});
        if !cfg.omit_counts {
            e["count"] = json!(by_type[t]);
        }
        entries.push(("output", e));
    }
    if !sub.outcomes.is_empty() || cfg.oversize_line {
        entries.push((
            "outcome",
            json!({"type": "OperationOutcome", "url": format!("{receipts}/receipts/{id}/outcome"),
                   "count": sub.outcomes.len()}),
        ));
    }
    for (t, n) in &cfg.deleted {
        entries.push((
            "deleted",
            json!({"type": t, "url": format!("{receipts}/receipts/{id}/deleted/{t}"), "count": n}),
        ));
    }
    let per = cfg.entries_per_page.max(1);
    let pages = entries.len().div_ceil(per).max(1);
    let start = (page - 1) * per;
    let mut out = json!({
        "transactionTime": "2026-11-25T10:00:00Z",
        "submissionId": id,
        "requiresAccessToken": false,
        "output": [], "outcome": [], "deleted": [], "error": [],
    });
    for (kind, e) in entries.into_iter().skip(start).take(per) {
        out[kind].as_array_mut().unwrap().push(e);
    }
    if page < pages {
        let status = hfs.engine_url_of(cfg.status_at);
        out["link"] =
            json!([{"relation": "next", "url": format!("{status}/status/{id}?page={}", page + 1)}]);
    }
    if let Some(extra) = &cfg.status_extra
        && let (Some(o), Some(x)) = (out.as_object_mut(), extra.as_object())
    {
        for (k, v) in x {
            o.insert(k.clone(), v.clone());
        }
    }
    if cfg.oversize_status {
        out["padding"] = json!("x".repeat((4 << 20) + 16));
    }
    Reply::json(200, &out)
}

fn receipt_file(hfs: &FakeHfs, rest: &str, cfg: &BulkCfg) -> Reply {
    let mut parts = rest.splitn(3, '/');
    let (Some(id), Some(kind)) = (parts.next(), parts.next()) else {
        return Reply::outcome(404, "not-found", "no such receipt");
    };
    let what = parts.next().unwrap_or_default();
    let Some(sub) = hfs.submission(id) else {
        return Reply::outcome(404, "not-found", "no such submission");
    };
    if kind == "output" && cfg.receipts_fragmented {
        return untidy_receipts(&sub, what, cfg);
    }
    let mut text = String::new();
    match kind {
        "output" => {
            for (t, r) in &sub.references {
                if t == what {
                    text.push_str(&json!({"reference": r}).to_string());
                    text.push('\n');
                }
            }
        }
        "outcome" => {
            for o in &sub.outcomes {
                text.push_str(&o.to_string());
                text.push('\n');
            }
            if cfg.oversize_line {
                text.push_str(
                    &outcome("error", "processing", &"y".repeat((1 << 20) + 16)).to_string(),
                );
                text.push('\n');
            }
        }
        "deleted" => {}
        _ => return Reply::outcome(404, "not-found", "no such receipt"),
    }
    Reply::bytes(200, "application/fhir+ndjson", text)
}

/// An output receipt file as `receipts_fragmented` shapes it, sent seven bytes
/// at a time.
fn untidy_receipts(sub: &Submission, what: &str, cfg: &BulkCfg) -> Reply {
    let mut lines = vec!["   ".to_string(), "not json".to_string()];
    for (t, r) in &sub.references {
        if t != what {
            continue;
        }
        if cfg.receipts_unreadable.contains(r) {
            lines.push(format!("{{\"reference\":\"{r}\",\"x\":1e400}}"));
            lines.push(json!([r]).to_string());
            lines.push("{\"reference\":123}".to_string());
            continue;
        }
        lines.push(format!(
            "{{\"reference\":\"{t}/decoy\",\"note\":\"é😀\",\"extra\":{{\"n\":[1,2]}},\"reference\":\"{r}\"}}\r"
        ));
    }
    let mut body = vec![0xEF, 0xBB, 0xBF];
    body.extend_from_slice(lines.join("\n").as_bytes());
    let chunks = body
        .chunks(7)
        .map(|c| (Duration::from_millis(1), Bytes::copy_from_slice(c)))
        .collect();
    Reply::Slow {
        status: 200,
        headers: vec![("content-type".into(), "application/fhir+ndjson".into())],
        chunks,
    }
}

// ---- the provider of a Bulk Data export -------------------------------------

/// A third party serving a Bulk Data export: a manifest and its NDJSON files.
#[derive(Clone)]
pub struct FakeProvider {
    pub server: Server,
    files: Arc<Mutex<BTreeMap<String, (String, Bytes)>>>,
}

impl FakeProvider {
    pub async fn start(bind: &str, engine_host: &str) -> Result<FakeProvider> {
        let faults = Faults::default();
        let files: Arc<Mutex<BTreeMap<String, (String, Bytes)>>> = Arc::default();
        let (f2, files2) = (faults.clone(), files.clone());
        let server = Server::start(
            "provider",
            bind,
            engine_host,
            handler(move |req: Req| {
                let (faults, files) = (f2.clone(), files2.clone());
                async move {
                    let r = req.clone();
                    with_fault(&faults, &req, || async move {
                        match files.lock().unwrap().get(&r.path) {
                            Some((ct, b)) if r.method == "GET" => Reply::bytes(200, ct, b.clone()),
                            _ => Reply::outcome(404, "not-found", "no such file"),
                        }
                    })
                    .await
                }
            }),
        )
        .await?;
        Ok(FakeProvider { server, files })
    }

    /// Serves `bytes` at `path`.
    pub fn serve(&self, path: &str, content_type: &str, bytes: impl Into<Bytes>) {
        self.files
            .lock()
            .unwrap()
            .insert(path.to_string(), (content_type.to_string(), bytes.into()));
    }

    /// Serves one NDJSON file per `(type, resources)` under `/{export}/`, and
    /// the export's manifest at `/{export}/manifest.json`. Returns the manifest.
    pub fn export(&self, export: &str, files: &[(&str, Vec<Value>)]) -> Value {
        let mut output = Vec::new();
        for (t, resources) in files {
            let path = format!("/{export}/{t}.ndjson");
            let mut text = String::new();
            for r in resources {
                text.push_str(&r.to_string());
                text.push('\n');
            }
            self.serve(&path, "application/fhir+ndjson", text);
            output.push(json!({"type": t, "url": format!("{}{path}", self.server.url())}));
        }
        let manifest = json!({
            "transactionTime": "2026-11-25T10:00:00Z",
            "request": format!("{}/$export", self.server.url()),
            "requiresAccessToken": false,
            "output": output,
            "error": [],
        });
        self.serve(
            &format!("/{export}/manifest.json"),
            "application/json",
            manifest.to_string(),
        );
        manifest
    }

    /// The URL of a path on the provider.
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.server.url())
    }

    /// Requests for one path.
    pub fn reads(&self, path: &str) -> usize {
        self.server.journal.count(|r| r.path == path)
    }
}

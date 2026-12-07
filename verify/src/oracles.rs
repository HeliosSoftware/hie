//! The global oracles every scenario passes after its own assertions
//! (`ScenarioGuard`), with typed allowances from the scenario's metadata.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;
use std::time::Duration;

use regex::Regex;
use serde_json::Value;

use crate::harness::Ctx;
use crate::instance::{ExitRec, Hie};
use crate::registry::Allow;
use crate::report::{Failure, FailureKind};
use crate::target::ApiClient;

/// What the guard read from one instance before stopping it.
#[derive(Clone, Debug, Default)]
pub struct InstObs {
    pub name: String,
    pub reachable: bool,
    pub loads: Vec<Value>,
    pub sources: Vec<Value>,
    pub monitoring: Value,
    pub events: Vec<Value>,
    pub event_cursors: Vec<String>,
    pub alerts: Vec<Value>,
    pub metrics: String,
    /// Record details by load id (only for small stores).
    pub records: BTreeMap<i64, Vec<Value>>,
    pub records_complete: bool,
    pub exit: Option<ExitRec>,
    /// Reads of the API the guard could not make (not 200, or no JSON).
    pub read_errors: Vec<String>,
}

/// `GET path` with the guard's credentials; a failure is noted, not hidden.
async fn read(api: &ApiClient, path: &str, errors: &mut Vec<String>) -> Option<Value> {
    match api.get(path).await {
        Ok(r) if r.status == 200 => match r.json() {
            Ok(v) => Some(v),
            Err(e) => {
                errors.push(format!("GET {path}: {e:#}"));
                None
            }
        },
        Ok(r) => {
            errors.push(format!(
                "GET {path} answered {}: {}",
                r.status,
                r.text().chars().take(200).collect::<String>()
            ));
            None
        }
        Err(e) => {
            errors.push(format!("GET {path}: {e:#}"));
            None
        }
    }
}

/// Reads everything the oracles need from a running instance.
pub async fn observe(hie: &Hie) -> InstObs {
    let mut o = InstObs {
        name: hie.name().to_string(),
        ..Default::default()
    };
    if !hie.is_running().await {
        return o;
    }
    // A running instance that does not answer /health is a violation: the
    // oracles below would otherwise have nothing to read.
    match hie.get("/health").await {
        Ok(r) if r.status == 200 => o.reachable = true,
        Ok(r) => o
            .read_errors
            .push(format!("GET /health answered {}", r.status)),
        Err(e) => o.read_errors.push(format!("GET /health: {e:#}")),
    }
    if !o.reachable {
        return o;
    }
    // An instance that requires bearer tokens is read with the observer's.
    let api = hie.observer_api();
    let errs = &mut o.read_errors;
    // Loads, every page.
    let mut cursor: Option<String> = None;
    for _ in 0..200 {
        let path = match &cursor {
            Some(c) => format!("/api/loads?limit=200&cursor={c}"),
            None => "/api/loads?limit=200".to_string(),
        };
        let Some(v) = read(&api, &path, errs).await else {
            break;
        };
        let Some(page) = v["loads"].as_array() else {
            errs.push(format!(
                "GET {path}: no `loads` array in {}",
                clip(&v.to_string())
            ));
            break;
        };
        o.loads.extend(page.iter().cloned());
        match v["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    if let Some(v) = read(&api, "/api/sources", errs).await {
        match v.as_array().or_else(|| v["sources"].as_array()) {
            Some(a) => o.sources = a.clone(),
            None => errs.push(format!(
                "GET /api/sources: no sources array in {}",
                clip(&v.to_string())
            )),
        }
    }
    if let Some(v) = read(&api, "/api/monitoring/status", errs).await {
        // `200 null` included: a read that succeeded must carry the array.
        if !v["sources"].is_array() {
            errs.push(format!(
                "GET /api/monitoring/status: no `sources` array in {}",
                clip(&v.to_string())
            ));
        }
        o.monitoring = v;
    }
    // The whole event log, following the cursor.
    let mut cursor: Option<String> = None;
    for _ in 0..1000 {
        let path = match &cursor {
            Some(c) => format!("/api/events?limit=1000&cursor={c}"),
            None => "/api/events?limit=1000".to_string(),
        };
        let Some(v) = read(&api, &path, errs).await else {
            break;
        };
        let Some(page) = v["events"].as_array() else {
            errs.push(format!(
                "GET {path}: no `events` array in {}",
                clip(&v.to_string())
            ));
            break;
        };
        o.events.extend(page.iter().cloned());
        if let Some(c) = v["next_cursor"].as_str() {
            o.event_cursors.push(c.to_string());
            cursor = Some(c.to_string());
        }
        if v["has_more"] != Value::Bool(true) {
            break;
        }
    }
    let mut cursor: Option<String> = None;
    for _ in 0..100 {
        let path = match &cursor {
            Some(c) => format!("/api/alerts?limit=1000&cursor={c}"),
            None => "/api/alerts?limit=1000".to_string(),
        };
        let Some(v) = read(&api, &path, errs).await else {
            break;
        };
        let Some(page) = v["alerts"].as_array() else {
            errs.push(format!(
                "GET {path}: no `alerts` array in {}",
                clip(&v.to_string())
            ));
            break;
        };
        o.alerts.extend(page.iter().cloned());
        match v["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    match api.get("/metrics").await {
        Ok(r) if r.status == 200 => o.metrics = r.text(),
        Ok(r) => errs.push(format!("GET /metrics answered {}", r.status)),
        Err(e) => errs.push(format!("GET /metrics: {e:#}")),
    }
    // Record details for the input-accounting oracle, when the store is small.
    let total: i64 = o
        .loads
        .iter()
        .map(|l| l["records"].as_i64().unwrap_or(0))
        .sum();
    if total <= 400 {
        o.records_complete = true;
        for l in &o.loads {
            let Some(id) = l["id"].as_i64() else { continue };
            if l["manifest"].is_object() || l["records"].as_i64().unwrap_or(0) == 0 {
                continue;
            }
            let Some(v) = read(
                &api,
                &format!("/api/records?file_id={id}&limit=10000"),
                errs,
            )
            .await
            else {
                o.records_complete = false;
                continue;
            };
            let Some(page) = v["records"].as_array().cloned() else {
                errs.push(format!(
                    "GET /api/records?file_id={id}: no `records` array in {}",
                    clip(&v.to_string())
                ));
                o.records_complete = false;
                continue;
            };
            let mut details = Vec::new();
            for r in page {
                if let Some(rid) = r["id"].as_i64()
                    && let Some(d) = read(&api, &format!("/api/records/{rid}"), errs).await
                {
                    details.push(d);
                }
            }
            o.records.insert(id, details);
        }
    }
    o
}

/// One violation of a global oracle.
pub struct Violation {
    pub oracle: &'static str,
    pub message: String,
}

impl Violation {
    fn new(oracle: &'static str, message: impl Into<String>) -> Violation {
        Violation {
            oracle,
            message: message.into(),
        }
    }

    pub fn into_failure(self) -> Failure {
        Failure::new(FailureKind::OracleViolation, self.message)
            .named(format!("oracle:{}", self.oracle))
    }
}

/// Runs every oracle. `obs` was read before the instances stopped.
pub async fn check_all(cx: &Ctx, obs: &[InstObs]) -> Vec<Violation> {
    let s = cx.scenario().clone();
    let mut v = Vec::new();
    // An oracle over data the guard could not read would pass vacuously.
    for o in obs {
        for e in &o.read_errors {
            v.push(Violation::new(
                "guard_reads",
                format!(
                    "{}: the guard could not read the API after the scenario: {e}",
                    o.name
                ),
            ));
        }
    }
    for o in obs.iter().filter(|o| o.reachable) {
        input_accounting(cx, o, &s, &mut v);
        if !s.allows(&Allow::CountMismatch) {
            load_consistency(o, &mut v);
        }
        if !s.allows(&Allow::EventLifecycle) {
            event_integrity(o, &mut v, true);
        } else {
            event_integrity(o, &mut v, false);
        }
        if !s.allows(&Allow::MetricsMismatch) {
            metrics_consistency(o, &mut v);
        }
    }
    metrics_format_and_monotonic(cx, obs, &mut v);
    canaries(cx, &s, &mut v);
    credential_origins(cx, &s, &mut v);
    if !s.allows(&Allow::ErrorShape) {
        error_hygiene(cx, &mut v);
    }
    panics_in_logs(cx, &mut v);
    if !s.allows(&Allow::ProcessHygiene) {
        process_hygiene(cx, &s, &mut v).await;
    }
    v
}

// ---- 1. input accounting -------------------------------------------------

fn input_accounting(cx: &Ctx, o: &InstObs, s: &crate::registry::Scenario, v: &mut Vec<Violation>) {
    if !s.allows(&Allow::UnaccountedInputs) {
        for i in cx
            .inputs()
            .iter()
            .filter(|i| i.instance == o.name && !i.ignored)
        {
            let found = o.loads.iter().any(|l| {
                l["source_id"] == i.source.as_str()
                    && l["name"].as_str().is_some_and(|n| {
                        n == i.name
                            || n.ends_with(&format!("/{}", i.name))
                            || n.starts_with(&format!("{}!/", i.name))
                    })
            });
            if !found {
                v.push(Violation::new(
                    "input_accounting",
                    format!(
                        "{}: the input {} of source {} never became a load",
                        o.name, i.name, i.source
                    ),
                ));
            }
        }
    }
    if !s.allows(&Allow::OutstandingWork) {
        for l in &o.loads {
            let st = l["status"].as_str().unwrap_or_default();
            if matches!(st, "processing" | "unpacked") {
                v.push(Violation::new(
                    "input_accounting",
                    format!(
                        "{}: load {} ({}) of {} is still {st} at the end",
                        o.name, l["id"], l["name"], l["source_id"]
                    ),
                ));
            }
        }
        for (load, recs) in &o.records {
            for r in recs {
                let st = r["status"].as_str().unwrap_or_default();
                if !matches!(st, "sent" | "rejected") {
                    v.push(Violation::new(
                        "input_accounting",
                        format!("{}: record {} of load {load} ends {st}", o.name, r["id"]),
                    ));
                }
            }
        }
    }
    // Sent records' resources are in the FHIR server; it holds nothing else.
    let hfs = cx.hfs_list();
    if hfs.is_empty() || !o.records_complete {
        return;
    }
    let mut claimed: BTreeSet<String> = BTreeSet::new();
    let mut idents: BTreeMap<String, String> = BTreeMap::new();
    let mut ledger_keys: BTreeSet<String> = BTreeSet::new();
    for h in &hfs {
        let st = h.state.lock().unwrap();
        ledger_keys.extend(st.ledger.keys().cloned());
        idents.extend(st.identifiers.clone());
    }
    let mut missing = Vec::new();
    for recs in o.records.values() {
        for r in recs {
            let st = r["status"].as_str().unwrap_or_default();
            let res = match &r["resources"] {
                Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
                other => other.clone(),
            };
            let list = match res {
                Value::Array(a) => a,
                Value::Object(_) => vec![res],
                _ => vec![],
            };
            for x in list {
                let x = if x.get("resource").is_some() {
                    x["resource"].clone()
                } else {
                    x
                };
                let Some(rt) = x["resourceType"].as_str() else {
                    continue;
                };
                let key = match x["id"].as_str() {
                    Some(id) => Some(format!("{rt}/{id}")),
                    None => x["identifier"].as_array().and_then(|ids| {
                        ids.iter().find_map(|i| {
                            let k = format!(
                                "{rt}|{}|{}",
                                i["system"].as_str().unwrap_or_default(),
                                i["value"].as_str().unwrap_or_default()
                            );
                            idents.get(&k).map(|id| format!("{rt}/{id}"))
                        })
                    }),
                };
                if let Some(k) = key {
                    if st == "sent" && !ledger_keys.contains(&k) {
                        missing.push(format!("record {} sent as {k}", r["id"]));
                    }
                    claimed.insert(k);
                } else if st == "sent" {
                    missing.push(format!(
                        "record {} sent but none of its identities is in the FHIR server",
                        r["id"]
                    ));
                }
            }
        }
    }
    for m in missing {
        v.push(Violation::new(
            "input_accounting",
            format!("{}: {m}, which the FHIR server does not hold", o.name),
        ));
    }
    if !s.allows(&Allow::ExtraWrites) {
        // Bulk deliveries of source objects write resources no row describes
        // by itself; those loads keep rows with the resource as their raw.
        let mut raw_keys = BTreeSet::new();
        for recs in o.records.values() {
            for r in recs {
                let raw = match &r["raw"] {
                    Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
                    other => other.clone(),
                };
                if let (Some(rt), Some(id)) = (raw["resourceType"].as_str(), raw["id"].as_str()) {
                    raw_keys.insert(format!("{rt}/{id}"));
                }
            }
        }
        for k in &ledger_keys {
            if !claimed.contains(k) && !raw_keys.contains(k) {
                v.push(Violation::new(
                    "input_accounting",
                    format!(
                        "the FHIR server holds {k}, which no record of {} claims",
                        o.name
                    ),
                ));
            }
        }
    }
}

// ---- 2. load and record consistency --------------------------------------

fn n(v: &Value) -> i64 {
    v.as_i64().unwrap_or(0)
}

fn load_consistency(o: &InstObs, v: &mut Vec<Violation>) {
    for l in &o.loads {
        let st = l["status"].as_str().unwrap_or_default();
        let id = &l["id"];
        if matches!(st, "done" | "unreadable" | "duplicate")
            && n(&l["records"]) != n(&l["sent"]) + n(&l["rejected"])
        {
            v.push(Violation::new(
                "load_consistency",
                format!(
                    "{}: load {id} is {st} with records {} != sent {} + rejected {}",
                    o.name, l["records"], l["sent"], l["rejected"]
                ),
            ));
        }
        if n(&l["failing"]) > n(&l["rejected"]) {
            v.push(Violation::new(
                "load_consistency",
                format!(
                    "{}: load {id} has failing {} > rejected {}",
                    o.name, l["failing"], l["rejected"]
                ),
            ));
        }
        let expect_failed = n(&l["failing"]) > 0 || st == "unreadable";
        if l["failed"].as_bool() != Some(expect_failed) {
            v.push(Violation::new(
                "load_consistency",
                format!(
                    "{}: load {id} ({st}, failing {}) says failed {}",
                    o.name, l["failing"], l["failed"]
                ),
            ));
        }
    }
    // Per source: the loads add up to the source's record counts.
    for src in &o.sources {
        let Some(id) = src["id"].as_str() else {
            continue;
        };
        if src["source"] == "manifest" || src["definition"]["source"]["type"] == "manifest" {
            continue;
        }
        let recs = &src["records"];
        let loads: Vec<&Value> = o
            .loads
            .iter()
            .filter(|l| l["source_id"] == id && !l["manifest"].is_object())
            .collect();
        let sum = |k: &str| loads.iter().map(|l| n(&l[k])).sum::<i64>();
        let total_rows = n(&recs["received"])
            + n(&recs["pending"])
            + n(&recs["submitted"])
            + n(&recs["sent"])
            + n(&recs["rejected"]);
        if sum("records") != total_rows {
            v.push(Violation::new(
                "load_consistency",
                format!(
                    "{}: source {id}: its loads hold {} rows, /api/sources/{id} counts {total_rows}",
                    o.name,
                    sum("records")
                ),
            ));
        }
        for k in ["sent", "rejected"] {
            if sum(k) != n(&recs[k]) {
                v.push(Violation::new(
                    "load_consistency",
                    format!(
                        "{}: source {id}: loads say {k} {}, /api/sources/{id} says {}",
                        o.name,
                        sum(k),
                        recs[k]
                    ),
                ));
            }
        }
        // The monitoring page shows the same counts.
        if let Some(m) = o.monitoring["sources"]
            .as_array()
            .and_then(|a| a.iter().find(|s| s["id"] == id))
            && m["records"] != src["records"]
        {
            v.push(Violation::new(
                "load_consistency",
                format!(
                    "{}: source {id}: /api/monitoring/status records {} != /api/sources records {}",
                    o.name, m["records"], src["records"]
                ),
            ));
        }
    }
}

// ---- 5. event-log integrity ---------------------------------------------

static URL_PATH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"https?://[^/\s'\x22<>]+/[^…\s'\x22<>]").unwrap());
static QUERY_SECRET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\?[^\s'\x22<>…]*=").unwrap());
static BULK_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"/bulk/[A-Za-z0-9_\-]{12,}").unwrap());

fn event_integrity(o: &InstObs, v: &mut Vec<Violation>, lifecycle: bool) {
    let mut last = 0i64;
    for e in &o.events {
        let id = n(&e["id"]);
        if id <= last {
            v.push(Violation::new(
                "event_log",
                format!(
                    "{}: event id {id} follows {last}: ids must strictly increase",
                    o.name
                ),
            ));
        }
        last = id;
        if let Some(r) = e["reason"].as_str() {
            if r.chars().count() > 500 {
                v.push(Violation::new(
                    "event_log",
                    format!(
                        "{}: event {id} reason is {} characters (max 500)",
                        o.name,
                        r.chars().count()
                    ),
                ));
            }
            check_text(&o.name, id, "reason", r, v);
        }
        // A manifest load is named by its manifest URL with the path kept and
        // the query, fragment and user information cut (docs/api.md,
        // Manifests): `detail.name` of a load event may name a path, never
        // more.
        let mut detail = e["detail"].clone();
        if matches!(
            e["kind"].as_str(),
            Some("load.received" | "load.duplicate" | "load.unreadable")
        ) && let Some(name) = detail
            .as_object_mut()
            .and_then(|d| d.remove("name"))
            .and_then(|n| n.as_str().map(str::to_string))
        {
            check_load_name(&o.name, id, &name, v);
        }
        check_text(&o.name, id, "detail", &detail.to_string(), v);
    }
    let mut last_c = 0i64;
    for c in &o.event_cursors {
        let num: i64 = c
            .rsplit('.')
            .next()
            .and_then(|x| x.parse().ok())
            .unwrap_or(0);
        if num < last_c {
            v.push(Violation::new(
                "event_log",
                format!("{}: cursor {c} moved back from {last_c}", o.name),
            ));
        }
        last_c = num.max(last_c);
    }
    if !lifecycle {
        return;
    }
    let mut received: BTreeSet<i64> = BTreeSet::new();
    let mut opened: BTreeSet<String> = BTreeSet::new();
    for e in &o.events {
        let kind = e["kind"].as_str().unwrap_or_default();
        let load = n(&e["load_id"]);
        match kind {
            "load.received" | "load.duplicate" | "load.unreadable" => {
                received.insert(load);
            }
            "load.finished" | "load.retried" if !received.contains(&load) => {
                v.push(Violation::new(
                    "event_log",
                    format!(
                        "{}: {kind} for load {load} before its load.received",
                        o.name
                    ),
                ));
            }
            "submission.opened" => {
                if let Some(s) = e["detail"]["submission"].as_str() {
                    opened.insert(s.to_string());
                }
            }
            "submission.settled" | "submission.refused" => {
                if let Some(s) = e["detail"]["submission"].as_str()
                    && !opened.contains(s)
                {
                    v.push(Violation::new(
                        "event_log",
                        format!(
                            "{}: {kind} for submission {s} that was never opened",
                            o.name
                        ),
                    ));
                }
            }
            _ => {}
        }
    }
}

fn check_text(inst: &str, id: i64, field: &str, text: &str, v: &mut Vec<Violation>) {
    if URL_PATH.is_match(text) {
        v.push(Violation::new(
            "event_log",
            format!(
                "{inst}: event {id} {field} names a URL beyond its origin: {}",
                clip(text)
            ),
        ));
    }
    if field == "reason" && QUERY_SECRET.is_match(text) {
        v.push(Violation::new(
            "event_log",
            format!("{inst}: event {id} reason keeps a query: {}", clip(text)),
        ));
    }
    if BULK_TOKEN.is_match(text) {
        v.push(Violation::new(
            "event_log",
            format!(
                "{inst}: event {id} {field} carries a submission token: {}",
                clip(text)
            ),
        ));
    }
}

/// A load's name in an event: a file name, or a manifest URL with its path
/// but no query (`?…` stands for one), fragment, user information or token.
fn check_load_name(inst: &str, id: i64, name: &str, v: &mut Vec<Violation>) {
    static USERINFO: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"https?://[^/\s'\x22<>]*@").unwrap());
    let query = name.find('?').is_some_and(|i| &name[i..] != "?…");
    if query || name.contains('#') || USERINFO.is_match(name) || BULK_TOKEN.is_match(name) {
        v.push(Violation::new(
            "event_log",
            format!(
                "{inst}: event {id} detail.name keeps more of a URL than its path: {}",
                clip(name)
            ),
        ));
    }
}

fn clip(s: &str) -> String {
    s.chars().take(200).collect()
}

// ---- 8. metrics ----------------------------------------------------------

static METRIC_LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\]|\\.)*"(?:,[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\]|\\.)*")*)?\})? (-?[0-9.eE+\-]+|NaN|\+Inf|-Inf)( -?\d+)?$"#).unwrap()
});

/// Parses Prometheus text: `(name, labels) -> value`, or the bad lines.
pub fn parse_metrics(text: &str) -> (BTreeMap<(String, String), f64>, Vec<String>) {
    let mut out = BTreeMap::new();
    let mut bad = Vec::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            if line.starts_with("# TYPE ") && line.split_whitespace().count() != 4 {
                bad.push(line.to_string());
            }
            continue;
        }
        match METRIC_LINE.captures(line) {
            Some(c) => {
                let val = c[4].parse::<f64>().unwrap_or(f64::NAN);
                out.insert(
                    (
                        c[1].to_string(),
                        c.get(3).map(|m| m.as_str().to_string()).unwrap_or_default(),
                    ),
                    val,
                );
            }
            None => bad.push(line.to_string()),
        }
    }
    (out, bad)
}

fn metrics_format_and_monotonic(cx: &Ctx, obs: &[InstObs], v: &mut Vec<Violation>) {
    let mut scrapes = cx.metric_scrapes();
    for o in obs.iter().filter(|o| !o.metrics.is_empty()) {
        scrapes.push((o.name.clone(), o.metrics.clone()));
    }
    let mut last: BTreeMap<(String, String), f64> = BTreeMap::new();
    for (inst, text) in &scrapes {
        let (m, bad) = parse_metrics(text);
        for b in bad {
            v.push(Violation::new(
                "metrics",
                format!("{inst}: /metrics line is not Prometheus text: {b}"),
            ));
        }
        for ((name, labels), val) in m {
            if name != "hie_alerts_total" {
                continue;
            }
            // Across instances of one store the counter is the store's.
            let key = (labels.clone(), String::new());
            if let Some(prev) = last.get(&key)
                && val < *prev
            {
                v.push(Violation::new(
                    "metrics",
                    format!("{inst}: hie_alerts_total{{{labels}}} went down from {prev} to {val}"),
                ));
            }
            last.insert(key, val);
        }
    }
}

fn metrics_consistency(o: &InstObs, v: &mut Vec<Violation>) {
    if o.metrics.is_empty() {
        return;
    }
    let (m, _) = parse_metrics(&o.metrics);
    for src in &o.sources {
        let Some(id) = src["id"].as_str() else {
            continue;
        };
        for st in ["received", "pending", "submitted", "sent", "rejected"] {
            let labels = format!("source=\"{id}\",status=\"{st}\"");
            let Some(val) = m.get(&("hie_records".to_string(), labels)) else {
                continue;
            };
            let api = n(&src["records"][st]);
            if *val as i64 != api {
                v.push(Violation::new(
                    "metrics",
                    format!(
                        "{}: hie_records{{source={id},status={st}}} is {val}, the API says {api}",
                        o.name
                    ),
                ));
            }
        }
        if let Some(p) = m.get(&("hie_source_paused".to_string(), format!("source=\"{id}\""))) {
            let paused = !src["paused"].is_null();
            if (*p == 1.0) != paused {
                v.push(Violation::new(
                    "metrics",
                    format!(
                        "{}: hie_source_paused{{source={id}}} is {p}, the API says paused {}",
                        o.name, src["paused"]
                    ),
                ));
            }
        }
    }
    let mut by: BTreeMap<(String, String), i64> = BTreeMap::new();
    for a in &o.alerts {
        let src = a["source_id"].as_str().unwrap_or_default().to_string();
        let kind = a["kind"].as_str().unwrap_or_default().to_string();
        *by.entry((src, kind)).or_default() += 1;
    }
    for ((src, kind), count) in by {
        let labels = format!("source=\"{src}\",kind=\"{kind}\"");
        let val = m
            .get(&("hie_alerts_total".to_string(), labels))
            .copied()
            .unwrap_or(0.0);
        if (val as i64) < count {
            v.push(Violation::new(
                "metrics",
                format!("{}: hie_alerts_total{{source={src},kind={kind}}} is {val}, below the {count} alerts listed", o.name),
            ));
        }
    }
}

// ---- 3. secret canaries --------------------------------------------------

fn canaries(cx: &Ctx, s: &crate::registry::Scenario, v: &mut Vec<Violation>) {
    let canaries = cx.canaries();
    if canaries.is_empty() {
        return;
    }
    let mut channels: Vec<(&'static str, String, Vec<u8>)> = Vec::new();
    for call in cx.trace().lock().unwrap().iter() {
        let mut blob = call.response_body.clone().into_bytes();
        for (k, val) in &call.response_headers {
            blob.extend_from_slice(format!("\n{k}: {val}").as_bytes());
        }
        channels.push(("api", format!("{} {}", call.method, call.path), blob));
    }
    for h in cx.instances() {
        let log = h.log().snapshot().join("\n").into_bytes();
        channels.push(("log", format!("{} log", h.name()), log));
        if let Ok(rd) = std::fs::read_dir(h.path("sources")) {
            for e in rd.flatten() {
                if let Ok(b) = std::fs::read(e.path()) {
                    channels.push(("sources", e.path().display().to_string(), b));
                }
            }
        }
        for f in ["data/hie.db", "data/hie.db-wal", "data/hie.db-journal"] {
            if let Ok(b) = std::fs::read(h.path(f)) {
                channels.push(("store", format!("{} {f}", h.name()), b));
            }
        }
    }
    for w in cx.webhooks() {
        for r in w.attempts() {
            let mut blob = r.body.to_vec();
            for (k, val) in &r.headers {
                if k != "x-hie-signature" {
                    blob.extend_from_slice(format!("\n{k}: {val}").as_bytes());
                }
            }
            channels.push(("webhook", "webhook attempt".into(), blob));
        }
    }
    for c in &canaries {
        let needle = c.value.as_bytes();
        for (channel, what, blob) in &channels {
            if s.allows_canary(&c.label, channel) {
                continue;
            }
            if contains(blob, needle) {
                v.push(Violation::new(
                    "secret_canary",
                    format!("canary {} appears in {channel}: {what}", c.label),
                ));
            }
        }
    }
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

// ---- 4. credential-origin policy ------------------------------------------

fn credential_origins(cx: &Ctx, s: &crate::registry::Scenario, v: &mut Vec<Violation>) {
    let tokens: BTreeSet<String> = cx.idps().iter().flat_map(|i| i.issued()).collect();
    if tokens.is_empty() {
        return;
    }
    let mut allowed: BTreeSet<String> = ["hfs", "hfs-status"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    allowed.extend(cx.credential_origins());
    for a in &s.allow {
        if let Allow::CredentialOrigin(name) = a {
            allowed.insert(name.to_string());
        }
    }
    for server in cx.servers() {
        let name = server.name();
        if allowed.contains(&name) || name == "idp" {
            continue;
        }
        for r in server.requests() {
            if let Some(b) = r.bearer()
                && tokens.contains(b)
            {
                v.push(Violation::new(
                    "credential_origin",
                    format!(
                        "the engine's HFS bearer reached {name} ({} {}), which is not an origin it may go to",
                        r.method, r.path
                    ),
                ));
                break;
            }
        }
    }
}

// ---- 6. error hygiene ----------------------------------------------------

static SQL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(select\s+.+\s+from|insert\s+into|update\s+\w+\s+set|syntax error at|sqlite_|SQLITE_|duplicate key value|relation \x22)").unwrap()
});

fn error_hygiene(cx: &Ctx, v: &mut Vec<Violation>) {
    let root = cx.root().display().to_string();
    for call in cx.trace().lock().unwrap().iter() {
        if call.status < 400 {
            continue;
        }
        if call.response_headers.contains_key("x-hie-refused-by") {
            continue;
        }
        let body = call.response_body.trim();
        let what = format!("{} {} → {}", call.method, call.path, call.status);
        if body.is_empty() {
            if !matches!(call.status, 404 | 405) {
                v.push(Violation::new(
                    "error_hygiene",
                    format!("{what} has an empty body"),
                ));
            }
            continue;
        }
        if body.contains("panicked") {
            v.push(Violation::new(
                "error_hygiene",
                format!("{what} shows a panic"),
            ));
        }
        if SQL.is_match(body) {
            v.push(Violation::new(
                "error_hygiene",
                format!("{what} shows SQL: {}", clip(body)),
            ));
        }
        if body.contains(&root) {
            v.push(Violation::new(
                "error_hygiene",
                format!("{what} shows a filesystem path"),
            ));
        }
        let ct = call
            .response_headers
            .get("content-type")
            .cloned()
            .unwrap_or_default();
        if ct.starts_with("text/plain") {
            // A few refusals are plain text by contract (a parameter given
            // twice on /stats, axum's own extractor rejections).
            continue;
        }
        match serde_json::from_str::<Value>(body) {
            Ok(Value::Object(o)) => {
                if !o.get("error").is_some_and(Value::is_string) {
                    v.push(Violation::new(
                        "error_hygiene",
                        format!(
                            "{what}: the error body has no \"error\" sentence: {}",
                            clip(body)
                        ),
                    ));
                }
                if let Some(c) = o.get("code")
                    && !c.is_string()
                {
                    v.push(Violation::new(
                        "error_hygiene",
                        format!("{what}: \"code\" is not a string"),
                    ));
                }
                if o.get("code").and_then(Value::as_str) == Some("invalid_query") {
                    let query = call.path.split_once('?').map(|x| x.1).unwrap_or_default();
                    for (_, val) in url::form_urlencoded::parse(query.as_bytes()) {
                        if val.len() >= 4
                            && o["error"]
                                .as_str()
                                .is_some_and(|e| e.contains(val.as_ref()))
                        {
                            v.push(Violation::new(
                                "error_hygiene",
                                format!("{what}: invalid_query repeats what was sent ({val})"),
                            ));
                        }
                    }
                }
            }
            _ => v.push(Violation::new(
                "error_hygiene",
                format!(
                    "{what}: the error body is not a JSON object: {}",
                    clip(body)
                ),
            )),
        }
    }
}

fn panics_in_logs(cx: &Ctx, v: &mut Vec<Violation>) {
    for h in cx.instances() {
        for line in h.log().snapshot() {
            if line.contains("panicked at") {
                v.push(Violation::new(
                    "panic_in_log",
                    format!("{} panicked: {}", h.name(), clip(&line)),
                ));
                break;
            }
        }
    }
}

// ---- 7. process and resource hygiene ---------------------------------------

async fn process_hygiene(cx: &Ctx, s: &crate::registry::Scenario, v: &mut Vec<Violation>) {
    for h in cx.instances() {
        if h.starts() == 0 {
            continue;
        }
        for e in h.exits() {
            if e.how == "sigterm"
                && !s.allows(&Allow::UncleanStop)
                && !s.allows(&Allow::NonZeroExit)
            {
                if !e.clean {
                    v.push(Violation::new(
                        "process_hygiene",
                        format!(
                            "{}: SIGTERM ended with {:?}/{:?} after {:?}, not a clean exit",
                            h.name(),
                            e.code,
                            e.signal,
                            e.took
                        ),
                    ));
                } else if e.took > Duration::from_secs(10) {
                    v.push(Violation::new(
                        "process_hygiene",
                        format!("{}: SIGTERM took {:?} (budget 10 s)", h.name(), e.took),
                    ));
                }
            }
            if e.how == "exited" && e.code != Some(0) && !s.allows(&Allow::NonZeroExit) {
                v.push(Violation::new(
                    "process_hygiene",
                    format!("{}: exited on its own with {:?}", h.name(), e.code),
                ));
            }
            // Found ended while the scenario still used it: whatever the
            // status, the observations after it were never read.
            if e.how == "died" && !s.allows(&Allow::NonZeroExit) {
                v.push(Violation::new(
                    "process_hygiene",
                    format!(
                        "{}: ended on its own with {:?}/{:?} while the scenario still used it",
                        h.name(),
                        e.code,
                        e.signal
                    ),
                ));
            }
        }
        if h.is_container() {
            continue;
        }
        let dir = h.dir().to_path_buf();
        // Workers are reaped asynchronously: give them a moment.
        let mut leftovers = Vec::new();
        for _ in 0..40 {
            leftovers = processes_under(&dir);
            if leftovers.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if !leftovers.is_empty() && !s.allows(&Allow::UncleanStop) {
            v.push(Violation::new(
                "process_hygiene",
                format!(
                    "{}: processes left behind: {}",
                    h.name(),
                    leftovers.join("; ")
                ),
            ));
        }
        if let Ok(rd) = std::fs::read_dir(dir.join("tmp")) {
            let dirs: Vec<String> = rd
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("hie-worker-"))
                .collect();
            if !dirs.is_empty() && !s.allows(&Allow::UncleanStop) {
                v.push(Violation::new(
                    "process_hygiene",
                    format!(
                        "{}: worker run directories left behind: {}",
                        h.name(),
                        dirs.join(", ")
                    ),
                ));
            }
        }
        if let Ok(rd) = std::fs::read_dir(dir.join("data")) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if n.starts_with(".hie-secrets.key.")
                    && n.ends_with(".tmp")
                    && !s.allows(&Allow::UncleanStop)
                {
                    v.push(Violation::new(
                        "process_hygiene",
                        format!("{}: temporary key file left behind: {n}", h.name()),
                    ));
                }
            }
        }
        if !h.is_running().await {
            let port = h.port();
            if std::net::TcpStream::connect_timeout(
                &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                Duration::from_millis(200),
            )
            .is_ok()
            {
                v.push(Violation::new(
                    "process_hygiene",
                    format!(
                        "{}: port {port} still accepts connections after the engine stopped",
                        h.name()
                    ),
                ));
            }
        }
    }
    // Listener ports the scenario named (`mllp*`) are closed once every
    // instance stopped.
    let all_stopped = {
        let mut all = true;
        for h in cx.instances() {
            if h.is_running().await {
                all = false;
            }
        }
        all
    };
    if all_stopped {
        for (port, name) in cx.port_names() {
            if !name.starts_with("mllp") {
                continue;
            }
            if std::net::TcpStream::connect_timeout(
                &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                Duration::from_millis(200),
            )
            .is_ok()
            {
                v.push(Violation::new(
                    "process_hygiene",
                    format!("listener {name} (port {port}) still accepts connections after every engine stopped"),
                ));
            }
        }
    }
}

/// Live processes whose command line or working directory is under `dir`.
pub fn processes_under(dir: &std::path::Path) -> Vec<String> {
    let needle = dir.display().to_string();
    let mut out = Vec::new();
    let me = std::process::id();
    let Ok(rd) = std::fs::read_dir("/proc") else {
        // Not a vacuous pass: without /proc nothing here can be checked.
        out.push("/proc cannot be read: this check needs Linux".to_string());
        return out;
    };
    for e in rd.flatten() {
        let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if pid == me {
            continue;
        }
        let stat = std::fs::read_to_string(e.path().join("stat")).unwrap_or_default();
        // Zombies are already dead; their parent reaps them.
        if stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z'))
        {
            continue;
        }
        let cmd = std::fs::read(e.path().join("cmdline"))
            .map(|b| String::from_utf8_lossy(&b).replace('\0', " "))
            .unwrap_or_default();
        let cwd = std::fs::read_link(e.path().join("cwd"))
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        if cmd.contains(&needle) || cwd.starts_with(&needle) {
            out.push(format!(
                "{pid} {}",
                cmd.chars().take(120).collect::<String>()
            ));
        }
    }
    out
}

/// Turns violations into failures.
pub fn failures(v: Vec<Violation>) -> Vec<Failure> {
    v.into_iter().map(Violation::into_failure).collect()
}

/// Every oracle name a violation carries (`oracle:<name>` in a result), for
/// checking `also` lists in `verify/expected_failures.toml`.
pub const NAMES: &[&str] = &[
    "credential_origin",
    "error_hygiene",
    "event_log",
    "guard_reads",
    "input_accounting",
    "load_consistency",
    "metrics",
    "panic_in_log",
    "process_hygiene",
    "secret_canary",
];

#[cfg(test)]
mod tests {
    /// `NAMES` lists exactly the names this file gives its violations.
    #[test]
    fn names_match_the_violations() {
        let re = regex::Regex::new(r#"Violation::new\(\s*"([a-z_]+)""#).unwrap();
        let found: std::collections::BTreeSet<&str> = re
            .captures_iter(include_str!("oracles.rs"))
            .map(|c| c.get(1).unwrap().as_str())
            .collect();
        let listed: std::collections::BTreeSet<&str> = super::NAMES.iter().copied().collect();
        assert_eq!(found, listed);
    }
}

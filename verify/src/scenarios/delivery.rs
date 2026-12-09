//! Scenario group: delivery. REST batches, refusals and replay, both bulk
//! paths, settlement, stamping, the destination probe.
//!
//! The families live in submodules; this file registers them and holds the
//! helpers they share.

mod bulk;
mod destination;
mod manifest;
mod objects;
mod rest;
mod stamp;
mod stream;

use std::time::Duration;

use anyhow::{Result, bail};
use serde_json::{Value, json};

use crate::fakes::hfs_bulk::FakeProvider;
use crate::harness::{Ctx, lab_folder_source};
use crate::instance::Hie;
use crate::registry::Registry;
use crate::scn;

pub fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.rest.folder_csv")
            .caps(&["delivery.rest.batch"])
            .about("a lab CSV dropped in a folder reaches HFS as one batch of conditional PUTs")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv)
                    .await?;
                hie.check_now("lab").await?;
                let loads = cx
                    .wait_loads_settled(&hie, "lab", 1, Duration::from_secs(20))
                    .await?;
                let load = &loads[0];
                cx.check_eq(
                    "delivery.rest.load_done",
                    load["status"].as_str(),
                    Some("done"),
                )?;
                cx.check_eq(
                    "delivery.rest.all_sent",
                    (load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(3), Some(0)),
                )?;
                let batches = hfs.batches();
                cx.check_eq("delivery.rest.one_batch", batches.len(), 1)?;
                let entries = hfs.batch_entries();
                cx.check(
                    "delivery.rest.put_entries",
                    entries.len() == 3 && entries.iter().all(|e| e["request"]["method"] == "PUT"),
                    format!("entries: {entries:?}"),
                )?;
                cx.check_eq("delivery.rest.ledger", hfs.ledger_len(), 3)?;
                cx.golden(
                    "batch_requests",
                    Value::Array(entries.iter().map(|e| e["request"].clone()).collect()),
                );
                Ok(())
            }),
    );
    rest::register(r);
    bulk::register(r);
    objects::register(r);
    manifest::register(r);
    stamp::register(r);
    destination::register(r);
    stream::register(r);
    // scaffold: new scenarios go above this line
}

// ---- shared helpers ---------------------------------------------------------

/// Fast delivery settings: short backoffs, an alert after three attempts.
pub(crate) fn fast_delivery() -> Value {
    json!({"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
           "alert_after_attempts": 3})
}

/// A folder source polled every second, with `delivery` merged over the fast
/// settings.
pub(crate) fn folder_source(
    id: &str,
    pattern: &str,
    format: &str,
    transform: &str,
    delivery: Value,
) -> Value {
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": pattern,
                   "poll_seconds": 1, "min_file_age_ms": 0},
        "format": format,
        "transform": format!("transforms/{transform}"),
        "delivery": merge(fast_delivery(), delivery),
    })
}

/// An NDJSON passthrough folder source.
pub(crate) fn ndjson_source(id: &str, delivery: Value) -> Value {
    folder_source(id, "*.ndjson", "ndjson", "fhir_passthrough.py", delivery)
}

/// `b`'s members over `a`'s (one level).
pub(crate) fn merge(mut a: Value, b: Value) -> Value {
    if let (Some(a), Value::Object(b)) = (a.as_object_mut(), b) {
        for (k, v) in b {
            a.insert(k, v);
        }
    }
    a
}

pub(crate) fn ndjson(rs: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in rs {
        out.extend_from_slice(r.to_string().as_bytes());
        out.push(b'\n');
    }
    out
}

/// Every event of `source`, oldest first, following the cursor.
pub(crate) async fn source_events(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..100 {
        let path = match &cursor {
            Some(c) => format!("/api/events?source={source}&limit=1000&cursor={c}"),
            None => format!("/api/events?source={source}&limit=1000"),
        };
        let v = hie.get_json(&path).await?;
        out.extend(v["events"].as_array().cloned().unwrap_or_default());
        cursor = v["next_cursor"].as_str().map(str::to_string);
        if v["has_more"] != Value::Bool(true) {
            break;
        }
    }
    Ok(out)
}

pub(crate) fn of_kind<'a>(events: &'a [Value], kind: &str) -> Vec<&'a Value> {
    events.iter().filter(|e| e["kind"] == kind).collect()
}

pub(crate) fn kinds(events: &[Value]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| e["kind"].as_str().map(str::to_string))
        .collect()
}

/// The records of a load, each as `GET /api/records/{id}` answers it, by line.
pub(crate) async fn load_records(hie: &Hie, load: i64) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/records?file_id={load}&limit=1000"))
        .await?;
    let mut out = Vec::new();
    for r in v["records"].as_array().cloned().unwrap_or_default() {
        if let Some(id) = r["id"].as_i64() {
            out.push(hie.get_json(&format!("/api/records/{id}")).await?);
        }
    }
    out.sort_by_key(|r| r["line"].as_i64().unwrap_or(0));
    Ok(out)
}

/// A JSON member that may be stored as a JSON string.
pub(crate) fn parsed(v: &Value) -> Value {
    match v {
        Value::String(s) => serde_json::from_str(s).unwrap_or_else(|_| v.clone()),
        other => other.clone(),
    }
}

pub(crate) async fn destination_state(hie: &Hie) -> Result<Value> {
    Ok(hie.get_json("/api/monitoring/status").await?["destination"].clone())
}

/// The alerts of `source`, newest first.
pub(crate) async fn source_alerts(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/alerts?source={source}&limit=1000"))
        .await?;
    Ok(v["alerts"].as_array().cloned().unwrap_or_default())
}

pub(crate) fn param<'a>(body: &'a Value, name: &str) -> Option<&'a Value> {
    body["parameter"]
        .as_array()?
        .iter()
        .find(|p| p["name"] == name)
}

pub(crate) fn param_str(body: &Value, name: &str) -> Option<String> {
    let p = param(body, name)?;
    ["valueString", "valueUrl", "valueUri"]
        .iter()
        .find_map(|k| p[*k].as_str().map(str::to_string))
}

/// The provider of a Bulk Data export, observed by the oracles.
pub(crate) async fn provider(cx: &Ctx) -> Result<FakeProvider> {
    let p = FakeProvider::start(cx.fake_bind(), cx.engine_host()).await?;
    cx.observe(&p.server);
    Ok(p)
}

/// The token of an engine URL `…/bulk/{token}/…`.
pub(crate) fn bulk_token(url: &str) -> Option<String> {
    let rest = url.split("/bulk/").nth(1)?;
    Some(rest.split('/').next()?.to_string())
}

/// The path of an absolute URL (`/bulk/…`), for the engine's own client.
pub(crate) fn path_of(url: &str) -> String {
    url::Url::parse(url)
        .map(|u| match u.query() {
            Some(q) => format!("{}?{q}", u.path()),
            None => u.path().to_string(),
        })
        .unwrap_or_else(|_| url.to_string())
}

/// 48 hex characters of SHA-256 over `system|value`: the id the engine
/// derives for a resource that carries only an identifier.
pub(crate) fn derived_id(system: &str, value: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(format!("{system}|{value}").as_bytes()))[..48].to_string()
}

/// Waits for the load of `source` whose `name` ends with `name` to be
/// settled, and returns it.
pub(crate) async fn wait_load(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    name: &str,
    limit: Duration,
) -> Result<Value> {
    let what = format!("load {name} of {source} settled");
    let (h, s, n) = (hie.clone(), source.to_string(), name.to_string());
    cx.wait_until(&what, limit, move || {
        let (h, s, n) = (h.clone(), s.clone(), n.clone());
        async move {
            let v = h
                .get_json(&format!("/api/sources/{s}/loads?limit=1000"))
                .await?;
            let found = v["loads"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .find(|l| l["name"].as_str().is_some_and(|x| x.ends_with(&n)));
            Ok(found
                .filter(|l| !matches!(l["status"].as_str(), Some("processing") | Some("unpacked"))))
        }
    })
    .await
}

/// `GET /api/loads/{id}`.
pub(crate) async fn load_by_id(hie: &Hie, id: i64) -> Result<Value> {
    hie.get_json(&format!("/api/loads/{id}")).await
}

/// Waits until `GET /api/loads/{id}` satisfies `pred`.
pub(crate) async fn wait_load_id(
    cx: &Ctx,
    hie: &Hie,
    id: i64,
    what: &str,
    limit: Duration,
    pred: fn(&Value) -> bool,
) -> Result<Value> {
    let h = hie.clone();
    cx.wait_until(what, limit, move || {
        let h = h.clone();
        async move {
            let l = load_by_id(&h, id).await?;
            Ok(pred(&l).then_some(l))
        }
    })
    .await
}

/// Waits until `f` returns true (a stand-in's journal, typically).
pub(crate) async fn wait_for(
    cx: &Ctx,
    what: &str,
    limit: Duration,
    f: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<()> {
    let f = std::sync::Arc::new(f);
    cx.wait_until(what, limit, move || {
        let f = f.clone();
        async move { Ok(f().then_some(())) }
    })
    .await
}

/// Every file under `rel` in the instance's directory, at any depth.
pub(crate) fn files_under(hie: &Hie, rel: &str) -> Vec<String> {
    let root = hie.path(rel);
    let mut out: Vec<String> = walkdir::WalkDir::new(&root)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| {
            e.path()
                .strip_prefix(&root)
                .unwrap_or(e.path())
                .display()
                .to_string()
        })
        .collect();
    out.sort();
    out
}

/// An instant of the API as milliseconds since the epoch.
pub(crate) fn ms(v: &Value) -> Result<i64> {
    let Some(s) = v.as_str() else {
        bail!("not a timestamp: {v}");
    };
    Ok(chrono::DateTime::parse_from_rfc3339(s)?.timestamp_millis())
}

/// A zip of `(name, bytes)` entries.
pub(crate) fn zip_of(entries: &[(&str, &[u8])]) -> Result<Vec<u8>> {
    use std::io::Write;
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut z = zip::ZipWriter::new(&mut buf);
        let opts: zip::write::SimpleFileOptions = Default::default();
        for (name, bytes) in entries {
            z.start_file(*name, opts)?;
            z.write_all(bytes)?;
        }
        z.finish()?;
    }
    Ok(buf.into_inner())
}

//! Scenario group: events. Every load and record event kind, walking
//! `/api/events` with its cursor and filters, `/stats` and `/failures` by
//! local day (fake clock, DST), the retention purge (at start on a fake
//! clock, and the hourly one in real time), and what checks answer.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Result, bail};
use serde_json::{Value, json};

use super::alerts::{
    alerts, at, csv, lab, load, load_bytes, loads_of, of_kind, passes, rule, wait_alerts,
};
use crate::fakes::Fault;
use crate::harness::Ctx;
use crate::instance::Hie;
use crate::registry::{Allow, Profile, Registry};
use crate::scn;

/// Every event `query` selects, following `next_cursor` until `has_more` is
/// false. Returns the events and the last `next_cursor`.
async fn walk(hie: &Hie, query: &str, limit: u32) -> Result<(Vec<Value>, Option<String>)> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10_000 {
        let mut path = format!("/api/events?limit={limit}");
        if !query.is_empty() {
            path.push('&');
            path.push_str(query);
        }
        if let Some(c) = &cursor {
            path.push_str(&format!("&cursor={c}"));
        }
        let page = hie.get_json(&path).await?;
        out.extend(page["events"].as_array().cloned().unwrap_or_default());
        if let Some(c) = page["next_cursor"].as_str() {
            cursor = Some(c.to_string());
        }
        if page["has_more"] != true {
            return Ok((out, cursor));
        }
    }
    bail!("the event walk did not end")
}

fn ids(events: &[Value]) -> Vec<i64> {
    events.iter().filter_map(|e| e["id"].as_i64()).collect()
}

/// The number in an opaque `e1.N` cursor (only to compare two of them).
fn cursor_pos(c: &str) -> i64 {
    c.rsplit('.')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(-1)
}

/// `hie_alerts_total` by its labels.
async fn alert_totals(cx: &Ctx, hie: &Hie) -> Result<BTreeMap<String, f64>> {
    let text = cx.metrics(hie).await?;
    let (m, _) = crate::oracles::parse_metrics(&text);
    Ok(m.into_iter()
        .filter(|((n, _), _)| n == "hie_alerts_total")
        .map(|((_, l), v)| (l, v))
        .collect())
}

/// A refused query: `400`, `invalid_query`, and `field` when given.
async fn refused(cx: &Ctx, hie: &Hie, name: &str, path: &str, field: Option<&str>) -> Result<()> {
    let r = hie.get(path).await?;
    let v = r.json().unwrap_or(Value::Null);
    cx.check(
        name,
        r.status == 400 && v["code"] == "invalid_query" && field.is_none_or(|f| v["field"] == f),
        format!("{path} answered {} {v}", r.status),
    )
}

pub fn register(r: &mut Registry) {
    kinds(r);
    walking(r);
    stats_and_failures(r);
    retention(r);
    checks(r);
    // scaffold: new scenarios go above this line
}

fn kinds(r: &mut Registry) {
    r.add(
        scn!("events.kinds.loads_and_records")
            .caps(&["events.kinds"])
            .about("each step of a load and each record outcome is one event, in order: received, rejected (data, filtered), delivered, finished, duplicate, unreadable, attempt_failed then recovered")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                let ok = csv(&[("k1", "1"), ("k2", "x"), ("k3", "skip")]);
                load_bytes(&cx, &hie, "lab", "ok.csv", &ok).await?;
                load_bytes(&cx, &hie, "lab", "copy.csv", &ok).await?;
                load_bytes(&cx, &hie, "lab", "broken.csv", b"id,value\n\xc3\x28,1\n").await?;
                hfs.faults.on("POST", "/", Some(1), Fault::Status(503));
                load(&cx, &hie, "lab", "retry.csv", &[("k4", "4")]).await?;

                let names: BTreeMap<i64, String> = loads_of(&hie, "lab")
                    .await?
                    .iter()
                    .filter_map(|l| Some((l["id"].as_i64()?, l["name"].as_str()?.to_string())))
                    .collect();
                let (events, _) = walk(&hie, "source=lab", 1000).await?;
                let mut recs: BTreeMap<i64, String> = BTreeMap::new();
                let mut shapes_ok = true;
                let mut transcript = Vec::new();
                for e in &events {
                    let kind = e["kind"].as_str().unwrap_or_default();
                    let is_record = kind.starts_with("record.");
                    shapes_ok &= e["at"].is_string()
                        && e["source_id"] == "lab"
                        && e["load_id"].is_i64()
                        && (e["record_id"].is_i64() == is_record);
                    let rec = e["record_id"].as_i64().map(|id| {
                        let n = recs.len() + 1;
                        recs.entry(id).or_insert_with(|| format!("r{n}")).clone()
                    });
                    let mut detail = e["detail"].clone();
                    if let Some(d) = detail["duplicate_of"].as_i64() {
                        detail["duplicate_of"] = json!(names.get(&d));
                    }
                    transcript.push(json!({
                        "kind": kind,
                        "load": e["load_id"].as_i64().and_then(|l| names.get(&l)),
                        "record": rec,
                        "attempt": e["attempt"],
                        "error_kind": e["error_kind"],
                        "reason": e["reason"],
                        "detail": detail,
                    }));
                }
                cx.check(
                    "events.kinds.fields",
                    shapes_ok,
                    format!("events {events:?}"),
                )?;
                let kinds: Vec<(Option<&str>, &str)> = transcript
                    .iter()
                    .map(|t| (t["load"].as_str(), t["kind"].as_str().unwrap_or_default()))
                    .collect();
                cx.check_eq(
                    "events.kinds.sequence",
                    kinds,
                    vec![
                        (Some("ok.csv"), "load.received"),
                        (Some("ok.csv"), "record.rejected"),
                        (Some("ok.csv"), "record.rejected"),
                        (Some("ok.csv"), "record.delivered"),
                        (Some("ok.csv"), "load.finished"),
                        (Some("copy.csv"), "load.duplicate"),
                        (Some("broken.csv"), "load.unreadable"),
                        (Some("retry.csv"), "load.received"),
                        (Some("retry.csv"), "record.attempt_failed"),
                        (Some("retry.csv"), "record.recovered"),
                        (Some("retry.csv"), "load.finished"),
                    ],
                )?;
                cx.check_subset(
                    "events.kinds.finished_detail",
                    &transcript[4]["detail"],
                    &json!({"records": 3, "sent": 1, "rejected": 2, "failing": 1}),
                )?;
                cx.check_eq(
                    "events.kinds.rejected_kinds",
                    (transcript[1]["error_kind"].as_str(), transcript[2]["error_kind"].as_str()),
                    (Some("data"), Some("filtered")),
                )?;
                cx.check_eq(
                    "events.kinds.duplicate_of",
                    transcript[5]["detail"]["duplicate_of"].as_str(),
                    Some("ok.csv"),
                )?;
                cx.golden("events", json!(transcript));
                Ok(())
            }),
    );
}

fn walking(r: &mut Registry) {
    r.add(
        scn!("events.walk.paging_and_filters")
            .caps(&["events.walk"])
            .about("/api/events: empty log, oldest first, a cursor walk equal to one read, source/kind/family/since filters, and a cursor that never moves back")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .start()
                    .await?;
                let empty = hie.get_json("/api/events").await?;
                cx.check_eq(
                    "events.walk.empty_log",
                    empty,
                    json!({"events": [], "next_cursor": null, "has_more": false}),
                )?;
                load(&cx, &hie, "lab", "a.csv", &[("a1", "1"), ("a2", "x"), ("a3", "3")]).await?;
                load(&cx, &hie, "other", "b.csv", &[("b1", "1"), ("b2", "skip")]).await?;
                load(&cx, &hie, "lab", "c.csv", &[("c1", "1")]).await?;

                let (all, end) = walk(&hie, "", 1000).await?;
                let all_ids = ids(&all);
                let mut sorted = all_ids.clone();
                sorted.sort();
                sorted.dedup();
                cx.check_eq("events.walk.oldest_first", &all_ids, &sorted)?;
                let (paged, _) = walk(&hie, "", 2).await?;
                cx.check_eq("events.walk.paged_equals_whole", ids(&paged), all_ids.clone())?;

                let by = |pred: &dyn Fn(&Value) -> bool| -> Vec<i64> {
                    all.iter().filter(|e| pred(e)).filter_map(|e| e["id"].as_i64()).collect()
                };
                let (lab_only, _) = walk(&hie, "source=lab", 3).await?;
                cx.check_eq("events.walk.source_filter", ids(&lab_only), by(&|e| e["source_id"] == "lab"))?;
                let (loads, _) = walk(&hie, "kind=load", 2).await?;
                cx.check_eq(
                    "events.walk.family_filter",
                    ids(&loads),
                    by(&|e| e["kind"].as_str().is_some_and(|k| k.starts_with("load."))),
                )?;
                let (deliveries, _) = walk(&hie, "kind=record.delivered,record.recovered&source=lab", 2).await?;
                cx.check_eq(
                    "events.walk.kinds_filter",
                    ids(&deliveries),
                    by(&|e| e["source_id"] == "lab" && matches!(e["kind"].as_str(), Some("record.delivered" | "record.recovered"))),
                )?;
                let (finished, _) = walk(&hie, "kind=load.finished", 1).await?;
                cx.check_eq(
                    "events.walk.exact_kind",
                    ids(&finished),
                    by(&|e| e["kind"] == "load.finished"),
                )?;
                // since: events stored at or after an instant.
                let pivot = all[all.len() / 2]["at"].as_str().unwrap_or_default().to_string();
                let (since, _) = walk(&hie, &format!("since={pivot}"), 2).await?;
                cx.check_eq(
                    "events.walk.since",
                    ids(&since),
                    by(&|e| e["at"].as_str().unwrap_or_default() >= pivot.as_str()),
                )?;
                // At the end: nothing more, and the cursor stays where it is.
                let end = end.unwrap_or_default();
                let after = hie.get_json(&format!("/api/events?cursor={end}")).await?;
                cx.check(
                    "events.walk.cursor_holds",
                    after["events"] == json!([])
                        && after["has_more"] == false
                        && after["next_cursor"].as_str().map(cursor_pos) >= Some(cursor_pos(&end)),
                    format!("after {end}: {after}"),
                )?;
                // A poller with filters that match nothing still moves forward.
                let none = hie.get_json("/api/events?kind=load.unreadable").await?;
                cx.check(
                    "events.walk.empty_filter_moves",
                    none["events"] == json!([])
                        && none["next_cursor"].as_str().map(cursor_pos) >= Some(cursor_pos(&end)),
                    format!("kind=load.unreadable: {none}"),
                )?;
                // New events come after the cursor, once.
                load(&cx, &hie, "other", "d.csv", &[("d1", "1")]).await?;
                let (fresh, _) = {
                    let mut out = Vec::new();
                    let mut c = end.clone();
                    loop {
                        let p = hie.get_json(&format!("/api/events?cursor={c}&limit=2")).await?;
                        out.extend(p["events"].as_array().cloned().unwrap_or_default());
                        c = p["next_cursor"].as_str().unwrap_or_default().to_string();
                        if p["has_more"] != true {
                            break (out, c);
                        }
                    }
                };
                cx.check(
                    "events.walk.resumes_after_cursor",
                    !fresh.is_empty()
                        && fresh.iter().all(|e| e["source_id"] == "other")
                        && ids(&fresh).iter().all(|id| *id > *all_ids.last().unwrap_or(&0)),
                    format!("after the cursor: {fresh:?}"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("events.walk.invalid_query")
            .caps(&["events.walk"])
            .about("/api/events refuses what it cannot read with 400 invalid_query naming the field, never echoing the value")
            .smoke()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                for (q, field) in [
                    ("limit=0", "limit"),
                    ("limit=1001", "limit"),
                    ("limit=12x", "limit"),
                    ("limit=+5", "limit"),
                    ("limit=1&limit=2", "limit"),
                    ("since=lastweek", "since"),
                    ("since=2025-01-02", "since"),
                    ("cursor=bogus-place", "cursor"),
                    ("source=a&source=b", "source"),
                    ("verbose=true", "verbose"),
                ] {
                    refused(&cx, &hie, "events.walk.refused", &format!("/api/events?{q}"), Some(field)).await?;
                }
                Ok(())
            }),
    );

    // An unknown kind is refused without repeating it, as docs/api.md says.
    r.add(
        scn!("events.walk.unknown_kind_not_echoed")
            .caps(&["events.walk"])
            .about("/api/events refuses an unknown kind with 400 invalid_query, and the sentence does not repeat the value sent")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let sent = "hv-marker-9d41";
                let r = hie.get(&format!("/api/events?kind={sent}")).await?;
                let v = r.json().unwrap_or(Value::Null);
                cx.check(
                    "events.walk.unknown_kind_refused",
                    r.status == 400 && v["code"] == "invalid_query" && v["field"] == "kind",
                    format!("answered {} {v}", r.status),
                )?;
                cx.check(
                    "events.walk.refusal_not_echoed",
                    !r.text().contains(sent),
                    format!("the refusal repeats the value sent: {}", r.text()),
                )?;
                Ok(())
            }),
    );
}

/// Expected `/failures` day windows: `(day, from, to, records, filtered)`.
fn windows(v: &Value) -> Vec<(String, String, String, i64, i64)> {
    v["days"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|d| {
            (
                d["day"].as_str().unwrap_or_default().to_string(),
                d["from"].as_str().unwrap_or_default().to_string(),
                d["to"].as_str().unwrap_or_default().to_string(),
                d["records"].as_i64().unwrap_or(-1),
                d["filtered"].as_i64().unwrap_or(-1),
            )
        })
        .collect()
}

fn w(
    day: &str,
    from: &str,
    to: &str,
    records: i64,
    filtered: i64,
) -> (String, String, String, i64, i64) {
    (day.into(), from.into(), to.into(), records, filtered)
}

fn stats_days(v: &Value) -> Vec<Value> {
    v["by_day"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|d| json!([d["day"], d["files"], d["sent"], d["rejected"], d["failing"]]))
        .collect()
}

fn stats_and_failures(r: &mut Registry) {
    r.add(
        scn!("events.stats.local_days")
            .caps(&["events.stats.local_days", "events.failures"])
            .about("/stats and /failures count by local day: two loads an hour apart around UTC midnight fall on two UTC days, one New York day and one Tokyo day; the zone is echoed as the database spells it")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .faketime(at("2026-11-20T23:30:00Z"))
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "a.csv", &[("a1", "1"), ("a2", "x"), ("a3", "skip")]).await?;
                cx.clock(&hie).set(at("2026-11-21T00:30:00Z"))?;
                load(&cx, &hie, "lab", "b.csv", &[("b1", "y"), ("b2", "2")]).await?;

                let utc = hie.get_json("/api/sources/lab/stats?days=2").await?;
                cx.check_subset(
                    "events.stats.today",
                    &utc,
                    &json!({"source": "lab", "days": 2, "tz": "UTC",
                            "today": {"day": "2026-11-21", "files": 1, "records": 2, "sent": 1,
                                      "rejected": 1, "failing": 1, "pending": 0}}),
                )?;
                cx.check_eq(
                    "events.stats.utc_days",
                    stats_days(&utc),
                    vec![json!(["2026-11-20", 1, 1, 2, 1]), json!(["2026-11-21", 1, 1, 1, 1])],
                )?;
                let ny = hie.get_json("/api/sources/lab/stats?days=2&tz=america/new_york").await?;
                cx.check_eq(
                    "events.stats.zone_days",
                    (ny["tz"].clone(), ny["today"]["day"].clone(), stats_days(&ny)),
                    (
                        json!("America/New_York"),
                        json!("2026-11-20"),
                        vec![json!(["2026-11-19", 0, 0, 0, 0]), json!(["2026-11-20", 2, 2, 3, 2])],
                    ),
                )?;
                let tokyo = hie.get_json("/api/sources/lab/stats?days=2&tz=Asia/Tokyo").await?;
                cx.check_eq(
                    "events.stats.zone_days",
                    (tokyo["today"]["day"].clone(), stats_days(&tokyo)),
                    (json!("2026-11-21"), vec![json!(["2026-11-20", 0, 0, 0, 0]), json!(["2026-11-21", 2, 2, 3, 2])]),
                )?;

                let f = hie.get_json("/api/sources/lab/failures?days=2").await?;
                cx.check_eq(
                    "events.failures.utc_windows",
                    windows(&f),
                    vec![
                        w("2026-11-20", "2026-11-20T00:00:00.000Z", "2026-11-21T00:00:00.000Z", 1, 1),
                        w("2026-11-21", "2026-11-21T00:00:00.000Z", "2026-11-22T00:00:00.000Z", 1, 0),
                    ],
                )?;
                cx.check_subset(
                    "events.failures.last_24h",
                    &f,
                    &json!({"source_id": "lab", "tz": "UTC", "last_24h": {"records": 2, "filtered": 1}}),
                )?;
                // The log starts at the store's first start (23:30 on the 20th).
                let covered = f["covered_from"].as_str().unwrap_or_default().to_string();
                let complete: Vec<Value> = f["days"].as_array().cloned().unwrap_or_default().iter().map(|d| d["complete"].clone()).collect();
                cx.check(
                    "events.failures.coverage",
                    covered.as_str() >= "2026-11-20T23:30:00" && covered.as_str() < "2026-11-21T00:00:00"
                        && complete == vec![json!(false), json!(true)]
                        && f["last_24h"]["complete"] == false,
                    format!("covered_from {covered}, complete {complete:?}, last_24h {}", f["last_24h"]),
                )?;
                let fny = hie.get_json("/api/sources/lab/failures?days=2&tz=America/New_York").await?;
                cx.check_eq(
                    "events.failures.zone_windows",
                    (fny["tz"].clone(), windows(&fny)),
                    (
                        json!("America/New_York"),
                        vec![
                            w("2026-11-19", "2026-11-19T05:00:00.000Z", "2026-11-20T05:00:00.000Z", 0, 0),
                            w("2026-11-20", "2026-11-20T05:00:00.000Z", "2026-11-21T05:00:00.000Z", 2, 1),
                        ],
                    ),
                )?;
                let gmt5 = hie.get_json("/api/sources/lab/failures?days=1&tz=Etc/GMT%2B5").await?;
                cx.check_eq(
                    "events.failures.plus_sign_zone",
                    (gmt5["tz"].clone(), windows(&gmt5)),
                    (
                        json!("Etc/GMT+5"),
                        vec![w("2026-11-20", "2026-11-20T05:00:00.000Z", "2026-11-21T05:00:00.000Z", 2, 1)],
                    ),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("events.failures.local_days_dst")
            .caps(&["events.failures"])
            .about("/failures day windows follow the zone's offsets: Madrid's 23-hour day in March and 25-hour day in October")
            .run(|cx| async move {
                let hie = cx
                    .hie("hie")
                    .source(lab("lab"))
                    .faketime(at("2026-03-30T12:00:00Z"))
                    .start()
                    .await?;
                let march = hie.get_json("/api/sources/lab/failures?days=2&tz=Europe/Madrid").await?;
                cx.check_eq(
                    "events.failures.short_day",
                    windows(&march),
                    vec![
                        w("2026-03-29", "2026-03-28T23:00:00.000Z", "2026-03-29T22:00:00.000Z", 0, 0),
                        w("2026-03-30", "2026-03-29T22:00:00.000Z", "2026-03-30T22:00:00.000Z", 0, 0),
                    ],
                )?;
                cx.clock(&hie).set(at("2026-10-26T12:00:00Z"))?;
                let october = hie.get_json("/api/sources/lab/failures?days=3&tz=Europe/Madrid").await?;
                cx.check_eq(
                    "events.failures.long_day",
                    windows(&october),
                    vec![
                        w("2026-10-24", "2026-10-23T22:00:00.000Z", "2026-10-24T22:00:00.000Z", 0, 0),
                        w("2026-10-25", "2026-10-24T22:00:00.000Z", "2026-10-25T23:00:00.000Z", 0, 0),
                        w("2026-10-26", "2026-10-25T23:00:00.000Z", "2026-10-26T23:00:00.000Z", 0, 0),
                    ],
                )?;
                let stats = hie.get_json("/api/sources/lab/stats?days=3&tz=Europe/Madrid").await?;
                cx.check_eq(
                    "events.stats.zone_days",
                    stats["by_day"].as_array().cloned().unwrap_or_default().iter().map(|d| d["day"].clone()).collect::<Vec<_>>(),
                    vec![json!("2026-10-24"), json!("2026-10-25"), json!("2026-10-26")],
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("events.failures.distinct_records")
            .caps(&["events.failures"])
            .about("/failures counts distinct records: one rejected twice (retried, failing again) counts once, a filtered one apart")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                let l = load(&cx, &hie, "lab", "bad.csv", &[("d1", "x"), ("d2", "1"), ("d3", "skip")]).await?;
                let id = l["id"].as_i64().unwrap_or(0);
                let r = hie.post(&format!("/api/loads/{id}/retry"), json!({})).await?;
                cx.check("events.failures.retry_accepted", r.status < 300, format!("retry answered {}", r.status))?;
                let h = hie.clone();
                cx.wait_until("the record rejected again", Duration::from_secs(30), move || {
                    let h = h.clone();
                    async move {
                        let (ev, _) = walk(&h, "source=lab&kind=record.rejected", 1000).await?;
                        let data = ev.iter().filter(|e| e["error_kind"] == "data").count();
                        Ok((data >= 2).then_some(()))
                    }
                })
                .await?;
                cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(30)).await?;
                let f = hie.get_json("/api/sources/lab/failures?days=1").await?;
                cx.check_eq(
                    "events.failures.distinct",
                    (
                        f["last_24h"]["records"].as_i64(),
                        f["last_24h"]["filtered"].as_i64(),
                        f["days"][0]["records"].as_i64(),
                    ),
                    (Some(1), Some(1), Some(1)),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("events.stats.refusals")
            .caps(&["events.stats.local_days", "events.failures"])
            .about("/stats and /failures refuse an unknown zone with the documented sentence, a second tz, bad days, and answer 404 for an unknown source")
            .smoke()
            .run(|cx| async move {
                let hie = cx.hie("hie").source(lab("lab")).start().await?;
                let tz_err = json!({"error": "tz must be an IANA time zone name, such as Europe/Madrid or UTC",
                                    "code": "invalid_query", "field": "tz"});
                for route in ["stats", "failures"] {
                    let r = hie.get(&format!("/api/sources/lab/{route}?tz=Mars/Olympus_Mons")).await?;
                    cx.check_eq("events.stats.unknown_tz", (r.status, r.json().unwrap_or(Value::Null)), (400, tz_err.clone()))?;
                    let r = hie.get(&format!("/api/sources/nope/{route}")).await?;
                    cx.check_eq(
                        "events.stats.unknown_source",
                        (r.status, r.json().unwrap_or(Value::Null)),
                        (404, json!({"error": "source nope not found"})),
                    )?;
                }
                let r = hie.get("/api/sources/lab/stats?tz=UTC&tz=UTC").await?;
                cx.check(
                    "events.stats.tz_twice_plain",
                    r.status == 400 && r.header("content-type").is_some_and(|c| c.starts_with("text/plain")),
                    format!("answered {} {:?}", r.status, r.header("content-type")),
                )?;
                for (q, field) in [
                    ("days=0", "days"),
                    ("days=91", "days"),
                    ("days=two", "days"),
                    ("days=2&days=3", "days"),
                    ("tz=UTC&tz=UTC", "tz"),
                    ("window=week", "window"),
                ] {
                    refused(&cx, &hie, "events.failures.refused", &format!("/api/sources/lab/failures?{q}"), Some(field)).await?;
                }
                Ok(())
            }),
    );
}

/// Sets up what a purge acts on, at `t0` on a fake clock with a one-day
/// history: `lab` has a rule alert cleared (L1) and one open (L2); `other`
/// two rule-less alerts (O1, then O2, the highest id); returns the ids.
async fn history(cx: &Ctx, hie: &Hie) -> Result<BTreeMap<&'static str, i64>> {
    let rid = rule(
        hie,
        json!({"source_id": "lab", "condition": "rejected_share", "threshold": "10%"}),
    )
    .await?["id"]
        .as_i64()
        .unwrap_or(0);
    load(cx, hie, "lab", "bad1.csv", &[("l1", "x"), ("l2", "1")]).await?;
    load(cx, hie, "lab", "good.csv", &[("l3", "1")]).await?;
    load(cx, hie, "lab", "bad2.csv", &[("l4", "x"), ("l5", "1")]).await?;
    load(cx, hie, "other", "o1.csv", &[("o1", "x")]).await?;
    load(cx, hie, "other", "o2.csv", &[("o2", "x")]).await?;
    passes(cx, hie, "lab").await?;
    let all = wait_alerts(cx, hie, "four alerts", |a| a.len() >= 4).await?;
    let ruled = super::alerts::of_rule(&all, rid);
    let rr = of_kind(&all, "rejected_records");
    if ruled.len() != 2 || rr.len() != 2 {
        bail!("expected two rule alerts and two rule-less ones, got {all:?}");
    }
    let id = |a: &Value| a["id"].as_i64().unwrap_or(0);
    Ok(BTreeMap::from([
        ("L1", id(&ruled[0])),
        ("L2", id(&ruled[1])),
        ("O1", id(&rr[0])),
        ("O2", id(&rr[1])),
    ]))
}

fn retention(r: &mut Registry) {
    r.add(
        scn!("events.retention.purge_at_start")
            .caps(&["events.retention"])
            .about("a start three days on with history 1d purges old events, checks and alerts, keeping an enabled rule's open alert, an open outage and the highest id; loads stay, ids and hie_alerts_total never go back")
            .budget(120)
            // `down`'s load.received is purged; its load.finished comes after the restart.
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let t0 = at("2026-11-01T08:00:00Z");
                let hfs = cx.fake_hfs().await?;
                // Records of `down` are refused until the end: an outage still going on.
                hfs.faults.push(
                    |r| r.method == "POST" && String::from_utf8_lossy(&r.body).contains("\"dn1\""),
                    None,
                    Fault::Status(503),
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .source(lab("down"))
                    .set("retention.history", "1d")
                    .faketime(t0)
                    .start()
                    .await?;
                let old_check = hie.check_now("other").await?;
                let mut ids = history(&cx, &hie).await?;
                cx.drop_file(&hie, "down", "inbox/down/d.csv", &csv(&[("dn1", "1")])).await?;
                hie.check_now("down").await?;
                let all = wait_alerts(&cx, &hie, "the outage alert", |a| !of_kind(a, "delivery").is_empty()).await?;
                ids.insert("D", of_kind(&all, "delivery")[0]["id"].as_i64().unwrap_or(0));
                // The highest id must be a rule-less alert the age would purge.
                load(&cx, &hie, "other", "o3.csv", &[("o3", "x")]).await?;
                let all = wait_alerts(&cx, &hie, "the last alert", |a| of_kind(a, "rejected_records").len() == 3).await?;
                ids.insert("O1", of_kind(&all, "rejected_records")[0]["id"].as_i64().unwrap_or(0));
                ids.insert("O3", of_kind(&all, "rejected_records")[2]["id"].as_i64().unwrap_or(0));
                let max_alert = all.iter().filter_map(|a| a["id"].as_i64()).max().unwrap_or(0);
                cx.check_eq("events.retention.highest_is_rule_less", max_alert, ids["O3"])?;
                let (before, cursor) = walk(&hie, "", 1000).await?;
                let cursor = cursor.unwrap_or_default();
                let max_event = before.iter().filter_map(|e| e["id"].as_i64()).max().unwrap_or(0);
                let loads_before: Vec<usize> = vec![
                    loads_of(&hie, "lab").await?.len(),
                    loads_of(&hie, "other").await?.len(),
                    loads_of(&hie, "down").await?.len(),
                ];
                let totals_before = alert_totals(&cx, &hie).await?;

                cx.clock(&hie).set(t0 + chrono::Duration::days(3))?;
                hie.restart().await?;
                cx.wait_log(&hie, "history older than the retention purged", Duration::from_secs(30)).await?;

                let kept: Vec<i64> = alerts(&hie).await?.iter().filter_map(|a| a["id"].as_i64()).filter(|id| *id <= max_alert).collect();
                let mut want = vec![ids["L2"], ids["D"], ids["O3"]];
                want.sort_by(|a, b| b.cmp(a));
                cx.check_eq("events.retention.alerts_kept", kept, want)?;
                let cutoff = (t0 + chrono::Duration::days(2)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                let (after, _) = walk(&hie, "", 1000).await?;
                cx.check(
                    "events.retention.events_purged",
                    after.iter().all(|e| e["at"].as_str().unwrap_or_default() >= cutoff.as_str()
                        && e["id"].as_i64().unwrap_or(0) > max_event),
                    format!("{} events left, cutoff {cutoff}", after.len()),
                )?;
                let at_cursor = hie.get_json(&format!("/api/events?cursor={cursor}")).await?;
                cx.check(
                    "events.retention.cursor_valid",
                    at_cursor["next_cursor"].as_str().map(cursor_pos) >= Some(cursor_pos(&cursor)),
                    format!("cursor {cursor} after the purge: {at_cursor}"),
                )?;
                cx.check_eq(
                    "events.retention.check_purged",
                    hie.get(&format!("/api/checks/{old_check}")).await?.status,
                    404,
                )?;
                cx.check_eq(
                    "events.retention.loads_kept",
                    vec![
                        loads_of(&hie, "lab").await?.len(),
                        loads_of(&hie, "other").await?.len(),
                        loads_of(&hie, "down").await?.len(),
                    ],
                    loads_before,
                )?;
                let totals_after = alert_totals(&cx, &hie).await?;
                cx.check(
                    "events.retention.alerts_total_kept",
                    totals_before.iter().all(|(k, v)| totals_after.get(k).is_some_and(|a| a >= v)),
                    format!("before {totals_before:?}, after {totals_after:?}"),
                )?;
                let f = hie.get_json("/api/sources/lab/failures?days=1").await?;
                cx.check(
                    "events.retention.covered_from",
                    f["covered_from"].as_str().is_some_and(|c| c >= cutoff.as_str()),
                    format!("covered_from {} for cutoff {cutoff}", f["covered_from"]),
                )?;
                let fresh_check = hie.check_now("other").await?;
                cx.check("events.retention.check_id_not_reused", fresh_check > old_check, format!("check {fresh_check} after {old_check}"))?;
                load(&cx, &hie, "other", "o4.csv", &[("o4", "x")]).await?;
                let all = wait_alerts(&cx, &hie, "a new alert", move |a| a.iter().any(|x| x["id"].as_i64() > Some(max_alert) && x["kind"] == "rejected_records")).await?;
                cx.passed("events.retention.alert_id_not_reused");
                let _ = all;
                // The outage ends: the kept alert clears and the records go.
                hfs.faults.clear();
                let d = ids["D"];
                wait_alerts(&cx, &hie, "the outage cleared", move |a| a.iter().any(|x| x["id"] == d && !x["cleared_at"].is_null())).await?;
                cx.wait_loads_settled(&hie, "down", 1, Duration::from_secs(30)).await?;
                Ok(())
            }),
    );
    r.add(
        scn!("events.retention.hourly")
            .caps(&["events.retention.hourly"])
            .about("the purge runs again an hour (real time) after the start: history that aged past the limit meanwhile goes")
            .profiles(&[Profile::Elapsed])
            .slow()
            .budget(4000)
            .run(|cx| async move {
                let t0 = at("2026-11-01T08:00:00Z");
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .set("retention.history", "1d")
                    .faketime(t0)
                    .start()
                    .await?;
                let ids = history(&cx, &hie).await?;
                let (before, _) = walk(&hie, "", 1000).await?;
                cx.check("events.retention.nothing_at_start", !hie.log().contains("history older than the retention purged"), "purged at start")?;
                cx.clock(&hie).set(t0 + chrono::Duration::days(3))?;
                cx.wait_log(&hie, "history older than the retention purged", Duration::from_secs(3700)).await?;
                let (after, _) = walk(&hie, "", 1000).await?;
                let kept: Vec<i64> = alerts(&hie).await?.iter().filter_map(|a| a["id"].as_i64()).collect();
                let mut want = vec![ids["L2"], ids["O2"]];
                want.sort_by(|a, b| b.cmp(a));
                cx.check(
                    "events.retention.hourly_purge",
                    after.len() < before.len() && after.iter().all(|e| !ids_of(&before).contains(&e["id"].as_i64().unwrap_or(0))),
                    format!("{} events before, {} after", before.len(), after.len()),
                )?;
                cx.check_eq("events.retention.alerts_kept", kept, want)?;
                Ok(())
            }),
    );
}

fn ids_of(events: &[Value]) -> Vec<i64> {
    ids(events)
}

fn checks(r: &mut Registry) {
    r.add(
        scn!("events.checks.outcomes")
            .caps(&["events.checks"])
            .about("check-now answers 202 with Location; a check reads found (with its loads, a duplicate included, paged), nothing_new, pending while a pass runs, failed for a paused source; 404 and 400 for bad ids, invalid_query for bad parameters; never cached")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut def = lab("lab");
                def["source"]["poll_seconds"] = json!(3600);
                let hie = cx.hie("hie").hfs(&hfs).source(def).start().await?;
                passes(&cx, &hie, "lab").await?;

                cx.drop_file(&hie, "lab", "inbox/lab/p1.csv", &csv(&[("p1", "1")])).await?;
                cx.drop_file(&hie, "lab", "inbox/lab/p2.csv", &csv(&[("p2", "2")])).await?;
                cx.drop_file(&hie, "lab", "inbox/lab/p3.csv", &csv(&[("p1", "1")])).await?;
                let r = hie.post_empty("/api/sources/lab/check-now").await?;
                let body = r.json()?;
                let cid = body["check_id"].as_i64().unwrap_or(0);
                cx.check_eq(
                    "events.checks.accepted",
                    (r.status, body.clone(), r.header("location").map(str::to_string)),
                    (202, json!({"id": "lab", "checking": true, "check_id": cid}), Some(format!("/api/checks/{cid}"))),
                )?;
                let h = hie.clone();
                let found = cx
                    .wait_until("the check answered", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let c = h.get_json(&format!("/api/checks/{cid}")).await?;
                            Ok((c["status"] != "pending").then_some(c))
                        }
                    })
                    .await?;
                cx.check_subset(
                    "events.checks.found",
                    &found,
                    &json!({"check_id": cid, "source": "lab", "status": "found", "file_count": 3,
                            "next_cursor": null, "has_more": false, "reason": null}),
                )?;
                let files = found["files"].as_array().cloned().unwrap_or_default();
                let by_name = |n: &str| files.iter().find(|f| f["name"] == n).cloned().unwrap_or(Value::Null);
                cx.check(
                    "events.checks.found_files",
                    files.len() == 3
                        && by_name("p1.csv")["duplicate_of"].is_null()
                        && by_name("p2.csv")["duplicate_of"].is_null()
                        && by_name("p3.csv")["duplicate_of"] == by_name("p1.csv")["id"]
                        && files.iter().all(|f| f["id"].is_i64() && f["status"].is_string()),
                    format!("files {files:?}"),
                )?;
                cx.check(
                    "events.checks.times",
                    found["requested_at"].as_str().zip(found["finished_at"].as_str()).is_some_and(|(a, b)| a <= b),
                    format!("requested_at {} finished_at {}", found["requested_at"], found["finished_at"]),
                )?;
                // Paged.
                let p1 = hie.get_json(&format!("/api/checks/{cid}?limit=2")).await?;
                let next = p1["next_cursor"].as_str().unwrap_or_default().to_string();
                let p2 = hie.get_json(&format!("/api/checks/{cid}?limit=2&cursor={next}")).await?;
                let mut paged: Vec<Value> = p1["files"].as_array().cloned().unwrap_or_default();
                paged.extend(p2["files"].as_array().cloned().unwrap_or_default());
                cx.check(
                    "events.checks.paged",
                    p1["has_more"] == true && p1["file_count"] == 3 && p2["has_more"] == false
                        && paged.iter().map(|f| f["id"].clone()).collect::<Vec<_>>() == files.iter().map(|f| f["id"].clone()).collect::<Vec<_>>(),
                    format!("pages {p1} / {p2}"),
                )?;
                let raw = hie.get(&format!("/api/checks/{cid}")).await?;
                cx.check_eq("events.checks.no_store", raw.header("cache-control"), Some("no-store"))?;
                cx.wait_loads_settled(&hie, "lab", 3, Duration::from_secs(30)).await?;

                // Nothing new.
                let c = hie.check_now("lab").await?;
                let h = hie.clone();
                let nothing = cx
                    .wait_until("the check answered", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let v = h.get_json(&format!("/api/checks/{c}")).await?;
                            Ok((v["status"] != "pending").then_some(v))
                        }
                    })
                    .await?;
                cx.check_subset(
                    "events.checks.nothing_new",
                    &nothing,
                    &json!({"status": "nothing_new", "file_count": 0, "files": [], "reason": null}),
                )?;

                // Pending while a pass runs: a slow row keeps the pass busy.
                let before = loads_of(&hie, "lab").await?.len();
                cx.drop_file(&hie, "lab", "inbox/lab/slow.csv", &csv(&[("s1", "slow")])).await?;
                let first = hie.check_now("lab").await?;
                let second = hie.check_now("lab").await?;
                let pending = hie.get_json(&format!("/api/checks/{second}")).await?;
                cx.check_subset(
                    "events.checks.pending",
                    &pending,
                    &json!({"status": "pending", "finished_at": null, "files": []}),
                )?;
                cx.wait_loads_settled(&hie, "lab", before + 1, Duration::from_secs(30)).await?;
                let h = hie.clone();
                let answered = cx
                    .wait_until("both checks answered", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let a = h.get_json(&format!("/api/checks/{first}")).await?;
                            let b = h.get_json(&format!("/api/checks/{second}")).await?;
                            Ok((a["status"] != "pending" && b["status"] != "pending").then_some((a, b)))
                        }
                    })
                    .await?;
                cx.check_eq(
                    "events.checks.answered_in_turn",
                    (answered.0["status"].as_str(), answered.1["status"].as_str()),
                    (Some("found"), Some("nothing_new")),
                )?;

                // Paused: failed, with the reason.
                hie.pause("lab", "verify").await?;
                let c = hie.check_now("lab").await?;
                let h = hie.clone();
                let failed = cx
                    .wait_until("the check answered", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let v = h.get_json(&format!("/api/checks/{c}")).await?;
                            Ok((v["status"] != "pending").then_some(v))
                        }
                    })
                    .await?;
                cx.check_subset(
                    "events.checks.failed_paused",
                    &failed,
                    &json!({"status": "failed", "reason": "the source is paused"}),
                )?;
                hie.resume("lab").await?;

                cx.check_eq("events.checks.unknown_404", hie.get("/api/checks/999999").await?.status, 404)?;
                cx.check_eq("events.checks.non_integer_400", hie.get("/api/checks/latest").await?.status, 400)?;
                for (q, field) in [("limit=0", "limit"), ("limit=1001", "limit"), ("cursor=elsewhere", "cursor"), ("limit=1&limit=2", "limit"), ("page=2", "page")] {
                    refused(&cx, &hie, "events.checks.refused", &format!("/api/checks/{cid}?{q}"), Some(field)).await?;
                }
                Ok(())
            }),
    );
}

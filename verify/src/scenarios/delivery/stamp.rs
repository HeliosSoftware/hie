//! `delivery.stamp_source`: the source tag on what the engine sends, and what
//! a source's `stamping` says about deliveries made without it.

use std::time::Duration;

use serde_json::{Value, json};

use super::manifest::manifest_source;
use super::*;

const SETTLE: Duration = Duration::from_secs(25);
const TAG_SYSTEM: &str = "urn:helios:hie:source";

async fn stamping(hie: &Hie, source: &str) -> Result<Value> {
    Ok(hie.get_json(&format!("/api/sources/{source}")).await?["stamping"].clone())
}

/// Sets `delivery.stamp_source` in the instance's `hie.yaml` for its next start.
fn set_stamp(hie: &Hie, on: bool) {
    hie.update_launch(|l| {
        let delivery = l
            .yaml
            .entry("delivery".into())
            .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
        if let Some(m) = delivery.as_mapping_mut() {
            m.insert("stamp_source".into(), on.into());
        }
    });
}

fn tag(code: &str) -> Value {
    json!({"system": TAG_SYSTEM, "code": code})
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.stamp.rest")
            .caps(&["delivery.stamp.rest"])
            .about("with stamp_source on, each REST entry carries the source tag last, replacing one of the same system and keeping the rest of meta; a resource whose meta cannot carry it is rejected")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("delivery.stamp_source", true)
                    .source(ndjson_source("st", json!({})))
                    .start()
                    .await?;
                let bare = json!({"resourceType": "Patient", "id": "t1"});
                let tagged = json!({"resourceType": "Patient", "id": "t2",
                    "meta": {"source": "urn:x", "profile": ["urn:p"],
                             "tag": [{"system": "urn:a", "code": "1"}, tag("other"), {"system": "urn:b", "code": "2"}]}});
                let bad_meta = json!({"resourceType": "Patient", "id": "t3", "meta": "nope"});
                let bad_tags = json!({"resourceType": "Patient", "id": "t4", "meta": {"tag": {"system": "urn:a"}}});
                cx.drop_file(&hie, "st", "inbox/st/d.ndjson", &ndjson(&[bare, tagged, bad_meta, bad_tags])).await?;
                let load = wait_load(&cx, &hie, "st", "d.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.stamp.rest.counts",
                    (load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(2), Some(2)),
                )?;
                let sent: Vec<Value> = hfs.batch_entries().iter().map(|e| e["resource"].clone()).collect();
                let by = |id: &str| sent.iter().find(|r| r["id"] == id).cloned().unwrap_or(Value::Null);
                cx.check_eq("delivery.stamp.rest.added", by("t1")["meta"].clone(), json!({"tag": [tag("st")]}))?;
                cx.check_eq(
                    "delivery.stamp.rest.replaced_last_rest_kept",
                    by("t2")["meta"].clone(),
                    json!({"source": "urn:x", "profile": ["urn:p"],
                           "tag": [{"system": "urn:a", "code": "1"}, {"system": "urn:b", "code": "2"}, tag("st")]}),
                )?;
                let recs = load_records(&hie, load["id"].as_i64().unwrap_or_default()).await?;
                let errors: Vec<(Value, Value)> = recs
                    .iter()
                    .filter(|r| r["status"] == "rejected")
                    .map(|r| (r["error_kind"].clone(), r["error"].clone()))
                    .collect();
                cx.check_eq(
                    "delivery.stamp.rest.untaggable_rejected",
                    errors,
                    vec![
                        (json!("validation"), json!("meta is not an object: the source tag cannot be added")),
                        (json!("validation"), json!("meta.tag is not an array: the source tag cannot be added")),
                    ],
                )?;
                let stored = parsed(&recs.first().cloned().unwrap_or(Value::Null)["resources"]);
                cx.check(
                    "delivery.stamp.rest.not_stored",
                    !stored.to_string().contains(TAG_SYSTEM),
                    format!("stored resources: {stored}"),
                )?;
                cx.check_eq(
                    "delivery.stamp.rest.stamping",
                    stamping(&hie, "st").await?,
                    json!({"active": true, "reason": null, "untagged": "none", "untagged_until": null}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.stamp.bulk_transformed")
            .caps(&["delivery.stamp.bulk"])
            .about("with stamp_source on, each line of the engine's NDJSON carries the source tag")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut src = lab_folder_source("sb");
                src["delivery"] = merge(src["delivery"].clone(), json!({"method": "bulk_submit"}));
                let hie = cx.hie("hie").hfs(&hfs).set("delivery.stamp_source", true).source(src).start().await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "sb", "inbox/sb/labs.csv", &csv).await?;
                let load = wait_load(&cx, &hie, "sb", "labs.csv", SETTLE).await?;
                cx.check_eq("delivery.stamp.bulk.sent", load["sent"].as_i64(), Some(3))?;
                let sub = hfs.submissions().into_values().next().unwrap_or_default();
                let lines: Vec<Value> = sub
                    .fetches
                    .get(1)
                    .map(|f| String::from_utf8_lossy(&f.body).lines().filter_map(|l| serde_json::from_str(l).ok()).collect())
                    .unwrap_or_default();
                cx.check(
                    "delivery.stamp.bulk.lines_tagged",
                    lines.len() == 3 && lines.iter().all(|l| l["meta"]["tag"].as_array().and_then(|t| t.last()) == Some(&tag("sb"))),
                    format!("lines: {lines:?}"),
                )?;
                cx.check_eq(
                    "delivery.stamp.bulk.stamping",
                    stamping(&hie, "sb").await?,
                    json!({"active": true, "reason": null, "untagged": "none", "untagged_until": null}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.stamp.direct_bulk")
            .caps(&["delivery.stamp.bulk"])
            .about("source objects cannot be tagged: the source says direct_bulk, untagged is open while a submission runs and until once it ends; a manifest source says direct_bulk too")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("delivery.stamp_source", true)
                    .source(ndjson_source("sd", json!({"method": "bulk_submit"})))
                    .source(manifest_source("sm"))
                    .start()
                    .await?;
                let body = ndjson(&[json!({"resourceType": "Patient", "id": "d1"})]);
                cx.drop_file(&hie, "sd", "inbox/sd/d.ndjson", &body).await?;
                let h = hfs.clone();
                wait_for(&cx, "a status poll", SETTLE, move || !h.status_polls().is_empty()).await?;
                let open = stamping(&hie, "sd").await?;
                cx.check(
                    "delivery.stamp.direct.open",
                    open["active"] == false && open["reason"] == "direct_bulk" && open["untagged"] == "open",
                    format!("stamping: {open}"),
                )?;
                cx.check(
                    "delivery.stamp.direct.untouched",
                    hfs.submissions().values().all(|s| s.fetches.get(1).is_some_and(|f| f.body.as_ref() == body.as_slice())),
                    "the file HFS fetched is not the file dropped",
                )?;
                hfs.release();
                wait_load(&cx, &hie, "sd", "d.ndjson", SETTLE).await?;
                let h = hie.clone();
                let done = cx
                    .wait_until("stamping until", SETTLE, move || {
                        let h = h.clone();
                        async move {
                            let s = stamping(&h, "sd").await?;
                            Ok((s["untagged"] == "until").then_some(s))
                        }
                    })
                    .await?;
                cx.check(
                    "delivery.stamp.direct.until",
                    done["untagged_until"].is_string(),
                    format!("stamping: {done}"),
                )?;
                let m = stamping(&hie, "sm").await?;
                cx.check_eq(
                    "delivery.stamp.direct.manifest_source",
                    (m["active"].clone(), m["reason"].clone()),
                    (json!(false), json!("direct_bulk")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.stamp.across_restarts")
            .caps(&["delivery.stamp.tracking"])
            .about("deliveries made with the setting off bound untagged_until; turning it on keeps that bound; a source with no delivery reads none")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .faketime(chrono::Utc::now())
                    .source(ndjson_source("sr", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "sr", "inbox/sr/d.ndjson", &ndjson(&[json!({"resourceType": "Patient", "id": "r1"})])).await?;
                wait_load(&cx, &hie, "sr", "d.ndjson", SETTLE).await?;
                // An untagged REST request is bounded 250 s after it left:
                // until then the source reads open, with that bound.
                let open = stamping(&hie, "sr").await?;
                cx.check(
                    "delivery.stamp.tracking.open_until_bound",
                    open["untagged"] == "open" && open["untagged_until"].is_string(),
                    format!("stamping: {open}"),
                )?;
                cx.clock(&hie).advance(Duration::from_secs(300))?;
                let off = stamping(&hie, "sr").await?;
                cx.check(
                    "delivery.stamp.tracking.off",
                    off["active"] == false && off["reason"] == "off" && off["untagged"] == "until" && off["untagged_until"].is_string(),
                    format!("stamping: {off}"),
                )?;
                cx.check(
                    "delivery.stamp.tracking.off_untagged",
                    hfs.batch_entries().iter().all(|e| e["resource"].get("meta").is_none()),
                    "a resource was tagged with the setting off",
                )?;
                set_stamp(&hie, true);
                hie.restart().await?;
                let on = stamping(&hie, "sr").await?;
                cx.check_eq(
                    "delivery.stamp.tracking.bound_kept",
                    on,
                    json!({"active": true, "reason": null, "untagged": "until", "untagged_until": off["untagged_until"].clone()}),
                )?;
                let created = hie.post("/api/sources", ndjson_source("fresh", json!({}))).await?;
                cx.check_eq("delivery.stamp.tracking.created", created.status, 201)?;
                cx.check_eq(
                    "delivery.stamp.tracking.new_source_none",
                    stamping(&hie, "fresh").await?,
                    json!({"active": true, "reason": null, "untagged": "none", "untagged_until": null}),
                )?;
                Ok(())
            }),
    );
}

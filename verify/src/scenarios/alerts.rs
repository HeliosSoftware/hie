//! Scenario group: alerts. Default silence-rule birth, the four rule
//! conditions (`missing_by` on a fake clock across zones, DST and skipped
//! days), the rule-less fallbacks, rule edits while alerts are open, a delete
//! clearing its runner's alerts, the webhook contract, and `/api/alerts`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use crate::fakes::Fault;
use crate::fakes::webhook::{FakeWebhook, expected_signature, signature_ok, unsigned};
use crate::harness::Ctx;
use crate::instance::Hie;
use crate::registry::{Allow, Registry};
use crate::scn;

// ---- shared helpers (the events group uses them too) ----------------------

/// The test-only transform: `id,value` rows; `skip` is filtered, `slow`
/// waits three seconds, a non-number is a data error.
pub(crate) const TRANSFORM: &str = "transforms/alerts-events_lab.py";

/// A folder source of `id,value` CSV files with fast settings and a silence
/// rule that stays quiet (`expect_every: 30d`) unless a scenario wants one.
pub(crate) fn lab(id: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Lab {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": "*.csv",
                   "poll_seconds": 1, "min_file_age_ms": 0},
        "format": "csv",
        "transform": TRANSFORM,
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3},
        "expect_every": "30d"
    })
}

/// A CSV file of `id,value` rows.
pub(crate) fn csv(rows: &[(&str, &str)]) -> Vec<u8> {
    let mut s = String::from("id,value\n");
    for (id, v) in rows {
        s.push_str(&format!("{id},{v}\n"));
    }
    s.into_bytes()
}

/// An instant written as RFC 3339 (`2026-11-20T06:00:00Z`).
pub(crate) fn at(s: &str) -> DateTime<Utc> {
    s.parse().expect("an RFC 3339 instant")
}

/// The loads of a source, newest first.
pub(crate) async fn loads_of(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
        .await?;
    Ok(v["loads"]
        .as_array()
        .cloned()
        .or_else(|| v.as_array().cloned())
        .unwrap_or_default())
}

/// Drops a CSV into a source's folder, asks for a pass, and waits until its
/// load and every other load of the source are settled. Returns the load.
pub(crate) async fn load(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    name: &str,
    rows: &[(&str, &str)],
) -> Result<Value> {
    load_bytes(cx, hie, source, name, &csv(rows)).await
}

pub(crate) async fn load_bytes(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    name: &str,
    bytes: &[u8],
) -> Result<Value> {
    let before = loads_of(hie, source).await?.len();
    cx.drop_file(hie, source, &format!("inbox/{source}/{name}"), bytes)
        .await?;
    hie.check_now(source).await?;
    let loads = cx
        .wait_loads_settled(hie, source, before + 1, Duration::from_secs(30))
        .await?;
    loads
        .into_iter()
        .find(|l| l["name"] == name)
        .ok_or_else(|| anyhow::anyhow!("no load named {name}"))
}

/// Waits until two checks of `source` asked one after the other are
/// answered: the pass that answered the first ran to its end (rules
/// included), and it started after everything this scenario did before.
pub(crate) async fn passes(cx: &Ctx, hie: &Hie, source: &str) -> Result<()> {
    for _ in 0..2 {
        let id = hie.check_now(source).await?;
        let h = hie.clone();
        cx.wait_until("a check answered", Duration::from_secs(30), move || {
            let h = h.clone();
            async move {
                let c = h.get_json(&format!("/api/checks/{id}")).await?;
                Ok((c["status"] != "pending").then_some(()))
            }
        })
        .await?;
    }
    Ok(())
}

/// Every alert, newest first (one page of up to 1000).
pub(crate) async fn alerts(hie: &Hie) -> Result<Vec<Value>> {
    let v = hie.get_json("/api/alerts?limit=1000").await?;
    Ok(v["alerts"].as_array().cloned().unwrap_or_default())
}

/// The alerts of `kind` (oldest first).
pub(crate) fn of_kind(all: &[Value], kind: &str) -> Vec<Value> {
    let mut v: Vec<Value> = all.iter().filter(|a| a["kind"] == kind).cloned().collect();
    v.sort_by_key(|a| a["id"].as_i64());
    v
}

/// The alerts a rule raised (oldest first).
pub(crate) fn of_rule(all: &[Value], rule: i64) -> Vec<Value> {
    let mut v: Vec<Value> = all
        .iter()
        .filter(|a| a["rule_id"].as_i64() == Some(rule))
        .cloned()
        .collect();
    v.sort_by_key(|a| a["id"].as_i64());
    v
}

/// Waits until the alert list satisfies `pred`; returns it.
pub(crate) async fn wait_alerts<F>(cx: &Ctx, hie: &Hie, what: &str, pred: F) -> Result<Vec<Value>>
where
    F: Fn(&[Value]) -> bool + Send + Sync + 'static,
{
    let h = hie.clone();
    let pred = Arc::new(pred);
    cx.wait_until(what, Duration::from_secs(30), move || {
        let h = h.clone();
        let pred = pred.clone();
        async move {
            let a = alerts(&h).await?;
            Ok(pred(&a).then_some(a))
        }
    })
    .await
}

/// Creates a rule; returns it as stored.
pub(crate) async fn rule(hie: &Hie, body: Value) -> Result<Value> {
    let r = hie.post("/api/alert-rules", body).await?;
    if r.status != 201 {
        bail!("creating a rule answered {}: {}", r.status, r.text());
    }
    r.json()
}

/// The rules of a source.
pub(crate) async fn rules_of(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/alert-rules?source={source}"))
        .await?;
    Ok(v["rules"].as_array().cloned().unwrap_or_default())
}

/// Points an instance's `alerts:` block at a webhook for its next start.
fn set_alerts(hie: &Hie, url: Option<&str>, secret: Option<&str>, backoff_ms: u64) {
    hie.update_launch(|l| {
        let mut m = serde_yaml::Mapping::new();
        if let Some(u) = url {
            m.insert("webhook_url".into(), u.into());
        }
        if let Some(s) = secret {
            m.insert("webhook_secret".into(), s.into());
        }
        m.insert("webhook_backoff_ms".into(), backoff_ms.into());
        l.yaml.insert("alerts".into(), m.into());
    });
}

/// Waits until `w` has `n` attempts; returns them.
async fn wait_attempts(
    cx: &Ctx,
    w: &FakeWebhook,
    what: &str,
    n: usize,
) -> Result<Vec<crate::fakes::Req>> {
    let w = w.clone();
    cx.wait_until(what, Duration::from_secs(30), move || {
        let w = w.clone();
        async move {
            let a = w.attempts();
            Ok((a.len() >= n).then_some(a))
        }
    })
    .await
}

/// Waits until the alert `id`'s webhook event `event` reaches `state`; returns
/// that event's delivery record from `/api/alerts`.
async fn wait_webhook_state(
    cx: &Ctx,
    hie: &Hie,
    id: i64,
    event: &'static str,
    state: &'static str,
) -> Result<Value> {
    let h = hie.clone();
    let what = format!("alert {id}'s {event} event {state}");
    cx.wait_until(&what, Duration::from_secs(30), move || {
        let h = h.clone();
        async move {
            let all = alerts(&h).await?;
            let Some(a) = all.iter().find(|a| a["id"] == id) else {
                return Ok(None);
            };
            let ev = a["webhook"]["events"]
                .as_array()
                .and_then(|e| e.iter().find(|e| e["event"] == event).cloned());
            Ok(ev.filter(|e| e["state"] == state))
        }
    })
    .await
}

fn hfs_batches(hfs: &crate::fakes::hfs::FakeHfs) -> usize {
    hfs.batches().len()
}

async fn wait_batches(cx: &Ctx, hfs: &crate::fakes::hfs::FakeHfs, n: usize) -> Result<()> {
    let h = hfs.clone();
    cx.wait_until("delivery attempts", Duration::from_secs(30), move || {
        let h = h.clone();
        async move { Ok((hfs_batches(&h) >= n).then_some(())) }
    })
    .await
}

/// `hie_alerts_total{source,kind}` as `/metrics` reads now.
pub(crate) async fn alerts_total(cx: &Ctx, hie: &Hie, source: &str, kind: &str) -> Result<f64> {
    let text = cx.metrics(hie).await?;
    let (m, _) = crate::oracles::parse_metrics(&text);
    Ok(m.get(&(
        "hie_alerts_total".to_string(),
        format!("source=\"{source}\",kind=\"{kind}\""),
    ))
    .copied()
    .unwrap_or(0.0))
}

const UUID_V4: &str = r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$";

// ---- scenarios -------------------------------------------------------------

pub fn register(r: &mut Registry) {
    default_rule(r);
    rules_crud(r);
    silence(r);
    missing_by(r);
    rejected_share(r);
    unreachable(r);
    rule_edits(r);
    source_delete(r);
    webhook(r);
    alert_list(r);
    // scaffold: new scenarios go above this line
}

fn default_rule(r: &mut Registry) {
    r.add(
        scn!("alerts.default_rule.birth")
            .caps(&["alerts.default_rule"])
            .about("a source is born with one silence rule: from a file at first start or by POST, never again on replace or restart; manifests are exempt; rule ids are never reused")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut plain = lab("plain");
                plain.as_object_mut().unwrap().remove("expect_every");
                let mut filed = lab("filed");
                filed["expect_every"] = json!("6h");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(filed)
                    .source(plain)
                    .start()
                    .await?;
                let filed_rules = rules_of(&hie, "filed").await?;
                cx.check_eq("alerts.default_rule.one_per_source", filed_rules.len(), 1)?;
                let fr = &filed_rules[0];
                cx.check_subset(
                    "alerts.default_rule.expect_every",
                    fr,
                    &json!({"source_id": "filed", "condition": "silence", "threshold": "6h",
                            "notify": [], "channels": ["app", "webhook"], "enabled": true, "tz": null}),
                )?;
                cx.check(
                    "alerts.default_rule.created_at",
                    fr["created_at"].is_string() && fr["id"].as_i64().unwrap_or(0) > 0,
                    format!("rule {fr}"),
                )?;
                let plain_rules = rules_of(&hie, "plain").await?;
                cx.check_eq(
                    "alerts.default_rule.two_hours",
                    plain_rules
                        .iter()
                        .map(|r| (r["condition"].clone(), r["threshold"].clone()))
                        .collect::<Vec<_>>(),
                    vec![(json!("silence"), json!("2h"))],
                )?;

                // Created through the API: born with it too.
                let mut posted = lab("posted");
                posted.as_object_mut().unwrap().remove("expect_every");
                hie.post("/api/sources", posted.clone()).await?.ok_json(201)?;
                let first = rules_of(&hie, "posted").await?;
                cx.check_eq("alerts.default_rule.on_post", first.len(), 1)?;
                let first_id = first[0]["id"].as_i64().unwrap_or(0);

                // A replace adds nothing and leaves the rule as it is.
                let mut replaced = posted.clone();
                replaced["expect_every"] = json!("1h");
                hie.put("/api/sources/posted", replaced).await?.ok_json(200)?;
                let after_put = rules_of(&hie, "posted").await?;
                cx.check_eq(
                    "alerts.default_rule.not_on_replace",
                    after_put
                        .iter()
                        .map(|r| (r["id"].as_i64(), r["threshold"].clone()))
                        .collect::<Vec<_>>(),
                    vec![(Some(first_id), json!("2h"))],
                )?;

                // A deleted default rule stays deleted across a restart.
                let filed_id = fr["id"].as_i64().unwrap_or(0);
                let d = hie.delete(&format!("/api/alert-rules/{filed_id}")).await?;
                cx.check_eq("alerts.default_rule.deleted", d.status, 204)?;
                hie.restart().await?;
                cx.check_eq(
                    "alerts.default_rule.not_on_restart",
                    (
                        rules_of(&hie, "filed").await?.len(),
                        rules_of(&hie, "plain").await?.len(),
                        rules_of(&hie, "posted").await?.len(),
                    ),
                    (0, 1, 1),
                )?;

                // Deleted and created again while its rule is still there: that one rule.
                cx.check_eq("alerts.default_rule.source_deleted", hie.delete("/api/sources/posted").await?.status, 204)?;
                hie.post("/api/sources", posted.clone()).await?.ok_json(201)?;
                cx.check_eq(
                    "alerts.default_rule.kept_rule_reused",
                    rules_of(&hie, "posted")
                        .await?
                        .iter()
                        .map(|r| r["id"].as_i64())
                        .collect::<Vec<_>>(),
                    vec![Some(first_id)],
                )?;

                // Without it, a new rule with an id never given before.
                hie.delete(&format!("/api/alert-rules/{first_id}")).await?;
                hie.delete("/api/sources/posted").await?;
                hie.post("/api/sources", posted).await?.ok_json(201)?;
                let again = rules_of(&hie, "posted").await?;
                let max_before = first_id.max(filed_id).max(
                    plain_rules[0]["id"].as_i64().unwrap_or(0),
                );
                cx.check(
                    "alerts.default_rule.reborn_new_id",
                    again.len() == 1 && again[0]["id"].as_i64().unwrap_or(0) > max_before,
                    format!("rules {again:?}, highest id before {max_before}"),
                )?;

                // A manifest source is born without one.
                hie.post(
                    "/api/sources",
                    json!({"id": "provider", "name": "Provider", "source": {"type": "manifest"}}),
                )
                .await?
                .ok_json(201)?;
                cx.check_eq(
                    "alerts.default_rule.manifest_exempt",
                    rules_of(&hie, "provider").await?.len(),
                    0,
                )?;
                Ok(())
            }),
    );
}

fn rules_crud(r: &mut Registry) {
    r.add(
        scn!("alerts.rules.crud")
            .caps(&["alerts.rules.api"])
            .about("/api/alert-rules: create, list by source, read, replace, delete; refusals name what is wrong; created_at is the engine's; zones keep the database's spelling")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .start()
                    .await?;
                let made = hie
                    .post(
                        "/api/alert-rules",
                        json!({"source_id": "lab", "condition": "missing_by", "threshold": "06:00",
                               "tz": "europe/madrid", "notify": ["ops@example.org"],
                               "created_at": "2001-01-01T00:00:00Z"}),
                    )
                    .await?;
                cx.check_eq("alerts.rules.create_201", made.status, 201)?;
                let made = made.json()?;
                cx.check_subset(
                    "alerts.rules.create_shape",
                    &made,
                    &json!({"source_id": "lab", "condition": "missing_by", "threshold": "06:00",
                            "tz": "Europe/Madrid", "notify": ["ops@example.org"],
                            "channels": ["app", "webhook"], "enabled": true}),
                )?;
                cx.check(
                    "alerts.rules.created_at_engine",
                    made["created_at"].as_str().is_some_and(|t| !t.starts_with("2001")),
                    format!("created_at {}", made["created_at"]),
                )?;
                let id = made["id"].as_i64().unwrap_or(0);
                let one = hie.get_json(&format!("/api/alert-rules/{id}")).await?;
                cx.check_eq("alerts.rules.get_one", &one, &made)?;
                let lab_rules = rules_of(&hie, "lab").await?;
                let all = hie.get_json("/api/alert-rules").await?;
                cx.check(
                    "alerts.rules.list_by_source",
                    lab_rules.iter().all(|r| r["source_id"] == "lab")
                        && lab_rules.iter().any(|r| r["id"] == id)
                        && all["rules"].as_array().is_some_and(|a| {
                            a.iter().any(|r| r["source_id"] == "other") && a.len() > lab_rules.len()
                        }),
                    format!("lab rules {lab_rules:?}, all {all}"),
                )?;
                // Every source's rule (no source_id).
                let global = rule(
                    &hie,
                    json!({"condition": "rejected_share", "threshold": "25%"}),
                )
                .await?;
                cx.check_eq("alerts.rules.global", &global["source_id"], &Value::Null)?;

                let put = hie
                    .put(
                        &format!("/api/alert-rules/{id}"),
                        json!({"source_id": "other", "condition": "missing_by", "threshold": "07:30",
                               "tz": "UTC", "channels": ["app"], "enabled": false}),
                    )
                    .await?;
                cx.check_eq("alerts.rules.put_200", put.status, 200)?;
                let put = put.json()?;
                cx.check_subset(
                    "alerts.rules.put_shape",
                    &put,
                    &json!({"id": id, "source_id": "other", "threshold": "07:30", "tz": "UTC",
                            "channels": ["app"], "enabled": false, "notify": [],
                            "created_at": made["created_at"]}),
                )?;

                // Refusals: 400 naming what is wrong.
                let bad: Vec<(Value, &str)> = vec![
                    (json!({"source_id": "lab", "condition": "loud", "threshold": "1"}), "unknown condition"),
                    (json!({"source_id": "lab", "condition": "silence", "threshold": "soon"}), "silence needs a duration"),
                    (json!({"source_id": "lab", "condition": "rejected_share", "threshold": "140%"}), "rejected_share needs a percentage"),
                    (json!({"source_id": "lab", "condition": "missing_by", "threshold": "25:00"}), "missing_by needs a time of day"),
                    (json!({"source_id": "lab", "condition": "unreachable", "threshold": "0"}), "unreachable needs a number"),
                    (json!({"source_id": "lab", "condition": "silence", "threshold": "2h", "tz": "UTC"}), "tz applies only to missing_by"),
                    (json!({"source_id": "lab", "condition": "missing_by", "threshold": "06:00", "tz": "Mars/Olympus"}), ""),
                    (json!({"source_id": "lab", "condition": "silence", "threshold": "2h", "channels": ["pager"]}), "unknown channel"),
                    (json!({"source_id": "nope", "condition": "silence", "threshold": "2h"}), "source nope not found"),
                    (json!({"source_id": "lab", "threshold": "2h"}), ""),
                ];
                for (body, says) in bad {
                    let r = hie.post("/api/alert-rules", body.clone()).await?;
                    let err = r.json().ok().and_then(|v| v["error"].as_str().map(str::to_string)).unwrap_or_default();
                    cx.check(
                        "alerts.rules.refused_400",
                        r.status == 400 && err.contains(says),
                        format!("{body} answered {} {err:?}, expected 400 saying {says:?}", r.status),
                    )?;
                }
                let r = hie
                    .put(&format!("/api/alert-rules/{}", id + 1000), json!({"condition": "silence", "threshold": "2h"}))
                    .await?;
                cx.check_eq("alerts.rules.put_unknown_404", r.status, 404)?;
                cx.check_eq(
                    "alerts.rules.get_unknown_404",
                    hie.get(&format!("/api/alert-rules/{}", id + 1000)).await?.status,
                    404,
                )?;
                let d = hie.delete(&format!("/api/alert-rules/{id}")).await?;
                cx.check_eq("alerts.rules.delete_204", d.status, 204)?;
                cx.check_eq(
                    "alerts.rules.gone_after_delete",
                    (
                        hie.get(&format!("/api/alert-rules/{id}")).await?.status,
                        hie.delete(&format!("/api/alert-rules/{id}")).await?.status,
                    ),
                    (404, 404),
                )?;
                // An id is never given again.
                let next = rule(&hie, json!({"source_id": "lab", "condition": "silence", "threshold": "3h"})).await?;
                cx.check(
                    "alerts.rules.id_not_reused",
                    next["id"].as_i64().unwrap_or(0) > global["id"].as_i64().unwrap_or(0),
                    format!("new rule {} after {}", next["id"], global["id"]),
                )?;
                Ok(())
            }),
    );
}

fn silence(r: &mut Registry) {
    r.add(
        scn!("alerts.silence.fire_clear")
            .caps(&["alerts.condition.silence"])
            .about("the default silence rule fires once after expect_every without data (fake clock), clears when data arrives, and fires again after the next silence")
            .run(|cx| async move {
                let t0 = at("2026-11-20T08:00:00Z");
                let hfs = cx.fake_hfs().await?;
                let mut def = lab("lab");
                def["expect_every"] = json!("2h");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(def)
                    .faketime(t0)
                    .start()
                    .await?;
                let clock = cx.clock(&hie);
                let rules = rules_of(&hie, "lab").await?;
                let rule_id = rules[0]["id"].as_i64().unwrap_or(0);
                clock.set(t0 + chrono::Duration::minutes(119))?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq(
                    "alerts.silence.quiet_within",
                    of_kind(&alerts(&hie).await?, "silence").len(),
                    0,
                )?;
                clock.set(t0 + chrono::Duration::minutes(125))?;
                let all = wait_alerts(&cx, &hie, "a silence alert", |a| {
                    !of_kind(a, "silence").is_empty()
                })
                .await?;
                let a = of_kind(&all, "silence")[0].clone();
                let msg = a["message"].as_str().unwrap_or_default();
                cx.check(
                    "alerts.silence.fired",
                    a["rule_id"] == rule_id
                        && a["cleared_at"].is_null()
                        && msg.starts_with("Lab lab: nothing received for ")
                        && msg.ends_with("(expected at least every 2h)"),
                    format!("alert {a}"),
                )?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq(
                    "alerts.silence.once",
                    of_kind(&alerts(&hie).await?, "silence").len(),
                    1,
                )?;
                load(&cx, &hie, "lab", "late.csv", &[("s1", "1")]).await?;
                let first = a["id"].as_i64();
                let all = wait_alerts(&cx, &hie, "the silence alert cleared", move |a| {
                    a.iter().any(|x| x["id"].as_i64() == first && !x["cleared_at"].is_null())
                })
                .await?;
                let cleared = all.iter().find(|x| x["id"].as_i64() == first).unwrap();
                cx.check_eq(
                    "alerts.silence.cleared_by_data",
                    cleared["cleared_reason"].as_str(),
                    Some("Lab lab: data arrived"),
                )?;
                // Silent again from the last load: a new alert, with its own id.
                clock.advance(Duration::from_secs(2 * 3600 + 300))?;
                let all = wait_alerts(&cx, &hie, "a second silence alert", |a| {
                    of_kind(a, "silence").len() == 2
                })
                .await?;
                let second = &of_kind(&all, "silence")[1];
                cx.check(
                    "alerts.silence.again_new_id",
                    second["id"].as_i64() > first && second["cleared_at"].is_null(),
                    format!("alerts {all:?}"),
                )?;
                cx.check_eq(
                    "alerts.silence.metric",
                    alerts_total(&cx, &hie, "lab", "silence").await?,
                    2.0,
                )?;
                Ok(())
            }),
    );
}

/// Starts an instance on a fake clock with one source `lab` (no silence) and
/// a `missing_by` rule; returns the instance and the rule id.
async fn missing_by_lab(
    cx: &Ctx,
    start: DateTime<Utc>,
    threshold: &str,
    tz: Option<&str>,
) -> Result<(Hie, i64)> {
    let hfs = cx.fake_hfs().await?;
    let hie = cx
        .hie("hie")
        .hfs(&hfs)
        .source(lab("lab"))
        .faketime(start)
        .start()
        .await?;
    let r = rule(
        &hie,
        json!({"source_id": "lab", "condition": "missing_by", "threshold": threshold, "tz": tz}),
    )
    .await?;
    Ok((hie, r["id"].as_i64().unwrap_or(0)))
}

async fn missing(hie: &Hie) -> Result<Vec<Value>> {
    Ok(of_kind(&alerts(hie).await?, "missing"))
}

async fn wait_missing(cx: &Ctx, hie: &Hie, n: usize) -> Result<Vec<Value>> {
    let all = wait_alerts(cx, hie, "a missing_by alert", move |a| {
        of_kind(a, "missing").len() >= n
    })
    .await?;
    Ok(of_kind(&all, "missing"))
}

async fn wait_missing_cleared(cx: &Ctx, hie: &Hie, id: i64) -> Result<Value> {
    let all = wait_alerts(cx, hie, "the missing_by alert cleared", move |a| {
        a.iter()
            .any(|x| x["id"].as_i64() == Some(id) && !x["cleared_at"].is_null())
    })
    .await?;
    Ok(all
        .into_iter()
        .find(|x| x["id"].as_i64() == Some(id))
        .unwrap())
}

fn missing_by(r: &mut Registry) {
    r.add(
        scn!("alerts.missing_by.utc_midnight")
            .caps(&["alerts.condition.missing_by"])
            .about("a UTC missing_by rule: a file before the deadline keeps it quiet, a new day starts at midnight, the deadline passing without a file fires once, the day's file clears it")
            .run(|cx| async move {
                let (hie, rule_id) =
                    missing_by_lab(&cx, at("2026-11-20T04:00:00Z"), "06:00", None).await?;
                let clock = cx.clock(&hie);
                load(&cx, &hie, "lab", "d20.csv", &[("m1", "1")]).await?;
                for t in ["2026-11-20T06:00:30Z", "2026-11-20T23:59:30Z", "2026-11-21T00:00:30Z"] {
                    clock.set(at(t))?;
                    passes(&cx, &hie, "lab").await?;
                    cx.check(
                        "alerts.missing_by.quiet_before_deadline",
                        missing(&hie).await?.is_empty(),
                        format!("a missing_by alert at {t}"),
                    )?;
                }
                clock.set(at("2026-11-21T06:00:30Z"))?;
                let m = wait_missing(&cx, &hie, 1).await?;
                cx.check_subset(
                    "alerts.missing_by.fired_utc",
                    &m[0],
                    &json!({"rule_id": rule_id, "source_id": "lab", "cleared_at": null,
                            "message": "Lab lab: nothing has arrived today and the file was expected by 06:00 UTC"}),
                )?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq("alerts.missing_by.once", missing(&hie).await?.len(), 1)?;
                load(&cx, &hie, "lab", "d21.csv", &[("m2", "1")]).await?;
                let c = wait_missing_cleared(&cx, &hie, m[0]["id"].as_i64().unwrap_or(0)).await?;
                cx.check_eq(
                    "alerts.missing_by.cleared_by_file",
                    c["cleared_reason"].as_str(),
                    Some("Lab lab: a file arrived on 2026-11-21"),
                )?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq("alerts.missing_by.no_second_that_day", missing(&hie).await?.len(), 1)?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.missing_by.named_zone")
            .caps(&["alerts.condition.missing_by"])
            .about("a missing_by rule in America/New_York: the time and 'today' are the zone's; a file from the local day before does not count, one at local midnight does")
            .run(|cx| async move {
                // 06:00 in New York is 11:00Z in November. 02:00Z on the 20th
                // is 21:00 on the 19th there, past that day's deadline: the
                // 19th's file lands before the rule exists, so the rule has
                // nothing to say about the 19th.
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .faketime(at("2026-11-20T02:00:00Z"))
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "late19.csv", &[("z1", "1")]).await?;
                let rule_id = rule(
                    &hie,
                    json!({"source_id": "lab", "condition": "missing_by", "threshold": "06:00", "tz": "america/new_york"}),
                )
                .await?["id"]
                    .as_i64()
                    .unwrap_or(0);
                let stored = hie.get_json(&format!("/api/alert-rules/{rule_id}")).await?;
                cx.check_eq("alerts.missing_by.tz_spelling", stored["tz"].as_str(), Some("America/New_York"))?;
                let clock = cx.clock(&hie);
                passes(&cx, &hie, "lab").await?;
                cx.check("alerts.missing_by.zone_not_due", missing(&hie).await?.is_empty(), "fired for a local day with a file")?;
                clock.set(at("2026-11-20T10:59:00Z"))?;
                passes(&cx, &hie, "lab").await?;
                cx.check("alerts.missing_by.zone_not_due", missing(&hie).await?.is_empty(), "fired before 06:00 New York")?;
                clock.set(at("2026-11-20T11:00:30Z"))?;
                let m = wait_missing(&cx, &hie, 1).await?;
                cx.check_eq(
                    "alerts.missing_by.zone_fired",
                    m[0]["message"].as_str(),
                    Some("Lab lab: nothing has arrived today and the file was expected by 06:00 America/New_York"),
                )?;
                load(&cx, &hie, "lab", "d20.csv", &[("z2", "1")]).await?;
                let c = wait_missing_cleared(&cx, &hie, m[0]["id"].as_i64().unwrap_or(0)).await?;
                cx.check_eq(
                    "alerts.missing_by.zone_cleared",
                    c["cleared_reason"].as_str(),
                    Some("Lab lab: a file arrived on 2026-11-20"),
                )?;
                // 05:00Z on the 21st is local midnight: that day's file.
                clock.set(at("2026-11-21T05:00:30Z"))?;
                load(&cx, &hie, "lab", "d21.csv", &[("z3", "1")]).await?;
                clock.set(at("2026-11-21T11:00:30Z"))?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq("alerts.missing_by.local_midnight_counts", missing(&hie).await?.len(), 1)?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.missing_by.dst_gap")
            .caps(&["alerts.condition.missing_by"])
            .about("a deadline skipped by the spring change (02:30 New York on 2026-03-08) is due at the change, 03:00 EDT")
            .run(|cx| async move {
                let (hie, _) = missing_by_lab(
                    &cx,
                    at("2026-03-08T05:30:00Z"),
                    "02:30",
                    Some("America/New_York"),
                )
                .await?;
                let clock = cx.clock(&hie);
                clock.set(at("2026-03-08T06:59:00Z"))?; // 01:59 EST
                passes(&cx, &hie, "lab").await?;
                cx.check("alerts.missing_by.gap_not_due", missing(&hie).await?.is_empty(), "fired before the change")?;
                clock.set(at("2026-03-08T07:00:30Z"))?; // 03:00:30 EDT
                let m = wait_missing(&cx, &hie, 1).await?;
                cx.check_eq(
                    "alerts.missing_by.gap_due_at_change",
                    m[0]["message"].as_str(),
                    Some("Lab lab: nothing has arrived today and the file was expected by 02:30 America/New_York"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.missing_by.dst_overlap")
            .caps(&["alerts.condition.missing_by"])
            .about("a deadline that happens twice (01:30 New York on 2026-11-01) is due at its first occurrence")
            .run(|cx| async move {
                let (hie, _) = missing_by_lab(
                    &cx,
                    at("2026-11-01T04:30:00Z"),
                    "01:30",
                    Some("America/New_York"),
                )
                .await?;
                let clock = cx.clock(&hie);
                clock.set(at("2026-11-01T05:29:00Z"))?; // 01:29 EDT
                passes(&cx, &hie, "lab").await?;
                cx.check("alerts.missing_by.overlap_not_due", missing(&hie).await?.is_empty(), "fired before 01:30 EDT")?;
                clock.set(at("2026-11-01T05:30:30Z"))?; // 01:30:30 EDT, an hour before the second 01:30
                let m = wait_missing(&cx, &hie, 1).await?;
                cx.check_eq(
                    "alerts.missing_by.overlap_first",
                    m[0]["message"].as_str(),
                    Some("Lab lab: nothing has arrived today and the file was expected by 01:30 America/New_York"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.missing_by.pushed_midnight")
            .caps(&["alerts.condition.missing_by"])
            .about("Nuuk skips 23:00-24:00 on 2026-03-28: a 23:30 deadline is due as the 29th begins, fires for the 28th, and the 29th's file clears it once")
            .run(|cx| async move {
                // Nuuk is UTC-2 until 01:00Z on the 29th, then UTC-1.
                let (hie, _) = missing_by_lab(
                    &cx,
                    at("2026-03-28T22:00:00Z"),
                    "23:30",
                    Some("America/Nuuk"),
                )
                .await?;
                let clock = cx.clock(&hie);
                clock.set(at("2026-03-29T00:59:00Z"))?; // 22:59 on the 28th
                passes(&cx, &hie, "lab").await?;
                cx.check("alerts.missing_by.pushed_not_due", missing(&hie).await?.is_empty(), "fired before the change")?;
                clock.set(at("2026-03-29T01:00:30Z"))?; // the 29th's first minute
                let m = wait_missing(&cx, &hie, 1).await?;
                cx.check_eq(
                    "alerts.missing_by.pushed_fired",
                    m[0]["message"].as_str(),
                    Some("Lab lab: nothing arrived on 2026-03-28 and the file was expected by 23:30 America/Nuuk"),
                )?;
                load(&cx, &hie, "lab", "d29.csv", &[("n1", "1")]).await?;
                let c = wait_missing_cleared(&cx, &hie, m[0]["id"].as_i64().unwrap_or(0)).await?;
                cx.check_eq(
                    "alerts.missing_by.pushed_cleared",
                    c["cleared_reason"].as_str(),
                    Some("Lab lab: a file arrived on 2026-03-29"),
                )?;
                passes(&cx, &hie, "lab").await?;
                cx.check_eq("alerts.missing_by.pushed_once", missing(&hie).await?.len(), 1)?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.missing_by.skipped_day")
            .caps(&["alerts.condition.missing_by", "events.stats.local_days"])
            .about("Apia skipped 2011-12-30: no deadline is missed on it, the 31st's fires on its own, and /stats lists the skipped date as a day with nothing")
            .run(|cx| async move {
                // Apia: UTC-10 until 10:00Z on 2011-12-30, then UTC+14.
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .faketime(at("2011-12-29T20:00:00Z"))
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "d29.csv", &[("p1", "1"), ("p2", "2")]).await?;
                rule(
                    &hie,
                    json!({"source_id": "lab", "condition": "missing_by", "threshold": "06:00", "tz": "Pacific/Apia"}),
                )
                .await?;
                let clock = cx.clock(&hie);
                for t in ["2011-12-30T09:59:00Z", "2011-12-30T10:00:30Z"] {
                    clock.set(at(t))?;
                    passes(&cx, &hie, "lab").await?;
                    cx.check(
                        "alerts.missing_by.skipped_day_quiet",
                        missing(&hie).await?.is_empty(),
                        format!("a missing_by alert at {t}"),
                    )?;
                }
                let stats = hie
                    .get_json("/api/sources/lab/stats?days=3&tz=Pacific/Apia")
                    .await?;
                let days: Vec<(Value, Value, Value)> = stats["by_day"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|d| (d["day"].clone(), d["files"].clone(), d["sent"].clone()))
                    .collect();
                cx.check_eq(
                    "events.stats.skipped_date_empty",
                    days,
                    vec![
                        (json!("2011-12-29"), json!(1), json!(2)),
                        (json!("2011-12-30"), json!(0), json!(0)),
                        (json!("2011-12-31"), json!(0), json!(0)),
                    ],
                )?;
                clock.set(at("2011-12-30T16:00:30Z"))?; // 06:00:30 on the 31st
                let m = wait_missing(&cx, &hie, 1).await?;
                passes(&cx, &hie, "lab").await?;
                let all = missing(&hie).await?;
                cx.check_eq(
                    "alerts.missing_by.skipped_day_today_only",
                    all.iter().map(|a| a["message"].clone()).collect::<Vec<_>>(),
                    vec![json!("Lab lab: nothing has arrived today and the file was expected by 06:00 Pacific/Apia")],
                )?;
                let _ = m;
                Ok(())
            }),
    );
}

fn rejected_share(r: &mut Registry) {
    r.add(
        scn!("alerts.rejected_share.kept_rows")
            .caps(&["alerts.condition.rejected_share"])
            .about("rejected_share weighs failing rows among those a load kept: fires above the limit, filtered and empty loads neither fire nor clear, a load within the limit clears")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                let r10 = rule(&hie, json!({"source_id": "lab", "condition": "rejected_share", "threshold": "10%"})).await?;
                let r60 = rule(&hie, json!({"source_id": "lab", "condition": "rejected_share", "threshold": "60%"})).await?;
                let (r10, r60) = (r10["id"].as_i64().unwrap_or(0), r60["id"].as_i64().unwrap_or(0));
                load(&cx, &hie, "lab", "bad.csv", &[("a1", "1"), ("a2", "x"), ("a3", "y"), ("a4", "2"), ("a5", "3"), ("a6", "4")]).await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                let fired = of_rule(&all, r10);
                cx.check(
                    "alerts.rejected_share.fired",
                    fired.len() == 1
                        && fired[0]["kind"] == "rejected_share"
                        && fired[0]["message"] == "Lab lab: 33.3% of the rows kept from bad.csv failed, more than the 10% allowed (2 of 6)",
                    format!("alerts of the 10% rule: {fired:?}"),
                )?;
                cx.check_eq("alerts.rejected_share.within_quiet", of_rule(&all, r60).len(), 0)?;
                cx.check_eq("alerts.rejected_share.no_fallback", of_kind(&all, "rejected_records").len(), 0)?;
                // A load that kept no row says nothing either way.
                load(&cx, &hie, "lab", "filtered.csv", &[("f1", "skip"), ("f2", "skip")]).await?;
                load_bytes(&cx, &hie, "lab", "header.csv", b"id,value\n").await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.rejected_share.empty_loads_neutral",
                    of_rule(&all, r10).len() == 1 && of_rule(&all, r10)[0]["cleared_at"].is_null() && of_rule(&all, r60).is_empty(),
                    format!("alerts {all:?}"),
                )?;
                load(&cx, &hie, "lab", "clean.csv", &[("c1", "1"), ("c2", "2")]).await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                let a = &of_rule(&all, r10)[0];
                cx.check_eq(
                    "alerts.rejected_share.cleared_within",
                    a["cleared_reason"].as_str(),
                    Some("Lab lab: clean.csv loaded with 0.0% failed, within the limit"),
                )?;
                // 1 failing of 2 kept is 50%: above 10%, within 60%, whatever
                // the eight rows filtered out.
                load(
                    &cx, &hie, "lab", "mixed.csv",
                    &[("x1", "bad"), ("x2", "5"), ("x3", "skip"), ("x4", "skip"), ("x5", "skip"), ("x6", "skip"),
                      ("x7", "skip"), ("x8", "skip"), ("x9", "skip"), ("x10", "skip")],
                )
                .await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                let tens = of_rule(&all, r10);
                cx.check(
                    "alerts.rejected_share.filtered_left_out",
                    tens.len() == 2
                        && tens[1]["message"] == "Lab lab: 50.0% of the rows kept from mixed.csv failed, more than the 10% allowed (1 of 2, 8 others were filtered out by its transform)"
                        && of_rule(&all, r60).is_empty(),
                    format!("alerts {all:?}"),
                )?;
                cx.check_eq(
                    "alerts.rejected_share.metric",
                    alerts_total(&cx, &hie, "lab", "rejected_share").await?,
                    2.0,
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.rejected_records.fallback")
            .caps(&["alerts.kind.rejected_records"])
            .about("without a rejected_share rule, a load with failing rows raises one rule-less rejected_records alert naming the first failure; a load whose rows were only filtered raises nothing")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                load(&cx, &hie, "lab", "filtered.csv", &[("f1", "skip"), ("f2", "1")]).await?;
                load(&cx, &hie, "lab", "bad.csv", &[("b1", "1"), ("b2", "nan?"), ("b3", "skip"), ("b4", "oops")]).await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                let rr = of_kind(&all, "rejected_records");
                cx.check_eq("alerts.rejected_records.one_per_load", rr.len(), 1)?;
                cx.check_subset(
                    "alerts.rejected_records.shape",
                    &rr[0],
                    &json!({"source_id": "lab", "rule_id": null, "cleared_at": null,
                            "message": "Lab lab: 2 of 4 records failed in bad.csv. 1 other was filtered out by its transform. First: line 3: value 'nan?' is not a number"}),
                )?;
                // No rule, so no recipients (the list shows null; the webhook body, [] ).
                cx.check(
                    "alerts.rejected_records.no_recipients",
                    rr[0]["notify"].is_null() || rr[0]["notify"] == json!([]),
                    format!("notify {}", rr[0]["notify"]),
                )?;
                // Nothing clears it: a clean load leaves it open.
                load(&cx, &hie, "lab", "clean.csv", &[("c1", "1")]).await?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.rejected_records.stays_open",
                    of_kind(&all, "rejected_records").len() == 1
                        && of_kind(&all, "rejected_records")[0]["cleared_at"].is_null(),
                    format!("alerts {all:?}"),
                )?;
                cx.check_eq(
                    "alerts.rejected_records.metric",
                    alerts_total(&cx, &hie, "lab", "rejected_records").await?,
                    1.0,
                )?;
                Ok(())
            }),
    );
}

fn unreachable(r: &mut Registry) {
    r.add(
        scn!("alerts.unreachable.rule")
            .caps(&["alerts.condition.unreachable"])
            .about("an unreachable rule fires a delivery alert after its number of failed attempts, replaces the rule-less fallback, and clears when delivery recovers")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.on("POST", "/", None, Fault::Status(503));
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                let rid = rule(&hie, json!({"source_id": "lab", "condition": "unreachable", "threshold": "2"})).await?["id"]
                    .as_i64()
                    .unwrap_or(0);
                cx.drop_file(&hie, "lab", "inbox/lab/u.csv", &csv(&[("u1", "1"), ("u2", "2")])).await?;
                hie.check_now("lab").await?;
                let all = wait_alerts(&cx, &hie, "the unreachable alert", move |a| !of_rule(a, rid).is_empty()).await?;
                let a = of_rule(&all, rid)[0].clone();
                let msg = a["message"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "alerts.unreachable.fired",
                    a["kind"] == "delivery"
                        && msg.starts_with("Lab lab: cannot deliver to HFS after 2 attempts (")
                        && msg.ends_with("); data is kept and retried"),
                    format!("alert {a}"),
                )?;
                // Past the source's alert_after_attempts (3): still the rule's alert alone.
                wait_batches(&cx, &hfs, 5).await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.unreachable.replaces_fallback",
                    of_kind(&all, "delivery").len() == 1,
                    format!("delivery alerts {:?}", of_kind(&all, "delivery")),
                )?;
                hfs.faults.clear();
                let loads = cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(30)).await?;
                cx.check_eq("alerts.unreachable.delivered_after", loads[0]["sent"].as_i64(), Some(2))?;
                let id = a["id"].as_i64();
                let all = wait_alerts(&cx, &hie, "the unreachable alert cleared", move |a| {
                    a.iter().any(|x| x["id"].as_i64() == id && !x["cleared_at"].is_null())
                })
                .await?;
                cx.check_eq(
                    "alerts.unreachable.cleared_on_recovery",
                    all.iter().find(|x| x["id"].as_i64() == id).unwrap()["cleared_reason"].as_str(),
                    Some("Lab lab: delivery to HFS recovered"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.unreachable.fallback")
            .caps(&["alerts.condition.unreachable"])
            .about("without an unreachable rule, alert_after_attempts raises one rule-less delivery alert per outage, not repeated while open, cleared by the recovery")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.on("POST", "/", None, Fault::Status(503));
                let hie = cx.hie("hie").hfs(&hfs).source(lab("lab")).start().await?;
                cx.drop_file(&hie, "lab", "inbox/lab/o1.csv", &csv(&[("o1", "1")])).await?;
                hie.check_now("lab").await?;
                let all = wait_alerts(&cx, &hie, "the outage alert", |a| !of_kind(a, "delivery").is_empty()).await?;
                let a = of_kind(&all, "delivery")[0].clone();
                cx.check(
                    "alerts.unreachable.fallback_fired",
                    a["rule_id"].is_null()
                        && a["message"].as_str().is_some_and(|m| m.starts_with("Lab lab: cannot deliver to HFS after 3 attempts (")),
                    format!("alert {a}"),
                )?;
                wait_batches(&cx, &hfs, 7).await?;
                cx.check_eq(
                    "alerts.unreachable.fallback_once",
                    of_kind(&alerts(&hie).await?, "delivery").len(),
                    1,
                )?;
                hfs.faults.clear();
                cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(30)).await?;
                let id = a["id"].as_i64();
                let all = wait_alerts(&cx, &hie, "the outage alert cleared", move |a| {
                    a.iter().any(|x| x["id"].as_i64() == id && !x["cleared_at"].is_null())
                })
                .await?;
                cx.check_eq(
                    "alerts.unreachable.fallback_cleared",
                    all.iter().find(|x| x["id"].as_i64() == id).unwrap()["cleared_reason"].as_str(),
                    Some("Lab lab: delivery to HFS recovered"),
                )?;
                // The next outage is a new alert.
                hfs.faults.on("POST", "/", None, Fault::Status(503));
                let before = hfs_batches(&hfs);
                cx.drop_file(&hie, "lab", "inbox/lab/o2.csv", &csv(&[("o2", "1")])).await?;
                hie.check_now("lab").await?;
                wait_batches(&cx, &hfs, before + 3).await?;
                let all = wait_alerts(&cx, &hie, "a second outage alert", |a| of_kind(a, "delivery").len() == 2).await?;
                cx.check(
                    "alerts.unreachable.next_outage_new",
                    of_kind(&all, "delivery")[1]["cleared_at"].is_null(),
                    format!("alerts {all:?}"),
                )?;
                hfs.faults.clear();
                cx.wait_loads_settled(&hie, "lab", 2, Duration::from_secs(30)).await?;
                wait_alerts(&cx, &hie, "every outage alert cleared", |a| {
                    of_kind(a, "delivery").iter().all(|x| !x["cleared_at"].is_null())
                })
                .await?;
                cx.check_eq(
                    "alerts.unreachable.metric",
                    alerts_total(&cx, &hie, "lab", "delivery").await?,
                    2.0,
                )?;
                Ok(())
            }),
    );
}

fn rule_edits(r: &mut Registry) {
    r.add(
        scn!("alerts.rules.edit_in_flight")
            .caps(&["alerts.rules.edits"])
            .about("a rule's open alert ends in the same request when the rule is turned off, deleted or changed in condition, threshold, tz or source (with its cleared event for the channels it fired with); a channels or recipients change ends nothing")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .set("alerts.webhook_url", w.engine_url())
                    .set("alerts.webhook_backoff_ms", 50)
                    .start()
                    .await?;
                let rid = rule(&hie, json!({"source_id": "lab", "condition": "silence", "threshold": "1s"})).await?["id"]
                    .as_i64()
                    .unwrap_or(0);
                let path = format!("/api/alert-rules/{rid}");
                let open_of = move |a: &[Value]| -> Vec<Value> {
                    of_rule(a, rid).into_iter().filter(|x| x["cleared_at"].is_null()).collect()
                };
                let all = wait_alerts(&cx, &hie, "the silence alert", move |a| !of_rule(a, rid).is_empty()).await?;
                let a1 = of_rule(&all, rid)[0]["id"].as_i64().unwrap_or(0);

                // Recipients and channels alone: nothing ends.
                hie.put(&path, json!({"source_id": "lab", "condition": "silence", "threshold": "1s",
                                      "notify": ["ops@example.org"], "channels": ["app"]}))
                    .await?
                    .ok_json(200)?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.rules.channels_change_keeps",
                    of_rule(&all, rid).len() == 1 && open_of(&all).len() == 1,
                    format!("alerts {all:?}"),
                )?;

                // The threshold: the alert ends in the same request, a new one follows.
                hie.put(&path, json!({"source_id": "lab", "condition": "silence", "threshold": "2s", "channels": ["app"]}))
                    .await?
                    .ok_json(200)?;
                let now = alerts(&hie).await?;
                let first = now.iter().find(|x| x["id"] == a1).cloned().unwrap_or(Value::Null);
                cx.check_eq(
                    "alerts.rules.threshold_change_clears",
                    first["cleared_reason"].as_str(),
                    Some("its rule was changed"),
                )?;
                let all = wait_alerts(&cx, &hie, "a new alert of the changed rule", move |a| of_rule(a, rid).len() == 2).await?;
                let a2 = of_rule(&all, rid)[1].clone();
                cx.check(
                    "alerts.rules.changed_rule_new_alert",
                    a2["id"].as_i64().unwrap_or(0) > a1
                        && a2["cleared_at"].is_null()
                        && a2["webhook"]["state"] == "not_requested",
                    format!("alert {a2}"),
                )?;

                // Turned off: ends, and nothing more while off.
                hie.put(&path, json!({"source_id": "lab", "condition": "silence", "threshold": "2s",
                                      "channels": ["app"], "enabled": false}))
                    .await?
                    .ok_json(200)?;
                passes(&cx, &hie, "lab").await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.rules.turned_off_clears",
                    of_rule(&all, rid).len() == 2
                        && open_of(&all).is_empty()
                        && all.iter().find(|x| x["id"] == a2["id"]).unwrap()["cleared_reason"] == "its rule was turned off",
                    format!("alerts {all:?}"),
                )?;

                // On again, with the webhook; then moved to another source.
                hie.put(&path, json!({"source_id": "lab", "condition": "silence", "threshold": "2s"}))
                    .await?
                    .ok_json(200)?;
                let all = wait_alerts(&cx, &hie, "the rule's third alert", move |a| of_rule(a, rid).len() == 3).await?;
                let a3 = of_rule(&all, rid)[2]["id"].as_i64().unwrap_or(0);
                hie.put(&path, json!({"source_id": "other", "condition": "silence", "threshold": "2s"}))
                    .await?
                    .ok_json(200)?;
                let all = alerts(&hie).await?;
                cx.check_eq(
                    "alerts.rules.source_change_clears",
                    all.iter().find(|x| x["id"] == a3).unwrap()["cleared_reason"].as_str(),
                    Some("its rule was changed"),
                )?;
                let all = wait_alerts(&cx, &hie, "the moved rule's alert", move |a| {
                    of_rule(a, rid).iter().any(|x| x["source_id"] == "other")
                })
                .await?;
                let a4 = of_rule(&all, rid).into_iter().find(|x| x["source_id"] == "other").unwrap();
                let d = hie.delete(&path).await?;
                cx.check_eq("alerts.rules.delete_204", d.status, 204)?;
                let all = alerts(&hie).await?;
                cx.check_eq(
                    "alerts.rules.delete_clears",
                    all.iter().find(|x| x["id"] == a4["id"]).unwrap()["cleared_reason"].as_str(),
                    Some("its rule was deleted"),
                )?;

                // A missing_by rule's zone: due at 00:00 every day with no file yet.
                let mid = rule(&hie, json!({"source_id": "lab", "condition": "missing_by", "threshold": "00:00"})).await?["id"]
                    .as_i64()
                    .unwrap_or(0);
                let all = wait_alerts(&cx, &hie, "the missing_by alert", move |a| !of_rule(a, mid).is_empty()).await?;
                let b1 = of_rule(&all, mid)[0]["id"].as_i64().unwrap_or(0);
                hie.put(&format!("/api/alert-rules/{mid}"),
                        json!({"source_id": "lab", "condition": "missing_by", "threshold": "00:00", "tz": "Pacific/Kiritimati"}))
                    .await?
                    .ok_json(200)?;
                let all = alerts(&hie).await?;
                cx.check_eq(
                    "alerts.rules.tz_change_clears",
                    all.iter().find(|x| x["id"] == b1).unwrap()["cleared_reason"].as_str(),
                    Some("its rule was changed"),
                )?;
                let all = wait_alerts(&cx, &hie, "the rezoned rule's alert", move |a| of_rule(a, mid).len() == 2).await?;
                cx.check_eq(
                    "alerts.rules.tz_change_new_alert",
                    of_rule(&all, mid)[1]["message"].as_str(),
                    Some("Lab lab: nothing has arrived today and the file was expected by 00:00 Pacific/Kiritimati"),
                )?;

                // The webhook got fired and cleared for the alerts fired with it
                // (a1, a3, a4, b1, b2), and nothing of a2 (fired without it).
                let expect = vec![a1, a3, a4["id"].as_i64().unwrap_or(0), b1];
                let w2 = w.clone();
                cx.wait_until("the cleared events posted", Duration::from_secs(30), move || {
                    let w = w2.clone();
                    let expect = expect.clone();
                    async move {
                        let cleared: Vec<i64> = w.events().iter()
                            .filter(|e| e["event"] == "cleared")
                            .filter_map(|e| e["alert"]["id"].as_i64())
                            .collect();
                        Ok(expect.iter().all(|id| cleared.contains(id)).then_some(()))
                    }
                })
                .await?;
                let posted: Vec<(i64, String)> = w
                    .events()
                    .iter()
                    .map(|e| (e["alert"]["id"].as_i64().unwrap_or(0), e["event"].as_str().unwrap_or_default().to_string()))
                    .collect();
                let a2id = a2["id"].as_i64().unwrap_or(0);
                cx.check(
                    "alerts.rules.cleared_events_by_fired_channels",
                    !posted.iter().any(|(id, _)| *id == a2id)
                        && posted.iter().filter(|(id, e)| *id == a1 && e == "cleared").count() == 1,
                    format!("posted {posted:?}"),
                )?;
                for id in [a1, a3, b1] {
                    let fired = posted.iter().position(|(i, e)| *i == id && e == "fired");
                    let cleared = posted.iter().position(|(i, e)| *i == id && e == "cleared");
                    cx.check(
                        "alerts.rules.fired_before_cleared",
                        matches!((fired, cleared), (Some(f), Some(c)) if f < c),
                        format!("alert {id}: posted {posted:?}"),
                    )?;
                }
                Ok(())
            }),
    );
}

/// Whether an alert of source `id` is open.
fn is_open(alert: &Value, id: &str) -> bool {
    alert["source_id"] == id && alert["cleared_at"].is_null()
}

fn source_delete(r: &mut Registry) {
    r.add(
        scn!("alerts.source_delete.clears_runner_alerts")
            .caps(&["alerts.source_delete"])
            .about("deleting a source clears its open delivery alert and its open alerts of a rule, one that names it or one for every source, once its runner ended, with the reason naming the delete and their cleared events; its rules, another source's alerts and its alerts for failing rows without a rule stay; created again, it raises a new alert of a rule it still fails")
            .allow(Allow::OutstandingWork) // the source is deleted with rows still waiting for HFS
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                let hfs = cx.fake_hfs().await?;
                hfs.faults.on("POST", "/", None, Fault::Status(503));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("idle"))
                    .source(lab("other"))
                    .set("alerts.webhook_url", w.engine_url())
                    .set("alerts.webhook_backoff_ms", 50)
                    .start()
                    .await?;
                // Before any rejected_share rule: an alert without a rule.
                load(&cx, &hie, "lab", "ruleless.csv", &[("r1", "no")]).await?;
                wait_alerts(&cx, &hie, "the rule-less alert", |a| !of_kind(a, "rejected_records").is_empty()).await?;
                let mut rids = Vec::new();
                for (source, condition, threshold) in [
                    (json!("lab"), "silence", "1s"),
                    (Value::Null, "silence", "1s"),
                    (json!("lab"), "rejected_share", "10%"),
                    (Value::Null, "rejected_share", "10%"),
                    (json!("idle"), "missing_by", "00:00"),
                    (Value::Null, "missing_by", "00:00"),
                ] {
                    let made = rule(&hie, json!({"source_id": source, "condition": condition, "threshold": threshold, "channels": ["app", "webhook"]})).await?;
                    rids.push(made["id"].as_i64().unwrap_or(0));
                }
                load(&cx, &hie, "lab", "bad.csv", &[("b1", "no")]).await?;
                cx.drop_file(&hie, "lab", "inbox/lab/d.csv", &csv(&[("d1", "1")])).await?;
                hie.check_now("lab").await?;
                // (source, rule or none, kind) of every alert the deletes must end.
                let ending: Vec<(&str, Option<i64>, &str)> = vec![
                    ("lab", None, "delivery"),
                    ("lab", Some(rids[0]), "silence"),
                    ("lab", Some(rids[1]), "silence"),
                    ("lab", Some(rids[2]), "rejected_share"),
                    ("lab", Some(rids[3]), "rejected_share"),
                    ("idle", Some(rids[1]), "silence"),
                    ("idle", Some(rids[4]), "missing"),
                    ("idle", Some(rids[5]), "missing"),
                ];
                let staying = [("other", rids[1]), ("other", rids[5])];
                let wanted = ending.clone();
                let before = wait_alerts(&cx, &hie, "every condition's alert open at once", move |a| {
                    let open = |x: &Value, id: &str, rid: Option<i64>| {
                        is_open(x, id) && x["rule_id"].as_i64() == rid
                    };
                    wanted.iter().all(|(id, rid, kind)| of_kind(a, kind).iter().any(|x| open(x, id, *rid)))
                        && staying.iter().all(|(id, rid)| a.iter().any(|x| open(x, id, Some(*rid))))
                })
                .await?;
                let ids_of = |id: &str| -> Vec<i64> {
                    before
                        .iter()
                        .filter(|x| is_open(x, id) && x["kind"] != "rejected_records")
                        .filter_map(|x| x["id"].as_i64())
                        .collect()
                };
                let (ended, others) = ([ids_of("lab"), ids_of("idle")].concat(), ids_of("other"));
                let d = hie.delete("/api/sources/lab").await?;
                cx.check_eq("alerts.source_delete.204", d.status, 204)?;
                let d = hie.delete("/api/sources/idle").await?;
                cx.check_eq("alerts.source_delete.idle_204", d.status, 204)?;
                let all = wait_alerts(&cx, &hie, "the outage alert cleared", |a| {
                    of_kind(a, "delivery").iter().all(|x| !x["cleared_at"].is_null())
                })
                .await?;
                let delivery = of_kind(&all, "delivery");
                cx.check(
                    "alerts.source_delete.delivery_cleared",
                    delivery.len() == 1 && delivery[0]["cleared_reason"] == "lab: the source was deleted",
                    format!("delivery alerts {delivery:?}"),
                )?;
                // Bounded, so a rule's alert left open fails the check below by name.
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                let all = loop {
                    let all = alerts(&hie).await?;
                    let left = all.iter().any(|x| x["cleared_at"].is_null() && x["id"].as_i64().is_some_and(|id| ended.contains(&id)));
                    if !left || std::time::Instant::now() > deadline {
                        break all;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                };
                // Each alert is still listed, once, cleared by its source's delete.
                let source_of = |id: i64| before.iter().find(|x| x["id"] == id).map(|x| x["source_id"].clone());
                let wrong: Vec<(i64, Vec<&Value>)> = ended
                    .iter()
                    .map(|id| (*id, all.iter().filter(|x| x["id"] == *id).collect::<Vec<_>>()))
                    .filter(|(id, rows)| {
                        let source = source_of(*id).unwrap_or_default();
                        let reason = format!("{}: the source was deleted", source.as_str().unwrap_or(""));
                        !(rows.len() == 1
                            && rows[0]["source_id"] == source
                            && rows[0]["cleared_at"].is_string()
                            && rows[0]["cleared_reason"] == reason)
                    })
                    .collect();
                cx.check(
                    "alerts.source_delete.rule_alerts_cleared",
                    // `before` holds every one of them; past midnight, the
                    // missing_by rule for every source has one for `lab` too.
                    ended.len() >= ending.len() && wrong.is_empty(),
                    format!("alerts {ended:?} open before the deletes; the rows of those not ended by them: {wrong:?}"),
                )?;
                let hook = w.clone();
                let sent = ended.clone();
                cx.wait_until("the cleared events posted", Duration::from_secs(15), move || {
                    let events = hook.events();
                    let all = sent.iter().all(|id| {
                        events.iter().any(|e| e["event"] == "cleared" && e["alert"]["id"] == *id)
                    });
                    async move { Ok(all.then_some(())) }
                })
                .await?;
                cx.check(
                    "alerts.source_delete.cleared_posted",
                    ended.iter().all(|id| {
                        w.events().iter().filter(|e| e["event"] == "cleared" && e["alert"]["id"] == *id).count() == 1
                    }),
                    format!("posted {:?}", w.events()),
                )?;
                passes(&cx, &hie, "other").await?;
                let all = alerts(&hie).await?;
                cx.check(
                    "alerts.source_delete.other_source_stays",
                    others.len() == staying.len()
                        && others.iter().all(|id| all.iter().any(|x| x["id"] == *id && is_open(x, "other"))),
                    format!("alerts {others:?} of the other source, now {all:?}"),
                )?;
                let ruleless = of_kind(&all, "rejected_records");
                cx.check(
                    "alerts.source_delete.rule_less_stays",
                    ruleless.len() == 1 && ruleless[0]["rule_id"].is_null() && is_open(&ruleless[0], "lab"),
                    format!("rule-less alerts {ruleless:?}"),
                )?;
                let rules = hie.get_json("/api/alert-rules").await?;
                let kept = |rid: &i64| {
                    rules["rules"].as_array().is_some_and(|r| r.iter().any(|r| r["id"] == *rid && r["enabled"] == true))
                };
                cx.check(
                    "alerts.source_delete.rules_stay",
                    rids.iter().all(kept),
                    format!("rules {rids:?}, now {rules}"),
                )?;
                let made = hie.post("/api/sources", lab("idle")).await?;
                cx.check_eq("alerts.source_delete.created_again", made.status, 201)?;
                let every = rids[1];
                let last = ended.iter().copied().max().unwrap_or(0);
                let all = wait_alerts(&cx, &hie, "a new alert of the source created again", move |a| {
                    of_rule(a, every).iter().any(|x| x["source_id"] == "idle" && x["id"].as_i64() > Some(last))
                })
                .await?;
                passes(&cx, &hie, "idle").await?;
                let anew: Vec<i64> = of_rule(&all, every)
                    .iter()
                    .filter(|x| is_open(x, "idle"))
                    .filter_map(|x| x["id"].as_i64())
                    .collect();
                let now = alerts(&hie).await?;
                cx.check(
                    "alerts.source_delete.created_again_alert_stays",
                    anew.len() == 1 && now.iter().any(|x| x["id"] == anew[0] && is_open(x, "idle")),
                    format!("new alerts {anew:?}, now {now:?}"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.source_delete.other_instance_holds")
            .caps(&["alerts.source_delete.multi_instance"])
            .about("a delete sent to the instance that stands by leaves the source's alert of a rule to the one that holds the source; a delete sent to the holder ends it")
            .multi_instance()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let a = cx.hie("hie-a").hfs(&hfs).source(lab("lab")).start().await?;
                let rid = rule(&a, json!({"condition": "silence", "threshold": "1s"})).await?["id"]
                    .as_i64()
                    .unwrap_or(0);
                let all = wait_alerts(&cx, &a, "a silence alert", move |a| !of_rule(a, rid).is_empty()).await?;
                let id = of_rule(&all, rid)[0]["id"].clone();
                let b = cx.hie("hie-b").hfs(&hfs).same_dir_as(&a).start().await?;
                let s = b.get_json("/api/sources/lab").await?;
                cx.check_eq("alerts.source_delete.standby", &s["lease"]["mine"], &json!(false))?;
                let d = b.delete("/api/sources/lab").await?;
                cx.check_eq("alerts.source_delete.standby_204", d.status, 204)?;
                cx.wait_log(&b, "stopped feed=lab", Duration::from_secs(15)).await?;
                passes(&cx, &a, "lab").await?;
                let of = of_rule(&alerts(&a).await?, rid);
                cx.check(
                    "alerts.source_delete.held_elsewhere_stays",
                    of.len() == 1 && of[0]["id"] == id && is_open(&of[0], "lab"),
                    format!("alerts of the rule {of:?}"),
                )?;
                let d = a.delete("/api/sources/lab").await?;
                cx.check_eq("alerts.source_delete.holder_204", d.status, 204)?;
                let all = wait_alerts(&cx, &a, "the alert cleared", move |a| {
                    of_rule(a, rid).iter().all(|x| !x["cleared_at"].is_null())
                })
                .await?;
                let of = of_rule(&all, rid);
                cx.check(
                    "alerts.source_delete.holder_clears",
                    of.len() == 1 && of[0]["cleared_reason"] == "lab: the source was deleted",
                    format!("alerts of the rule {of:?}"),
                )?;
                Ok(())
            }),
    );
}

/// An instance with source `lab`, a webhook, and a 10% rejected_share rule
/// on `lab` that a bad load fires and a clean load clears.
async fn webhook_lab(
    cx: &Ctx,
    w: &FakeWebhook,
    secret: Option<&str>,
    backoff_ms: u64,
) -> Result<(Hie, i64)> {
    let hfs = cx.fake_hfs().await?;
    let mut b = cx
        .hie("hie")
        .hfs(&hfs)
        .source(lab("lab"))
        .set("alerts.webhook_url", w.engine_url())
        .set("alerts.webhook_backoff_ms", backoff_ms);
    if let Some(s) = secret {
        b = b.set("alerts.webhook_secret", s);
    }
    let hie = b.start().await?;
    let rid = rule(
        &hie,
        json!({"source_id": "lab", "condition": "rejected_share", "threshold": "10%",
               "notify": ["ops@example.org"]}),
    )
    .await?["id"]
        .as_i64()
        .unwrap_or(0);
    Ok((hie, rid))
}

/// Fires the rule (a bad load) and clears it (a clean load); returns the alert.
async fn fire_and_clear(cx: &Ctx, hie: &Hie, rid: i64) -> Result<Value> {
    load(cx, hie, "lab", "bad.csv", &[("w1", "1"), ("w2", "x")]).await?;
    load(cx, hie, "lab", "good.csv", &[("w3", "3")]).await?;
    let all = wait_alerts(cx, hie, "the rule's alert cleared", move |a| {
        of_rule(a, rid).iter().any(|x| !x["cleared_at"].is_null())
    })
    .await?;
    Ok(of_rule(&all, rid)[0].clone())
}

fn webhook(r: &mut Registry) {
    r.add(
        scn!("alerts.webhook.signed_contract")
            .caps(&["alerts.webhook.contract"])
            .about("each alert change is one signed POST: headers, HMAC over timestamp.raw-body, the documented body, fired before cleared, and the delivery state in /api/alerts")
            .smoke()
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                let secret = cx.canary("webhook-secret");
                let (hie, rid) = webhook_lab(&cx, &w, Some(&secret), 50).await?;
                let alert = fire_and_clear(&cx, &hie, rid).await?;
                let id = alert["id"].as_i64().unwrap_or(0);
                wait_webhook_state(&cx, &hie, id, "cleared", "delivered").await?;
                let atts = w.attempts();
                cx.check_eq(
                    "alerts.webhook.fired_then_cleared",
                    atts.iter().map(|r| r.header("x-hie-event").unwrap_or_default().to_string()).collect::<Vec<_>>(),
                    vec!["fired".to_string(), "cleared".to_string()],
                )?;
                let now = Utc::now().timestamp();
                let uuid = regex::Regex::new(UUID_V4).unwrap();
                for req in &atts {
                    let body = req.json().unwrap_or(Value::Null);
                    let ts = req.header("x-hie-timestamp").unwrap_or_default();
                    cx.check(
                        "alerts.webhook.headers",
                        req.method == "POST"
                            && req.header("content-type") == Some("application/json")
                            && req.header("x-hie-event-id") == body["event_id"].as_str()
                            && req.header("x-hie-event") == body["event"].as_str()
                            && uuid.is_match(body["event_id"].as_str().unwrap_or_default()),
                        format!("headers {:?} body {body}", req.headers),
                    )?;
                    cx.check(
                        "alerts.webhook.timestamp",
                        !ts.is_empty()
                            && ts.bytes().all(|b| b.is_ascii_digit())
                            && ts.parse::<i64>().is_ok_and(|t| (t - now).abs() <= 300),
                        format!("X-HIE-Timestamp {ts:?}, now {now}"),
                    )?;
                    cx.check(
                        "alerts.webhook.hmac",
                        signature_ok(req, &secret)
                            && req.header("x-hie-signature")
                                != Some(expected_signature(&secret, "", &req.body).as_str()),
                        format!("signature {:?}", req.header("x-hie-signature")),
                    )?;
                    let keys: Vec<&String> = body.as_object().map(|o| o.keys().collect()).unwrap_or_default();
                    let akeys: Vec<&String> = body["alert"].as_object().map(|o| o.keys().collect()).unwrap_or_default();
                    cx.check_eq(
                        "alerts.webhook.body_members",
                        (keys, akeys),
                        (
                            vec![&"alert".to_string(), &"event".to_string(), &"event_id".to_string(), &"source".to_string(), &"text".to_string()],
                            ["cleared_at", "cleared_reason", "created_at", "id", "kind", "message", "notify", "rule_id"]
                                .iter().map(|s| s.to_string()).collect::<Vec<_>>().iter().collect(),
                        ),
                    )?;
                }
                let fired = atts[0].json().unwrap_or(Value::Null);
                let cleared = atts[1].json().unwrap_or(Value::Null);
                let api = alerts(&hie).await?.into_iter().find(|a| a["id"] == id).unwrap_or(Value::Null);
                cx.check_subset(
                    "alerts.webhook.fired_body",
                    &fired,
                    &json!({"event": "fired",
                            "alert": {"id": id, "rule_id": rid, "kind": "rejected_share", "message": api["message"],
                                      "notify": ["ops@example.org"], "created_at": api["created_at"],
                                      "cleared_at": null, "cleared_reason": null},
                            "source": {"id": "lab", "name": "Lab lab"},
                            "text": format!("[HIE] {}", api["message"].as_str().unwrap_or_default())}),
                )?;
                cx.check_subset(
                    "alerts.webhook.cleared_body",
                    &cleared,
                    &json!({"event": "cleared",
                            "alert": {"id": id, "rule_id": rid, "message": api["message"],
                                      "created_at": api["created_at"], "cleared_at": api["cleared_at"],
                                      "cleared_reason": "Lab lab: good.csv loaded with 0.0% failed, within the limit"},
                            "text": "[HIE] cleared: Lab lab: good.csv loaded with 0.0% failed, within the limit"}),
                )?;
                let page = hie.get_json("/api/alerts").await?;
                cx.check_eq("alerts.webhook.settings_shown", &page["webhook"], &json!({"configured": true, "signed": true}))?;
                cx.check_subset(
                    "alerts.webhook.delivery_state",
                    &api["webhook"],
                    &json!({"event": "cleared", "event_id": cleared["event_id"], "state": "delivered", "attempts": 1,
                            "last_error": null, "last_status": 204}),
                )?;
                // Every event of the alert, oldest first, with the same fields.
                let events: Vec<Value> = api["webhook"]["events"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|e| json!({"event": e["event"], "event_id": e["event_id"], "state": e["state"],
                                    "attempts": e["attempts"], "last_status": e["last_status"],
                                    "last_error": e["last_error"], "delivered": e["delivered_at"].is_string()}))
                    .collect();
                let one = |ev: &Value| json!({"event": ev["event"], "event_id": ev["event_id"], "state": "delivered",
                                              "attempts": 1, "last_status": 204, "last_error": null, "delivered": true});
                cx.check_eq("alerts.webhook.delivery_events", events, vec![one(&fired), one(&cleared)])?;
                cx.check(
                    "alerts.webhook.delivered_at",
                    api["webhook"]["delivered_at"].is_string(),
                    format!("webhook {}", api["webhook"]),
                )?;
                cx.golden("webhook_bodies", json!([fired, cleared]));
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.unsigned_and_channels")
            .caps(&["alerts.webhook.contract"])
            .about("without a secret events go out unsigned; a rule without the webhook channel posts nothing (not_requested); a rule-less alert is posted with notify [] and rule_id null")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("quiet"))
                    .set("alerts.webhook_url", w.engine_url())
                    .start()
                    .await?;
                let rid = rule(&hie, json!({"source_id": "lab", "condition": "rejected_share", "threshold": "10%", "channels": ["app"]}))
                    .await?["id"].as_i64().unwrap_or(0);
                let alert = fire_and_clear(&cx, &hie, rid).await?;
                load(&cx, &hie, "quiet", "bad.csv", &[("q1", "no")]).await?;
                let all = wait_alerts(&cx, &hie, "the rule-less alert", |a| !of_kind(a, "rejected_records").is_empty()).await?;
                let rr = of_kind(&all, "rejected_records")[0].clone();
                let rr_id = rr["id"].as_i64().unwrap_or(0);
                wait_webhook_state(&cx, &hie, rr_id, "fired", "delivered").await?;
                let atts = w.attempts();
                cx.check(
                    "alerts.webhook.unsigned",
                    !atts.is_empty() && atts.iter().all(unsigned),
                    format!("headers {:?}", atts.iter().map(|r| r.headers.clone()).collect::<Vec<_>>()),
                )?;
                let bodies = w.events();
                cx.check(
                    "alerts.webhook.rule_less_posted",
                    bodies.len() == 1
                        && bodies[0]["alert"]["id"] == rr_id
                        && bodies[0]["alert"]["rule_id"].is_null()
                        && bodies[0]["alert"]["notify"] == json!([])
                        && bodies[0]["source"] == json!({"id": "quiet", "name": "Lab quiet"}),
                    format!("posted {bodies:?}"),
                )?;
                let api = alerts(&hie).await?;
                let ruled = api.iter().find(|a| a["id"] == alert["id"]).unwrap();
                cx.check(
                    "alerts.webhook.not_requested",
                    ruled["channels"] == json!(["app"])
                        && ruled["webhook"]["events"].as_array().is_some_and(|e| {
                            e.len() == 2 && e.iter().all(|x| x["state"] == "not_requested" && x["attempts"] == 0)
                        }),
                    format!("alert {ruled}"),
                )?;
                let page = hie.get_json("/api/alerts").await?;
                cx.check_eq("alerts.webhook.unsigned_shown", &page["webhook"], &json!({"configured": true, "signed": false}))?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.not_configured")
            .caps(&["alerts.webhook.contract"])
            .about("without a URL nothing is sent: events are recorded not_configured, and a secret alone is warned about")
            .run(|cx| async move {
                let secret = cx.canary("webhook-secret");
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .set("alerts.webhook_secret", secret.as_str())
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "bad.csv", &[("n1", "no")]).await?;
                let all = wait_alerts(&cx, &hie, "an alert", |a| !of_kind(a, "rejected_records").is_empty()).await?;
                let a = &of_kind(&all, "rejected_records")[0];
                cx.check_subset(
                    "alerts.webhook.not_configured_state",
                    &a["webhook"],
                    &json!({"event": "fired", "state": "not_configured", "attempts": 0, "delivered_at": null}),
                )?;
                let page = hie.get_json("/api/alerts").await?;
                cx.check_eq("alerts.webhook.not_configured_shown", &page["webhook"], &json!({"configured": false, "signed": false}))?;
                cx.check(
                    "alerts.webhook.secret_without_url_warned",
                    hie.log().contains("alerts.webhook_secret is set without a webhook_url; nothing is sent"),
                    "no warning about a secret without a URL",
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.env_override")
            .caps(&["alerts.webhook.env"])
            .about("HIE_ALERT_WEBHOOK_URL and HIE_ALERT_WEBHOOK_SECRET override alerts: in hie.yaml; the secret is trimmed")
            .no_secrets_too()
            .run(|cx| async move {
                let yaml_hook = cx.fake_webhook().await?;
                let env_hook = cx.fake_webhook().await?;
                let yaml_secret = cx.canary("yaml-webhook-secret");
                let env_secret = cx.canary("env-webhook-secret");
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .set("alerts.webhook_url", yaml_hook.engine_url())
                    .set("alerts.webhook_secret", yaml_secret.as_str())
                    .env("HIE_ALERT_WEBHOOK_URL", &env_hook.engine_url())
                    .env("HIE_ALERT_WEBHOOK_SECRET", &format!("  {env_secret}\n"))
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "bad.csv", &[("e1", "no")]).await?;
                let atts = wait_attempts(&cx, &env_hook, "a post to the environment's URL", 1).await?;
                cx.check(
                    "alerts.webhook.env_url_wins",
                    yaml_hook.attempts().is_empty() && atts.len() == 1,
                    format!("yaml hook got {}, env hook {}", yaml_hook.attempts().len(), atts.len()),
                )?;
                cx.check(
                    "alerts.webhook.env_secret_trimmed",
                    signature_ok(&atts[0], &env_secret) && !signature_ok(&atts[0], &yaml_secret),
                    format!("signature {:?}", atts[0].header("x-hie-signature")),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.retries_backoff")
            .caps(&["alerts.webhook.retries"])
            .about("503 three times then 500 then 2xx: the same raw body and event_id on every attempt, each stamped and signed when it leaves, backoff doubling, the cleared event held until the fired one is delivered")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                w.fail_event("fired", Some(3), 503);
                w.fail_event("fired", Some(1), 500);
                let secret = cx.canary("webhook-secret");
                let (hie, rid) = webhook_lab(&cx, &w, Some(&secret), 200).await?;
                let alert = fire_and_clear(&cx, &hie, rid).await?;
                let id = alert["id"].as_i64().unwrap_or(0);
                wait_webhook_state(&cx, &hie, id, "cleared", "delivered").await?;
                let fired = w.attempts_for("fired");
                cx.check_eq("alerts.webhook.retried_until_2xx", fired.len(), 5)?;
                let first = &fired[0];
                cx.check(
                    "alerts.webhook.same_bytes",
                    fired.iter().all(|r| r.body == first.body && r.header("x-hie-event-id") == first.header("x-hie-event-id")),
                    "a retry changed the body or the event id",
                )?;
                cx.check(
                    "alerts.webhook.each_signed",
                    fired.iter().all(|r| signature_ok(r, &secret)),
                    "an attempt's signature does not verify",
                )?;
                let gaps: Vec<i64> = fired.windows(2).map(|p| p[1].ms_after(&p[0])).collect();
                cx.check(
                    "alerts.webhook.backoff_doubles",
                    gaps.len() == 4 && gaps.iter().zip([200, 400, 800, 1600]).all(|(g, b)| *g >= b - 20),
                    format!("gaps {gaps:?} ms for a 200 ms backoff"),
                )?;
                let cleared = w.attempts_for("cleared");
                cx.check(
                    "alerts.webhook.cleared_waits_for_fired",
                    cleared.len() == 1 && cleared[0].seq > fired[4].seq,
                    format!("cleared attempts {}, after fired {}", cleared.len(), fired.len()),
                )?;
                let api = alerts(&hie).await?.into_iter().find(|a| a["id"] == id).unwrap_or(Value::Null);
                cx.check_subset(
                    "alerts.webhook.retry_state",
                    &api["webhook"]["events"][0],
                    &json!({"event": "fired", "state": "delivered", "attempts": 5,
                            "last_error": "HTTP 500 Internal Server Error", "last_status": 204}),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.exhaustion")
            .caps(&["alerts.webhook.retries"])
            .about("an event refused six times is given up (failed, five retries spent), and its cleared event then goes out")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                w.fail_event("fired", None, 503);
                let (hie, rid) = webhook_lab(&cx, &w, None, 20).await?;
                let alert = fire_and_clear(&cx, &hie, rid).await?;
                let id = alert["id"].as_i64().unwrap_or(0);
                let fired = wait_webhook_state(&cx, &hie, id, "fired", "failed").await?;
                cx.check_subset(
                    "alerts.webhook.gave_up",
                    &fired,
                    &json!({"state": "failed", "attempts": 6, "last_error": "HTTP 503 Service Unavailable",
                            "last_status": 503, "delivered_at": null}),
                )?;
                wait_webhook_state(&cx, &hie, id, "cleared", "delivered").await?;
                cx.check_eq(
                    "alerts.webhook.six_attempts",
                    (w.attempts_for("fired").len(), w.attempts_for("cleared").len()),
                    (6, 1),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.redirect_refused")
            .caps(&["alerts.webhook.retries"])
            .about("a 302 is a failed attempt and is not followed; the retry is delivered")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                w.redirect_next(1);
                let (hie, _rid) = webhook_lab(&cx, &w, None, 50).await?;
                load(&cx, &hie, "lab", "bad.csv", &[("r1", "1"), ("r2", "x")]).await?;
                let all = wait_alerts(&cx, &hie, "the alert", |a| {
                    !of_kind(a, "rejected_share").is_empty()
                })
                .await?;
                let id = of_kind(&all, "rejected_share")[0]["id"]
                    .as_i64()
                    .unwrap_or(0);
                let ev = wait_webhook_state(&cx, &hie, id, "fired", "delivered").await?;
                cx.check_eq(
                    "alerts.webhook.redirect_not_followed",
                    w.redirected().len(),
                    0,
                )?;
                cx.check_subset(
                    "alerts.webhook.redirect_failed_attempt",
                    &ev,
                    &json!({"attempts": 2, "last_error": "HTTP 302 Found", "last_status": 204}),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.timeout")
            .caps(&["alerts.webhook.timeout"])
            .about("a receiver that does not answer within 10 s is a timeout; the event is sent again unchanged")
            .slow()
            .budget(90)
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                w.hang_next(1, Duration::from_secs(15));
                let (hie, _rid) = webhook_lab(&cx, &w, None, 50).await?;
                load(&cx, &hie, "lab", "bad.csv", &[("t1", "1"), ("t2", "x")]).await?;
                let all = wait_alerts(&cx, &hie, "the alert", |a| !of_kind(a, "rejected_share").is_empty()).await?;
                let id = of_kind(&all, "rejected_share")[0]["id"].as_i64().unwrap_or(0);
                let h = hie.clone();
                let ev = cx
                    .wait_until("the event delivered after a timeout", Duration::from_secs(40), move || {
                        let h = h.clone();
                        async move {
                            let all = alerts(&h).await?;
                            let ev = all.iter().find(|a| a["id"] == id)
                                .and_then(|a| a["webhook"]["events"][0].as_object().cloned())
                                .map(Value::Object);
                            Ok(ev.filter(|e| e["state"] == "delivered"))
                        }
                    })
                    .await?;
                cx.check_subset(
                    "alerts.webhook.timeout_recorded",
                    &ev,
                    &json!({"attempts": 2, "last_error": "timeout", "last_status": 204}),
                )?;
                let atts = w.attempts_for("fired");
                let gap = if atts.len() == 2 { atts[1].ms_after(&atts[0]) } else { 0 };
                cx.check(
                    "alerts.webhook.timeout_bound",
                    atts.len() == 2 && atts[0].body == atts[1].body && gap >= 9_500,
                    format!("{} attempts, {gap} ms apart", atts.len()),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.lost_2xx")
            .caps(&["alerts.webhook.retries"])
            .about("a receiver that took the event but whose 2xx was lost gets it again with the same event_id and body, for its de-duplication")
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                w.lose_answer_next(1);
                let (hie, _rid) = webhook_lab(&cx, &w, None, 50).await?;
                load(&cx, &hie, "lab", "bad.csv", &[("l1", "1"), ("l2", "x")]).await?;
                let all = wait_alerts(&cx, &hie, "the alert", |a| !of_kind(a, "rejected_share").is_empty()).await?;
                let id = of_kind(&all, "rejected_share")[0]["id"].as_i64().unwrap_or(0);
                let ev = wait_webhook_state(&cx, &hie, id, "fired", "delivered").await?;
                let atts = w.attempts_for("fired");
                cx.check(
                    "alerts.webhook.lost_answer_resent",
                    atts.len() == 2
                        && atts[0].body == atts[1].body
                        && atts[0].header("x-hie-event-id") == atts[1].header("x-hie-event-id"),
                    format!("{} attempts", atts.len()),
                )?;
                cx.check(
                    "alerts.webhook.lost_answer_state",
                    ev["attempts"] == 2
                        && ev["last_status"] == 204
                        && matches!(ev["last_error"].as_str(), Some("request failed") | Some("connection failed")),
                    format!("delivery {ev}"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.parking_and_rotation")
            .caps(&["alerts.webhook.parking"])
            .about("an event waits for the URL it was written for (parked while another is configured) and goes out when that URL comes back, signed with the secret in force then")
            .run(|cx| async move {
                let wa = cx.fake_webhook().await?;
                let wb = cx.fake_webhook().await?;
                let s1 = cx.canary("webhook-secret-1");
                let s2 = cx.canary("webhook-secret-2");
                wa.fail_event("fired", Some(1), 503);
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .set("alerts.webhook_url", wa.engine_url())
                    .set("alerts.webhook_secret", s1.as_str())
                    .set("alerts.webhook_backoff_ms", 6000)
                    .start()
                    .await?;
                load(&cx, &hie, "lab", "x.csv", &[("p1", "no")]).await?;
                let all = wait_alerts(&cx, &hie, "the first alert", |a| !of_kind(a, "rejected_records").is_empty()).await?;
                let x = of_kind(&all, "rejected_records")[0]["id"].as_i64().unwrap_or(0);
                wait_attempts(&cx, &wa, "the first attempt at A", 1).await?;
                // The engine records the attempt after A answers: restart
                // only once it is stored.
                {
                    let h = hie.clone();
                    cx.wait_until("attempt 1 at A recorded", Duration::from_secs(20), move || {
                        let h = h.clone();
                        async move {
                            let v = h.get_json("/api/alerts?limit=1000").await?;
                            let recorded = v["alerts"].as_array().is_some_and(|a| {
                                a.iter().any(|a| {
                                    a["id"] == x && a["webhook"]["attempts"].as_i64().unwrap_or(0) >= 1
                                })
                            });
                            Ok(recorded.then_some(()))
                        }
                    })
                    .await?;
                }
                // Now at URL B: X waits for A.
                set_alerts(&hie, Some(&wb.engine_url()), Some(&s1), 6000);
                hie.restart().await?;
                let parked = wait_webhook_state(&cx, &hie, x, "fired", "parked").await?;
                cx.check_eq("alerts.webhook.parked_attempts", parked["attempts"].as_i64(), Some(1))?;
                load(&cx, &hie, "lab", "y.csv", &[("p2", "no")]).await?;
                let all = wait_alerts(&cx, &hie, "the second alert", |a| of_kind(a, "rejected_records").len() == 2).await?;
                let y = of_kind(&all, "rejected_records")[1]["id"].as_i64().unwrap_or(0);
                wait_webhook_state(&cx, &hie, y, "fired", "delivered").await?;
                cx.check(
                    "alerts.webhook.parked_not_sent_elsewhere",
                    wb.events().iter().all(|e| e["alert"]["id"] == y) && wb.attempts().len() == 1,
                    format!("B got {:?}", wb.events()),
                )?;
                // Back at A with a new secret: X goes out, signed with it.
                set_alerts(&hie, Some(&wa.engine_url()), Some(&s2), 6000);
                hie.restart().await?;
                wait_webhook_state(&cx, &hie, x, "fired", "delivered").await?;
                let at_a = wa.attempts();
                cx.check(
                    "alerts.webhook.released_on_return",
                    at_a.len() == 2 && at_a[0].body == at_a[1].body,
                    format!("A got {} attempts", at_a.len()),
                )?;
                cx.check(
                    "alerts.webhook.rotated_secret",
                    signature_ok(&at_a[1], &s2) && !signature_ok(&at_a[1], &s1) && signature_ok(&at_a[0], &s1),
                    "the waiting event was not signed with the secret in force when it left",
                )?;
                let y_state = alerts(&hie).await?.into_iter().find(|a| a["id"] == y).unwrap_or(Value::Null);
                cx.check_eq(
                    "alerts.webhook.delivered_not_parked",
                    y_state["webhook"]["state"].as_str(),
                    Some("delivered"),
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("alerts.webhook.once_across_instances")
            .caps(&["alerts.webhook.multi_instance"])
            .about("two instances on one store, same alerts settings: each event is posted once")
            .multi_instance()
            .allow(Allow::CountMismatch) // two instances read one store mid-pass
            .run(|cx| async move {
                let w = cx.fake_webhook().await?;
                let hfs = cx.fake_hfs().await?;
                let a = cx
                    .hie("hie-a")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .set("alerts.webhook_url", w.engine_url())
                    .set("alerts.webhook_backoff_ms", 50)
                    .start()
                    .await?;
                let b = cx
                    .hie("hie-b")
                    .hfs(&hfs)
                    .same_dir_as(&a)
                    .set("alerts.webhook_url", w.engine_url())
                    .set("alerts.webhook_backoff_ms", 50)
                    .start()
                    .await?;
                for i in 0..4 {
                    let name = format!("bad{i}.csv");
                    cx.drop_file(
                        &a,
                        "lab",
                        &format!("inbox/lab/{name}"),
                        &csv(&[(&format!("m{i}"), "no")]),
                    )
                    .await?;
                }
                let h = a.clone();
                cx.wait_until("four loads", Duration::from_secs(30), move || {
                    let h = h.clone();
                    async move { Ok((loads_of(&h, "lab").await?.len() >= 4).then_some(())) }
                })
                .await?;
                let all = wait_alerts(&cx, &b, "four alerts delivered", |a| {
                    let rr = of_kind(a, "rejected_records");
                    rr.len() == 4 && rr.iter().all(|x| x["webhook"]["state"] == "delivered")
                })
                .await?;
                let mut ids: Vec<String> = w
                    .attempts()
                    .iter()
                    .filter_map(|r| r.header("x-hie-event-id").map(str::to_string))
                    .collect();
                let n = ids.len();
                ids.sort();
                ids.dedup();
                cx.check(
                    "alerts.webhook.once_each",
                    n == 4 && ids.len() == 4,
                    format!("{n} posts for {} events; alerts {}", ids.len(), all.len()),
                )?;
                Ok(())
            }),
    );
}

fn alert_list(r: &mut Registry) {
    r.add(
        scn!("alerts.list.paging")
            .caps(&["alerts.list"])
            .about("/api/alerts: newest first, source/open/since filters, cursor walk that keeps its place, limit 0..1000, refusals without echo")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab("lab"))
                    .source(lab("other"))
                    .start()
                    .await?;
                rule(&hie, json!({"source_id": "other", "condition": "rejected_share", "threshold": "10%"})).await?;
                load(&cx, &hie, "other", "bad.csv", &[("o1", "no")]).await?;
                load(&cx, &hie, "other", "good.csv", &[("o2", "1")]).await?;
                for i in 0..5 {
                    load(&cx, &hie, "lab", &format!("bad{i}.csv"), &[(&format!("l{i}"), "no")]).await?;
                }
                let all = wait_alerts(&cx, &hie, "six alerts", |a| {
                    a.len() == 6 && a.iter().any(|x| !x["cleared_at"].is_null())
                })
                .await?;
                let ids: Vec<i64> = all.iter().filter_map(|a| a["id"].as_i64()).collect();
                let mut sorted = ids.clone();
                sorted.sort_by(|a, b| b.cmp(a));
                cx.check_eq("alerts.list.newest_first", &ids, &sorted)?;

                // A walk two at a time; an alert created meanwhile stays out.
                let mut walked = Vec::new();
                let mut cursor: Option<String> = None;
                let mut pages = 0;
                loop {
                    let path = match &cursor {
                        Some(c) => format!("/api/alerts?limit=2&cursor={c}"),
                        None => "/api/alerts?limit=2".to_string(),
                    };
                    let page = hie.get_json(&path).await?;
                    walked.extend(page["alerts"].as_array().cloned().unwrap_or_default().iter().filter_map(|a| a["id"].as_i64()));
                    pages += 1;
                    if pages == 1 {
                        load(&cx, &hie, "lab", "late.csv", &[("late", "no")]).await?;
                        wait_alerts(&cx, &hie, "the late alert", |a| a.len() == 7).await?;
                    }
                    match page["next_cursor"].as_str() {
                        Some(c) => cursor = Some(c.to_string()),
                        None => break,
                    }
                    if pages > 10 {
                        break;
                    }
                }
                cx.check_eq("alerts.list.walk", (&walked, pages), (&ids, 3))?;

                let open: Vec<i64> = hie.get_json("/api/alerts?open=true&limit=1000").await?["alerts"]
                    .as_array().cloned().unwrap_or_default().iter().filter_map(|a| a["id"].as_i64()).collect();
                cx.check(
                    "alerts.list.open_filter",
                    open.len() == 6 && all.iter().filter(|a| !a["cleared_at"].is_null()).all(|a| !open.contains(&a["id"].as_i64().unwrap_or(0))),
                    format!("open {open:?}"),
                )?;
                let other = hie.get_json("/api/alerts?source=other").await?;
                cx.check(
                    "alerts.list.source_filter",
                    other["alerts"].as_array().is_some_and(|a| a.len() == 1 && a[0]["source_id"] == "other"),
                    format!("source=other: {other}"),
                )?;
                let all7 = alerts(&hie).await?;
                let pivot = all7.iter().rev().nth(3).cloned().unwrap_or(Value::Null);
                let since = pivot["created_at"].as_str().unwrap_or_default().to_string();
                let since_q = since.replace('+', "%2B");
                let got: Vec<i64> = hie.get_json(&format!("/api/alerts?since={since_q}&cursor=")).await?["alerts"]
                    .as_array().cloned().unwrap_or_default().iter().filter_map(|a| a["id"].as_i64()).collect();
                let want: Vec<i64> = all7.iter().filter(|a| a["created_at"].as_str().unwrap_or_default() >= since.as_str())
                    .filter_map(|a| a["id"].as_i64()).collect();
                cx.check_eq("alerts.list.since", got, want)?;
                let zero = hie.get_json("/api/alerts?limit=0").await?;
                cx.check_eq(
                    "alerts.list.limit_zero",
                    zero,
                    json!({"alerts": [], "next_cursor": null, "webhook": {"configured": false, "signed": false}}),
                )?;
                for (q, field) in [
                    ("limit=-1", Some("limit")),
                    ("limit=1001", Some("limit")),
                    ("since=yesterday-morning", Some("since")),
                    ("cursor=zz-top", Some("cursor")),
                    ("open=yes", None),
                    ("limit=abcd", None),
                    ("limit=1&limit=2", None),
                ] {
                    let r = hie.get(&format!("/api/alerts?{q}")).await?;
                    let v = r.json().unwrap_or(Value::Null);
                    cx.check(
                        "alerts.list.refused",
                        r.status == 400
                            && v["code"] == "invalid_query"
                            && field.is_none_or(|f| v["field"] == f),
                        format!("?{q} answered {} {v}", r.status),
                    )?;
                }
                Ok(())
            }),
    );
}

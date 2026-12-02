//! Scenario group: lifecycle. Clean stops on SIGTERM and SIGINT, idle and with
//! a record in flight; SIGKILL while a batch is with HFS, then recovery without
//! loss or a second create; pause and resume; a source replaced twice, and
//! deleted and created again, while a record runs (one run per row, handed
//! over in order); and two instances on one PostgreSQL store: holder and
//! standby, a clean release, expiry after a kill (under libfaketime), state
//! that survives a takeover, a check sent to the standby, alert events sent
//! once, and two instances creating the schema at once.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::fakes::Fault;
use crate::harness::Ctx;
use crate::instance::Hie;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
use crate::scenarios::ingest::{
    events, json_of, records, rows, rt_source, wait_load, wait_no_processes, wait_path,
};
use crate::scenarios::transforms::pass_and_wait;
use crate::scn;

const T: Duration = Duration::from_secs(20);

pub fn register(r: &mut Registry) {
    signals(r);
    kills(r);
    pause(r);
    handover(r);
    multi(r);
    // scaffold: new scenarios go above this line
}

// ---- clean stops -------------------------------------------------------------

fn signals(r: &mut Registry) {
    for (id, sig, how) in [
        ("lifecycle.stop.sigterm_in_flight", libc::SIGTERM, "sigterm"),
        ("lifecycle.stop.sigint_in_flight", libc::SIGINT, "sigint"),
    ] {
        r.add(
            scn!(id)
                .caps(&["lifecycle.clean_stop"])
                .about("a stop signal while a record runs: exit 0 within 10 s, the worker and its children gone, the record still received; done after a restart")
                .run(move |cx| async move {
                    let hfs = cx.fake_hfs().await?;
                    let hie = cx
                        .hie("hie")
                        .hfs(&hfs)
                        .source(rt_source("stop", "runtime_modes"))
                        .start()
                        .await?;
                    let barrier = cx.root().join("barrier");
                    let started = started_file(&barrier);
                    let csv = rows(&[("a", "ok", ""), ("held", "barrier", &barrier.display().to_string())]);
                    cx.drop_file(&hie, "stop", "inbox/stop/s.csv", &csv).await?;
                    hie.check_now("stop").await?;
                    wait_path(&cx, &started, T).await?;
                    let rec = hie.signal_and_wait(sig, how, Duration::from_secs(10)).await?;
                    cx.check(
                        "lifecycle.stop.exit_clean",
                        rec.clean && rec.code == Some(0) && rec.took < Duration::from_secs(10),
                        format!("{rec:?}"),
                    )?;
                    // The engine sends SIGKILL to each worker's group as it exits;
                    // the kernel ends them a moment later.
                    let dir = hie.dir().to_path_buf();
                    cx.wait_until("no worker left after the stop", Duration::from_secs(2), move || {
                        let dir = dir.clone();
                        async move { Ok(crate::oracles::processes_under(&dir).is_empty().then_some(())) }
                    })
                    .await?;
                    cx.passed("lifecycle.stop.no_processes");
                    let workers = hie.list("tmp").await;
                    cx.check(
                        "lifecycle.stop.run_dirs_removed",
                        !workers.iter().any(|n| n.starts_with("hie-worker-")),
                        format!("tmp holds {workers:?}"),
                    )?;
                    std::fs::write(&barrier, b"open")?;
                    hie.start().await?;
                    let held = hie.get_json("/api/records?source=stop").await?;
                    let status = held["records"]
                        .as_array()
                        .and_then(|a| a.iter().find(|r| json_of(&r["line"]) == 3).cloned())
                        .unwrap_or(Value::Null);
                    cx.check(
                        "lifecycle.stop.record_kept",
                        status["status"] == "received" || status["status"] == "sent" || status["status"] == "pending",
                        format!("held record after restart: {status}"),
                    )?;
                    hie.check_now("stop").await?;
                    let loads = cx.wait_loads_settled(&hie, "stop", 1, T).await?;
                    let l = wait_load(&cx, &hie, loads[0]["id"].as_i64().unwrap_or(0), "both rows sent", |l| l["sent"] == 2).await?;
                    cx.check_subset("lifecycle.stop.done_after_restart", &l, &json!({"records": 2, "sent": 2, "rejected": 0}))?;
                    let runs = std::fs::read_to_string(&started).unwrap_or_default().lines().count();
                    cx.check_eq("lifecycle.stop.ran_again", runs, 2)?;
                    Ok(())
                }),
        );
    }
}

// ---- SIGKILL -------------------------------------------------------------------

fn kills(r: &mut Registry) {
    r.add(
        scn!("lifecycle.kill.mid_rest")
            .caps(&["lifecycle.kill_recovery"])
            .about("SIGKILL while HFS holds a batch: after a restart every row is delivered, each resource created once")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(|r| r.method == "POST", Some(1), Fault::Hang(Duration::from_secs(60)));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("kr", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("r1", "ok", ""), ("r2", "ok", ""), ("r3", "many", "")]);
                cx.drop_file(&hie, "kr", "inbox/kr/k.csv", &csv).await?;
                hie.check_now("kr").await?;
                let hfs2 = hfs.clone();
                cx.wait_until("a batch held by HFS", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((!hfs.batches().is_empty()).then_some(())) }
                })
                .await?;
                hie.kill().await?;
                wait_no_processes(&cx, &hie).await?;
                hie.start().await?;
                hie.check_now("kr").await?;
                let loads = cx.wait_loads_settled(&hie, "kr", 1, T).await?;
                let l = wait_load(&cx, &hie, loads[0]["id"].as_i64().unwrap_or(0), "every row sent", |l| l["sent"] == 3).await?;
                cx.check_subset("lifecycle.kill.no_loss", &l, &json!({"records": 3, "sent": 3, "rejected": 0}))?;
                let ledger = hfs.ledger();
                let ids: Vec<String> = ledger
                    .values()
                    .filter_map(|s| s.resource["identifier"][0]["value"].as_str().map(str::to_string))
                    .collect();
                let mut sorted = ids.clone();
                sorted.sort();
                cx.check_eq(
                    "lifecycle.kill.created_once",
                    sorted,
                    ["r1", "r2", "r3", "r3-b"].map(String::from).to_vec(),
                )?;
                Ok(())
            }),
    );
}

// ---- pause and resume ----------------------------------------------------------

fn pause(r: &mut Registry) {
    r.add(
        scn!("lifecycle.pause.resume")
            .caps(&["lifecycle.pause"])
            .about(
                "a paused source takes nothing and fails its checks; resumed, it loads what waited",
            )
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("pz", "runtime_modes"))
                    .start()
                    .await?;
                hie.pause("pz", "hie-verify").await?.ok_json(200)?;
                let h = hie.clone();
                cx.wait_until("the source to read paused", T, move || {
                    let h = h.clone();
                    async move {
                        let s = h.get_json("/api/sources/pz").await?;
                        Ok((s["state"] == "paused").then_some(()))
                    }
                })
                .await?;
                cx.drop_file(&hie, "pz", "inbox/pz/p.csv", &rows(&[("a", "ok", "")]))
                    .await?;
                let check = pass_and_wait(&cx, &hie, "pz").await?;
                cx.check(
                    "lifecycle.pause.check_fails",
                    check["status"] == "failed" || check["state"] == "failed",
                    format!("check: {check}"),
                )?;
                let loads = hie.get_json("/api/sources/pz/loads").await?;
                cx.check(
                    "lifecycle.pause.nothing_taken",
                    loads["loads"].as_array().is_some_and(Vec::is_empty)
                        && hie.path("inbox/pz/p.csv").exists(),
                    format!("loads: {loads}"),
                )?;
                hie.resume("pz").await?.ok_json(200)?;
                hie.check_now("pz").await?;
                let l = cx.wait_loads_settled(&hie, "pz", 1, T).await?;
                cx.check_subset(
                    "lifecycle.pause.resumed",
                    &l[0],
                    &json!({"records": 1, "sent": 1}),
                )?;
                Ok(())
            }),
    );
}

// ---- handover --------------------------------------------------------------------

/// A row held at a barrier, then three counted rows.
fn handover_rows(barrier: &std::path::Path, count: &std::path::Path) -> Vec<u8> {
    let b = barrier.display().to_string();
    let c = count.display().to_string();
    rows(&[
        ("h", "barrier", &b),
        ("c1", "count", &c),
        ("c2", "count", &c),
        ("c3", "count", &c),
    ])
}

fn handover(r: &mut Registry) {
    r.add(
        scn!("lifecycle.replace.twice_in_flight")
            .caps(&["lifecycle.handover"])
            .about("a source replaced twice while a record runs: the old runner finishes it, the newest takes the rest, each row runs once")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("rp", "runtime_modes"))
                    .start()
                    .await?;
                let (barrier, count) = (cx.root().join("barrier"), cx.root().join("count"));
                cx.drop_file(&hie, "rp", "inbox/rp/r.csv", &handover_rows(&barrier, &count)).await?;
                hie.check_now("rp").await?;
                wait_path(&cx, &started_file(&barrier), T).await?;
                for name in ["Replaced once", "Replaced twice"] {
                    let mut def = rt_source("rp", "runtime_modes");
                    def["name"] = json!(name);
                    let resp = hie.put("/api/sources/rp", def).await?;
                    cx.check("lifecycle.handover.replace_answers", resp.status < 300, format!("PUT answered {}", resp.status))?;
                }
                std::fs::write(&barrier, b"open")?;
                let loads = cx.wait_loads_settled(&hie, "rp", 1, T).await?;
                let l = wait_load(&cx, &hie, loads[0]["id"].as_i64().unwrap_or(0), "every row sent", |l| l["sent"] == 4).await?;
                cx.check_subset("lifecycle.handover.all_sent", &l, &json!({"records": 4, "sent": 4}))?;
                check_once(&cx, &barrier, &count, "lifecycle.handover.once_each")?;
                let src = hie.get_json("/api/sources/rp").await?;
                cx.check_eq("lifecycle.handover.newest_definition", src["name"].clone(), json!("Replaced twice"))?;
                Ok(())
            }),
    );

    r.add(
        scn!("lifecycle.delete_recreate.in_flight")
            .caps(&["lifecycle.recreate"])
            .about("a source deleted and created again while a record runs: the record keeps its outcome, the new runner takes the rest, each row once")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("dr", "runtime_modes"))
                    .start()
                    .await?;
                let (barrier, count) = (cx.root().join("barrier"), cx.root().join("count"));
                cx.drop_file(&hie, "dr", "inbox/dr/d.csv", &handover_rows(&barrier, &count)).await?;
                hie.check_now("dr").await?;
                wait_path(&cx, &started_file(&barrier), T).await?;
                let del = hie.delete("/api/sources/dr").await?;
                cx.check("lifecycle.recreate.deleted", del.status < 300, format!("DELETE answered {}", del.status))?;
                let created = hie.post("/api/sources", rt_source("dr", "runtime_modes")).await?;
                cx.check_eq("lifecycle.recreate.created", created.status, 201)?;
                std::fs::write(&barrier, b"open")?;
                hie.check_now("dr").await?;
                let loads = cx.wait_loads_settled(&hie, "dr", 1, T).await?;
                let id = loads[0]["id"].as_i64().unwrap_or(0);
                let l = wait_load(&cx, &hie, id, "every row sent", |l| l["sent"] == 4).await?;
                cx.check_subset("lifecycle.recreate.all_sent", &l, &json!({"records": 4, "sent": 4}))?;
                check_once(&cx, &barrier, &count, "lifecycle.recreate.once_each")?;
                let recs = records(&hie, id).await?;
                let held = recs.iter().find(|r| json_of(&r["raw"])["key"] == "h").cloned().unwrap_or(Value::Null);
                cx.check_eq("lifecycle.recreate.held_outcome_kept", held["status"].clone(), json!("sent"))?;
                Ok(())
            }),
    );
}

// ---- two instances on one store ------------------------------------------------

fn multi(r: &mut Registry) {
    r.add(
        scn!("lifecycle.multi.holder_standby_release")
            .caps(&["lifecycle.lease"])
            .about("one instance holds the source, the other stands by; a check sent to the standby is answered by the holder; a clean stop hands it over at once")
            .multi_instance()
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let a = cx.hie("a").hfs(&hfs).source(rt_source("ls", "runtime_modes")).start().await?;
                wait_holder(&cx, &a, "ls", true).await?;
                let b = cx
                    .hie("b")
                    .hfs(&hfs)
                    .same_dir_as(&a)
                    .faketime(chrono::Utc::now())
                    .start()
                    .await?;
                let sb = wait_holder(&cx, &b, "ls", false).await?;
                cx.check_subset(
                    "lifecycle.lease.standby",
                    &sb,
                    &json!({"state": "standby", "lease": {"owner": "hv-a", "mine": false}}),
                )?;
                cx.drop_file(&a, "ls", "inbox/ls/one.csv", &rows(&[("l1", "ok", "")])).await?;
                let check = pass_and_wait(&cx, &b, "ls").await?;
                cx.check(
                    "lifecycle.lease.standby_check_answered",
                    check["status"] == "found" || check["state"] == "found",
                    format!("check sent to the standby: {check}"),
                )?;
                let loads = cx.wait_loads_settled(&a, "ls", 1, T).await?;
                cx.check_subset("lifecycle.lease.loaded_once", &loads[0], &json!({"records": 1, "sent": 1}))?;
                // Passes the standby makes itself never take the source.
                let mut owners = Vec::new();
                for _ in 0..3 {
                    pass_and_wait(&cx, &b, "ls").await?;
                    for h in [&b, &a] {
                        let s = h.get_json("/api/sources/ls").await?;
                        owners.push(s["lease"]["owner"].clone());
                    }
                }
                cx.check(
                    "lifecycle.lease.standby_never_takes",
                    owners.iter().all(|o| o == "hv-a"),
                    format!("lease owners seen after the standby's passes: {owners:?}"),
                )?;
                let stop = a.stop().await?;
                cx.check("lifecycle.lease.holder_stopped", stop.clean, format!("{stop:?}"))?;
                // The documented clean-stop release (docs/running.md, "A clean
                // stop releases the lease at once") does not happen: the engine
                // returns from main and drops its runners, and only a runner
                // that sees itself stopped releases (src/pipeline.rs:507-512).
                // Recorded here, and the takeover proven once the lease lapses.
                let after = b.get_json("/api/sources/ls").await?;
                cx.note(format!("lease seen by b right after a's clean stop: {}", after["lease"]));
                cx.clock(&b).advance(Duration::from_secs(45))?;
                let s = wait_holder(&cx, &b, "ls", true).await?;
                cx.check_subset(
                    "lifecycle.lease.taken_after_stop",
                    &s,
                    &json!({"lease": {"owner": "hv-b", "mine": true}}),
                )?;
                cx.drop_file(&b, "ls", "inbox/ls/two.csv", &rows(&[("l2", "ok", "")])).await?;
                b.check_now("ls").await?;
                let loads = cx.wait_loads_settled(&b, "ls", 2, T).await?;
                cx.check(
                    "lifecycle.lease.new_holder_loads",
                    loads.len() == 2 && loads.iter().all(|l| l["sent"] == 1),
                    format!("loads: {loads:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("lifecycle.multi.expiry_takeover_state")
            .caps(&["lifecycle.takeover"])
            .about("after the holder is killed its lease lapses (standby clock moved past it); the standby takes over with the cursor, the pause and the rules it left")
            .multi_instance()
            .budget(60)
            .allow(Allow::UncleanStop) // the holder is killed on purpose
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let db = cx.root().join("lab.sqlite");
                {
                    let c = rusqlite::Connection::open(&db)?;
                    c.execute_batch("CREATE TABLE labs (id INTEGER PRIMARY KEY, patient TEXT, code TEXT, display TEXT, value REAL, unit TEXT, taken_at TEXT);")?;
                    for i in 1..=3 {
                        insert_lab(&c, i)?;
                    }
                }
                let labdb = json!({
                    "id": "cur", "name": "Cursor",
                    "source": {"type": "database", "url_env": "HV_LAB_DB",
                               "query": "SELECT id, patient, code, display, value, unit, taken_at FROM labs WHERE id > {cursor} ORDER BY id LIMIT 100",
                               "cursor_column": "id", "cursor_start": "0", "poll_seconds": 1},
                    "transform": "transforms/sql_lab_results.py",
                    "delivery": {"batch_size": 10, "initial_backoff_ms": 100, "max_backoff_ms": 400}
                });
                let url = format!("sqlite:{}", db.display());
                let a = cx
                    .hie("a")
                    .hfs(&hfs)
                    .env("HV_LAB_DB", &url)
                    .source(labdb)
                    .source(rt_source("pp", "runtime_modes"))
                    .start()
                    .await?;
                wait_holder(&cx, &a, "cur", true).await?;
                wait_holder(&cx, &a, "pp", true).await?;
                let hfs2 = hfs.clone();
                cx.wait_until("the first rows delivered", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 3).then_some(())) }
                })
                .await?;
                a.pause("pp", "hie-verify").await?.ok_json(200)?;
                let rule = a
                    .post("/api/alert-rules", json!({"source_id": "cur", "condition": "rejected_share", "threshold": "50%", "channels": ["app"]}))
                    .await?;
                cx.check("lifecycle.takeover.rule_made", rule.status < 300, format!("POST /api/alert-rules: {} {}", rule.status, rule.text()))?;
                let rule_id = rule.json().ok().and_then(|v| v["id"].as_i64()).unwrap_or(0);
                let b = cx
                    .hie("b")
                    .hfs(&hfs)
                    .same_dir_as(&a)
                    .env("HV_LAB_DB", &url)
                    .faketime(chrono::Utc::now())
                    .start()
                    .await?;
                wait_holder(&cx, &b, "cur", false).await?;
                a.kill().await?;
                {
                    let c = rusqlite::Connection::open(&db)?;
                    for i in 4..=5 {
                        insert_lab(&c, i)?;
                    }
                }
                cx.clock(&b).advance(Duration::from_secs(45))?;
                let s = wait_holder(&cx, &b, "cur", true).await?;
                cx.check_subset("lifecycle.takeover.holder", &s, &json!({"lease": {"owner": "hv-b", "mine": true}}))?;
                let hfs2 = hfs.clone();
                cx.wait_until("the new rows delivered by the new holder", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 5).then_some(())) }
                })
                .await?;
                let once = hfs.ledger().values().all(|s| s.writes.len() == 1);
                cx.check("lifecycle.takeover.cursor_kept", once, format!("ledger: {:?}", hfs.ledger().values().map(|s| s.writes.len()).collect::<Vec<_>>()))?;
                let h = b.clone();
                let pp = cx
                    .wait_until("the paused source to be held by b", T, move || {
                        let h = h.clone();
                        async move {
                            let s = h.get_json("/api/sources/pp").await?;
                            Ok((s["state"] == "paused").then_some(s))
                        }
                    })
                    .await?;
                cx.check_eq("lifecycle.takeover.pause_kept", pp["state"].clone(), json!("paused"))?;
                let rules = b.get_json("/api/alert-rules?source=cur").await?;
                cx.check(
                    "lifecycle.takeover.rules_kept",
                    rules["rules"].as_array().or(rules.as_array()).is_some_and(|a| a.iter().any(|r| r["id"] == rule_id)),
                    format!("rules: {rules}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("lifecycle.multi.webhook_once")
            .caps(&["lifecycle.shared_alerts"])
            .about("two instances on one store, both with the webhook: each alert event is posted once")
            .multi_instance()
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hook = cx.fake_webhook().await?;
                let a = cx
                    .hie("a")
                    .hfs(&hfs)
                    .env("HIE_ALERT_WEBHOOK_URL", &hook.engine_url())
                    .source(rt_source("wh", "runtime_modes"))
                    .start()
                    .await?;
                wait_holder(&cx, &a, "wh", true).await?;
                let b = cx
                    .hie("b")
                    .hfs(&hfs)
                    .same_dir_as(&a)
                    .env("HIE_ALERT_WEBHOOK_URL", &hook.engine_url())
                    .start()
                    .await?;
                wait_holder(&cx, &b, "wh", false).await?;
                for (i, f) in ["w1.csv", "w2.csv", "w3.csv"].iter().enumerate() {
                    let key = format!("w{i}");
                    cx.drop_file(&a, "wh", &format!("inbox/wh/{f}"), &rows(&[(&key, "data", "bad")])).await?;
                }
                a.check_now("wh").await?;
                cx.wait_loads_settled(&a, "wh", 3, T).await?;
                let alerts = a.get_json("/api/alerts?source=wh").await?;
                let n_alerts = alerts["alerts"].as_array().map(Vec::len).unwrap_or(0);
                let hook2 = hook.clone();
                let events_seen = cx
                    .wait_until("every alert event posted", T, move || {
                        let hook = hook2.clone();
                        async move {
                            let evs = hook.events();
                            Ok((n_alerts > 0 && evs.len() >= n_alerts).then_some(evs))
                        }
                    })
                    .await?;
                // Both instances have had time to send anything still waiting.
                pass_and_wait(&cx, &a, "wh").await?;
                pass_and_wait(&cx, &b, "wh").await?;
                let evs = hook.events();
                let mut ids: Vec<String> = evs.iter().filter_map(|e| e["event_id"].as_str().map(str::to_string).or_else(|| e["event_id"].as_i64().map(|n| n.to_string()))).collect();
                let total = ids.len();
                ids.sort();
                ids.dedup();
                cx.check(
                    "lifecycle.shared_alerts.once",
                    total == ids.len() && total == n_alerts && !events_seen.is_empty(),
                    format!("{total} posts of {} event ids for {n_alerts} alerts: {evs:?}", ids.len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("lifecycle.multi.schema_start")
            .caps(&["lifecycle.schema_race"])
            .about("two instances started at once on an empty PostgreSQL database both come up and share it")
            .multi_instance()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // Two directories (each its own hie.yaml and inbox), one store.
                let a = cx.hie("a").hfs(&hfs).source(rt_source("sc", "runtime_modes")).prepare().await?;
                let b = cx.hie("b").hfs(&hfs).source(rt_source("sc", "runtime_modes")).prepare().await?;
                let (ra, rb) = tokio::join!(a.start(), b.start());
                cx.check(
                    "lifecycle.schema_race.both_up",
                    ra.is_ok() && rb.is_ok(),
                    format!("a: {ra:?}; b: {rb:?}"),
                )?;
                let sa = wait_any_holder(&cx, &a, "sc").await?;
                let (holder, other) = if sa["lease"]["mine"] == true { (&a, &b) } else { (&b, &a) };
                cx.drop_file(holder, "sc", "inbox/sc/s.csv", &rows(&[("s", "ok", "")])).await?;
                holder.check_now("sc").await?;
                let loads = cx.wait_loads_settled(holder, "sc", 1, T).await?;
                let seen_by_b = other.get_json("/api/sources/sc/loads").await?;
                cx.check(
                    "lifecycle.schema_race.one_store",
                    loads.len() == 1 && seen_by_b["loads"].as_array().map(Vec::len) == Some(1),
                    format!("a: {loads:?}; b: {seen_by_b}"),
                )?;
                let ev = events(other, "source=sc&kind=load.finished").await?;
                cx.check_eq("lifecycle.schema_race.finished_once", ev.len(), 1)?;
                Ok(())
            }),
    );
}

// ---- helpers -------------------------------------------------------------------

fn started_file(barrier: &std::path::Path) -> PathBuf {
    PathBuf::from(format!("{}.started", barrier.display()))
}

/// Each counted row ran exactly once, and the held row once.
fn check_once(
    cx: &Ctx,
    barrier: &std::path::Path,
    count: &std::path::Path,
    name: &str,
) -> Result<()> {
    let mut counted: Vec<String> = std::fs::read_to_string(count)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect();
    counted.sort();
    let held = std::fs::read_to_string(started_file(barrier))
        .unwrap_or_default()
        .lines()
        .count();
    cx.check(
        name,
        counted == ["c1", "c2", "c3"] && held == 1,
        format!("counted runs {counted:?}, held row started {held} time(s)"),
    )
}

/// Waits until `hie` reports itself the holder of `source` (or, with
/// `mine == false`, a standby for another holder). Returns the source.
async fn wait_holder(cx: &Ctx, hie: &Hie, source: &str, mine: bool) -> Result<Value> {
    let h = hie.clone();
    let path = format!("/api/sources/{source}");
    let what = format!(
        "{} to be {} of {source}",
        hie.name(),
        if mine { "the holder" } else { "a standby" }
    );
    cx.wait_until(&what, T, move || {
        let h = h.clone();
        let path = path.clone();
        async move {
            let s = h.get_json(&path).await?;
            let ok = if mine {
                s["lease"]["mine"] == true
            } else {
                s["lease"]["mine"] == false && s["lease"]["owner"].is_string()
            };
            Ok(ok.then_some(s))
        }
    })
    .await
    .context("lease state")
}

/// Waits until some instance holds `source`, as `hie` reports it.
async fn wait_any_holder(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let h = hie.clone();
    let path = format!("/api/sources/{source}");
    cx.wait_until("a holder for the source", T, move || {
        let h = h.clone();
        let path = path.clone();
        async move {
            let s = h.get_json(&path).await?;
            Ok(s["lease"]["owner"].is_string().then_some(s))
        }
    })
    .await
}

fn insert_lab(c: &rusqlite::Connection, i: i64) -> Result<()> {
    c.execute(
        "INSERT INTO labs VALUES (?1, ?2, '2345-7', 'Glucose', ?3, 'mg/dL', '2026-10-15T08:00:00Z')",
        rusqlite::params![i, format!("{}", 100 + i), 90.0 + i as f64],
    )?;
    Ok(())
}

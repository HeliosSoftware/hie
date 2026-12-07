//! Scenario group: lifecycle. Clean stops on SIGTERM and SIGINT, idle and with
//! a record in flight; SIGKILL while a batch is with HFS, then recovery without
//! loss or a second create; SIGKILL at each step of a `$bulk-submit` (kick-off
//! taken or not, status request, status poll) and of a manifest kick-off
//! (taken or not), pinned by a request the HFS stand-in holds; pause and resume; a source replaced twice, and
//! deleted and created again, while a record runs (one run per row, handed
//! over in order); and two instances on one PostgreSQL store: holder and
//! standby, a clean release, expiry after a kill (under libfaketime), state
//! that survives a takeover, a check sent to the standby, alert events sent
//! once, and two instances creating the schema at once.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::fakes::hfs::FakeHfs;
use crate::fakes::hfs_bulk::FakeProvider;
use crate::fakes::{Fault, Req};
use crate::harness::Ctx;
use crate::instance::Hie;
use crate::registry::{Allow, Registry};
use crate::scenarios::delivery::{ndjson, ndjson_source, param_str, provider, wait_for};
use crate::scenarios::ingest::{
    events, json_of, records, rows, rt_source, wait_load, wait_no_processes, wait_path,
};
use crate::scenarios::transforms::pass_and_wait;
use crate::scn;

const T: Duration = Duration::from_secs(20);

pub fn register(r: &mut Registry) {
    signals(r);
    kills(r);
    bulk_kills(r);
    manifest_kills(r);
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

// ---- SIGKILL on the bulk path ---------------------------------------------------

/// Where a `$bulk-submit` is when the engine is killed: the HFS stand-in holds
/// that request unanswered, so the crash point is pinned, never timed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum BulkCrash {
    /// HFS took the kick-off (fetched the manifest and stored the drop); its
    /// answer never left.
    KickoffTaken,
    /// The kick-off reached HFS, which held it unread.
    KickoffNotTaken,
    /// HFS accepted the kick-off; the `$bulk-submit-status` request that
    /// fetches the status URL is held.
    StatusRequest,
    /// The submission runs; a status poll is held.
    StatusPoll,
}

const BULK_T: Duration = Duration::from_secs(25);

fn is_kickoff(r: &Req) -> bool {
    r.server == "hfs"
        && r.method == "POST"
        && r.path.trim_end_matches('/').ends_with("/$bulk-submit")
}

fn is_status_request(r: &Req) -> bool {
    r.server == "hfs"
        && r.method == "POST"
        && r.path
            .trim_end_matches('/')
            .ends_with("/$bulk-submit-status")
}

fn is_status_poll(r: &Req) -> bool {
    r.method == "GET" && r.path.starts_with("/status/")
}

/// Whether the request a crash point holds has reached the stand-in.
fn held(hfs: &FakeHfs, at: BulkCrash) -> bool {
    match at {
        BulkCrash::KickoffTaken | BulkCrash::KickoffNotTaken => !hfs.manifest_kickoffs().is_empty(),
        BulkCrash::StatusRequest => !hfs.status_requests().is_empty(),
        BulkCrash::StatusPoll => !hfs.status_polls().is_empty(),
    }
}

/// The `submissionId` of every kick-off that carried a manifest, in order.
fn kickoff_ids(hfs: &FakeHfs) -> Vec<String> {
    hfs.manifest_kickoffs()
        .iter()
        .map(|r| {
            r.json()
                .and_then(|b| param_str(&b, "submissionId"))
                .unwrap_or_default()
        })
        .collect()
}

fn bulk_kill(r: &mut Registry, id: &'static str, at: BulkCrash, about: &'static str) {
    r.add(
        scn!(id)
            .caps(&["lifecycle.kill_bulk"])
            .about(about)
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(move |cx| async move {
                let hfs = cx.fake_hfs().await?;
                let matcher: fn(&Req) -> bool = match at {
                    BulkCrash::KickoffTaken | BulkCrash::KickoffNotTaken => is_kickoff,
                    BulkCrash::StatusRequest => is_status_request,
                    BulkCrash::StatusPoll => is_status_poll,
                };
                hfs.faults
                    .push(matcher, Some(1), Fault::Hang(Duration::from_secs(60)));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("kb", json!({"method": "bulk_submit"})))
                    .start()
                    .await?;
                let patients: Vec<Value> = ["kb1", "kb2", "kb3"]
                    .iter()
                    .map(|p| json!({"resourceType": "Patient", "id": p}))
                    .collect();
                cx.drop_file(&hie, "kb", "inbox/kb/d.ndjson", &ndjson(&patients))
                    .await?;
                let h = hfs.clone();
                wait_for(&cx, "the request HFS holds", BULK_T, move || held(&h, at)).await?;
                match at {
                    BulkCrash::KickoffTaken => {
                        // The stand-in applies the held kick-off as HFS would
                        // have before its answer was lost.
                        let req = hfs.manifest_kickoffs().remove(0);
                        crate::fakes::hfs_bulk::handle_bulk_base(&hfs, &req).await;
                        let subs = hfs.submissions();
                        cx.check(
                            "lifecycle.kill_bulk.taken_before_kill",
                            subs.len() == 1
                                && subs
                                    .values()
                                    .all(|s| s.completed && s.references.len() == 3),
                            format!("submissions before the kill: {subs:?}"),
                        )?;
                    }
                    BulkCrash::StatusRequest => {
                        let subs = hfs.submissions();
                        cx.check(
                            "lifecycle.kill_bulk.accepted_before_kill",
                            subs.len() == 1
                                && subs.values().all(|s| s.completed && s.kickoffs == 1),
                            format!("submissions before the kill: {subs:?}"),
                        )?;
                    }
                    _ => {}
                }
                let polls_before = hfs.status_polls().len();
                hie.kill().await?;
                wait_no_processes(&cx, &hie).await?;
                hie.start().await?;
                let load = wait_named_load(&cx, &hie, "kb", "d.ndjson").await?;
                cx.check_subset(
                    "lifecycle.kill_bulk.settled",
                    &load,
                    &json!({"status": "done", "records": 3, "sent": 3, "rejected": 0}),
                )?;
                // Documented: the submissionId is derived from the files, so a
                // drop sent again is refused by HFS instead of ingested twice.
                let ids = kickoff_ids(&hfs);
                let subs = hfs.submissions();
                cx.check(
                    "lifecycle.kill_bulk.same_submission",
                    !ids.is_empty()
                        && ids.iter().all(|i| !i.is_empty() && *i == ids[0])
                        && subs.len() == 1,
                    format!(
                        "kick-off submissionIds {ids:?}; submissions at HFS {:?}",
                        subs.keys().collect::<Vec<_>>()
                    ),
                )?;
                let sub = subs.values().next().cloned().unwrap_or_default();
                let manifest_reads = sub
                    .fetches
                    .iter()
                    .filter(|f| f.url.ends_with("/manifest.json"))
                    .count();
                let ledger = hfs.ledger();
                cx.check(
                    "lifecycle.kill_bulk.ingested_once",
                    manifest_reads == 1
                        && ledger.len() == 3
                        && ledger.values().all(|s| s.writes.len() == 1)
                        && hfs.batches().is_empty(),
                    format!(
                        "manifest read {manifest_reads} time(s); ledger {:?}; batches {}",
                        ledger
                            .iter()
                            .map(|(k, s)| (k.clone(), s.writes.len()))
                            .collect::<Vec<_>>(),
                        hfs.batches().len()
                    ),
                )?;
                match at {
                    BulkCrash::KickoffNotTaken => cx.check_eq(
                        "lifecycle.kill_bulk.resent_after_restart",
                        (ids.len(), sub.kickoffs),
                        (2, 1),
                    )?,
                    BulkCrash::StatusPoll => cx.check(
                        "lifecycle.kill_bulk.poll_resumed",
                        ids.len() == 1 && hfs.status_polls().len() > polls_before,
                        format!(
                            "{} kick-off(s); status polls {polls_before} before the kill, {} after",
                            ids.len(),
                            hfs.status_polls().len()
                        ),
                    )?,
                    _ => {}
                }
                cx.note(format!(
                    "{at:?}: {} kick-off(s) carried the manifest, HFS answered {} of them",
                    ids.len(),
                    sub.kickoffs
                ));
                Ok(())
            }),
    );
}

fn bulk_kills(r: &mut Registry) {
    bulk_kill(
        r,
        "lifecycle.kill.bulk_kickoff_taken",
        BulkCrash::KickoffTaken,
        "SIGKILL while HFS has taken a $bulk-submit kick-off whose answer never came: after a restart the drop is ingested once, under one submissionId, and the load settles",
    );
    bulk_kill(
        r,
        "lifecycle.kill.bulk_kickoff_not_taken",
        BulkCrash::KickoffNotTaken,
        "SIGKILL while HFS holds a $bulk-submit kick-off unread: after a restart it is sent again with the same submissionId and the drop is ingested once",
    );
    bulk_kill(
        r,
        "lifecycle.kill.bulk_status_request",
        BulkCrash::StatusRequest,
        "SIGKILL after HFS accepted a $bulk-submit kick-off, while the status URL is asked for: after a restart nothing is ingested twice and the load settles",
    );
    bulk_kill(
        r,
        "lifecycle.kill.bulk_status_poll",
        BulkCrash::StatusPoll,
        "SIGKILL while a $bulk-submit status poll is held: after a restart the same submission is polled to its receipts, nothing is submitted twice",
    );
}

/// Waits until the load of `source` named `name` is settled.
async fn wait_named_load(cx: &Ctx, hie: &Hie, source: &str, name: &str) -> Result<Value> {
    crate::scenarios::delivery::wait_load(cx, hie, source, name, BULK_T).await
}

// ---- SIGKILL during a manifest kick-off -----------------------------------------

fn manifest_def(id: &str) -> Value {
    json!({"id": id, "name": format!("Manifest {id}"),
           "source": {"type": "manifest", "poll_seconds": 1},
           "format": "ndjson", "delivery": {"method": "bulk_submit"}})
}

/// The documented sentence of a manifest the FHIR server never received.
const NOT_RECEIVED: &str = "the FHIR server did not receive this manifest; send it again";

/// Starts a manifest source under libfaketime whose first kick-off HFS holds,
/// sends a manifest with a `request_id`, and kills the engine while the
/// kick-off is held; with `taken`, the stand-in first applies the kick-off as
/// HFS would have. Returns the instance (started again), the stand-ins, the
/// request body and the answer the killed request got.
async fn manifest_kill(
    cx: &Ctx,
    source: &str,
    taken: bool,
) -> Result<(Hie, FakeHfs, FakeProvider, Value, String)> {
    let hfs = cx.fake_hfs().await?;
    hfs.faults
        .push(is_kickoff, Some(1), Fault::Hang(Duration::from_secs(60)));
    let prov = provider(cx).await?;
    prov.export(
        "kx",
        &[
            ("Patient", vec![json!({"resourceType": "Patient", "id": "kx-p1"}), json!({"resourceType": "Patient", "id": "kx-p2"})]),
            ("Observation", vec![json!({"resourceType": "Observation", "id": "kx-o1", "status": "final", "code": {"text": "x"}})]),
        ],
    );
    let hie = cx
        .hie("hie")
        .hfs(&hfs)
        .source(manifest_def(source))
        .faketime(chrono::Utc::now())
        .start()
        .await?;
    let body = json!({"manifest_url": prov.url("/kx/manifest.json"), "request_id": "crash-1"});
    let (h, b, path) = (
        hie.clone(),
        body.clone(),
        format!("/api/sources/{source}/manifests"),
    );
    let sent = tokio::spawn(async move { h.post(&path, b).await });
    let h = hfs.clone();
    wait_for(cx, "the kick-off HFS holds", BULK_T, move || {
        !h.manifest_kickoffs().is_empty()
    })
    .await?;
    if taken {
        let req = hfs.manifest_kickoffs().remove(0);
        crate::fakes::hfs_bulk::handle_bulk_base(&hfs, &req).await;
    }
    hie.kill().await?;
    let answer = match sent.await {
        Ok(Ok(resp)) => format!("answered {}: {}", resp.status, resp.text()),
        Ok(Err(e)) => format!("no answer: {e:#}"),
        Err(e) => format!("no answer: {e}"),
    };
    hie.start().await?;
    Ok((hie, hfs, prov, body, answer))
}

/// The loads `GET /api/sources/{id}/loads` lists.
async fn listed(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    Ok(hie
        .get_json(&format!("/api/sources/{source}/loads"))
        .await?["loads"]
        .as_array()
        .cloned()
        .unwrap_or_default())
}

/// Waits until the source lists one load that is no longer `processing`.
async fn wait_listed_closed(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let (h, s) = (hie.clone(), source.to_string());
    cx.wait_until("the manifest load listed and closed", BULK_T, move || {
        let (h, s) = (h.clone(), s.clone());
        async move {
            let loads = listed(&h, &s).await?;
            Ok(match loads.as_slice() {
                [l] if l["status"] != "processing" => Some(l.clone()),
                _ => None,
            })
        }
    })
    .await
}

fn manifest_kills(r: &mut Registry) {
    r.add(
        scn!("lifecycle.kill.manifest_kickoff_taken")
            .caps(&["lifecycle.kill_manifest"])
            .about("SIGKILL while HFS has taken a manifest kick-off whose answer never came: the load stays unlisted (a retry with its request_id is in progress) until twice the kick-off timeout, then its source lists it, confirms it at HFS and settles it, with nothing sent again")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .allow(Allow::ExtraWrites) // HFS holds the provider's resources, not records
            .run(|cx| async move {
                let (hie, hfs, prov, body, answer) = manifest_kill(&cx, "mk", true).await?;
                cx.check("lifecycle.kill_manifest.no_answer", answer.starts_with("no answer"), &answer)?;
                cx.check_eq("lifecycle.kill_manifest.unlisted_in_send_window", listed(&hie, "mk").await?.len(), 0)?;
                let again = hie.post("/api/sources/mk/manifests", body.clone()).await?;
                cx.check(
                    "lifecycle.kill_manifest.retry_in_progress",
                    again.status == 409
                        && again.json().is_ok_and(|v| v["code"] == "request_in_progress")
                        && hfs.manifest_kickoffs().len() == 1,
                    format!("{}: {}; kick-offs {}", again.status, again.text(), hfs.manifest_kickoffs().len()),
                )?;
                cx.clock(&hie).advance(Duration::from_secs(61))?;
                let load = wait_listed_closed(&cx, &hie, "mk").await?;
                cx.check(
                    "lifecycle.kill_manifest.confirmed",
                    load["status"] == "done"
                        && load["sent"] == 3
                        && load["rejected"] == 0
                        && load["manifest"]["kickoff"] == "accepted"
                        && load["manifest"]["request_id"] == "crash-1"
                        && !hfs.status_requests().is_empty(),
                    format!("load: {load}; status requests {}", hfs.status_requests().len()),
                )?;
                let id = load["id"].clone();
                let last = hie.post("/api/sources/mk/manifests", body).await?;
                cx.check(
                    "lifecycle.kill_manifest.retry_answers_load",
                    last.status == 200 && last.json().is_ok_and(|v| v["id"] == id),
                    format!("{}: {}", last.status, last.text()),
                )?;
                let ledger = hfs.ledger();
                cx.check(
                    "lifecycle.kill_manifest.sent_once",
                    hfs.manifest_kickoffs().len() == 1
                        && hfs.submissions().len() == 1
                        && prov.reads("/kx/manifest.json") == 1
                        && ledger.len() == 3
                        && ledger.values().all(|s| s.writes.len() == 1),
                    format!(
                        "kick-offs {}; submissions {}; manifest reads {}; ledger {:?}",
                        hfs.manifest_kickoffs().len(),
                        hfs.submissions().len(),
                        prov.reads("/kx/manifest.json"),
                        ledger.iter().map(|(k, s)| (k.clone(), s.writes.len())).collect::<Vec<_>>()
                    ),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("lifecycle.kill.manifest_kickoff_not_taken")
            .caps(&["lifecycle.kill_manifest_lost"])
            .about("SIGKILL while HFS holds a manifest kick-off unread: after twice the kick-off timeout the source lists the load, HFS does not know it, and it ends unreadable as not received, with nothing sent again")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .allow(Allow::UnaccountedInputs)
            .run(|cx| async move {
                let (hie, hfs, prov, _body, answer) = manifest_kill(&cx, "ml", false).await?;
                cx.check("lifecycle.kill_manifest_lost.no_answer", answer.starts_with("no answer"), &answer)?;
                cx.check_eq("lifecycle.kill_manifest_lost.unlisted_in_send_window", listed(&hie, "ml").await?.len(), 0)?;
                cx.clock(&hie).advance(Duration::from_secs(61))?;
                let load = wait_listed_closed(&cx, &hie, "ml").await?;
                cx.check_subset(
                    "lifecycle.kill_manifest_lost.not_received",
                    &load,
                    &json!({"status": "unreadable", "failed": true, "error": NOT_RECEIVED,
                            "manifest": {"kickoff": "not_received", "request_id": "crash-1"}}),
                )?;
                cx.check(
                    "lifecycle.kill_manifest_lost.nothing_sent_again",
                    hfs.manifest_kickoffs().len() == 1
                        && hfs.submissions().is_empty()
                        && prov.reads("/kx/manifest.json") == 0
                        && hfs.ledger_len() == 0
                        && !hfs.status_requests().is_empty(),
                    format!(
                        "kick-offs {}; submissions {}; manifest reads {}; status requests {}",
                        hfs.manifest_kickoffs().len(),
                        hfs.submissions().len(),
                        prov.reads("/kx/manifest.json"),
                        hfs.status_requests().len()
                    ),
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
                // A clean stop releases the lease at once (docs/running.md);
                // lifecycle.lease.clean_stop_releases proves that. Here the
                // takeover is proven past the lapse time, which holds either way.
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

    r.add(
        scn!("lifecycle.lease.clean_stop_releases")
            .caps(&["lifecycle.lease"])
            .about("a clean stop releases the lease at once: the standby takes the source without waiting for it to lapse")
            .multi_instance()
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let a = cx.hie("a").hfs(&hfs).source(rt_source("cs", "runtime_modes")).start().await?;
                wait_holder(&cx, &a, "cs", true).await?;
                let b = cx.hie("b").hfs(&hfs).same_dir_as(&a).start().await?;
                wait_holder(&cx, &b, "cs", false).await?;
                let stop = a.stop().await?;
                cx.check("lifecycle.lease.clean_stop", stop.clean, format!("{stop:?}"))?;
                // Well inside the lease's lifetime: only a release lets b in.
                let taken = wait_holder_within(&cx, &b, "cs", true, Duration::from_secs(10)).await;
                let seen = b.get_json("/api/sources/cs").await?;
                cx.check(
                    "lifecycle.lease.released_on_clean_stop",
                    taken.is_ok(),
                    format!("10 s after a's clean stop, b sees the lease as {}", seen["lease"]),
                )?;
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
    wait_holder_within(cx, hie, source, mine, T).await
}

/// `wait_holder` with its own limit.
async fn wait_holder_within(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    mine: bool,
    limit: Duration,
) -> Result<Value> {
    let h = hie.clone();
    let path = format!("/api/sources/{source}");
    let what = format!(
        "{} to be {} of {source}",
        hie.name(),
        if mine { "the holder" } else { "a standby" }
    );
    cx.wait_until(&what, limit, move || {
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

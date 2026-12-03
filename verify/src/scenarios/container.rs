//! Scenario group: container. The published image as an operator runs it:
//! what it bakes in, the entrypoint, the bind address behind a published
//! port, the writable work directory, a restart, PID 1 and SIGTERM, a key
//! file mounted from outside, and Bulk Data callbacks from the consumer's
//! network. These run only on the `container` profile (`--image <tag>`).

use std::time::Duration;

use anyhow::Context;
#[allow(unused_imports)]
use serde_json::{Value, json};

use crate::harness::lab_folder_source;
use crate::registry::{Profile, Registry};
use crate::scn;
use crate::target::TargetKind;
use crate::target::docker;

const C: &[Profile] = &[Profile::Container];

/// The image tag under test.
fn image(cx: &crate::harness::Ctx) -> anyhow::Result<String> {
    match &cx.env().target.kind {
        TargetKind::Image { tag } => Ok(tag.clone()),
        TargetKind::Binary { .. } => anyhow::bail!("the container profile needs --image"),
    }
}

/// Command lines of the processes running in a container.
async fn processes(id: &str) -> Vec<String> {
    let script = r#"for p in /proc/[0-9]*; do tr '\0' ' ' < "$p/cmdline" 2>/dev/null; echo; done"#;
    docker::exec(id, &["sh", "-c", script])
        .await
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Worker run directories left under the instance's `tmp/`.
fn worker_dirs(hie: &crate::instance::Hie) -> Vec<String> {
    std::fs::read_dir(hie.path("tmp"))
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("hie-worker-"))
                .collect()
        })
        .unwrap_or_default()
}

pub fn register(r: &mut Registry) {
    r.add(
        scn!("container.image.baked")
            .caps(&["container.image"])
            .about("the image bakes the runtime, its pin and python3, and checks its own shipped configuration")
            .profiles(C)
            .run(|cx| async move {
                let img = image(&cx)?;
                let files = docker::docker()
                    .args([
                        "run", "--rm", "--label", "hie-verify=1", "--entrypoint", "sh", &img, "-c",
                        "test -f /hie/hie_runtime/limits.pin && test -f /hie/hie_runtime/limits.py \
                         && test -f /hie/hie_runtime/worker.py && test -f /hie/hie_runtime/hie.py \
                         && test -d /hie/transforms && test -d /hie/sources && echo ok",
                    ])
                    .output()
                    .await?;
                cx.check(
                    "container.image.runtime_baked",
                    files.status.success() && String::from_utf8_lossy(&files.stdout).trim() == "ok",
                    format!("runtime files missing: {}", String::from_utf8_lossy(&files.stderr)),
                )?;
                let py = docker::docker()
                    .args([
                        "run", "--rm", "--label", "hie-verify=1", "--entrypoint", "python3", &img, "-c",
                        "import sys; print(sys.version_info >= (3, 9))",
                    ])
                    .output()
                    .await?;
                cx.check_eq(
                    "container.image.python3",
                    String::from_utf8_lossy(&py.stdout).trim(),
                    "True",
                )?;
                let check = docker::docker()
                    .args(["run", "--rm", "--label", "hie-verify=1", &img, "check"])
                    .output()
                    .await?;
                cx.check(
                    "container.image.check_baked",
                    check.status.success(),
                    format!(
                        "`check` of the baked configuration exited {:?}: {}",
                        check.status.code(),
                        crate::target::strip_ansi(&String::from_utf8_lossy(&check.stderr))
                    ),
                )?;
                let version = docker::run(&["run", "--rm", "--label", "hie-verify=1", &img, "--version"]).await?;
                let hie = cx.hie("hie").start().await?;
                let h = hie.get_json("/health").await?;
                let v = h["version"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "container.image.version",
                    !v.is_empty() && version.contains(&v),
                    format!("--version said {version:?}, /health says {v:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("container.serve.rest")
            .caps(&["container.serve"])
            .about("behind a published port, the container serves its API, runs a transform and delivers to HFS")
            .profiles(C)
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab_folder_source("lab")).start().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("container.serve.health", h["status"].as_str(), Some("ok"))?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                hie.check_now("lab").await?;
                let loads = cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(40)).await?;
                cx.check_eq(
                    "container.serve.delivered",
                    (loads[0]["status"].as_str(), loads[0]["sent"].as_i64()),
                    (Some("done"), Some(3)),
                )?;
                cx.check_eq("container.serve.ledger", hfs.ledger_len(), 3)?;
                cx.check("container.serve.store_written", hie.exists("data/hie.db").await, "no data/hie.db in the work directory")?;
                Ok(())
            }),
    );

    r.add(
        scn!("container.restart.keeps_store")
            .caps(&["container.restart"])
            .about("a restarted container keeps its loads and recognises a file it already took")
            .profiles(C)
            .budget(90)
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
                cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(40))
                    .await?;
                // What reached the server before the restart: nothing more
                // may follow for the same bytes.
                let sent = hfs.batch_entries().len();
                hie.restart().await?;
                let loads = hie.get_json("/api/sources/lab/loads").await?;
                let n = loads["loads"]
                    .as_array()
                    .map(Vec::len)
                    .or_else(|| loads.as_array().map(Vec::len));
                cx.check_eq("container.restart.loads_kept", n, Some(1))?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs-again.csv", &csv)
                    .await?;
                hie.check_now("lab").await?;
                let loads = cx
                    .wait_loads_settled(&hie, "lab", 2, Duration::from_secs(40))
                    .await?;
                let dup = loads.iter().any(|l| !l["duplicate_of"].is_null());
                cx.check(
                    "container.restart.duplicate_known",
                    dup,
                    format!("no load marked duplicate: {loads:?}"),
                )?;
                cx.check_eq(
                    "container.restart.no_resend",
                    (hfs.batch_entries().len(), hfs.ledger_len()),
                    (sent, 3),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("container.stop.sigterm")
            .caps(&["container.lifecycle"])
            .about("as PID 1 the engine stops on SIGTERM within its bound, ending its worker and removing its run directory")
            .profiles(C)
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab_folder_source("lab")).start().await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                hie.check_now("lab").await?;
                cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(40)).await?;
                let id = hie.container_id().await.context("no container")?;
                let procs = processes(&id).await;
                cx.check(
                    "container.stop.pid1_is_hie",
                    procs.first().is_some_and(|p| p.starts_with("hie ") || p.contains("/hie ")),
                    format!("processes: {procs:?}"),
                )?;
                cx.check(
                    "container.stop.worker_seen",
                    procs.iter().any(|p| p.contains("hie_runtime")),
                    format!("no worker process: {procs:?}"),
                )?;
                let rec = hie.stop().await?;
                cx.check_eq("container.stop.exit_zero", rec.code, Some(0))?;
                cx.check(
                    "container.stop.bounded",
                    rec.took < Duration::from_secs(10),
                    format!("stop took {:?}", rec.took),
                )?;
                let left = worker_dirs(&hie);
                cx.check("container.stop.no_worker_dirs", left.is_empty(), format!("left behind: {left:?}"))?;
                Ok(())
            }),
    );

    r.add(
        scn!("container.mounts.key_file")
            .caps(&["container.mounts"])
            .about("a secret key mounted as a file is used across restarts and no key is written next to the store")
            .profiles(C)
            .budget(60)
            .run(|cx| async move {
                let key = cx.secret_key();
                let hie = cx
                    .hie("hie")
                    .file("keys/hie_secret_key", key.clone().into_bytes())
                    .env("HIE_SECRET_KEY_FILE", &format!("{}/keys/hie_secret_key", crate::instance::CONTAINER_WORK))
                    .start()
                    .await?;
                let h = hie.get_json("/health").await?;
                let first = h["secrets"]["key_id"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "container.mounts.key_in_use",
                    h["secrets"]["backend"] == "native" && h["secrets"]["available"] == true && first.len() == 16,
                    format!("secrets: {}", h["secrets"]),
                )?;
                let made = hie
                    .post("/api/secrets", json!({"name": "probe", "kind": "aws",
                        "value": {"access_key_id": "AKIAVERIFYPROBE", "secret_access_key": cx.canary("container-aws")}}))
                    .await?;
                cx.check_eq("container.mounts.secret_stored", made.status, 201)?;
                hie.restart().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("container.mounts.same_key", h["secrets"]["key_id"].as_str(), Some(first.as_str()))?;
                let listed = hie.get_json("/api/secrets").await?;
                cx.check(
                    "container.mounts.secret_readable",
                    listed.to_string().contains("\"probe\""),
                    format!("secrets after restart: {listed}"),
                )?;
                cx.check(
                    "container.mounts.no_auto_key",
                    !hie.exists("data/hie-secrets.key").await,
                    "an automatic key file was written next to the store",
                )?;
                Ok(())
            }),
    );
    r.add(
        scn!("container.bulk.callback")
            .caps(&["container.bulk_callback"])
            .about("a consumer outside the container fetches the manifest and files at the public URL the engine names, and the records settle from its receipts")
            .profiles(C)
            .budget(90)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let source = crate::scenarios::delivery::ndjson_source(
                    "obj",
                    json!({"method": "bulk_submit", "bulk_from": "source_objects"}),
                );
                let hie = cx.hie("hie").hfs(&hfs).source(source).start().await?;
                let body = crate::scenarios::delivery::ndjson(&[
                    json!({"resourceType": "Patient", "id": "c1"}),
                    json!({"resourceType": "Patient", "id": "c2"}),
                ]);
                cx.drop_file(&hie, "obj", "inbox/obj/drop.ndjson", &body).await?;
                hie.check_now("obj").await?;
                let loads = cx.wait_loads_settled(&hie, "obj", 1, Duration::from_secs(60)).await?;
                let subs = hfs.submissions();
                let sub = subs.values().next().cloned().unwrap_or_default();
                let public = hie.url();
                cx.check(
                    "container.bulk.manifest_url_public",
                    sub.manifest_url.as_deref().is_some_and(|u| u.starts_with(&format!("{public}/bulk/"))),
                    format!("manifest URL {:?}, public URL {public}", sub.manifest_url),
                )?;
                cx.check(
                    "container.bulk.consumer_fetched",
                    sub.manifest.is_some()
                        && !sub.fetches.is_empty()
                        && sub.fetches.iter().all(|f| f.status == 200)
                        && sub.fetches.iter().any(|f| f.body.as_ref() == body.as_slice()),
                    format!(
                        "fetches: {:?}",
                        sub.fetches.iter().map(|f| (&f.url, f.status)).collect::<Vec<_>>()
                    ),
                )?;
                cx.check_eq(
                    "container.bulk.settled",
                    (loads[0]["status"].as_str(), loads[0]["sent"].as_i64()),
                    (Some("done"), Some(2)),
                )?;
                Ok(())
            }),
    );
    // scaffold: new scenarios go above this line
}

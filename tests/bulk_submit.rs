//! The $bulk-submit path end to end: a stand-in HFS that behaves as the Data
//! Consumer (fetches the manifest and the file from the engine, answers the status
//! kick-off, publishes receipts), and the engine mapping those receipts back.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};

#[derive(Default)]
struct Submission {
    polls: u32,
    references: Vec<String>,
    errors: Vec<String>,
}

#[derive(Clone, Default)]
struct Consumer {
    base: Arc<Mutex<String>>,
    submissions: Arc<Mutex<HashMap<String, Submission>>>,
    /// Refuses a `submissionId` it already holds with `409`, as HFS does.
    refuse_repeats: bool,
    /// How many kick-offs it refused as repeats.
    refused: Arc<AtomicUsize>,
    /// The bytes of every file it fetched, as they came.
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
}

fn param<'a>(body: &'a Value, name: &str) -> Option<&'a Value> {
    body["parameter"]
        .as_array()?
        .iter()
        .find(|p| p["name"] == name)
}

/// `POST /$bulk-submit`: fetch the manifest and every output file right away.
async fn kickoff(State(c): State<Consumer>, Json(body): Json<Value>) -> impl IntoResponse {
    let id = param(&body, "submissionId")
        .and_then(|p| p["valueString"].as_str())
        .unwrap()
        .to_string();
    if c.refuse_repeats && c.submissions.lock().unwrap().contains_key(&id) {
        c.refused.fetch_add(1, Ordering::SeqCst);
        return (
            StatusCode::CONFLICT,
            Json(
                json!({"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "duplicate",
                "details": {"text": format!("submission {id} already exists")}}]}),
            ),
        );
    }
    let manifest_url = param(&body, "manifestUrl")
        .and_then(|p| p["valueUrl"].as_str())
        .unwrap()
        .to_string();
    let manifest: Value = reqwest::get(&manifest_url)
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut sub = Submission::default();
    for entry in manifest["output"].as_array().unwrap() {
        let response = reqwest::get(entry["url"].as_str().unwrap()).await.unwrap();
        let bytes = response.bytes().await.unwrap();
        c.bodies.lock().unwrap().push(bytes.to_vec());
        let text = String::from_utf8_lossy(&bytes);
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            match serde_json::from_str::<Value>(line) {
                Ok(v) if v["resourceType"].is_string() && v["id"].is_string() => {
                    sub.references.push(format!(
                        "{}/{}",
                        v["resourceType"].as_str().unwrap(),
                        v["id"].as_str().unwrap()
                    ))
                }
                Ok(_) => sub.errors.push("resource has no id".into()),
                Err(e) => sub.errors.push(format!("invalid JSON: {e}")),
            }
        }
    }
    c.submissions.lock().unwrap().insert(id.clone(), sub);
    (
        StatusCode::OK,
        Json(
            json!({"resourceType": "OperationOutcome", "issue": [{"severity": "information", "code": "informational",
            "details": {"text": format!("submission {id} accepted")}}]}),
        ),
    )
}

async fn status_kickoff(State(c): State<Consumer>, Json(body): Json<Value>) -> impl IntoResponse {
    let id = param(&body, "submissionId")
        .and_then(|p| p["valueString"].as_str())
        .unwrap()
        .to_string();
    let base = c.base.lock().unwrap().clone();
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-location",
        format!("{base}/bulk-submit-status/{id}").parse().unwrap(),
    );
    (StatusCode::ACCEPTED, headers)
}

/// The first poll is in progress; the second publishes the receipts.
async fn poll(State(c): State<Consumer>, Path(id): Path<String>) -> impl IntoResponse {
    let base = c.base.lock().unwrap().clone();
    let mut subs = c.submissions.lock().unwrap();
    let sub = subs.get_mut(&id).unwrap();
    sub.polls += 1;
    if sub.polls == 1 {
        return (
            StatusCode::ACCEPTED,
            [("x-progress", "Downloading file 1 of 1")],
            Json(json!({})),
        )
            .into_response();
    }
    let mut outcome = Vec::new();
    if !sub.errors.is_empty() {
        outcome.push(json!({"url": format!("{base}/bulk-submit-file/{id}/error"), "count": sub.errors.len()}));
    }
    Json(json!({
        "submissionId": id,
        "transactionTime": "2026-10-20T00:00:00Z",
        "requiresAccessToken": false,
        "output": [{"type": "Patient", "url": format!("{base}/bulk-submit-file/{id}/output"), "count": sub.references.len()}],
        "outcome": outcome,
        "deleted": [],
        "link": [],
    }))
    .into_response()
}

async fn artifact(
    State(c): State<Consumer>,
    Path((id, part)): Path<(String, String)>,
) -> impl IntoResponse {
    let subs = c.submissions.lock().unwrap();
    let sub = subs.get(&id).unwrap();
    let body: String = match part.as_str() {
        "output" => sub.references.iter().map(|r| json!({"reference": r}).to_string() + "\n").collect(),
        _ => sub
            .errors
            .iter()
            .map(|e| json!({"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "processing", "diagnostics": e}]}).to_string() + "\n")
            .collect(),
    };
    ([(header::CONTENT_TYPE, "application/fhir+ndjson")], body)
}

async fn bind() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (listener, url)
}

fn python() -> Option<String> {
    let candidates = match std::env::var("HIE_TEST_PYTHON") {
        Ok(p) => vec![p],
        Err(_) => vec!["py".into(), "python3".into(), "python".into()],
    };
    candidates.into_iter().find(|p| {
        std::process::Command::new(p)
            .arg("-c")
            .arg("import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// The event log, oldest first, with each detail parsed.
fn events(db: &hie::db::Db) -> Vec<Value> {
    db.query_json(
        "SELECT kind, record_id, error_kind, reason, detail FROM events ORDER BY id",
        [],
    )
    .unwrap()
    .into_iter()
    .map(|mut e| {
        if let Some(Value::String(text)) = e.get("detail") {
            e["detail"] = serde_json::from_str(text).unwrap();
        }
        e
    })
    .collect()
}

/// A line over the longest the engine holds (64 MiB).
fn long_binary() -> String {
    format!(
        "{{\"resourceType\":\"Binary\",\"data\":\"{}\",\"id\":\"long\"}}\n",
        "x".repeat(65 << 20)
    )
}

#[tokio::test]
async fn an_ndjson_drop_goes_through_bulk_submit_and_its_receipts_come_back() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };

    // The stand-in HFS.
    let consumer = Consumer::default();
    let (hfs_listener, hfs_url) = bind().await;
    *consumer.base.lock().unwrap() = hfs_url.clone();
    let hfs = Router::new()
        .route("/$bulk-submit", post(kickoff))
        .route("/$bulk-submit-status", post(status_kickoff))
        .route("/bulk-submit-status/{id}", get(poll))
        .route("/bulk-submit-file/{id}/{part}", get(artifact))
        .with_state(consumer.clone());
    tokio::spawn(async move { axum::serve(hfs_listener, hfs).await.unwrap() });

    // The engine, reachable by the stand-in at its public URL.
    let (hie_listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/fhir_passthrough.py"),
        root.join("transforms/fhir_passthrough.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/exports.yaml"),
        "id: exports\nname: Exports\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.ndjson\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("exports", None).unwrap(); // the test drives the passes itself
    let runner = manager.runner("exports").unwrap();
    let db = state.db.clone();
    let router = hie::api::router(state);
    tokio::spawn(async move { axum::serve(hie_listener, router).await.unwrap() });

    let inbox = root.join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::write(
        inbox.join("export.ndjson"),
        format!(
            "{}{}",
            concat!(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\"}\n",
                "{\"resourceType\":\"Observation\",\"id\":\"o1\",\"subject\":{\"reference\":\"Patient/p1\"}}\n",
                "{\"resourceType\":\"Observation\"}\n",
                "not json\n",
            ),
            long_binary(),
        ),
    )
    .unwrap();

    // Pass 1: the rows are stored, two are predicted to fail, the drop is submitted,
    // HFS fetches the manifest and the file from the engine, and the status URL is known.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("exports").unwrap();
    assert_eq!(
        (counts["submitted"].as_i64(), counts["rejected"].as_i64()),
        (Some(3), Some(2))
    );
    assert!(
        inbox.join("export.ndjson").exists(),
        "the object stays until HFS has read it"
    );
    {
        let subs = consumer.submissions.lock().unwrap();
        let sub = subs.values().next().expect("HFS received the submission");
        assert_eq!(
            sub.references,
            ["Patient/p1", "Observation/o1", "Binary/long"]
        );
        assert_eq!(sub.errors.len(), 2);
    }
    let open = db
        .query_json("SELECT status, status_url FROM submissions", [])
        .unwrap();
    assert_eq!(open[0]["status"], "running");
    assert!(
        open[0]["status_url"]
            .as_str()
            .unwrap()
            .contains("/bulk-submit-status/hie-")
    );

    // Pass 2: HFS is still working.
    runner.tick().await.unwrap();
    assert_eq!(db.feed_counts("exports").unwrap()["submitted"], 3);

    // Pass 3, after the engine's 2 s wait between polls: the receipts are in; the
    // records get their dispositions and the object is archived.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    runner.tick().await.unwrap();
    let counts = db.feed_counts("exports").unwrap();
    assert_eq!(
        (
            counts["sent"].as_i64(),
            counts["rejected"].as_i64(),
            counts["submitted"].as_i64()
        ),
        (Some(3), Some(2), Some(0))
    );
    let sent = db
        .query_json(
            "SELECT response FROM records WHERE status = 'sent' ORDER BY line",
            [],
        )
        .unwrap();
    assert_eq!(sent[0]["response"][0]["reference"], "Patient/p1");
    assert_eq!(sent[0]["response"][0]["via"], "$bulk-submit");
    let rejected = db
        .query_json(
            "SELECT line, error FROM records WHERE status = 'rejected' ORDER BY line",
            [],
        )
        .unwrap();
    assert!(
        rejected[0]["error"]
            .as_str()
            .unwrap()
            .contains("neither id nor identifier")
    );
    assert_eq!(rejected[1]["line"], 4);
    // The long line was settled by its receipt, without being kept.
    assert_eq!(sent[2]["response"][0]["reference"], "Binary/long");
    let held = db
        .query_json("SELECT length(raw) AS n FROM records WHERE line = 5", [])
        .unwrap();
    assert!(held[0]["n"].as_i64().unwrap() < 1000, "{held:?}");
    // No transform ran on these rows: none names a transform code, the rows
    // delivered and the rows the preflight refused alike.
    assert_eq!(
        db.query_json(
            "SELECT COUNT(*) AS n FROM records WHERE transform_sha256 IS NOT NULL",
            []
        )
        .unwrap()[0]["n"],
        0
    );
    assert_eq!(sent.len() + rejected.len(), 5);
    assert!(!inbox.join("export.ndjson").exists());
    assert!(inbox.join("processed").read_dir().unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with("-export.ndjson")
    }));
    assert_eq!(
        db.query_json("SELECT status FROM submissions", []).unwrap()[0]["status"],
        "done"
    );
    assert_eq!(
        db.query_json("SELECT status FROM files", []).unwrap()[0]["status"],
        "done"
    );

    // The submission in the event log: opened over the three records handed over,
    // one delivery per receipt, settled once with its counts. It is named by its
    // run's key, never by its token.
    let log = events(&db);
    let submission: Vec<&Value> = log
        .iter()
        .filter(|e| {
            let kind = e["kind"].as_str().unwrap();
            kind.starts_with("submission.") || kind == "record.delivered"
        })
        .collect();
    let kinds: Vec<&str> = submission
        .iter()
        .map(|e| e["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "submission.opened",
            "record.delivered",
            "record.delivered",
            "record.delivered",
            "submission.settled"
        ]
    );
    assert_eq!(submission[0]["detail"]["records"], 3);
    assert_eq!(
        (
            &submission[4]["detail"]["sent"],
            &submission[4]["detail"]["rejected"],
            &submission[4]["detail"]["failures"]
        ),
        (&json!(3), &json!(0), &json!(0))
    );
    let token = db.query_json("SELECT token FROM submissions", []).unwrap()[0]["token"]
        .as_str()
        .unwrap()
        .to_string();
    let run = submission[0]["detail"]["run"].as_str().unwrap();
    assert_eq!(run.len(), 16);
    assert!(!token.contains(run));
    assert!(submission.iter().all(|e| e["detail"]["run"] == run));
    assert!(!serde_json::to_string(&log).unwrap().contains(&token));
    assert_eq!(log.last().unwrap()["kind"], "load.finished");
}

/// HFS reads each line of a file it is handed as UTF-8 and keeps a
/// byte-order mark in the first line: a marked or UTF-16 drop is read by the
/// engine as it is, handed over as a UTF-8 copy without the mark, and the
/// drop itself is archived at once. The copies go once the receipts are in.
#[tokio::test]
async fn a_marked_or_utf16_drop_is_handed_over_as_plain_utf8() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let consumer = Consumer::default();
    let (hfs_listener, hfs_url) = bind().await;
    *consumer.base.lock().unwrap() = hfs_url.clone();
    let hfs = Router::new()
        .route("/$bulk-submit", post(kickoff))
        .route("/$bulk-submit-status", post(status_kickoff))
        .route("/bulk-submit-status/{id}", get(poll))
        .route("/bulk-submit-file/{id}/{part}", get(artifact))
        .with_state(consumer.clone());
    tokio::spawn(async move { axum::serve(hfs_listener, hfs).await.unwrap() });

    let (hie_listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/fhir_passthrough.py"),
        root.join("transforms/fhir_passthrough.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/exports.yaml"),
        "id: exports\nname: Exports\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.ndjson\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("exports", None).unwrap();
    let runner = manager.runner("exports").unwrap();
    let db = state.db.clone();
    let router = hie::api::router(state);
    tokio::spawn(async move { axum::serve(hie_listener, router).await.unwrap() });

    let inbox = root.join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    let mut marked = b"\xEF\xBB\xBF".to_vec();
    marked.extend_from_slice(
        b"{\"resourceType\":\"Patient\",\"id\":\"m1\"}\r\n{\"resourceType\":\"Patient\",\"id\":\"m2\"}\r\n",
    );
    std::fs::write(inbox.join("marked.ndjson"), &marked).unwrap();
    let mut wide = vec![0xFF, 0xFE];
    for unit in "{\"resourceType\":\"Patient\",\"id\":\"w1\"}\n".encode_utf16() {
        wide.extend_from_slice(&unit.to_le_bytes());
    }
    std::fs::write(inbox.join("wide.ndjson"), &wide).unwrap();

    // Pass 1: both are read, archived at once, and handed over as copies.
    runner.tick().await.unwrap();
    assert_eq!(db.feed_counts("exports").unwrap()["submitted"], 3);
    assert!(!inbox.join("marked.ndjson").exists());
    assert!(!inbox.join("wide.ndjson").exists());
    let archived: Vec<String> = inbox
        .join("processed")
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(archived.iter().any(|n| n.ends_with("-marked.ndjson")));
    assert!(archived.iter().any(|n| n.ends_with("-wide.ndjson")));
    let bodies = consumer.bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 2);
    for body in &bodies {
        let text = std::str::from_utf8(body).expect("handed over as UTF-8");
        assert!(
            text.starts_with('{'),
            "handed over without a mark: {text:?}"
        );
    }
    let mut handed: Vec<&[u8]> = bodies.iter().map(Vec::as_slice).collect();
    handed.sort();
    assert_eq!(
        handed,
        [
            &marked[3..],
            b"{\"resourceType\":\"Patient\",\"id\":\"w1\"}\n".as_slice()
        ]
    );
    {
        let subs = consumer.submissions.lock().unwrap();
        let mut refs: Vec<String> = subs.values().flat_map(|s| s.references.clone()).collect();
        refs.sort();
        assert_eq!(refs, ["Patient/m1", "Patient/m2", "Patient/w1"]);
    }
    let copies = root.join("data/bulk/handover");
    assert_eq!(copies.read_dir().unwrap().count(), 2);

    // The receipts are in: every record is sent, and the copies go.
    runner.tick().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    runner.tick().await.unwrap();
    let counts = db.feed_counts("exports").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["submitted"].as_i64()),
        (Some(3), Some(0))
    );
    assert!(!copies.exists() || copies.read_dir().unwrap().next().is_none());
}

/// A lab CSV through the transform and then `$bulk-submit`: the engine writes the
/// Observations as NDJSON, gives each one an id derived from its identifier, serves
/// the file, and maps the receipts back; the CSV itself is archived at once.
#[tokio::test]
async fn a_csv_is_transformed_and_submitted_in_bulk() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let consumer = Consumer::default();
    let (hfs_listener, hfs_url) = bind().await;
    *consumer.base.lock().unwrap() = hfs_url.clone();
    let hfs = Router::new()
        .route("/$bulk-submit", post(kickoff))
        .route("/$bulk-submit-status", post(status_kickoff))
        .route("/bulk-submit-status/{id}", get(poll))
        .route("/bulk-submit-file/{id}/{part}", get(artifact))
        .with_state(consumer.clone());
    tokio::spawn(async move { axum::serve(hfs_listener, hfs).await.unwrap() });

    let (hie_listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/lab_results.py"),
        root.join("transforms/lab_results.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/labs.yaml"),
        "id: labs\nname: Labs\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.csv\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         transform: transforms/lab_results.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    assert!(
        feeds[0].bulk_transformed(),
        "a CSV with a transform takes the transformed path"
    );
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("labs", None).unwrap();
    let runner = manager.runner("labs").unwrap();
    let db = state.db.clone();
    let bulk_dir = state.bulk_dir.clone();
    let router = hie::api::router(state);
    tokio::spawn(async move { axum::serve(hie_listener, router).await.unwrap() });

    let inbox = root.join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::copy(
        repo().join("examples/data/messy.csv"),
        inbox.join("messy.csv"),
    )
    .unwrap();

    // Pass 1: the transform runs (5 bad rows rejected with their reason), the good
    // row gets a derived id, the engine writes and serves the NDJSON, HFS reads it.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("labs").unwrap();
    assert_eq!(
        (counts["submitted"].as_i64(), counts["rejected"].as_i64()),
        (Some(1), Some(5)),
        "{counts}"
    );
    assert!(
        !inbox.join("messy.csv").exists(),
        "the CSV is archived at once; HFS never reads it"
    );
    let submitted = db
        .query_json(
            "SELECT resources FROM records WHERE status = 'submitted'",
            [],
        )
        .unwrap();
    let id = submitted[0]["resources"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(id.len(), 48, "{id}");
    assert_eq!(
        submitted[0]["resources"][0]["identifier"][0]["system"],
        "urn:helios:hie:lab-results"
    );
    let token = db.query_json("SELECT token FROM submissions", []).unwrap()[0]["token"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(bulk_dir.join(&token).join("1.ndjson").is_file());
    {
        let subs = consumer.submissions.lock().unwrap();
        let sub = subs.values().next().expect("HFS received the submission");
        assert_eq!(sub.references, [format!("Observation/{id}")]);
        assert!(sub.errors.is_empty());
    }

    // Passes 2 and 3: the receipts arrive, the record is sent, the engine's file goes.
    runner.tick().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    runner.tick().await.unwrap();
    let counts = db.feed_counts("labs").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["submitted"].as_i64()),
        (Some(1), Some(0))
    );
    let sent = db
        .query_json("SELECT response FROM records WHERE status = 'sent'", [])
        .unwrap();
    assert_eq!(
        sent[0]["response"][0]["reference"],
        format!("Observation/{id}")
    );
    assert!(
        !bulk_dir.join(&token).exists(),
        "served file removed after the receipts"
    );

    // The same row again, in another file, derives the same id: an update, not a duplicate.
    std::fs::copy(
        repo().join("examples/data/messy.csv"),
        inbox.join("messy-again.csv"),
    )
    .unwrap();
    std::fs::write(
        inbox.join("messy-again.csv"),
        "patient,code,display,value,unit,date\nPatient/3,GLU,,99,mg/dL,2026-10-16\n",
    )
    .unwrap();
    runner.tick().await.unwrap();
    let again = db
        .query_json(
            "SELECT resources FROM records WHERE status = 'submitted'",
            [],
        )
        .unwrap();
    assert_eq!(again[0]["resources"][0]["id"], id);
}

/// A zipped NDJSON export on the source_objects bulk path: the engine unpacks it,
/// stages each entry where HFS can read it (here: served by the engine, since a
/// folder cannot sign URLs), submits them, and removes the staged files once the
/// receipts are in.
#[tokio::test]
async fn a_zipped_export_is_staged_and_submitted() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let consumer = Consumer::default();
    let (hfs_listener, hfs_url) = bind().await;
    *consumer.base.lock().unwrap() = hfs_url.clone();
    let hfs = Router::new()
        .route("/$bulk-submit", post(kickoff))
        .route("/$bulk-submit-status", post(status_kickoff))
        .route("/bulk-submit-status/{id}", get(poll))
        .route("/bulk-submit-file/{id}/{part}", get(artifact))
        .with_state(consumer.clone());
    tokio::spawn(async move { axum::serve(hfs_listener, hfs).await.unwrap() });

    let (hie_listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/fhir_passthrough.py"),
        root.join("transforms/fhir_passthrough.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/exports.yaml"),
        "id: exports\nname: Exports\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.zip\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    assert!(
        !feeds[0].bulk_transformed(),
        "NDJSON with the passthrough takes the source_objects path"
    );
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("exports", None).unwrap();
    let runner = manager.runner("exports").unwrap();
    let db = state.db.clone();
    let bulk_dir = state.bulk_dir.clone();
    let router = hie::api::router(state);
    tokio::spawn(async move { axum::serve(hie_listener, router).await.unwrap() });

    // The zip the way an export tool writes it: a folder, NDJSON per type, a manifest.
    let zip_bytes = {
        use std::io::Write;
        let mut buf = std::io::Cursor::new(Vec::new());
        let mut zip = zip::ZipWriter::new(&mut buf);
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("out/Patient.ndjson", options).unwrap();
        zip.write_all(b"{\"resourceType\":\"Patient\",\"id\":\"p1\"}\n{\"resourceType\":\"Patient\",\"id\":\"p2\"}\n").unwrap();
        zip.start_file("out/Observation.ndjson", options).unwrap();
        zip.write_all(b"{\"resourceType\":\"Observation\",\"id\":\"o1\"}\n{\"resourceType\":\"Observation\"}\n").unwrap();
        zip.start_file("out/manifest.json", options).unwrap();
        zip.write_all(b"{\"output\": []}\n").unwrap();
        // Stored, so the zip is within what it may unpack to.
        let stored = options.compression_method(zip::CompressionMethod::Stored);
        zip.start_file("out/Binary.ndjson", stored).unwrap();
        zip.write_all(long_binary().as_bytes()).unwrap();
        zip.finish().unwrap();
        buf.into_inner()
    };
    let inbox = root.join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::write(inbox.join("export.zip"), zip_bytes).unwrap();

    // Pass 1: unpacked, staged under bulk_dir, submitted; HFS fetched both entries from the engine.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("exports").unwrap();
    assert_eq!(
        (
            counts["files"].as_i64(),
            counts["submitted"].as_i64(),
            counts["rejected"].as_i64()
        ),
        (Some(4), Some(4), Some(1)),
        "{counts}"
    );
    assert!(
        !inbox.join("export.zip").exists(),
        "the zip itself is archived at once"
    );
    let staged: Vec<String> = db
        .query_json(
            "SELECT source_key FROM files WHERE source_key IS NOT NULL AND archived = 0 ORDER BY id",
            [],
        )
        .unwrap()
        .iter()
        .map(|r| r["source_key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(staged.len(), 3, "{staged:?}");
    assert!(
        staged
            .iter()
            .all(|k| k.starts_with(&bulk_dir.to_string_lossy().to_string())
                && std::path::Path::new(k).is_file()),
        "{staged:?}"
    );
    {
        let subs = consumer.submissions.lock().unwrap();
        let sub = subs.values().next().expect("HFS received the submission");
        let mut refs = sub.references.clone();
        refs.sort();
        assert_eq!(
            refs,
            ["Binary/long", "Observation/o1", "Patient/p1", "Patient/p2"]
        );
    }

    // Passes 2 and 3: receipts in, records settled, staged entries removed.
    runner.tick().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    runner.tick().await.unwrap();
    let counts = db.feed_counts("exports").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["submitted"].as_i64()),
        (Some(4), Some(0)),
        "{counts}"
    );
    assert!(
        staged.iter().all(|k| !std::path::Path::new(k).exists()),
        "staged entries removed: {staged:?}"
    );
}

// ---- public buckets and kept files ------------------------------------------

/// The stand-in FHIR server, serving at the returned URL.
async fn consumer() -> (Consumer, String) {
    serve_consumer(Consumer::default()).await
}

async fn serve_consumer(consumer: Consumer) -> (Consumer, String) {
    let (listener, url) = bind().await;
    *consumer.base.lock().unwrap() = url.clone();
    let app = Router::new()
        .route("/$bulk-submit", post(kickoff))
        .route("/$bulk-submit-status", post(status_kickoff))
        .route("/bulk-submit-status/{id}", get(poll))
        .route("/bulk-submit-file/{id}/{part}", get(artifact))
        .with_state(consumer.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (consumer, url)
}

const BUCKET: &str = "open-data";

/// A stand-in for a public S3 bucket, path style: lists its raw keys
/// (ListObjectsV2), answers GET and HEAD, refuses anything else, and records
/// every request as (method, URI as sent, signed).
#[derive(Clone, Default)]
struct Bucket {
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    requests: Arc<Mutex<Vec<(String, String, bool)>>>,
}

impl Bucket {
    fn put(&self, key: &str, body: impl Into<Vec<u8>>) {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_string(), body.into());
    }

    async fn serve(&self) -> String {
        let (listener, url) = bind().await;
        let app = Router::new()
            .fallback(bucket_request)
            .with_state(self.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    fn requests(&self) -> Vec<(String, String, bool)> {
        self.requests.lock().unwrap().clone()
    }
}

async fn bucket_request(
    State(b): State<Bucket>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let signed = headers.contains_key(header::AUTHORIZATION)
        || uri.query().is_some_and(|q| q.contains("X-Amz-Signature"));
    b.requests
        .lock()
        .unwrap()
        .push((method.to_string(), uri.to_string(), signed));
    if method != Method::GET && method != Method::HEAD {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let root = format!("/{BUCKET}");
    if uri.path() == root || uri.path() == format!("{root}/") {
        let query: HashMap<String, String> =
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        if query.get("list-type").map(String::as_str) != Some("2") {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let prefix = query.get("prefix").cloned().unwrap_or_default();
        let mut xml = String::from(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>"#,
        );
        for (key, body) in b.objects.lock().unwrap().iter() {
            if !key.starts_with(&prefix) {
                continue;
            }
            let key = key
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            xml.push_str(&format!(
                "<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"0\"</ETag><Size>{}</Size></Contents>",
                body.len()
            ));
        }
        xml.push_str("</ListBucketResult>");
        return ([(header::CONTENT_TYPE, "application/xml")], xml).into_response();
    }
    let Some(encoded) = uri.path().strip_prefix(&format!("{root}/")) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let key = percent_encoding::percent_decode_str(encoded)
        .decode_utf8()
        .unwrap()
        .into_owned();
    match b.objects.lock().unwrap().get(&key) {
        Some(body) => (
            [
                (header::LAST_MODIFIED, "Thu, 01 Jan 2026 00:00:00 GMT"),
                (header::ETAG, "\"0\""),
            ],
            body.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// A read-only anonymous source over the whole stand-in bucket, on the bulk path.
fn public_source(bucket_url: &str, pattern: &str) -> String {
    format!(
        "id: open\nname: Open data\nsource:\n  type: s3\n  bucket: {BUCKET}\n  endpoint: {bucket_url}\n  region: us-east-1\n  \
         anonymous: true\n  read_only: true\n  archive_prefix: \"\"\n  pattern: \"{pattern}\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n"
    )
}

/// An engine root: `hie.yaml` with its store at `data/hie.db`, the passthrough
/// transform, and one source.
fn write_root(root: &std::path::Path, hfs_url: &str, hie_url: &str, python: &str, source: &str) {
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/fhir_passthrough.py"),
        root.join("transforms/fhir_passthrough.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(root.join("sources/open.yaml"), source).unwrap();
}

struct Engine {
    manager: Arc<hie::manager::SourceManager>,
    runner: Arc<hie::pipeline::FeedRunner>,
    db: Arc<hie::db::Db>,
    url: String,
    /// Requests to the file route (`/bulk/*/files/*`); the manifest route is not counted.
    file_requests: Arc<AtomicUsize>,
}

/// Starts the engine of `config`, its source `open` paused (the test drives the
/// passes), serving on `listener`.
fn start_engine(listener: tokio::net::TcpListener, url: &str, config: &std::path::Path) -> Engine {
    let (config, feeds) = hie::config::load(config).unwrap();
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("open", None).unwrap();
    let runner = manager.runner("open").unwrap();
    let db = state.db.clone();
    let file_requests = Arc::new(AtomicUsize::new(0));
    let counter = file_requests.clone();
    let router = hie::api::router(state).layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let counter = counter.clone();
            async move {
                if request.uri().path().contains("/files/") {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                next.run(request).await
            }
        },
    ));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Engine {
        manager,
        runner,
        db,
        url: url.to_string(),
        file_requests,
    }
}

/// Every output URL of every manifest the engine opened.
fn manifest_urls(db: &hie::db::Db) -> Vec<String> {
    let mut urls: Vec<String> = db
        .query_json("SELECT manifest FROM submissions ORDER BY created_at", [])
        .unwrap()
        .iter()
        .flat_map(|r| {
            let manifest: Value = match &r["manifest"] {
                Value::String(text) => serde_json::from_str(text).unwrap(),
                other => other.clone(),
            };
            manifest["output"]
                .as_array()
                .unwrap()
                .iter()
                .map(|o| o["url"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    urls.sort();
    urls
}

fn file_id(db: &hie::db::Db, name: &str) -> i64 {
    db.query_json(
        "SELECT id FROM files WHERE name = $1",
        hie::db::params![name],
    )
    .unwrap()[0]["id"]
        .as_i64()
        .unwrap()
}

/// `to` relative to the working directory, through `..` where the two part.
fn relative_to_cwd(to: &std::path::Path) -> PathBuf {
    let cwd = std::env::current_dir().unwrap();
    let from: Vec<_> = cwd.components().collect();
    let to: Vec<_> = to.components().collect();
    let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut relative = PathBuf::new();
    for _ in common..from.len() {
        relative.push("..");
    }
    for part in &to[common..] {
        relative.push(part);
    }
    relative
}

fn zip_of(entries: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write;
    let mut buf = std::io::Cursor::new(Vec::new());
    let mut zip = zip::ZipWriter::new(&mut buf);
    for (name, body) in entries {
        zip.start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body).unwrap();
    }
    zip.finish().unwrap();
    buf.into_inner()
}

/// Ticks until the feed has `sent` records sent, across the engine's 2 s wait between polls.
async fn settle_until_sent(
    runner: &hie::pipeline::FeedRunner,
    db: &hie::db::Db,
    feed: &str,
    sent: i64,
) {
    for _ in 0..5 {
        if db.feed_counts(feed).unwrap()["sent"].as_i64() == Some(sent) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2100)).await;
        runner.tick().await.unwrap();
    }
    panic!("not settled: {}", db.feed_counts(feed).unwrap());
}

/// A public bucket read as a whole: the engine lists it by raw keys, reads each
/// object unsigned, and hands the FHIR server each object's public URL, its key
/// encoded once. The engine's own file route is never used.
#[tokio::test]
async fn an_anonymous_bucket_is_handed_over_by_its_public_urls() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let bucket = Bucket::default();
    bucket.put(
        "Patient.ndjson",
        "{\"resourceType\":\"Patient\",\"id\":\"p1\"}\n{\"resourceType\":\"Patient\",\"id\":\"p2\"}\n",
    );
    // A whole bucket with an empty archive value: these folders are read too.
    bucket.put(
        "processed/Observation.ndjson",
        "{\"resourceType\":\"Observation\",\"id\":\"o1\"}\n{\"resourceType\":\"Observation\"}\n",
    );
    bucket.put(
        "_archive/Encounter.ndjson",
        "{\"resourceType\":\"Encounter\",\"id\":\"e1\"}\n",
    );
    bucket.put(
        "a b/Obs+1.ndjson",
        "{\"resourceType\":\"Observation\",\"id\":\"o2\"}\n",
    );
    bucket.put(
        "x/é 50%~y.ndjson",
        "{\"resourceType\":\"Observation\",\"id\":\"o3\"}\n",
    );
    bucket.put("parameters.json", "{}");
    let bucket_url = bucket.serve().await;
    let (consumer, hfs_url) = consumer().await;

    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    write_root(
        dir.path(),
        &hfs_url,
        &hie_url,
        &python,
        &public_source(&bucket_url, "*.ndjson"),
    );
    let engine = start_engine(listener, &hie_url, &dir.path().join("hie.yaml"));

    // The connection test sees every matching object of the bucket.
    let probe = engine
        .manager
        .test(
            &json!({"type": "s3", "bucket": BUCKET, "endpoint": bucket_url, "region": "us-east-1",
            "anonymous": true, "read_only": true, "archive_prefix": "", "pattern": "*.ndjson"}),
        )
        .await
        .unwrap();
    assert!(probe.reachable, "{probe:?}");
    assert_eq!(probe.objects, 5, "{probe:?}");

    engine.runner.tick().await.unwrap();
    let encoded = [
        "Patient.ndjson",
        "_archive/Encounter.ndjson",
        "a%20b/Obs%2B1.ndjson",
        "processed/Observation.ndjson",
        "x/%C3%A9%2050%25~y.ndjson",
    ];
    let mut expected: Vec<String> = encoded
        .iter()
        .map(|k| format!("{bucket_url}/{BUCKET}/{k}"))
        .collect();
    expected.sort();
    assert_eq!(manifest_urls(&engine.db), expected);

    engine.runner.tick().await.unwrap();
    settle_until_sent(&engine.runner, &engine.db, "open", 6).await;
    let counts = engine.db.feed_counts("open").unwrap();
    assert_eq!(
        (
            counts["sent"].as_i64(),
            counts["rejected"].as_i64(),
            counts["submitted"].as_i64()
        ),
        (Some(6), Some(1), Some(0)),
        "{counts}"
    );
    {
        let subs = consumer.submissions.lock().unwrap();
        let mut refs: Vec<String> = subs.values().flat_map(|s| s.references.clone()).collect();
        refs.sort();
        assert_eq!(
            refs,
            [
                "Encounter/e1",
                "Observation/o1",
                "Observation/o2",
                "Observation/o3",
                "Patient/p1",
                "Patient/p2"
            ]
        );
    }

    let requests = bucket.requests();
    assert!(
        requests.iter().all(|(_, _, signed)| !signed),
        "{requests:?}"
    );
    assert!(
        requests.iter().all(|(m, _, _)| m == "GET" || m == "HEAD"),
        "{requests:?}"
    );
    for key in encoded {
        let path = format!("/{BUCKET}/{key}");
        let reads = requests
            .iter()
            .filter(|(m, uri, _)| m == "GET" && *uri == path)
            .count();
        assert!(
            reads >= 2,
            "the engine and the FHIR server each read {path}: {requests:?}"
        );
    }
    assert_eq!(engine.file_requests.load(Ordering::SeqCst), 0);
}

/// The engine serves only files it holds itself: a store object answers 404 at
/// the engine's file route even when a local file has the same path as its key,
/// while an entry the engine unpacked from a zip is served.
#[tokio::test]
async fn the_engine_never_serves_a_store_object_from_its_file_endpoint() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    // The key names a file that exists relative to the engine's working directory.
    assert!(std::path::Path::new("examples/data/labs.csv").is_file());
    let entry = b"{\"resourceType\":\"Patient\",\"id\":\"z1\"}\n";
    let bucket = Bucket::default();
    bucket.put(
        "examples/data/labs.csv",
        "{\"resourceType\":\"Patient\",\"id\":\"s1\"}\n",
    );
    bucket.put("examples/drop.zip", zip_of(&[("Patient.ndjson", entry)]));
    let bucket_url = bucket.serve().await;
    let (_consumer, hfs_url) = consumer().await;

    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    write_root(
        dir.path(),
        &hfs_url,
        &hie_url,
        &python,
        &public_source(&bucket_url, "*"),
    );
    let engine = start_engine(listener, &hie_url, &dir.path().join("hie.yaml"));
    engine.runner.tick().await.unwrap();

    let token = engine
        .db
        .query_json("SELECT token FROM submissions", [])
        .unwrap()[0]["token"]
        .as_str()
        .unwrap()
        .to_string();
    let store_object = file_id(&engine.db, "labs.csv");
    let staged = file_id(&engine.db, "drop.zip!/Patient.ndjson");
    let get = |id: i64| reqwest::get(format!("{}/bulk/{token}/files/{id}", engine.url));
    let refused = get(store_object).await.unwrap();
    assert_eq!(refused.status(), 404);
    let served = get(staged).await.unwrap();
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await.unwrap().as_ref(), entry);
    assert!(
        manifest_urls(&engine.db)
            .contains(&format!("{bucket_url}/{BUCKET}/examples/data/labs.csv"))
    );
}

/// Under a relative bulk directory a store key is still shared from its store,
/// and an entry the engine unpacked is still known as staged and served.
#[tokio::test]
async fn store_keys_and_zip_entries_under_a_relative_bulk_directory() {
    let bucket = Bucket::default();
    bucket.put(
        "data/bulk/Patient.ndjson",
        "{\"resourceType\":\"Patient\",\"id\":\"p1\"}\n",
    );
    bucket.put(
        "drop.zip",
        zip_of(&[(
            "Observation.ndjson",
            b"{\"resourceType\":\"Observation\",\"id\":\"o1\"}\n",
        )]),
    );
    let bucket_url = bucket.serve().await;
    // A FHIR server that is not there: the submissions stay open.
    let closed = {
        let (listener, url) = bind().await;
        drop(listener);
        url
    };
    let feed: hie::config::FeedConfig =
        serde_yaml::from_str(&public_source(&bucket_url, "*")).unwrap();
    let source = hie::source::Source::from_config(&feed).unwrap();
    let staging = tempfile::tempdir().unwrap();
    let relative = relative_to_cwd(staging.path());
    assert!(relative.is_relative());
    let db = Arc::new(hie::db::Db::in_memory().unwrap());
    let runner = hie::pipeline::FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(hie::fhir::FhirClient::new(&closed)),
        Arc::new(hie::alerts::Alerter::new(db.clone(), None)),
        "python3",
        &repo().join("hie_runtime"),
        &closed,
        "http://engine.test",
    )
    .with_bulk_dir(&relative);
    runner.tick().await.unwrap();

    let entry = file_id(&db, "drop.zip!/Observation.ndjson");
    let rows = db
        .query_json(
            "SELECT origin, source_key FROM files WHERE id = $1",
            hie::db::params![entry],
        )
        .unwrap();
    assert_eq!(rows[0]["origin"], "staged");
    assert!(
        rows[0]["source_key"]
            .as_str()
            .unwrap()
            .starts_with(&*relative.to_string_lossy())
    );
    let urls = manifest_urls(&db);
    assert!(
        urls.contains(&format!("{bucket_url}/{BUCKET}/data/bulk/Patient.ndjson")),
        "{urls:?}"
    );
    assert!(
        urls.iter()
            .any(|u| u.starts_with("http://engine.test/bulk/")
                && u.ends_with(&format!("/files/{entry}"))),
        "{urls:?}"
    );
}

/// A signer that fails its second call, as while credentials are refreshed; its
/// URLs point at a stand-in that serves the store's objects.
#[derive(Debug)]
struct FlakySigner {
    base: String,
    calls: AtomicUsize,
}

impl object_store::signer::Signer for FlakySigner {
    fn signed_url<'a, 'b, 'c>(
        &'a self,
        _method: http::Method,
        path: &'b object_store::path::Path,
        _expires_in: Duration,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = object_store::Result<url::Url>> + Send + 'c>,
    >
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let url = format!("{}/objects/{path}", self.base);
        Box::pin(async move {
            if call == 2 {
                return Err(object_store::Error::Generic {
                    store: "test",
                    source: "credentials are being refreshed".into(),
                });
            }
            Ok(url::Url::parse(&url).unwrap())
        })
    }
}

#[derive(Clone)]
struct Served {
    store: Arc<object_store::memory::InMemory>,
    db: Arc<hie::db::Db>,
}

async fn served_object(State(s): State<Served>, Path(key): Path<String>) -> Response {
    use object_store::ObjectStoreExt;
    let path = object_store::path::Path::parse(&key).unwrap();
    match s.store.get(&path).await {
        Ok(found) => found.bytes().await.unwrap().to_vec().into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn served_manifest(State(s): State<Served>, Path(token): Path<String>) -> Response {
    match s.db.submission(&token).unwrap() {
        Some(sub) => Json(sub.manifest).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn object_feed() -> hie::config::FeedConfig {
    serde_yaml::from_str(
        "id: drops\nname: Drops\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: transforms/fhir_passthrough.py\n\
         delivery:\n  method: bulk_submit\n  bulk_from: source_objects\n  initial_backoff_ms: 10\n",
    )
    .unwrap()
}

async fn put_object(store: &object_store::memory::InMemory, key: &str, id: &str) {
    use object_store::ObjectStoreExt;
    store
        .put(
            &object_store::path::Path::parse(key).unwrap(),
            format!("{{\"resourceType\":\"Patient\",\"id\":\"{id}\"}}\n").into(),
        )
        .await
        .unwrap();
}

fn statuses(db: &hie::db::Db, name: &str) -> Vec<String> {
    db.query_json(
        "SELECT r.status FROM records r JOIN files f ON f.id = r.file_id WHERE f.name = $1",
        hie::db::params![name],
    )
    .unwrap()
    .iter()
    .map(|r| r["status"].as_str().unwrap().to_string())
    .collect()
}

/// A URL that cannot be signed yet leaves its file's records pending for the next
/// pass, and the submissions already open are still polled in that pass.
#[tokio::test]
async fn a_signing_failure_is_retried_while_open_submissions_keep_polling() {
    let (consumer, hfs_url) = consumer().await;
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(hie::db::Db::in_memory().unwrap());
    let (listener, served_url) = bind().await;
    let app = Router::new()
        .route("/objects/{*key}", get(served_object))
        .route("/bulk/{token}/manifest.json", get(served_manifest))
        .with_state(Served {
            store: store.clone(),
            db: db.clone(),
        });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let signer = Arc::new(FlakySigner {
        base: served_url.clone(),
        calls: AtomicUsize::new(0),
    });
    let source = hie::source::Source::Object(
        hie::source::ObjectSource::new(store.clone(), "", "processed", "*.ndjson", Duration::ZERO)
            .with_signer(signer.clone()),
    );
    let runner = hie::pipeline::FeedRunner::with_source(
        object_feed(),
        source,
        db.clone(),
        Arc::new(hie::fhir::FhirClient::new(&hfs_url)),
        Arc::new(hie::alerts::Alerter::new(db.clone(), None)),
        "python3",
        &repo().join("hie_runtime"),
        &hfs_url,
        &served_url,
    );

    // Pass 1: A is signed, submitted and kicked off.
    put_object(&store, "a.ndjson", "a").await;
    runner.tick().await.unwrap();
    assert_eq!(consumer.submissions.lock().unwrap().len(), 1);
    let polls = || {
        consumer
            .submissions
            .lock()
            .unwrap()
            .values()
            .map(|s| s.polls)
            .sum::<u32>()
    };
    assert_eq!(polls(), 0);

    // Pass 2: B cannot be signed. The pass goes on: B stays pending, A is polled.
    put_object(&store, "b.ndjson", "b").await;
    runner.tick().await.unwrap();
    assert_eq!(signer.calls.load(Ordering::SeqCst), 2);
    assert_eq!(statuses(&db, "b.ndjson"), ["pending"]);
    assert_eq!(polls(), 1, "the open submission was polled");

    // Pass 3: B is signed and submitted; then both are settled.
    runner.tick().await.unwrap();
    assert_eq!(consumer.submissions.lock().unwrap().len(), 2);
    settle_until_sent(&runner, &db, "drops", 2).await;
    assert_eq!(statuses(&db, "a.ndjson"), ["sent"]);
    assert_eq!(statuses(&db, "b.ndjson"), ["sent"]);
}

/// A runner of `object_feed` over `store`, whose objects are signed to the
/// stand-in at `served_url`, delivering to `hfs_url`.
fn signed_object_runner(
    store: &Arc<object_store::memory::InMemory>,
    db: &Arc<hie::db::Db>,
    hfs_url: &str,
    served_url: &str,
    first_signing_fails: bool,
) -> hie::pipeline::FeedRunner {
    // The signer fails its second call only: start right before it, or past it.
    let signer = Arc::new(FlakySigner {
        base: served_url.to_string(),
        calls: AtomicUsize::new(if first_signing_fails { 1 } else { 2 }),
    });
    let source = hie::source::Source::Object(
        hie::source::ObjectSource::new(store.clone(), "", "processed", "*.ndjson", Duration::ZERO)
            .with_signer(signer),
    );
    hie::pipeline::FeedRunner::with_source(
        object_feed(),
        source,
        db.clone(),
        Arc::new(hie::fhir::FhirClient::new(hfs_url)),
        Arc::new(hie::alerts::Alerter::new(db.clone(), None)),
        "python3",
        &repo().join("hie_runtime"),
        hfs_url,
        served_url,
    )
}

/// The stand-in that serves `store`'s objects and `db`'s manifests, at the
/// returned URL.
async fn serve_objects(
    store: &Arc<object_store::memory::InMemory>,
    db: &Arc<hie::db::Db>,
) -> String {
    let (listener, served_url) = bind().await;
    let app = Router::new()
        .route("/objects/{*key}", get(served_object))
        .route("/bulk/{token}/manifest.json", get(served_manifest))
        .with_state(Served {
            store: store.clone(),
            db: db.clone(),
        });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    served_url
}

fn submission_ids(db: &hie::db::Db) -> Vec<String> {
    db.query_json(
        "SELECT submission_id FROM submissions ORDER BY created_at, token",
        [],
    )
    .unwrap()
    .iter()
    .map(|r| r["submission_id"].as_str().unwrap().to_string())
    .collect()
}

/// A later drop under the name of one already delivered, with new content (a
/// daily `export.ndjson`), is a submission of its own: the FHIR server, which
/// refuses a `submissionId` it already holds, takes it, and its record is sent.
#[tokio::test]
async fn a_new_drop_under_an_earlier_name_is_a_submission_of_its_own() {
    let (consumer, hfs_url) = serve_consumer(Consumer {
        refuse_repeats: true,
        ..Consumer::default()
    })
    .await;
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(hie::db::Db::in_memory().unwrap());
    let served_url = serve_objects(&store, &db).await;
    let runner = signed_object_runner(&store, &db, &hfs_url, &served_url, false);

    put_object(&store, "export.ndjson", "monday").await;
    runner.tick().await.unwrap();
    settle_until_sent(&runner, &db, "drops", 1).await;

    // The next day's export, under the same name.
    put_object(&store, "export.ndjson", "tuesday").await;
    runner.tick().await.unwrap();
    settle_until_sent(&runner, &db, "drops", 2).await;

    assert_eq!(statuses(&db, "export.ndjson"), ["sent", "sent"]);
    let ids = submission_ids(&db);
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert_ne!(ids[0], ids[1]);
    assert_eq!(consumer.refused.load(Ordering::SeqCst), 0);
}

/// The same objects taken again, by an engine on a store that does not know
/// them and took them in another order, get the same `submissionId`: the FHIR
/// server refuses the repeat instead of ingesting it twice.
#[tokio::test]
async fn the_same_objects_taken_again_get_the_same_submission_id() {
    let (consumer, hfs_url) = serve_consumer(Consumer {
        refuse_repeats: true,
        ..Consumer::default()
    })
    .await;

    // The first engine takes `a`, then `b`, and submits both.
    let store = Arc::new(object_store::memory::InMemory::new());
    put_object(&store, "a.ndjson", "a").await;
    put_object(&store, "b.ndjson", "b").await;
    let first = Arc::new(hie::db::Db::in_memory().unwrap());
    let first_url = serve_objects(&store, &first).await;
    signed_object_runner(&store, &first, &hfs_url, &first_url, false)
        .tick()
        .await
        .unwrap();

    // The second takes `b` first, which cannot be signed yet, then `a`, and
    // submits both in one pass.
    let again = Arc::new(object_store::memory::InMemory::new());
    put_object(&again, "b.ndjson", "b").await;
    let second = Arc::new(hie::db::Db::in_memory().unwrap());
    let second_url = serve_objects(&again, &second).await;
    let runner = signed_object_runner(&again, &second, &hfs_url, &second_url, true);
    runner.tick().await.unwrap();
    assert_eq!(statuses(&second, "b.ndjson"), ["pending"]);
    assert!(submission_ids(&second).is_empty());
    put_object(&again, "a.ndjson", "a").await;
    runner.tick().await.unwrap();

    assert_eq!(submission_ids(&first).len(), 1);
    assert_eq!(submission_ids(&first), submission_ids(&second));
    assert_eq!(consumer.submissions.lock().unwrap().len(), 1);
    assert_eq!(consumer.refused.load(Ordering::SeqCst), 1);
}

/// A store object that no configuration can hand over is settled as rejected
/// with its reason, and the pass goes on.
#[tokio::test]
async fn an_unshareable_object_is_rejected_without_stalling() {
    let closed = {
        let (listener, url) = bind().await;
        drop(listener);
        url
    };
    let store = Arc::new(object_store::memory::InMemory::new());
    put_object(&store, "a.ndjson", "a").await;
    let db = Arc::new(hie::db::Db::in_memory().unwrap());
    let runner = hie::pipeline::FeedRunner::with_source(
        object_feed(),
        hie::source::Source::Object(hie::source::ObjectSource::new(
            store,
            "",
            "processed",
            "*.ndjson",
            Duration::ZERO,
        )),
        db.clone(),
        Arc::new(hie::fhir::FhirClient::new(&closed)),
        Arc::new(hie::alerts::Alerter::new(db.clone(), None)),
        "python3",
        &repo().join("hie_runtime"),
        &closed,
        "http://engine.test",
    );
    runner.tick().await.unwrap();
    let rows = db
        .query_json("SELECT status, error FROM records", [])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["status"], "rejected");
    assert!(
        rows[0]["error"]
            .as_str()
            .unwrap()
            .contains("cannot be handed over to the FHIR server"),
        "{rows:?}"
    );
    assert!(
        db.query_json("SELECT token FROM submissions", [])
            .unwrap()
            .is_empty()
    );
}

/// The store an engine opens for `config`, opened the same way (in PostgreSQL test
/// mode the schema follows the spelling of the path). The first handle owns a test
/// schema, so it must live as long as the test.
fn seed_store(config: &std::path::Path) -> hie::db::Db {
    let (config, _) = hie::config::load(config).unwrap();
    hie::db::Db::connect(&config.database.to_string_lossy()).unwrap()
}

/// An upgrade: entries an earlier version unpacked and recorded by a path relative
/// to its working directory, with no origin, are recognised as staged at start-up.
/// One already in an open submission is served and settled; one with rejected
/// records can be retried and is served again. An entry row whose path is outside
/// the bulk directory is never served. Here the engine starts from the same
/// relative configuration path as the earlier version.
#[tokio::test]
async fn entries_staged_by_an_earlier_version_are_served_settled_and_retried() {
    staged_by_an_earlier_version(true).await;
}

/// The same upgrade started from the absolute path of the same configuration, the
/// working directory unchanged: the recorded paths, with their `..`, still point
/// into the bulk directory.
#[tokio::test]
async fn entries_staged_by_an_earlier_version_are_recognised_from_an_absolute_configuration() {
    staged_by_an_earlier_version(false).await;
}

async fn staged_by_an_earlier_version(relative_config: bool) {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let bucket = Bucket::default();
    let bucket_url = bucket.serve().await;
    let (consumer, hfs_url) = consumer().await;
    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_root(
        root,
        &hfs_url,
        &hie_url,
        &python,
        &public_source(&bucket_url, "*.ndjson"),
    );
    // The earlier version ran with a relative configuration path, so what it
    // staged is recorded relative to the working directory.
    let config = if relative_config {
        relative_to_cwd(&root.join("hie.yaml"))
    } else {
        root.join("hie.yaml")
    };
    let staged_dir = root.join("data/bulk/unpacked/7");
    std::fs::create_dir_all(&staged_dir).unwrap();
    let e1_bytes = "{\"resourceType\":\"Patient\",\"id\":\"u1\"}\n{\"resourceType\":\"Patient\",\"id\":\"u2\"}\n";
    let e2_bytes = "{\"resourceType\":\"Observation\",\"id\":\"v1\"}\n";
    std::fs::write(staged_dir.join("1.ndjson"), e1_bytes).unwrap();
    std::fs::write(staged_dir.join("2.ndjson"), e2_bytes).unwrap();
    let e1_key = relative_to_cwd(&staged_dir.join("1.ndjson"));
    let e2_key = relative_to_cwd(&staged_dir.join("2.ndjson"));
    assert!(e1_key.is_relative() && e1_key.is_file());
    assert!(
        e1_key
            .components()
            .any(|c| c == std::path::Component::ParentDir),
        "{e1_key:?}"
    );

    // The store as the earlier version left it: no origin on any row.
    let seed = seed_store(&config);
    let (e1, e2, e3, e1_token, e3_token) = {
        let db = &seed;
        let file = |name: &str, key: &str, body: &str| {
            let id = db
                .insert_file(
                    "open",
                    "open",
                    name,
                    &format!("sha-{name}"),
                    body.len() as u64,
                    "processing",
                    None,
                    Some(key),
                    None,
                )
                .unwrap();
            let rows: Vec<_> = body
                .lines()
                .enumerate()
                .map(|(n, l)| (n as i64 + 1, serde_json::from_str(l).unwrap(), None))
                .collect();
            db.insert_records(id, "open", &rows).unwrap();
            let records: Vec<i64> = db
                .query_json(
                    "SELECT id FROM records WHERE file_id = $1",
                    hie::db::params![id],
                )
                .unwrap()
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect();
            (id, records)
        };
        let open = |token: &str, file_id: i64, records: &[i64], kind: &str| {
            let fresh: Vec<(i64, i64)> = records.iter().map(|id| (*id, 0)).collect();
            db.mark_passthrough(&fresh).unwrap();
            let manifest = json!({"output": [{"type": kind,
                "url": format!("{hie_url}/bulk/{token}/files/{file_id}"), "count": records.len()}]});
            assert!(
                db.create_submission_for_files(
                    token,
                    "open",
                    token,
                    &manifest,
                    &[(file_id, records.len())]
                )
                .unwrap()
            );
        };
        let (e1, e1_records) = file(
            "drop.zip!/Patient.ndjson",
            &e1_key.to_string_lossy(),
            e1_bytes,
        );
        open("hie-earlier-e1", e1, &e1_records, "Patient");
        let (e2, e2_records) = file(
            "drop.zip!/Observation.ndjson",
            &e2_key.to_string_lossy(),
            e2_bytes,
        );
        for r in e2_records {
            db.mark_rejected(r, "server", "HTTP 503", None).unwrap();
        }
        let (e3, e3_records) = file(
            "drop.zip!/Encounter.ndjson",
            "examples/data/labs.csv",
            "{\"resourceType\":\"Encounter\",\"id\":\"w1\"}\n",
        );
        open("hie-earlier-e3", e3, &e3_records, "Encounter");
        (e1, e2, e3, "hie-earlier-e1", "hie-earlier-e3")
    };

    let engine = start_engine(listener, &hie_url, &config);
    let origin = |id: i64| {
        engine
            .db
            .query_json(
                "SELECT origin FROM files WHERE id = $1",
                hie::db::params![id],
            )
            .unwrap()[0]["origin"]
            .clone()
    };
    assert_eq!(
        (origin(e1), origin(e2), origin(e3)),
        (json!("staged"), json!("staged"), json!("store"))
    );

    let get = |token: &str, id: i64| reqwest::get(format!("{hie_url}/bulk/{token}/files/{id}"));
    let served = get(e1_token, e1).await.unwrap();
    assert_eq!(served.status(), 200);
    assert_eq!(served.text().await.unwrap(), e1_bytes);
    assert_eq!(get(e3_token, e3).await.unwrap().status(), 404);

    // The open submissions are kicked off and settled; the staged file goes.
    engine.runner.tick().await.unwrap();
    engine.runner.tick().await.unwrap();
    settle_until_sent(&engine.runner, &engine.db, "open", 2).await;
    assert_eq!(
        statuses(&engine.db, "drop.zip!/Patient.ndjson"),
        ["sent", "sent"]
    );
    assert!(!e1_key.exists(), "the staged entry is removed once settled");
    {
        let subs = consumer.submissions.lock().unwrap();
        let mut refs: Vec<String> = subs.values().flat_map(|s| s.references.clone()).collect();
        refs.sort();
        assert_eq!(refs, ["Patient/u1", "Patient/u2"]);
    }

    // Retry of the rejected entry: handed over by the engine again, and settled.
    let retried: Value = reqwest::Client::new()
        .post(format!("{hie_url}/api/loads/{e2}/retry"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retried["retried"], 1);
    engine.runner.tick().await.unwrap();
    let reopened = format!("/files/{e2}");
    let urls = manifest_urls(&engine.db);
    let url = urls.iter().find(|u| u.ends_with(&reopened)).unwrap();
    assert!(url.starts_with(&format!("{hie_url}/bulk/")), "{urls:?}");
    let token = url
        .trim_start_matches(&format!("{hie_url}/bulk/"))
        .split('/')
        .next()
        .unwrap();
    let served = get(token, e2).await.unwrap();
    assert_eq!(served.status(), 200);
    assert_eq!(served.text().await.unwrap(), e2_bytes);
    engine.runner.tick().await.unwrap();
    settle_until_sent(&engine.runner, &engine.db, "open", 3).await;
    assert_eq!(
        statuses(&engine.db, "drop.zip!/Observation.ndjson"),
        ["sent"]
    );
    drop(engine);
    drop(seed);
}

/// A folder source on the bulk path that hands its own files over.
fn folder_source() -> &'static str {
    "id: open\nname: Open data\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.ndjson\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
     format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n"
}

/// An upgrade from a store without file origins: a folder file an earlier version
/// archived after a load with a rejected record is retried, and the engine serves
/// it from where it was archived.
#[tokio::test]
async fn an_archived_folder_file_from_an_earlier_version_is_served_on_retry() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let (_consumer, hfs_url) = consumer().await;
    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_root(root, &hfs_url, &hie_url, &python, folder_source());
    let body = "{\"resourceType\":\"Patient\",\"id\":\"f1\"}\n";
    let archived = root.join("inbox/processed/1-export.ndjson");
    std::fs::create_dir_all(archived.parent().unwrap()).unwrap();
    std::fs::write(&archived, body).unwrap();

    // The store as the earlier version left it: the file archived, its record
    // rejected, and no origin column at all.
    let config = root.join("hie.yaml");
    let seed = seed_store(&config);
    let file = seed
        .insert_file(
            "open",
            "open",
            "export.ndjson",
            "sha-export",
            body.len() as u64,
            "done",
            None,
            None,
            None,
        )
        .unwrap();
    seed.insert_records(
        file,
        "open",
        &[(1, serde_json::from_str(body).unwrap(), None)],
    )
    .unwrap();
    let record = seed
        .query_json(
            "SELECT id FROM records WHERE file_id = $1",
            hie::db::params![file],
        )
        .unwrap()[0]["id"]
        .as_i64()
        .unwrap();
    seed.mark_rejected(record, "server", "HTTP 503", None)
        .unwrap();
    seed.mark_file_archived(file, &archived.to_string_lossy())
        .unwrap();
    seed.query_json("ALTER TABLE files DROP COLUMN origin", [])
        .unwrap();

    let engine = start_engine(listener, &hie_url, &config);
    let retried: Value = reqwest::Client::new()
        .post(format!("{hie_url}/api/loads/{file}/retry"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retried["retried"], 1);
    engine.runner.tick().await.unwrap();
    let urls = manifest_urls(&engine.db);
    assert_eq!(urls.len(), 1, "{urls:?}");
    assert!(urls[0].starts_with(&format!("{hie_url}/bulk/")), "{urls:?}");
    let served = reqwest::get(&urls[0]).await.unwrap();
    assert_eq!(served.status(), 200);
    assert_eq!(served.text().await.unwrap(), body);
    drop(engine);
    drop(seed);
}

/// A FHIR server that refuses every submission.
async fn refusing_server() -> String {
    async fn refuse() -> impl IntoResponse {
        (
            StatusCode::BAD_REQUEST,
            Json(
                json!({"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "invalid"}]}),
            ),
        )
    }
    let (listener, url) = bind().await;
    let app = Router::new().route("/$bulk-submit", post(refuse));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

/// A source replaced by one of another kind keeps its records. A file taken from
/// a bucket and retried after the replacement cannot be read from its store any
/// more: its records are rejected, and the engine never offers to serve it.
#[tokio::test]
async fn a_store_file_retried_after_its_source_became_a_folder_is_rejected() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let bucket = Bucket::default();
    bucket.put("a.ndjson", "{\"resourceType\":\"Patient\",\"id\":\"a\"}\n");
    let bucket_url = bucket.serve().await;
    let hfs_url = refusing_server().await;
    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    write_root(
        dir.path(),
        &hfs_url,
        &hie_url,
        &python,
        &public_source(&bucket_url, "*.ndjson"),
    );
    let engine = start_engine(listener, &hie_url, &dir.path().join("hie.yaml"));
    // Taken from the bucket, handed over, refused: the record is rejected.
    engine.runner.tick().await.unwrap();
    let file = file_id(&engine.db, "a.ndjson");
    assert_eq!(statuses(&engine.db, "a.ndjson"), ["rejected"]);

    let replaced = reqwest::Client::new()
        .put(format!("{hie_url}/api/sources/open"))
        .json(&json!({"id": "open", "name": "Open data",
            "source": {"type": "folder", "path": "inbox", "pattern": "*.ndjson", "poll_seconds": 60, "min_file_age_ms": 0},
            "format": "ndjson", "transform": "transforms/fhir_passthrough.py",
            "delivery": {"method": "bulk_submit", "initial_backoff_ms": 10}}))
        .send()
        .await
        .unwrap();
    assert!(replaced.status().is_success(), "{}", replaced.status());
    let runner = engine.manager.runner("open").unwrap();
    let retried: Value = reqwest::Client::new()
        .post(format!("{hie_url}/api/loads/{file}/retry"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retried["retried"], 1);
    runner.tick().await.unwrap();

    let rows = engine
        .db
        .query_json("SELECT status, error FROM records", [])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["status"], "rejected");
    assert!(
        rows[0]["error"]
            .as_str()
            .unwrap()
            .contains("cannot be handed over to the FHIR server"),
        "{rows:?}"
    );
    let urls = manifest_urls(&engine.db);
    assert!(urls.iter().all(|u| !u.contains("/files/")), "{urls:?}");
    assert_eq!(urls, [format!("{bucket_url}/{BUCKET}/a.ndjson")]);

    // The record's history: refused with its submission, put back, then
    // rejected as a file that cannot be handed over.
    let log = events(&engine.db);
    let record: Vec<(&str, &str)> = log
        .iter()
        .filter(|e| !e["record_id"].is_null())
        .map(|e| {
            (
                e["kind"].as_str().unwrap(),
                e["error_kind"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        record,
        [
            ("record.rejected", "server"),
            ("record.retried", ""),
            ("record.rejected", "server")
        ]
    );
    let last = log
        .iter()
        .rfind(|e| e["kind"] == "record.rejected")
        .unwrap();
    assert!(
        last["reason"]
            .as_str()
            .unwrap()
            .contains("cannot be handed over to the FHIR server"),
        "{last}"
    );
    assert!(log.iter().any(|e| e["kind"] == "submission.refused"));
    assert!(log.iter().any(|e| e["kind"] == "load.retried"));
}

/// A configuration reached through a symbolic link and `..` (`outer/link/..` where
/// `outer/link -> actual/nested`): a kept folder file is recorded by that path, and
/// the engine serves the file the filesystem resolves it to, the one it took, never
/// a different file that a by-name reading of `link/..` would point at.
#[cfg(unix)]
#[tokio::test]
async fn a_file_recorded_through_a_symlink_and_parent_is_served_as_the_filesystem_resolves_it() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let original = "{\"resourceType\":\"Patient\",\"id\":\"ORIGINAL\"}\n";
    let decoy = "{\"resourceType\":\"Patient\",\"id\":\"DECOY\"}\n";
    let (_consumer, hfs_url) = consumer().await;
    let (listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let actual = dir.path().join("actual");
    let outer = dir.path().join("outer");
    std::fs::create_dir_all(actual.join("nested")).unwrap();
    std::fs::create_dir_all(outer.join("inbox")).unwrap();
    std::os::unix::fs::symlink(actual.join("nested"), outer.join("link")).unwrap();
    write_root(&actual, &hfs_url, &hie_url, &python, folder_source());
    std::fs::create_dir_all(actual.join("inbox")).unwrap();
    std::fs::write(actual.join("inbox/a.ndjson"), original).unwrap();
    std::fs::write(outer.join("inbox/a.ndjson"), decoy).unwrap();

    let engine = start_engine(listener, &hie_url, &outer.join("link/../hie.yaml"));
    engine.runner.tick().await.unwrap();
    let key = engine
        .db
        .query_json("SELECT source_key FROM files WHERE name = 'a.ndjson'", [])
        .unwrap()[0]["source_key"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(key.contains("link/../inbox"), "{key}");
    let urls = manifest_urls(&engine.db);
    assert_eq!(urls.len(), 1, "{urls:?}");
    let served = reqwest::get(&urls[0]).await.unwrap();
    let status = served.status();
    let body = served.text().await.unwrap();
    assert!(!body.contains("DECOY"), "{status}: {body}");
    assert!(status == 404 || body == original, "{status}: {body}");
}

/// A signer whose URLs point at the stand-in that serves the store's objects.
#[derive(Debug)]
struct StoreSigner {
    base: String,
}

impl object_store::signer::Signer for StoreSigner {
    fn signed_url<'a, 'b, 'c>(
        &'a self,
        _method: http::Method,
        path: &'b object_store::path::Path,
        _expires_in: Duration,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = object_store::Result<url::Url>> + Send + 'c>,
    >
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        let url = format!("{}/objects/{path}", self.base);
        Box::pin(async move { Ok(url::Url::parse(&url).unwrap()) })
    }
}

/// With stamping on, the NDJSON a transformed submission writes into a signing
/// store, which the FHIR server fetches from there, carries the source tag.
#[tokio::test]
async fn a_transformed_submission_written_to_the_store_carries_the_source_tag() {
    use object_store::ObjectStoreExt;
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let (consumer, hfs_url) = consumer().await;
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(hie::db::Db::in_memory().unwrap());
    let (listener, served_url) = bind().await;
    let app = Router::new()
        .route("/objects/{*key}", get(served_object))
        .route("/bulk/{token}/manifest.json", get(served_manifest))
        .with_state(Served {
            store: store.clone(),
            db: db.clone(),
        });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let transform = dir.path().join("emit.py");
    std::fs::write(
        &transform,
        "def transform(record, context):\n    return record[\"out\"]\n",
    )
    .unwrap();
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: drops\nname: Drops\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\n\
         delivery:\n  method: bulk_submit\n  bulk_from: transformed\n  initial_backoff_ms: 10\n",
        transform.display()
    ))
    .unwrap();
    let source = hie::source::Source::Object(
        hie::source::ObjectSource::new(store.clone(), "", "processed", "*.ndjson", Duration::ZERO)
            .with_signer(Arc::new(StoreSigner {
                base: served_url.clone(),
            })),
    );
    let runner = hie::pipeline::FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(hie::fhir::FhirClient::new(&hfs_url)),
        Arc::new(hie::alerts::Alerter::new(db.clone(), None)),
        &python,
        &repo().join("hie_runtime"),
        &hfs_url,
        &served_url,
    )
    .with_stamp_source(true);
    store
        .put(
            &object_store::path::Path::parse("a.ndjson").unwrap(),
            "{\"out\": {\"resourceType\": \"Patient\", \"id\": \"p1\", \"meta\": {\"source\": \"urn:s\"}}}\n".into(),
        )
        .await
        .unwrap();
    runner.tick().await.unwrap();

    // Handed over by the store's URL, not served by the engine.
    let urls = manifest_urls(&db);
    assert_eq!(urls.len(), 1);
    assert!(
        urls[0].starts_with(&format!("{served_url}/objects/processed/submissions/")),
        "{urls:?}"
    );
    let key = urls[0]
        .strip_prefix(&format!("{served_url}/objects/"))
        .unwrap();
    let written = store
        .get(&object_store::path::Path::parse(key).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let resource: Value = serde_json::from_slice(&written).unwrap();
    assert_eq!(resource["meta"]["source"], "urn:s");
    assert_eq!(
        resource["meta"]["tag"],
        json!([{"system": "urn:helios:hie:source", "code": "drops"}])
    );
    assert_eq!(consumer.submissions.lock().unwrap().len(), 1);
    settle_until_sent(&runner, &db, "drops", 1).await;
}

/// Receipts for far more resources than one batch are kept in a file, not in
/// memory, and answer the same lookups as a set would: every reference named
/// is found, and one that was never named is not.
#[tokio::test]
async fn many_receipts_are_kept_on_disk_and_looked_up() {
    const N: usize = 12_000;
    let (listener, base) = bind().await;
    let manifest = json!({
        "output": [{"url": format!("{base}/output")}],
        "outcome": [],
    });
    let output: String = (0..N)
        .map(|i| format!("{{\"reference\":\"Observation/o{i}\"}}\n"))
        .collect();
    let app = Router::new()
        .route(
            "/status",
            get(move || async move { Json(manifest.clone()) }),
        )
        .route("/output", get(move || async move { output.clone() }));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let bulk = hie::bulk::BulkSubmitter::new(&base, "http://engine.test");
    let polled = bulk
        .poll_in(&format!("{base}/status"), &dir.path().join("references"))
        .await
        .unwrap();
    let hie::bulk::Poll::Done {
        references, errors, ..
    } = polled
    else {
        panic!("{polled:?}");
    };
    assert_eq!(errors, 0);
    let asked: Vec<String> = (0..N + 5).map(|i| format!("Observation/o{i}")).collect();
    let found = references.contains_many(&asked).unwrap();
    assert_eq!(found.len(), N);
    assert!(found.contains("Observation/o0") && found.contains(&format!("Observation/o{}", N - 1)));
    assert!(!references.contains("Observation/o12000").unwrap());
    drop(references);
    // The file goes with the poll.
    let left = std::fs::read_dir(dir.path().join("references"))
        .unwrap()
        .count();
    assert_eq!(left, 0);
}

/// Upgrading a 0.3.2 SQLite database in place adds `records.resource_ref`,
/// settles open 0.3.2 submissions and pending records that only carry
/// `resources` (with `resource_ref IS NULL`), preflights new passthrough
/// records without duplicating `raw` into `resources`, and returns the same
/// `resources` array from `GET /api/records/{id}` for both.
#[tokio::test]
async fn upgrades_0_3_2_database_in_place_and_handles_old_and_new_passthrough_records() {
    if std::env::var("HIE_TEST_DATABASE_URL").is_ok_and(|v| !v.is_empty()) {
        return; // The 0.3.2 schema fixture below is built directly in SQLite.
    }
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };

    let (consumer, hfs_url) = consumer().await;
    let (hie_listener, hie_url) = bind().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let inbox = root.join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::create_dir_all(root.join("data")).unwrap();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::copy(
        repo().join("transforms/fhir_passthrough.py"),
        root.join("transforms/fhir_passthrough.py"),
    )
    .unwrap();

    let sub_raw = r#"{"resourceType":"Patient","id":"old-sub-1"}"#;
    let pend_raw = r#"{"resourceType":"Observation","id":"old-pend-1"}"#;
    let rec_good_raw = r#"{"resourceType":"Encounter","id":"new-rec-1"}"#;
    let rec_bad_raw = r#"{"resourceType":"Encounter"}"#;
    let sent_raw = r#"{"resourceType":"Patient","id":"old-sent-1"}"#;

    let sub_body = format!("{sub_raw}\n");
    let pend_body = format!("{pend_raw}\n");
    let rec_body = format!("{rec_good_raw}\n{rec_bad_raw}\n");
    let sent_body = format!("{sent_raw}\n");
    let sub_path = inbox.join("submitted.ndjson");
    let pend_path = inbox.join("pending.ndjson");
    let rec_path = inbox.join("received.ndjson");
    std::fs::write(&sub_path, &sub_body).unwrap();
    std::fs::write(&pend_path, &pend_body).unwrap();
    std::fs::write(&rec_path, &rec_body).unwrap();

    // Seed an exact 0.3.2 schema (all 0.3.2 columns, no `records.resource_ref`).
    let db_path = root.join("data/hie.db");
    let old = rusqlite::Connection::open(&db_path).unwrap();
    old.execute_batch(
        "CREATE TABLE files (
           id INTEGER PRIMARY KEY, feed_id TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL,
           size INTEGER NOT NULL, status TEXT NOT NULL, duplicate_of INTEGER, received_at INTEGER NOT NULL,
           finished_at INTEGER, error TEXT, rejected_reported INTEGER NOT NULL DEFAULT 0,
           source_key TEXT, archived INTEGER NOT NULL DEFAULT 0, origin TEXT, source_name TEXT,
           failing_reported INTEGER NOT NULL DEFAULT 0, manifest TEXT, request_id TEXT,
           listed INTEGER NOT NULL DEFAULT 1, receipts_sent INTEGER NOT NULL DEFAULT 0,
           receipts_rejected INTEGER NOT NULL DEFAULT 0, receipt_failures TEXT, listed_at INTEGER
         );
         CREATE TABLE records (
           id INTEGER PRIMARY KEY, file_id INTEGER NOT NULL REFERENCES files(id), feed_id TEXT NOT NULL,
           line INTEGER NOT NULL, raw TEXT NOT NULL, original_raw TEXT, status TEXT NOT NULL,
           resources TEXT, error_kind TEXT, error TEXT, response TEXT,
           attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER NOT NULL DEFAULT 0,
           updated_at INTEGER NOT NULL, submission TEXT, revision INTEGER NOT NULL DEFAULT 0,
           transform_sha256 TEXT, transform_revision INTEGER
         );
         CREATE TABLE submissions (
           token TEXT PRIMARY KEY, feed_id TEXT NOT NULL, submission_id TEXT NOT NULL,
           status TEXT NOT NULL, manifest TEXT NOT NULL, status_url TEXT,
           attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER NOT NULL DEFAULT 0,
           error TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
           failures INTEGER NOT NULL DEFAULT 0, sent INTEGER NOT NULL DEFAULT 0,
           rejected INTEGER NOT NULL DEFAULT 0, stamped INTEGER NOT NULL DEFAULT 0,
           epoch INTEGER NOT NULL DEFAULT 0, load_id INTEGER, progress TEXT
         );",
    )
    .unwrap();
    old.execute(
        "INSERT INTO files (id, feed_id, name, sha256, size, status, received_at, source_key, archived, origin, source_name)
         VALUES (1, 'exports', 'submitted.ndjson', ?1, ?2, 'processing', 1000, ?3, 0, 'local', 'Exports'),
                (2, 'exports', 'pending.ndjson', ?4, ?5, 'processing', 1000, ?6, 0, 'local', 'Exports'),
                (3, 'exports', 'received.ndjson', ?7, ?8, 'processing', 1000, ?9, 0, 'local', 'Exports'),
                (4, 'exports', 'done.ndjson', ?10, ?11, 'done', 1000, NULL, 1, 'local', 'Exports')",
        rusqlite::params![
            hie::reader::sha256_hex(sub_body.as_bytes()),
            sub_body.len() as i64,
            sub_path.to_string_lossy().as_ref(),
            hie::reader::sha256_hex(pend_body.as_bytes()),
            pend_body.len() as i64,
            pend_path.to_string_lossy().as_ref(),
            hie::reader::sha256_hex(rec_body.as_bytes()),
            rec_body.len() as i64,
            rec_path.to_string_lossy().as_ref(),
            hie::reader::sha256_hex(sent_body.as_bytes()),
            sent_body.len() as i64,
        ],
    )
    .unwrap();
    old.execute(
        "INSERT INTO records (id, file_id, feed_id, line, raw, status, resources, response, updated_at, submission)
         VALUES (1, 1, 'exports', 1, ?1, 'submitted', ?2, NULL, 1000, 'tok-032'),
                (2, 2, 'exports', 1, ?3, 'pending', ?4, NULL, 1000, NULL),
                (3, 3, 'exports', 1, ?5, 'received', NULL, NULL, 1000, NULL),
                (4, 3, 'exports', 2, ?6, 'received', NULL, NULL, 1000, NULL),
                (5, 4, 'exports', 1, ?7, 'sent', ?8, ?9, 1000, 'tok-done')",
        rusqlite::params![
            sub_raw,
            format!("[{sub_raw}]"),
            pend_raw,
            format!("[{pend_raw}]"),
            rec_good_raw,
            rec_bad_raw,
            sent_raw,
            format!("[{sent_raw}]"),
            r#"[{"reference":"Patient/old-sent-1","via":"$bulk-submit"}]"#,
        ],
    )
    .unwrap();
    let old_manifest = json!({
        "output": [{
            "type": "Patient",
            "url": format!("{hie_url}/bulk/tok-032/files/1"),
            "count": 1
        }]
    });
    old.execute(
        "INSERT INTO submissions (token, feed_id, submission_id, status, manifest, created_at, updated_at)
         VALUES ('tok-032', 'exports', 'sub-032', 'kickoff', ?1, 1000, 1000)",
        rusqlite::params![old_manifest.to_string()],
    )
    .unwrap();
    let has_resource_ref = |conn: &rusqlite::Connection| -> bool {
        conn.prepare("PRAGMA table_info(records)")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .filter_map(Result::ok)
            .any(|c| c == "resource_ref")
    };
    assert!(
        !has_resource_ref(&old),
        "0.3.2 fixture must start without resource_ref"
    );
    drop(old);

    std::fs::write(
        root.join("hie.yaml"),
        format!(
            "fhir_base_url: {hfs_url}\npublic_url: {hie_url}\ndatabase: data/hie.db\npython: {python}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/exports.yaml"),
        "id: exports\nname: Exports\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.ndjson\"\n  poll_seconds: 60\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n  initial_backoff_ms: 10\n",
    )
    .unwrap();

    // Open twice to confirm in-place upgrade is idempotent.
    {
        let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
        let _ = hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    }
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    manager.pause("exports", None).unwrap();
    let runner = manager.runner("exports").unwrap();
    let db = state.db.clone();
    let router = hie::api::router(state);
    tokio::spawn(async move { axum::serve(hie_listener, router).await.unwrap() });

    {
        let upgraded = rusqlite::Connection::open(&db_path).unwrap();
        assert!(
            has_resource_ref(&upgraded),
            "upgrade must add records.resource_ref in place"
        );
    }

    // Drive the upgraded engine: open 0.3.2 submission settles, 0.3.2 pending
    // submits and settles, and newly preflighted records store resource_ref
    // without duplicating raw into resources.
    settle_until_sent(&runner, &db, "exports", 4).await;

    let rows = db
        .query_json(
            "SELECT id, status, error_kind, resources, resource_ref FROM records ORDER BY id",
            [],
        )
        .unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0]["status"], "sent", "0.3.2 open submission settled");
    assert_eq!(
        rows[1]["status"], "sent",
        "0.3.2 pending record submitted & settled"
    );
    assert_eq!(
        rows[2]["status"], "sent",
        "newly preflighted record submitted & settled"
    );
    assert_eq!(
        rows[2]["resources"],
        Value::Null,
        "new passthrough record must not duplicate raw into records.resources"
    );
    assert_eq!(rows[2]["resource_ref"], "Encounter/new-rec-1");
    assert_eq!(rows[3]["status"], "rejected");
    assert_eq!(rows[3]["error_kind"], "validation");
    assert_eq!(rows[3]["resources"], Value::Null);
    assert_eq!(rows[3]["resource_ref"], Value::Null);
    assert_eq!(rows[4]["status"], "sent");

    // All three in-flight files finished and were archived.
    let file_states = db
        .query_json("SELECT id, status, archived FROM files ORDER BY id", [])
        .unwrap();
    for f in &file_states {
        assert_eq!(f["status"], "done", "{f}");
        assert_eq!(f["archived"], 1, "{f}");
    }

    // HFS received all three newly delivered resources with the right types.
    {
        let subs = consumer.submissions.lock().unwrap();
        let mut refs: Vec<String> = subs.values().flat_map(|s| s.references.clone()).collect();
        refs.sort();
        assert_eq!(
            refs,
            [
                "Encounter/new-rec-1",
                "Observation/old-pend-1",
                "Patient/old-sub-1"
            ]
        );
    }

    // GET /api/records/{id} returns `[raw]` for both 0.3.2 and new passthrough
    // records, and null for validation-rejected rows.
    let get_record = |id: i64| {
        let url = format!("{hie_url}/api/records/{id}");
        async move {
            reqwest::get(&url)
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    assert_eq!(
        get_record(1).await["resources"],
        json!([{"resourceType": "Patient", "id": "old-sub-1"}])
    );
    assert_eq!(
        get_record(2).await["resources"],
        json!([{"resourceType": "Observation", "id": "old-pend-1"}])
    );
    assert_eq!(
        get_record(3).await["resources"],
        json!([{"resourceType": "Encounter", "id": "new-rec-1"}])
    );
    assert_eq!(get_record(4).await["resources"], Value::Null);
    assert_eq!(
        get_record(5).await["resources"],
        json!([{"resourceType": "Patient", "id": "old-sent-1"}])
    );

    // Reprocessing a passthrough record clears resource_ref and returns null
    // resources while `received`, even though `submission` stays set.
    let resp = reqwest::Client::new()
        .post(format!("{hie_url}/api/records/3/reprocess"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let after_reprocess = get_record(3).await;
    assert_eq!(after_reprocess["status"], "received");
    assert_eq!(after_reprocess["resources"], Value::Null);

    // If an older engine bumped `revision` and rejected without clearing
    // `resource_ref`, GET /api/records/{id} must still return `resources: null`.
    db.query_json(
        "UPDATE records SET status = 'rejected', error_kind = 'validation',
                resources = NULL, resource_ref = 'Encounter/stale',
                resource_ref_revision = revision, revision = revision + 1
         WHERE id = 3",
        [],
    )
    .unwrap();
    let after_stale = get_record(3).await;
    assert_eq!(after_stale["status"], "rejected");
    assert_eq!(after_stale["resources"], Value::Null);
}

/// Proves that streaming NDJSON ingest with inline `$bulk-submit` preflight
/// produces byte-identical record statuses, rejection reasons, `resource_ref`s,
/// `raw` JSON, and event streams as the two-step `read_ndjson` + `admit_file` +
/// `preflight_received` path, on both valid/mixed files and unreadable encodings,
/// and for both local folder and object-store (S3) sources.
#[tokio::test]
async fn streaming_inline_preflight_matches_two_step_errors_and_events_byte_for_byte() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };

    let deep_array = format!(
        "{{\"resourceType\":\"Patient\",\"id\":\"deep\",\"a\":{}{}}}\n",
        "[".repeat(130),
        "]".repeat(130)
    );
    let mixed_ndjson = format!(
        concat!(
            "{{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{{\"family\":\"O'Brien\"}}]}}\r\n",
            "\n",
            "  {{\"resourceType\":\"Observation\",\"id\":\"o/1\",\"id\":\"o/2\",\"nested\":{{\"a\":[1,true,null]}}}}  \n",
            "{{\"resourceType\":\"Patient\",\"id\":\"1\",\"id\":null}}\n",
            "{{\"resourceType\":\"Patient\",\"identifier\":[{{\"system\":\"urn:s\",\"value\":\"v\"}}]}}\n",
            "{{\"resourceType\":\"Patient\",\"identifier\":[{{\"system\":\"urn:s\"}}]}}\n",
            "{{\"resourceType\":\"Observation\"}}\n",
            "{{\"id\":\"missing-type\"}}\n",
            "{{\"resourceType\":\"\",\"id\":\"empty-type\"}}\n",
            "{{\"resourceType\":123,\"id\":\"num-type\"}}\n",
            "{{\"resourceType\":\"Patient\",\"id\":\"overflow\",\"v\":1e400}}\n",
            "{{\"resourceType\":\"Patient\",\"id\":\"surrogate\",\"s\":\"\\udc00x\"}}\n",
            "{{\"resourceType\":\"Pat\\u0000ient\",\"id\":\"nul-type\"}}\n",
            "{}",
            "[1,2,3]\n",
            "\"scalar\"\n",
            "   not json at all\n",
            "{{\"resourceType\":\"Patient\",\"id\":\"p2\"}} trailing\n",
            "{{\"resourceType\":\"Patient\",\"id\":\"truncated\"",
        ),
        deep_array
    );
    let cr_at_eof: &[u8] = b"{\"resourceType\":\"Patient\",\"id\":\"cr-ok\"}\nnot json\r";
    let unreadable_no_bom: &[u8] = b"{\"resourceType\":\"Patient\"}\nhello \xC3\x28 world\n";
    let unreadable_utf8_bom: &[u8] = b"\xEF\xBB\xBFhello \xFF world\n";
    let unreadable_utf16_odd: &[u8] = b"\xFF\xFE\x61\x00\x62";

    let snapshot = |db: &hie::db::Db| -> (Vec<Value>, Vec<Value>, Vec<Value>, Vec<Value>) {
        let files = db
            .query_json(
                "SELECT name, size, status, error FROM files ORDER BY id",
                [],
            )
            .unwrap();
        let records = db
            .query_json(
                "SELECT file_id, line, status, error_kind, error, resource_ref, raw,
                        CASE WHEN status = 'rejected' THEN raw END AS rejected_raw_text
                 FROM records ORDER BY id",
                [],
            )
            .unwrap();
        let evs = db
            .query_json(
                "SELECT kind, load_id, record_id, error_kind, reason, detail
                 FROM events ORDER BY id",
                [],
            )
            .unwrap();
        let alerts = db
            .query_json("SELECT kind, message FROM alerts ORDER BY id", [])
            .unwrap();
        (files, records, evs, alerts)
    };

    // --- Reference (old two-step path: read_ndjson + admit_file + preflight_received) ---
    let db_old = Arc::new(hie::db::Db::in_memory().unwrap());
    let old_feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: equiv\nname: Equiv\nsource:\n  type: folder\n  path: unused\n  pattern: \"*.ndjson\"\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n",
    )
    .unwrap();
    let old_alerts = Arc::new(hie::alerts::Alerter::new(db_old.clone(), None));
    let admit_old = |name: &str, bytes: &[u8]| {
        let sha = hie::reader::sha256_hex(bytes);
        let nf = hie::db::NewFile {
            feed: "equiv",
            source_name: "Equiv",
            name,
            sha: &sha,
            size: bytes.len() as u64,
            source_key: Some(name),
            origin: Some("store"),
        };
        match hie::reader::read(hie::config::Format::Ndjson, bytes) {
            Ok(recs) => {
                let rows: Vec<_> = recs
                    .into_iter()
                    .map(|r| (r.line, r.raw, r.parse_error))
                    .collect();
                db_old.admit_file(&nf, Ok(&rows), None).unwrap();
            }
            Err(e) => {
                db_old
                    .admit_file(&nf, Err(&format!("{e:#}")), None)
                    .unwrap();
                old_alerts
                    .raise(
                        Some("equiv"),
                        "unreadable_file",
                        &format!("Equiv: cannot read {name}: {e:#}"),
                    )
                    .unwrap();
            }
        }
    };
    admit_old("a_mixed.ndjson", mixed_ndjson.as_bytes());
    // Run exact two-step preflight_received on a_mixed.ndjson so its events
    // precede the unreadable files admitted next.
    loop {
        let items = db_old.received_for_preflight("equiv", 100).unwrap();
        if items.is_empty() {
            break;
        }
        let mut good = Vec::new();
        for (id, rev, raw_json) in items {
            let raw: Value = serde_json::from_str(&raw_json).unwrap();
            match hie::transform::check_resource(&raw) {
                Ok(key @ hie::fhir::DeliveryKey::Id { .. }) => {
                    good.push((id, rev, hie::fhir::request_url(&key)));
                }
                Ok(hie::fhir::DeliveryKey::Identifier { resource_type, .. }) => {
                    db_old
                        .reject_record(
                            id,
                            rev,
                            "received",
                            "validation",
                            &format!(
                                "{resource_type} has no id; $bulk-submit stores resources by id"
                            ),
                            None,
                        )
                        .unwrap();
                }
                Err(msg) => {
                    db_old
                        .reject_record(id, rev, "received", "validation", &msg, None)
                        .unwrap();
                }
            }
        }
        db_old.mark_passthrough_with_refs(&good).unwrap();
    }
    admit_old("b_bad_utf8.ndjson", unreadable_no_bom);
    admit_old("c_bad_bom.ndjson", unreadable_utf8_bom);
    admit_old("d_bad_utf16.ndjson", unreadable_utf16_odd);
    admit_old("e_cr_eof.ndjson", cr_at_eof);
    loop {
        let items = db_old.received_for_preflight("equiv", 100).unwrap();
        if items.is_empty() {
            break;
        }
        let mut good = Vec::new();
        for (id, rev, raw_json) in items {
            let raw: Value = serde_json::from_str(&raw_json).unwrap();
            match hie::transform::check_resource(&raw) {
                Ok(key @ hie::fhir::DeliveryKey::Id { .. }) => {
                    good.push((id, rev, hie::fhir::request_url(&key)));
                }
                Ok(hie::fhir::DeliveryKey::Identifier { resource_type, .. }) => {
                    db_old
                        .reject_record(
                            id,
                            rev,
                            "received",
                            "validation",
                            &format!(
                                "{resource_type} has no id; $bulk-submit stores resources by id"
                            ),
                            None,
                        )
                        .unwrap();
                }
                Err(msg) => {
                    db_old
                        .reject_record(id, rev, "received", "validation", &msg, None)
                        .unwrap();
                }
            }
        }
        db_old.mark_passthrough_with_refs(&good).unwrap();
    }
    let _ = old_feed;
    let expected = snapshot(&db_old);

    // --- New Stage C streaming inline-preflight path over ObjectSource (S3) ---
    use object_store::ObjectStoreExt as _;
    #[derive(Debug)]
    struct TransientFailSigner;
    impl object_store::signer::Signer for TransientFailSigner {
        fn signed_url<'a, 'b, 'c>(
            &'a self,
            _method: http::Method,
            _path: &'b object_store::path::Path,
            _expires_in: Duration,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = object_store::Result<url::Url>> + Send + 'c>,
        >
        where
            'a: 'c,
            'b: 'c,
        {
            Box::pin(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "simulated transient signing outage".into(),
                })
            })
        }
    }
    let store = Arc::new(object_store::memory::InMemory::new());
    for (name, bytes) in [
        ("a_mixed.ndjson", mixed_ndjson.as_bytes()),
        ("b_bad_utf8.ndjson", unreadable_no_bom),
        ("c_bad_bom.ndjson", unreadable_utf8_bom),
        ("d_bad_utf16.ndjson", unreadable_utf16_odd),
        ("e_cr_eof.ndjson", cr_at_eof),
    ] {
        store
            .put(
                &object_store::path::Path::parse(name).unwrap(),
                bytes.to_vec().into(),
            )
            .await
            .unwrap();
    }
    let db_s3 = Arc::new(hie::db::Db::in_memory().unwrap());
    let dir_s3 = tempfile::tempdir().unwrap();
    let s3_feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: equiv\nname: Equiv\nsource:\n  type: s3\n  bucket: unused\n  read_only: true\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n",
    )
    .unwrap();
    let s3_source = hie::source::Source::Object(
        hie::source::ObjectSource::new(store, "", "", "*.ndjson", Duration::ZERO)
            .read_only(true)
            .with_signer(Arc::new(TransientFailSigner)),
    );
    let s3_runner = hie::pipeline::FeedRunner::with_source(
        s3_feed,
        s3_source,
        db_s3.clone(),
        Arc::new(hie::fhir::FhirClient::new("http://127.0.0.1:9")),
        Arc::new(hie::alerts::Alerter::new(db_s3.clone(), None)),
        &python,
        &repo().join("hie_runtime"),
        "http://127.0.0.1:9",
        "http://127.0.0.1:9",
    )
    .with_bulk_dir(&dir_s3.path().join("bulk"));
    s3_runner.tick().await.unwrap();
    let got_s3 = snapshot(&db_s3);
    assert_eq!(got_s3.0, expected.0, "S3 files mismatch");
    assert_eq!(got_s3.1, expected.1, "S3 records mismatch");
    assert_eq!(got_s3.2, expected.2, "S3 events mismatch");
    assert_eq!(got_s3.3, expected.3, "S3 alerts mismatch");

    // --- New Stage C streaming inline-preflight path over FolderSource ---
    // Here submit_pending opens a submission for the two valid rows; verify
    // that every file, rejected record, resource_ref, raw JSON, alert, and
    // pre-submission event matches byte-for-byte.
    let db_dir = Arc::new(hie::db::Db::in_memory().unwrap());
    let dir_local = tempfile::tempdir().unwrap();
    let inbox = dir_local.path().join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::write(inbox.join("a_mixed.ndjson"), mixed_ndjson.as_bytes()).unwrap();
    std::fs::write(inbox.join("b_bad_utf8.ndjson"), unreadable_no_bom).unwrap();
    std::fs::write(inbox.join("c_bad_bom.ndjson"), unreadable_utf8_bom).unwrap();
    std::fs::write(inbox.join("d_bad_utf16.ndjson"), unreadable_utf16_odd).unwrap();
    std::fs::write(inbox.join("e_cr_eof.ndjson"), cr_at_eof).unwrap();
    let local_feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: equiv\nname: Equiv\nsource:\n  type: folder\n  path: {}\n  pattern: \"*.ndjson\"\n  min_file_age_ms: 0\n\
         format: ndjson\ntransform: transforms/fhir_passthrough.py\ndelivery:\n  method: bulk_submit\n",
        inbox.display()
    ))
    .unwrap();
    let local_source = hie::source::Source::from_config(&local_feed).unwrap();
    let local_runner = hie::pipeline::FeedRunner::with_source(
        local_feed,
        local_source,
        db_dir.clone(),
        Arc::new(hie::fhir::FhirClient::new("http://127.0.0.1:9")),
        Arc::new(hie::alerts::Alerter::new(db_dir.clone(), None)),
        &python,
        &repo().join("hie_runtime"),
        "http://127.0.0.1:9",
        "http://127.0.0.1:9",
    )
    .with_bulk_dir(&dir_local.path().join("bulk"));
    local_runner.tick().await.unwrap();
    let got_local = snapshot(&db_dir);
    assert_eq!(got_local.0, expected.0, "Folder files mismatch");
    let normalized_local_records: Vec<Value> = got_local
        .1
        .into_iter()
        .map(|mut r| {
            if r["status"] == "submitted" {
                r["status"] = json!("pending");
            }
            r
        })
        .collect();
    assert_eq!(
        normalized_local_records, expected.1,
        "Folder records mismatch"
    );
    let pre_sub_events: Vec<Value> = got_local
        .2
        .into_iter()
        .filter(|e| !e["kind"].as_str().unwrap_or("").starts_with("submission."))
        .collect();
    assert_eq!(pre_sub_events, expected.2, "Folder events mismatch");
    assert_eq!(got_local.3, expected.3, "Folder alerts mismatch");
}

/// Streaming receipt poll handles HTTP chunked responses that split JSON lines
/// and multi-byte UTF-8 sequences across chunk boundaries.
#[tokio::test]
async fn streaming_receipt_poll_handles_fragmented_http_chunks() {
    let (listener, base) = bind().await;
    let base_for_status = base.clone();
    let status_handler = move || {
        let base = base_for_status.clone();
        async move {
            Json(json!({
                "submissionId": "sub-stream",
                "transactionTime": "2026-12-08T00:00:00Z",
                "requiresAccessToken": false,
                "output": [{"type": "Patient", "url": format!("{base}/out"), "count": 2}],
                "outcome": [{"url": format!("{base}/err"), "count": 1}],
                "deleted": [],
                "link": []
            }))
        }
    };
    let out_handler = || async {
        let payload = b"\xEF\xBB\xBF{\"reference\":\"Patient/p-1\",\"extra\":{\"a\":[1,2]}}\r\n{\"reference\":\"Observation/obs-\xC3\xA9\"}";
        let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
            payload.chunks(3).map(|c| Ok(c.to_vec())).collect();
        (
            [(header::CONTENT_TYPE, "application/fhir+ndjson")],
            axum::body::Body::from_stream(futures::stream::iter(chunks)),
        )
    };
    let err_handler = || async {
        let payload = br#"{"resourceType":"OperationOutcome","issue":[{"severity":"error","code":"processing","diagnostics":"bad id"}]}"#;
        let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
            payload.chunks(5).map(|c| Ok(c.to_vec())).collect();
        (
            [(header::CONTENT_TYPE, "application/fhir+ndjson")],
            axum::body::Body::from_stream(futures::stream::iter(chunks)),
        )
    };
    let app = Router::new()
        .route("/status", get(status_handler))
        .route("/out", get(out_handler))
        .route("/err", get(err_handler));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let bulk = hie::bulk::BulkSubmitter::new(&base, "http://hie");
    match bulk.poll(&format!("{base}/status")).await.unwrap() {
        hie::bulk::Poll::Done {
            references,
            errors,
            first_error,
        } => {
            assert!(references.contains("Patient/p-1").unwrap());
            assert!(references.contains("Observation/obs-\u{00E9}").unwrap());
            assert_eq!((errors, first_error.as_deref()), (1, Some("bad id")));
        }
        hie::bulk::Poll::InProgress => panic!("expected Done"),
    }
}

/// A local folder file mutated in-place between its pass-1 hash and pass-2
/// streaming admission fails the hash check and rolls back the transaction
/// cleanly instead of committing records under a stale SHA-256.
#[test]
fn folder_stream_rolls_back_when_file_changes_between_hash_and_admit() {
    use std::io::{BufReader, Read as _};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drop.ndjson");
    let v1 = b"\xEF\xBB\xBF{\"resourceType\":\"Patient\",\"id\":\"v1\"}\n";
    let v2 = b"\xEF\xBB\xBF{\"resourceType\":\"Patient\",\"id\":\"v2\"}\n";
    std::fs::write(&path, v1).unwrap();
    let sha_v1 = hie::reader::sha256_hex(v1);
    let size_v1 = v1.len() as u64;

    // Open handle before mutation, then overwrite the file in place (same size,
    // different content) so pass-2 sees different bytes than pass-1 hashed.
    let f = std::fs::File::open(&path).unwrap();
    std::fs::write(&path, v2).unwrap();

    let db = hie::db::Db::in_memory().unwrap();
    let nf = hie::db::NewFile {
        feed: "local",
        source_name: "Local",
        name: "drop.ndjson",
        sha: &sha_v1,
        size: size_v1,
        source_key: Some(&path.to_string_lossy()),
        origin: Some("local"),
    };
    let err = db
        .admit_file_passthrough_stream(&nf, None, |emit| {
            let mut hashing = hie::reader::HashingReader::new(f);
            let mut bom = [0u8; 3];
            hashing.read_exact(&mut bom)?;
            assert_eq!(bom, [0xEF, 0xBB, 0xBF]);
            let mut buffered = BufReader::new(hashing);
            let count = hie::reader::stream_passthrough_ndjson(&mut buffered, emit)?;
            let (pass2_sha, pass2_size) = buffered.into_inner().finish();
            if pass2_size != size_v1 || pass2_sha != sha_v1 {
                anyhow::bail!("file changed while reading: drop.ndjson");
            }
            Ok(count)
        })
        .unwrap_err();
    assert!(
        err.to_string().contains("file changed while reading"),
        "{err:#}"
    );
    assert!(
        db.query_json("SELECT id FROM files", [])
            .unwrap()
            .is_empty(),
        "transaction must roll back files row on hash mismatch"
    );
    assert!(
        db.query_json("SELECT id FROM records", [])
            .unwrap()
            .is_empty(),
        "transaction must roll back records rows on hash mismatch"
    );
}

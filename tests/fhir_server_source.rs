//! Pulling from another FHIR server: pages followed, a cursor per resource type
//! that moves only once the records are stored, nothing pulled twice, a bearer
//! token on every call, the connection test's evidence, and a server's error
//! that repeats the token kept out of the log and the test answer.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::Source;
use serde_json::{Value, json};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

/// The remote server: resources with a `meta.lastUpdated`, searchable by
/// `_lastUpdated=gt`, sorted, paged with a `page` parameter.
#[derive(Default)]
struct Remote {
    base: String,
    resources: Vec<Value>,
    requests: Vec<String>,
}

type Shared = Arc<Mutex<Remote>>;

fn authorized(headers: &HeaderMap) -> bool {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "Bearer remote-token")
}

async fn metadata(headers: HeaderMap) -> (StatusCode, Json<Value>) {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({})));
    }
    (
        StatusCode::OK,
        Json(json!({"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1"})),
    )
}

async fn search(
    State(s): State<Shared>,
    Path(resource_type): Path<String>,
    Query(q): Query<std::collections::HashMap<String, String>>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if !authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({})));
    }
    let mut s = s.lock().unwrap();
    s.requests.push(format!("{resource_type}?{:?}", {
        let mut keys: Vec<_> = q.iter().map(|(k, v)| format!("{k}={v}")).collect();
        keys.sort();
        keys
    }));
    let after = q
        .get("_lastUpdated")
        .and_then(|v| v.strip_prefix("gt"))
        .map(str::to_string);
    let count: usize = q.get("_count").and_then(|c| c.parse().ok()).unwrap_or(10);
    let page: usize = q.get("page").and_then(|p| p.parse().ok()).unwrap_or(0);
    let descending = q.get("_sort").is_some_and(|v| v == "-_lastUpdated");
    let mut matching: Vec<Value> = s
        .resources
        .iter()
        .filter(|r| r["resourceType"] == resource_type.as_str())
        .filter(|r| {
            after
                .as_ref()
                .is_none_or(|a| r["meta"]["lastUpdated"].as_str().unwrap() > a.as_str())
        })
        .cloned()
        .collect();
    matching.sort_by(|a, b| {
        a["meta"]["lastUpdated"]
            .as_str()
            .cmp(&b["meta"]["lastUpdated"].as_str())
    });
    if descending {
        matching.reverse();
    }
    let total = matching.len();
    let slice: Vec<Value> = matching
        .iter()
        .skip(page * count)
        .take(count)
        .map(|r| json!({"resource": r}))
        .collect();
    let mut links = vec![];
    if (page + 1) * count < total {
        let mut next = q.clone();
        next.insert("page".into(), (page + 1).to_string());
        let query: Vec<String> = next.iter().map(|(k, v)| format!("{k}={v}")).collect();
        links.push(json!({"relation": "next", "url": format!("{}/{resource_type}?{}", s.base, query.join("&"))}));
    }
    (
        StatusCode::OK,
        Json(
            json!({"resourceType": "Bundle", "type": "searchset", "total": total, "entry": slice, "link": links}),
        ),
    )
}

type Urls = Arc<Mutex<Vec<String>>>;

async fn batch(State(urls): State<Urls>, Json(bundle): Json<Value>) -> Json<Value> {
    let mut entries = Vec::new();
    for e in bundle["entry"].as_array().unwrap() {
        urls.lock()
            .unwrap()
            .push(e["request"]["url"].as_str().unwrap().to_string());
        entries.push(json!({"response": {"status": "201 Created"}}));
    }
    Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries}))
}

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

fn python() -> Option<&'static str> {
    ["py", "python3", "python"].into_iter().find(|p| {
        std::process::Command::new(p)
            .arg("-c")
            .arg("import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

fn resource(resource_type: &str, id: &str, at: &str) -> Value {
    json!({"resourceType": resource_type, "id": id, "meta": {"lastUpdated": at}})
}

/// Everything the process logs.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The process's log, through the production filter asked for everything at
/// `trace`, installed once.
fn logged() -> String {
    static LOGS: OnceLock<Captured> = OnceLock::new();
    let logs = LOGS.get_or_init(|| {
        let captured = Captured::default();
        let writer = captured.clone();
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(move || writer.clone())
                    .with_filter(hie::log_filter(Some("trace"))),
            )
            .init();
        captured
    });
    String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned()
}

/// The token the stand-in identity provider hands out, and the client secret
/// it is asked with: `+`, `/` and `=` change when percent-encoded, `"` and `\`
/// when escaped in JSON.
const ECHO_TOKEN: &str = r#"CANARY-ACCESS-TOKEN+/="\"#;
const ECHO_SECRET: &str = r#"CANARY-CLIENT-SECRET+/="\"#;

/// Every form of `secret` a server could repeat: as sent, escaped in JSON, and
/// percent-encoded with upper and lower case hex digits.
fn forms(secret: &str) -> Vec<String> {
    let encoded = |hex: fn(u8) -> String| -> String {
        secret
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                _ => hex(b),
            })
            .collect()
    };
    let json = serde_json::to_string(secret).unwrap();
    vec![
        secret.to_string(),
        json[1..json.len() - 1].to_string(),
        encoded(|b| format!("%{b:02X}")),
        encoded(|b| format!("%{b:02x}")),
    ]
}

fn assert_withheld(text: &str, what: &str) {
    for secret in [ECHO_TOKEN, ECHO_SECRET, "CANARY"] {
        for form in forms(secret) {
            assert!(!text.contains(&form), "{what} carries {form:?}: {text}");
        }
    }
}

/// A server that refuses every call and repeats in its answer the token it was
/// sent and the client secret: in an `OperationOutcome` (as sent, escaped in
/// JSON, percent-encoded, past the 300th character, and as an issue's code) or,
/// with `plain`, as text.
async fn echoing(State(plain): State<Arc<Mutex<bool>>>, headers: HeaderMap) -> Response {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_string();
    if *plain.lock().unwrap() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "upstream rejected Authorization: Bearer {token} (client secret {ECHO_SECRET})"
            ),
        )
            .into_response();
    }
    let encoded = forms(&token).swap_remove(3);
    let outcome = json!({
        "resourceType": "OperationOutcome",
        "text": {"status": "generated", "div": format!("<div>token={encoded}</div>")},
        "issue": [
            {"severity": "error", "code": "login",
             "diagnostics": format!("token \"{token}\" is not valid; client secret {ECHO_SECRET}")},
            {"severity": "error", "code": "security",
             "details": {"text": format!("{}{token}", "x".repeat(400))}},
            {"severity": token.clone(), "code": token.clone()},
        ]
    });
    (
        StatusCode::UNAUTHORIZED,
        [("content-type", "application/fhir+json")],
        outcome.to_string(),
    )
        .into_response()
}

async fn token_endpoint() -> Json<Value> {
    Json(json!({"access_token": ECHO_TOKEN, "token_type": "Bearer", "expires_in": 300}))
}

#[tokio::test]
async fn a_server_that_repeats_the_token_keeps_it_out_of_the_log_and_the_test_answer() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    logged();
    let plain = Arc::new(Mutex::new(false));
    let remote = serve(
        Router::new()
            .route("/token", post(token_endpoint))
            .route("/metadata", get(echoing))
            .route("/{resource_type}", get(echoing))
            .with_state(plain.clone()),
    )
    .await;
    unsafe {
        std::env::set_var("HIE_TEST_ECHO_SECRET", ECHO_SECRET);
        std::env::set_var("HIE_TEST_ECHO_TOKEN", ECHO_TOKEN);
    }

    // The connection test through the API, with a client-credentials grant:
    // unreachable, with the server's issue codes and nothing it repeated.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("hie.yaml"),
        format!("fhir_base_url: {remote}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&dir.path().join("hie.yaml")).unwrap();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (_manager, state) =
        hie::build(&config, feeds, &repo.join("hie_runtime"), None, None).unwrap();
    let api = serve(hie::api::router(state)).await;
    let answer = reqwest::Client::new()
        .post(format!("{api}/api/sources/test"))
        .json(
            &json!({"source": {"type": "fhir_server", "url": remote, "types": ["Patient"],
            "auth": {"method": "client_credentials", "token_url": format!("{remote}/token"),
                     "client_id": "hie", "client_secret_env": "HIE_TEST_ECHO_SECRET"}}}),
        )
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_withheld(&answer, "the test answer");
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["reachable"], false, "{answer}");
    let reason = answer["newest_at"].as_str().unwrap();
    assert!(
        reason.ends_with("/metadata answered 401 Unauthorized: error login; error security"),
        "{reason}"
    );

    // A pass with a fixed bearer token: the failed scan is logged with the
    // status, and nothing the server repeated, whatever its body.
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: echoing\nname: Echoing\nsource:\n  type: fhir_server\n  url: {remote}\n  types: [Patient]\n  auth:\n    method: bearer\n    token_env: HIE_TEST_ECHO_TOKEN\ntransform: transforms/fhir_passthrough.py\n"
    ))
    .unwrap();
    feed.resolve(&repo).unwrap();
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = FeedRunner::with_source(
        feed.clone(),
        Source::from_config(&feed).unwrap().with_db(db.clone()),
        db.clone(),
        Arc::new(FhirClient::new(&remote)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &remote,
        "http://127.0.0.1:0",
    );
    runner.tick().await.unwrap();
    *plain.lock().unwrap() = true;
    runner.tick().await.unwrap();
    let log = logged();
    assert_withheld(&log, "the log");
    assert!(
        log.contains("answered 401 Unauthorized: error login; error security"),
        "{log}"
    );
    assert!(
        log.contains("answered 500 Internal Server Error: a body of "),
        "{log}"
    );
}

#[tokio::test]
async fn a_fhir_server_is_pulled_by_cursor_and_nothing_twice() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let remote: Shared = Arc::default();
    remote.lock().unwrap().resources = vec![
        resource("Patient", "p1", "2026-10-01T10:00:00Z"),
        resource("Patient", "p2", "2026-10-02T10:00:00Z"),
        resource("Observation", "o1", "2026-10-01T11:00:00Z"),
        resource("Observation", "o2", "2026-10-02T11:00:00Z"),
        resource("Observation", "o3", "2026-10-03T11:00:00Z"),
    ];
    let remote_url = serve(
        Router::new()
            .route("/metadata", get(metadata))
            .route("/{resource_type}", get(search))
            .with_state(remote.clone()),
    )
    .await;
    remote.lock().unwrap().base = remote_url.clone();
    let urls: Urls = Arc::default();
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;

    // The token lives in the environment, named by the source, never in the file.
    unsafe { std::env::set_var("HIE_TEST_REMOTE_TOKEN", "remote-token") };
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: other-fhir\nname: Other FHIR\nsource:\n  type: fhir_server\n  url: {remote_url}\n  types: [Patient, Observation]\n  page_size: 2\n  auth:\n    method: bearer\n    token_env: HIE_TEST_REMOTE_TOKEN\ntransform: transforms/fhir_passthrough.py\n"
    ))
    .unwrap();
    feed.resolve(&repo).unwrap();
    assert_eq!(feed.format, hie::config::Format::Ndjson);

    let db = Arc::new(Db::in_memory().unwrap());
    let source = Source::from_config(&feed).unwrap().with_db(db.clone());
    let runner = FeedRunner::with_source(
        feed.clone(),
        source,
        db.clone(),
        Arc::new(FhirClient::new(&hfs)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &hfs,
        "http://127.0.0.1:0",
    );

    // First pass: everything, Observations over two pages, one load per type.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("other-fhir").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["files"].as_i64()),
        (Some(5), Some(2))
    );
    {
        let mut sent = urls.lock().unwrap().clone();
        sent.sort();
        assert_eq!(
            sent,
            [
                "Observation/o1",
                "Observation/o2",
                "Observation/o3",
                "Patient/p1",
                "Patient/p2"
            ]
        );
    }
    assert_eq!(
        db.cursors("other-fhir").unwrap(),
        [
            (
                "Observation".to_string(),
                "2026-10-03T11:00:00Z".to_string()
            ),
            ("Patient".to_string(), "2026-10-02T10:00:00Z".to_string()),
        ]
    );
    let loads = db
        .query_json("SELECT name, source_key FROM files ORDER BY id", [])
        .unwrap();
    assert!(loads[0]["name"].as_str().unwrap().starts_with("Patient-"));
    assert_eq!(loads[1]["source_key"], "cursor 2026-10-03T11:00:00Z");
    {
        let r = remote.lock().unwrap();
        let observation_pages = r
            .requests
            .iter()
            .filter(|q| q.starts_with("Observation?"))
            .count();
        assert_eq!(observation_pages, 2, "{:?}", r.requests);
    }

    // Second pass: nothing new, so no load and no request to HFS.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("other-fhir").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["files"].as_i64()),
        (Some(5), Some(2))
    );
    {
        let r = remote.lock().unwrap();
        assert!(
            r.requests.iter().any(|q| q.starts_with("Observation?")
                && q.contains("_lastUpdated=gt2026-10-03T11:00:00Z")),
            "{:?}",
            r.requests
        );
    }

    // A newer Observation and a re-saved Patient: only those come through.
    remote
        .lock()
        .unwrap()
        .resources
        .push(resource("Observation", "o4", "2026-10-04T11:00:00Z"));
    remote
        .lock()
        .unwrap()
        .resources
        .push(resource("Patient", "p1", "2026-10-05T10:00:00Z"));
    runner.tick().await.unwrap();
    let counts = db.feed_counts("other-fhir").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["files"].as_i64()),
        (Some(7), Some(4))
    );
    assert_eq!(
        urls.lock().unwrap()[5..],
        ["Patient/p1".to_string(), "Observation/o4".to_string()]
    );
    assert_eq!(
        db.cursor("other-fhir", "Patient").unwrap().as_deref(),
        Some("2026-10-05T10:00:00Z")
    );

    // The connection test: reachable, and what is waiting past the cursors.
    let probe = Source::from_config(&feed)
        .unwrap()
        .with_db(db.clone())
        .probe()
        .await
        .unwrap();
    assert!(probe.reachable);
    assert_eq!(probe.objects, 0);
    remote
        .lock()
        .unwrap()
        .resources
        .push(resource("Observation", "o5", "2026-10-06T11:00:00Z"));
    let probe = Source::from_config(&feed)
        .unwrap()
        .with_db(db.clone())
        .probe()
        .await
        .unwrap();
    assert_eq!(
        (
            probe.objects,
            probe.newest.as_deref(),
            probe.newest_at.as_deref()
        ),
        (1, Some("Observation"), Some("2026-10-06T11:00:00Z"))
    );

    // Without the token the remote refuses, and the pass fails rather than silently pulling nothing.
    unsafe { std::env::set_var("HIE_TEST_REMOTE_TOKEN", "wrong") };
    let err = Source::from_config(&feed)
        .unwrap()
        .with_db(db.clone())
        .list()
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("401"), "{err:#}");
}

#[test]
fn a_fhir_server_source_is_checked_on_resolve() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let parse = |source: &str, delivery: &str| -> Result<hie::config::FeedConfig, String> {
        let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
            "id: x\nname: X\nsource:\n{source}\ntransform: transforms/fhir_passthrough.py\n{delivery}"
        ))
        .map_err(|e| e.to_string())?;
        feed.resolve(&repo).map_err(|e| format!("{e:#}"))?;
        Ok(feed)
    };
    let err = parse("  type: fhir_server\n  url: http://x\n  types: []", "").unwrap_err();
    assert!(err.contains("at least one resource type"), "{err}");
    let err = parse("  type: fhir_server\n  url: x\n  types: [Patient]", "").unwrap_err();
    assert!(err.contains("http://"), "{err}");
    let err = parse(
        "  type: fhir_server\n  url: http://x\n  types: [Patient]",
        "delivery:\n  method: bulk_submit\n  bulk_from: source_objects\n",
    )
    .unwrap_err();
    assert!(err.contains("has no file for HFS to fetch"), "{err}");
    let ok = parse(
        "  type: fhir_server\n  url: http://x\n  types: [Patient]",
        "",
    )
    .unwrap();
    assert_eq!(ok.source.describe(), "http://x (Patient)");
}

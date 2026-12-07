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
    /// `_lastUpdated=gt` also finds what is at that instant, as on a server
    /// that writes instants less precisely than it compares them.
    at_cursor_too: bool,
    /// Every page links to itself as the next one.
    links_to_itself: bool,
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
            after.as_ref().is_none_or(|a| {
                let at = r["meta"]["lastUpdated"].as_str().unwrap();
                at > a.as_str() || (s.at_cursor_too && at == a.as_str())
            })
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
    if (page + 1) * count < total || s.links_to_itself {
        let mut next = q.clone();
        if !s.links_to_itself {
            next.insert("page".into(), (page + 1).to_string());
        }
        // In one order, so a page that links to itself links to one URL.
        let mut query: Vec<String> = next.iter().map(|(k, v)| format!("{k}={v}")).collect();
        query.sort();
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

/// A server with its own identity provider, which issues `t1`, `t2`, ... and
/// whose tokens the server accepts until they are revoked, as when a client's
/// tokens are rotated or revoked before they expire.
#[derive(Default)]
struct Guarded {
    issued: Vec<String>,
    revoked: Vec<String>,
    /// Refuse every token, a fresh one too.
    refuse_all: bool,
    /// Answer a refused token with 403 rather than 401.
    forbid: bool,
    /// The token endpoint answers 500.
    token_down: bool,
    /// The bearer of each request the server got, in order.
    seen: Vec<String>,
    /// The path and query of each of those requests.
    uris: Vec<String>,
}

type Guard = Arc<Mutex<Guarded>>;

async fn issue(State(g): State<Guard>) -> (StatusCode, Json<Value>) {
    let mut g = g.lock().unwrap();
    if g.token_down {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({})));
    }
    let token = format!("t{}", g.issued.len() + 1);
    g.issued.push(token.clone());
    (
        StatusCode::OK,
        Json(json!({"access_token": token, "token_type": "Bearer", "expires_in": 3600})),
    )
}

/// `None` when the token is accepted, otherwise the refusal, whose FHIR issue
/// code alternates by request index so a test can tell two refusals apart.
fn admit(
    g: &Guard,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Option<(StatusCode, Json<Value>)> {
    let mut g = g.lock().unwrap();
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_string();
    let ok = !g.refuse_all
        && (g.issued.contains(&bearer) || bearer == "fixed-token")
        && !g.revoked.contains(&bearer);
    g.seen.push(bearer);
    g.uris.push(uri.to_string());
    if ok {
        return None;
    }
    let status = if g.forbid {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::UNAUTHORIZED
    };
    let code = if (g.seen.len() - 1).is_multiple_of(2) {
        "login"
    } else {
        "expired"
    };
    Some((
        status,
        Json(json!({
            "resourceType": "OperationOutcome",
            "issue": [{"severity": "error", "code": code}],
        })),
    ))
}

async fn guarded_metadata(
    State(g): State<Guard>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> (StatusCode, Json<Value>) {
    if let Some(refusal) = admit(&g, &headers, &uri) {
        return refusal;
    }
    (
        StatusCode::OK,
        Json(json!({"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1"})),
    )
}

async fn guarded_search(
    State(g): State<Guard>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> (StatusCode, Json<Value>) {
    if let Some(refusal) = admit(&g, &headers, &uri) {
        return refusal;
    }
    let patient = resource("Patient", "p1", "2026-10-01T10:00:00Z");
    (
        StatusCode::OK,
        Json(
            json!({"resourceType": "Bundle", "type": "searchset", "total": 1, "entry": [{"resource": patient}]}),
        ),
    )
}

fn seen_since(guard: &Guard, from: usize) -> Vec<String> {
    guard.lock().unwrap().seen[from..].to_vec()
}

#[tokio::test]
async fn a_refused_token_is_dropped_and_the_request_sent_once_more_with_a_fresh_one() {
    let guard: Guard = Arc::default();
    let url = serve(
        Router::new()
            .route("/token", post(issue))
            .route("/metadata", get(guarded_metadata))
            .route("/{resource_type}", get(guarded_search))
            .with_state(guard.clone()),
    )
    .await;
    unsafe { std::env::set_var("HIE_TEST_REMOTE_CLIENT_SECRET", "s3cret") };
    unsafe { std::env::set_var("HIE_TEST_REMOTE_FIXED_TOKEN", "fixed-token") };
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let feed = |auth: &str| {
        let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
            "id: guarded\nname: Guarded\nsource:\n  type: fhir_server\n  url: {url}\n  types: [Patient]\n  since: \"2026-01-01T00:00:00Z\"\n  auth:\n{auth}transform: transforms/fhir_passthrough.py\n"
        ))
        .unwrap();
        feed.resolve(&repo).unwrap();
        feed
    };
    // One source, so one token cache, across every pass below.
    let source = Source::from_config(&feed(&format!(
        "    method: client_credentials\n    token_url: {url}/token\n    client_id: hie\n    client_secret_env: HIE_TEST_REMOTE_CLIENT_SECRET\n"
    )))
    .unwrap();

    // The token is fetched once and kept.
    assert_eq!(source.list().await.unwrap(), ["Patient"]);
    assert_eq!(source.list().await.unwrap(), ["Patient"]);
    assert_eq!(guard.lock().unwrap().issued, ["t1"]);
    assert_eq!(seen_since(&guard, 0), ["t1", "t1"]);

    // The server stops accepting it before it expires: the pass drops it,
    // fetches one new token and sends the same request again with it.
    guard.lock().unwrap().revoked.push("t1".into());
    assert_eq!(source.list().await.unwrap(), ["Patient"]);
    assert_eq!(guard.lock().unwrap().issued, ["t1", "t2"]);
    assert_eq!(seen_since(&guard, 2), ["t1", "t2"]);
    {
        let g = guard.lock().unwrap();
        assert_eq!(g.uris[2], g.uris[3]);
        assert!(
            g.uris[3].contains("_lastUpdated=gt2026-01-01T00:00:00Z"),
            "{}",
            g.uris[3]
        );
    }

    // The connection test does the same, here for a 403.
    guard.lock().unwrap().forbid = true;
    guard.lock().unwrap().revoked.push("t2".into());
    let probe = source.probe().await.unwrap();
    assert!(probe.reachable);
    assert_eq!(probe.objects, 1);
    assert_eq!(guard.lock().unwrap().issued, ["t1", "t2", "t3"]);
    assert_eq!(seen_since(&guard, 4), ["t2", "t3", "t3"]);
    guard.lock().unwrap().forbid = false;

    // A server that refuses the fresh token too gets one more request, not a
    // loop, and the pass fails with its 401. That token is dropped as well, so
    // the next pass starts with another one.
    guard.lock().unwrap().refuse_all = true;
    // The error is the second refusal's.
    let err = source.list().await.unwrap_err();
    let err = format!("{err:#}");
    assert!(
        err.contains("answered 401") && err.contains("error login"),
        "{err}"
    );
    assert_eq!(guard.lock().unwrap().issued, ["t1", "t2", "t3", "t4"]);
    assert_eq!(seen_since(&guard, 7), ["t3", "t4"]);
    guard.lock().unwrap().refuse_all = false;
    assert_eq!(source.list().await.unwrap(), ["Patient"]);
    assert_eq!(seen_since(&guard, 9), ["t5"]);

    // No fresh token to be had: the pass fails without sending the request
    // again, and the next one recovers.
    guard.lock().unwrap().revoked.push("t5".into());
    guard.lock().unwrap().token_down = true;
    let err = source.list().await.unwrap_err();
    assert!(format!("{err:#}").contains("token endpoint"), "{err:#}");
    assert_eq!(seen_since(&guard, 10), ["t5"]);
    guard.lock().unwrap().token_down = false;
    assert_eq!(source.list().await.unwrap(), ["Patient"]);
    assert_eq!(guard.lock().unwrap().issued.last().unwrap(), "t6");
    assert_eq!(seen_since(&guard, 11), ["t6"]);

    // A fixed bearer token has no fresh one to fetch: a 401 fails the pass
    // after one request.
    guard.lock().unwrap().refuse_all = true;
    let fixed = Source::from_config(&feed(
        "    method: bearer\n    token_env: HIE_TEST_REMOTE_FIXED_TOKEN\n",
    ))
    .unwrap();
    let err = fixed.list().await.unwrap_err();
    assert!(format!("{err:#}").contains("answered 401"), "{err:#}");
    assert_eq!(seen_since(&guard, 12), ["fixed-token"]);
    assert_eq!(guard.lock().unwrap().issued.len(), 6);
}

/// A source pulling Patients from the stand-in `remote`, `page_size` per page
/// and `max_pages` pages a pass; the runner, its store and what HFS received.
async fn pulling_patients(
    python: &'static str,
    remote: Remote,
    page_size: usize,
    max_pages: usize,
) -> (FeedRunner, Arc<Db>, Urls) {
    let remote: Shared = Arc::new(Mutex::new(remote));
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
    unsafe { std::env::set_var("HIE_TEST_REMOTE_TOKEN", "remote-token") };
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: cut-fhir\nname: Cut FHIR\nsource:\n  type: fhir_server\n  url: {remote_url}\n  types: [Patient]\n  page_size: {page_size}\n  max_pages: {max_pages}\n  auth:\n    method: bearer\n    token_env: HIE_TEST_REMOTE_TOKEN\ntransform: transforms/fhir_passthrough.py\n"
    ))
    .unwrap();
    feed.resolve(&repo).unwrap();
    let db = Arc::new(Db::in_memory().unwrap());
    let source = Source::from_config(&feed).unwrap().with_db(db.clone());
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(&hfs)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &hfs,
        "http://127.0.0.1:0",
    );
    (runner, db, urls)
}

/// What HFS received so far, sorted, so a resource sent twice shows twice.
fn received(urls: &Urls) -> Vec<String> {
    let mut sent = urls.lock().unwrap().clone();
    sent.sort();
    sent
}

#[tokio::test]
async fn resources_sharing_one_last_updated_across_the_page_cut_are_all_pulled() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    // One page of one resource a pass, and three Patients saved at one instant:
    // the cut falls inside them on the first page.
    let at = "2026-10-01T10:00:00Z";
    let (runner, db, urls) = pulling_patients(
        python,
        Remote {
            resources: vec![
                resource("Patient", "p1", at),
                resource("Patient", "p2", at),
                resource("Patient", "p3", at),
            ],
            ..Default::default()
        },
        1,
        1,
    )
    .await;
    for _ in 0..3 {
        runner.tick().await.unwrap();
    }
    assert_eq!(received(&urls), ["Patient/p1", "Patient/p2", "Patient/p3"]);
    assert_eq!(
        db.cursor("cut-fhir", "Patient").unwrap().as_deref(),
        Some(at)
    );
}

#[tokio::test]
async fn a_cut_inside_a_run_of_one_last_updated_leaves_the_run_for_the_next_pass() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let (t0, t1, t2) = (
        "2026-10-01T10:00:00Z",
        "2026-10-02T10:00:00Z",
        "2026-10-03T10:00:00Z",
    );
    let (runner, db, urls) = pulling_patients(
        python,
        Remote {
            resources: vec![
                resource("Patient", "p0", t0),
                resource("Patient", "p1", t1),
                resource("Patient", "p2", t1),
                resource("Patient", "p3", t1),
                resource("Patient", "p4", t2),
                resource("Patient", "p5", t2),
            ],
            ..Default::default()
        },
        2,
        1,
    )
    .await;
    let cursor = || db.cursor("cut-fhir", "Patient").unwrap();

    // The first page ends inside the run at t1: p1 waits, and the cursor stops
    // at t0 so the next search still finds it.
    runner.tick().await.unwrap();
    assert_eq!(received(&urls), ["Patient/p0"]);
    assert_eq!(cursor().as_deref(), Some(t0));

    // The run at t1 fills the whole page, so the pass reads on until it ends,
    // and leaves p4, where the next run starts, for the next pass.
    runner.tick().await.unwrap();
    assert_eq!(
        received(&urls),
        ["Patient/p0", "Patient/p1", "Patient/p2", "Patient/p3"]
    );
    assert_eq!(cursor().as_deref(), Some(t1));

    // Then the rest, and nothing twice.
    runner.tick().await.unwrap();
    runner.tick().await.unwrap();
    assert_eq!(
        received(&urls),
        [
            "Patient/p0",
            "Patient/p1",
            "Patient/p2",
            "Patient/p3",
            "Patient/p4",
            "Patient/p5"
        ]
    );
    assert_eq!(cursor().as_deref(), Some(t2));
}

/// What HFS received so far, each resource once.
fn received_once(urls: &Urls) -> Vec<String> {
    let mut sent = received(urls);
    sent.dedup();
    sent
}

#[tokio::test]
async fn resources_returned_at_the_cursor_do_not_hold_the_source_back() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let (t0, t1) = ("2026-10-01T10:00:00Z", "2026-10-02T10:00:00Z");
    let (runner, db, urls) = pulling_patients(
        python,
        Remote {
            resources: vec![
                resource("Patient", "p0", t0),
                resource("Patient", "p1", t1),
                resource("Patient", "p2", t1),
                resource("Patient", "p3", t1),
            ],
            at_cursor_too: true,
            ..Default::default()
        },
        2,
        1,
    )
    .await;
    let cursor = || db.cursor("cut-fhir", "Patient").unwrap();

    runner.tick().await.unwrap();
    assert_eq!(received(&urls), ["Patient/p0"]);
    assert_eq!(cursor().as_deref(), Some(t0));

    // The search past t0 finds p0 again: it is sent again, but the only instant
    // past the cursor is t1, so the pass reads on to its end.
    runner.tick().await.unwrap();
    assert_eq!(
        received_once(&urls),
        ["Patient/p0", "Patient/p1", "Patient/p2", "Patient/p3"]
    );
    assert_eq!(cursor().as_deref(), Some(t1));

    // Past t1 the server finds only resources at t1: sent again, the cursor stays.
    runner.tick().await.unwrap();
    assert_eq!(cursor().as_deref(), Some(t1));
}

#[tokio::test]
async fn a_page_that_links_to_itself_ends_the_pass() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let at = "2026-10-01T10:00:00Z";
    let (runner, db, urls) = pulling_patients(
        python,
        Remote {
            resources: vec![resource("Patient", "p1", at), resource("Patient", "p2", at)],
            links_to_itself: true,
            ..Default::default()
        },
        2,
        1,
    )
    .await;
    // Every resource read shares one instant, so the pass reads on; the link
    // back to a page it read stops it.
    tokio::time::timeout(std::time::Duration::from_secs(30), runner.tick())
        .await
        .expect("the pass ends")
        .unwrap();
    assert_eq!(received_once(&urls), ["Patient/p1", "Patient/p2"]);
    assert_eq!(
        db.cursor("cut-fhir", "Patient").unwrap().as_deref(),
        Some(at)
    );
}

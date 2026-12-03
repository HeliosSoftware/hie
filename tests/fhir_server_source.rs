//! Pulling from another FHIR server: pages followed, a cursor per resource type
//! that moves only once the records are stored, nothing pulled twice, a bearer
//! token on every call, and the connection test's evidence.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::Source;
use serde_json::{Value, json};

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

/// `None` when the token is accepted, otherwise the refusal, which names the
/// request it answers (`refusal-{n}`, `n` counting from 0).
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
    let id = format!("refusal-{}", g.seen.len() - 1);
    Some((
        status,
        Json(json!({"resourceType": "OperationOutcome", "id": id})),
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
        err.contains("answered 401") && err.contains("refusal-8"),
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

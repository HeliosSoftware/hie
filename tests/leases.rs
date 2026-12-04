//! Two engine instances on one store: a source is run by whoever holds its lease,
//! the other stands by, and a lease that lapses is taken over.

use std::path::PathBuf;
use std::sync::Arc;

use axum::routing::post;
use axum::{Json, Router};
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::Source;
use serde_json::{Value, json};

async fn batch(Json(bundle): Json<Value>) -> Json<Value> {
    let entries: Vec<Value> = bundle["entry"]
        .as_array()
        .unwrap()
        .iter()
        .map(|_| json!({"response": {"status": "201 Created"}}))
        .collect();
    Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries}))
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

#[tokio::test]
async fn one_instance_runs_a_source_while_the_other_stands_by() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hfs = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", post(batch)))
            .await
            .unwrap()
    });
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().unwrap();
    let inbox = dir.path().join("inbox");
    std::fs::create_dir_all(&inbox).unwrap();
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: lab\nname: Lab\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.csv\"\n  min_file_age_ms: 0\ntransform: transforms/lab_results.py\n",
    )
    .unwrap();
    feed.resolve(&repo).unwrap();
    if let hie::config::SourceConfig::Folder { path, .. } = &mut feed.source {
        *path = inbox.clone();
    }

    // Two instances share one store (one SQLite file here; PostgreSQL in production).
    let path = dir.path().join("hie.db");
    let db_a = Arc::new(Db::open(&path).unwrap());
    let db_b = Arc::new(Db::open(&path).unwrap());
    let runner = |db: &Arc<Db>, id: &str| {
        FeedRunner::with_source(
            feed.clone(),
            Source::from_config(&feed).unwrap(),
            db.clone(),
            Arc::new(FhirClient::new(&hfs)),
            Arc::new(Alerter::new(db.clone(), None)),
            python,
            &repo.join("hie_runtime"),
            &hfs,
            "http://127.0.0.1:0",
        )
        .as_instance(id)
    };
    let a = runner(&db_a, "a");
    let b = runner(&db_b, "b");

    std::fs::copy(repo.join("examples/data/labs.csv"), inbox.join("labs.csv")).unwrap();
    // a takes the lease and runs; b finds it held and does nothing.
    assert!(a.pass().await.unwrap());
    assert!(!b.pass().await.unwrap());
    assert_eq!(db_a.feed_counts("lab").unwrap()["sent"], 3);
    let lease = db_b.lease("lab").unwrap().unwrap();
    assert_eq!(lease.owner, "a");

    // a keeps renewing; b keeps standing by.
    assert!(a.pass().await.unwrap());
    assert!(!b.pass().await.unwrap());

    // a goes away without releasing (a crash): once its lease lapses, b takes over
    // and processes what arrived meanwhile.
    db_a.acquire_lease("lab", "a", -1).unwrap();
    std::fs::copy(
        repo.join("examples/data/messy.csv"),
        inbox.join("messy.csv"),
    )
    .unwrap();
    assert!(b.pass().await.unwrap());
    assert_eq!(db_b.lease("lab").unwrap().unwrap().owner, "b");
    let counts = db_b.feed_counts("lab").unwrap();
    assert_eq!(
        (counts["files"].as_i64(), counts["sent"].as_i64()),
        (Some(2), Some(4))
    );
    // And a, back, now stands by.
    assert!(!a.pass().await.unwrap());

    // A clean release hands the source over at once.
    db_b.release_lease("lab", "b").unwrap();
    assert!(a.pass().await.unwrap());
}

/// An engine directory with one folder source, `lab`, and its store at an
/// absolute path: the test opens the same store as the engine.
fn engine_dir(fhir: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for d in ["sources", "inbox", "data"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    let store = root.join("data/hie.db");
    std::fs::write(
        root.join("hie.yaml"),
        format!(
            "fhir_base_url: {fhir}\ndatabase: {}\nlisten: 127.0.0.1:0\n",
            store.display()
        ),
    )
    .unwrap();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    std::fs::write(
        root.join("sources/lab.yaml"),
        format!(
            "id: lab\nname: Lab\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.csv\"\n  poll_seconds: 1\ntransform: {}\n",
            repo.join("transforms/lab_results.py").display()
        ),
    )
    .unwrap();
    (dir, store)
}

#[cfg(unix)]
#[tokio::test]
async fn a_clean_stop_of_the_engine_hands_its_sources_over_at_once() {
    use std::time::{Duration, Instant};
    let (dir, path) = engine_dir("http://127.0.0.1:9");
    let root = dir.path();
    // Opened before the engine: on PostgreSQL, whoever creates the test schema
    // drops it when it goes, and the store must outlive the engine.
    let db = Db::open(&path).unwrap();
    let log = std::fs::File::create(root.join("hie.log")).unwrap();
    // Nothing of the environment the tests run in reaches the engine but the
    // path and the test store, which maps this store's path to the same schema.
    let mut engine = std::process::Command::new(env!("CARGO_BIN_EXE_hie"));
    engine.env_clear();
    for name in ["PATH", "HIE_TEST_DATABASE_URL"] {
        if let Some(value) = std::env::var_os(name) {
            engine.env(name, value);
        }
    }
    let mut engine = engine
        .arg("--config")
        .arg(root.join("hie.yaml"))
        .arg("run")
        .env(
            "HIE_RUNTIME_DIR",
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("hie_runtime"),
        )
        .env("HIE_INSTANCE_ID", "a")
        .env("HIE_LOG", "info")
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let log = || std::fs::read_to_string(root.join("hie.log")).unwrap_or_default();
    let started = Instant::now();
    while db.lease("lab").unwrap().is_none_or(|l| l.owner != "a") {
        if started.elapsed() > Duration::from_secs(20) {
            let _ = engine.kill();
            panic!("the engine never took the source:\n{}", log());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Held by a running engine, the source is not another instance's to take.
    assert!(!db.acquire_lease("lab", "b", 60_000).unwrap());
    let held_until = db.lease("lab").unwrap().unwrap().until;

    // SAFETY: a signal to the engine this test started.
    unsafe { libc::kill(engine.id() as libc::pid_t, libc::SIGTERM) };
    let stopping = Instant::now();
    let status = loop {
        if let Some(status) = engine.try_wait().unwrap() {
            break status;
        }
        if stopping.elapsed() > Duration::from_secs(10) {
            let _ = engine.kill();
            panic!("the engine did not stop:\n{}", log());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(status.success(), "{status:?}\n{}", log());
    // The lease, taken for 30 s, was released: another instance takes the
    // source at once instead of waiting for it to lapse.
    assert!(
        db.acquire_lease("lab", "b", 60_000).unwrap(),
        "the stopped engine still holds the source:\n{}",
        log()
    );
    assert!(
        hie::db::now_ms() < held_until,
        "the lease could have lapsed before it was taken"
    );
    assert_eq!(db.lease("lab").unwrap().unwrap().owner, "b");
}

#[tokio::test]
async fn a_stop_releases_only_the_leases_of_its_own_sources() {
    use std::time::{Duration, Instant};
    let (dir, path) = engine_dir("http://127.0.0.1:9");
    let (config, feeds) = hie::config::load(&dir.path().join("hie.yaml")).unwrap();
    let feed = feeds[0].clone();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (manager, _app) =
        hie::build(&config, feeds, &repo.join("hie_runtime"), None, None).unwrap();
    let db = Db::open(&path).unwrap();
    let me = hie::pipeline::instance_id();
    // A source this engine does not run, held under the same instance id (by
    // another process that was given it too): not this engine's to release.
    assert!(db.acquire_lease("elsewhere", me, 60_000).unwrap());
    let started = Instant::now();
    while db.lease("lab").unwrap().is_none_or(|l| l.owner != me) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the engine never took the source"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    manager.stop(Duration::from_secs(5)).await.unwrap();
    assert!(db.lease("lab").unwrap().is_none());
    assert_eq!(db.lease("elsewhere").unwrap().unwrap().owner, me);
    // Nothing starts once stopped: the source stays free for another instance.
    assert!(manager.start(feed).is_err());
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(db.lease("lab").unwrap().is_none());
}

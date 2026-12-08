//! End-to-end over an object store (what the S3 source uses), with the in-memory
//! store standing in for a bucket: an NDJSON export is listed, read, passed through
//! and delivered by resource id, then archived under the bucket's processed prefix.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::{ObjectSource, Source};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use serde_json::{Value, json};

type Urls = Arc<std::sync::Mutex<Vec<String>>>;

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
async fn an_ndjson_object_is_delivered_by_id_and_archived() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let urls: Urls = Arc::default();
    let app = Router::new()
        .route("/", post(batch))
        .with_state(urls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: export\nname: Export\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\n",
        repo.join("transforms/fhir_passthrough.py").display().to_string().replace('\\', "/")
    ))
    .unwrap();

    let store = Arc::new(InMemory::new());
    let ndjson = concat!(
        "{\"resourceType\":\"Patient\",\"id\":\"p1\"}\n",
        "{\"resourceType\":\"Observation\",\"id\":\"o1\",\"subject\":{\"reference\":\"Patient/p1\"}}\n",
        "{\"resourceType\":\"Observation\"}\n",
        "{\"resourceType\":\"Bundle\",\"id\":\"b\"}\n",
    );
    store
        .put(
            &ObjectPath::from("exports/Observation.ndjson"),
            PutPayload::from_static(ndjson.as_bytes()),
        )
        .await
        .unwrap();
    let source = Source::Object(ObjectSource::new(
        store.clone(),
        "exports",
        "exports/processed",
        "*.ndjson",
        Duration::ZERO,
    ));

    let db = Arc::new(Db::in_memory().unwrap());
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(&base)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &base,
        "http://127.0.0.1:0",
    );
    runner.tick().await.unwrap();

    let counts = db.feed_counts("export").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["rejected"].as_i64()),
        (Some(2), Some(2))
    );
    assert_eq!(*urls.lock().unwrap(), ["Patient/p1", "Observation/o1"]);

    let rejected = db
        .query_json(
            "SELECT line, error FROM records WHERE status = 'rejected' ORDER BY line",
            [],
        )
        .unwrap();
    assert_eq!(rejected[0]["line"], 3);
    assert!(
        rejected[0]["error"]
            .as_str()
            .unwrap()
            .contains("neither id nor identifier")
    );
    assert_eq!(rejected[1]["line"], 4);
    assert!(
        rejected[1]["error"]
            .as_str()
            .unwrap()
            .contains("nested Bundle")
    );

    assert!(
        store
            .head(&ObjectPath::from("exports/Observation.ndjson"))
            .await
            .is_err()
    );
    assert!(
        store
            .head(&ObjectPath::from("exports/processed/1-Observation.ndjson"))
            .await
            .is_ok()
    );
}

/// A source over `store` whose records are only received: with `source_objects`
/// the objects stay in the bucket for the FHIR server, otherwise nothing is
/// listening and delivery stays pending. What is checked is the intake, so the
/// outcome of the rest of a tick is not looked at.
fn receiving_runner(
    store: Arc<InMemory>,
    db: Arc<Db>,
    bulk_dir: &std::path::Path,
    delivery: &str,
) -> FeedRunner {
    receiving_runner_with(store, db, bulk_dir, "", delivery)
}

/// `receiving_runner` with more members of the source, as indented YAML lines.
fn receiving_runner_with(
    store: Arc<InMemory>,
    db: Arc<Db>,
    bulk_dir: &std::path::Path,
    members: &str,
    delivery: &str,
) -> FeedRunner {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let transform = repo.join("transforms/fhir_passthrough.py");
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: chunked\nname: Chunked\nsource:\n  type: s3\n  bucket: unused\n{members}format: ndjson\ntransform: {}\n{delivery}",
        transform.display().to_string().replace('\\', "/")
    ))
    .unwrap();
    let source = Source::Object(ObjectSource::new(
        store,
        "in",
        "in/processed",
        "*",
        Duration::ZERO,
    ));
    let nowhere = "http://127.0.0.1:1";
    FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(nowhere)),
        Arc::new(Alerter::new(db, None)),
        "python3",
        &repo.join("hie_runtime"),
        nowhere,
        nowhere,
    )
    .with_bulk_dir(bulk_dir)
}

const SOURCE_OBJECTS: &str = "delivery:\n  method: bulk_submit\n  bulk_from: source_objects\n";

/// More lines than one admission chunk holds, with a bad one past the first chunk.
fn many_patients() -> Vec<u8> {
    (1..=5_000)
        .map(|i| match i {
            4_321 => "not json\n".to_string(),
            _ => format!("{{\"resourceType\":\"Patient\",\"id\":\"p{i}\"}}\n"),
        })
        .collect::<String>()
        .into_bytes()
}

async fn put(store: &InMemory, key: &str, body: Vec<u8>) {
    store
        .put(&ObjectPath::from(key), body.into())
        .await
        .unwrap();
}

fn rows(db: &Db, sql: &str) -> Vec<Value> {
    db.query_json(sql, []).unwrap()
}

fn spooled_files(bulk_dir: &std::path::Path) -> usize {
    std::fs::read_dir(bulk_dir.join("spool/chunked"))
        .expect("the object went through the spool")
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_object_larger_than_a_chunk_is_one_load_with_every_record() {
    let store = Arc::new(InMemory::new());
    put(&store, "in/many.ndjson", many_patients()).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    // Left behind by a process that was killed during a download.
    std::fs::create_dir_all(bulk.path().join("spool/chunked")).unwrap();
    std::fs::write(bulk.path().join("spool/chunked/leftover"), "partial").unwrap();

    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS);
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT size, sha256 FROM files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["size"], many_patients().len());
    assert_eq!(
        files[0]["sha256"],
        hie::reader::sha256_hex(&many_patients())
    );
    let records = rows(
        &db,
        "SELECT COUNT(*) AS n, COUNT(DISTINCT line) AS lines, MAX(line) AS last FROM records",
    );
    assert_eq!(
        (&records[0]["n"], &records[0]["lines"], &records[0]["last"]),
        (&json!(5_000), &json!(5_000), &json!(5_000))
    );
    let rejected = rows(&db, "SELECT line FROM records WHERE error_kind = 'parse'");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0]["line"], 4_321);
    assert_eq!(spooled_files(bulk.path()), 0);
    // The FHIR server fetches it from the bucket, so it stays there.
    assert!(
        store
            .head(&ObjectPath::from("in/many.ndjson"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn a_spooled_object_taken_before_is_a_duplicate_by_hash() {
    let store = Arc::new(InMemory::new());
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), "");

    put(&store, "in/first.ndjson", many_patients()).await;
    let _ = runner.tick().await;
    put(&store, "in/again.ndjson", many_patients()).await;
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT name, status FROM files ORDER BY id");
    assert_eq!(files.len(), 2);
    assert_eq!(files[1]["name"], "again.ndjson");
    assert_eq!(files[1]["status"], "duplicate");
    assert_eq!(
        rows(&db, "SELECT COUNT(*) AS n FROM records")[0]["n"],
        5_000
    );
    assert_eq!(spooled_files(bulk.path()), 0);
    assert!(
        store
            .head(&ObjectPath::from("in/processed/2-again.ndjson"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn text_that_stops_being_utf8_part_way_leaves_no_records() {
    let store = Arc::new(InMemory::new());
    let mut body = many_patients();
    body.extend_from_slice(b"\xff\xfe broken\n");
    put(&store, "in/broken.ndjson", body).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();

    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS);
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT status, error FROM files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["status"], "unreadable");
    assert!(files[0]["error"].as_str().unwrap().contains("not UTF-8"));
    assert_eq!(rows(&db, "SELECT COUNT(*) AS n FROM records")[0]["n"], 0);
    let alerts = rows(&db, "SELECT kind FROM alerts");
    assert!(alerts.iter().any(|a| a["kind"] == "unreadable_file"));
    assert_eq!(spooled_files(bulk.path()), 0);
    // Unreadable, so it is moved out of the way even on the bulk path.
    // PostgreSQL does not give the rolled back id again, so it is read back.
    let id = &rows(&db, "SELECT id FROM files")[0]["id"];
    let archived = format!("in/processed/{id}-broken.ndjson");
    assert!(store.head(&ObjectPath::from(archived)).await.is_ok());
}

/// A UTF-16 NDJSON object is decoded whole, as every format but UTF-8 NDJSON
/// is, so the source's limit covers it; UTF-8 NDJSON of the same size streams.
#[tokio::test]
async fn an_object_read_whole_is_refused_over_the_limit() {
    let store = Arc::new(InMemory::new());
    let utf8 = many_patients().repeat(6);
    assert!(utf8.len() > 1 << 20);
    let utf16: Vec<u8> = [0xFF, 0xFE]
        .into_iter()
        .chain(utf8.iter().flat_map(|b| [*b, 0]))
        .collect();
    put(&store, "in/streamed.ndjson", utf8).await;
    put(&store, "in/whole.ndjson", utf16).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();

    let limited = "  max_whole_object_mib: 1\n";
    let runner = receiving_runner_with(store, db.clone(), bulk.path(), limited, SOURCE_OBJECTS);
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT name, status, error FROM files ORDER BY name");
    assert_eq!(files[0]["name"], "streamed.ndjson");
    assert_ne!(files[0]["status"], "unreadable");
    assert_eq!(files[1]["status"], "unreadable");
    let error = files[1]["error"].as_str().unwrap();
    assert!(error.contains("max_whole_object_mib"), "{error}");
    let alerts = rows(&db, "SELECT kind FROM alerts");
    assert!(alerts.iter().any(|a| a["kind"] == "unreadable_file"));
}

#[tokio::test]
async fn a_spool_that_cannot_be_written_raises_an_alert_until_it_can() {
    let store = Arc::new(InMemory::new());
    put(
        &store,
        "in/a.ndjson",
        b"{\"resourceType\":\"Patient\",\"id\":\"a\"}\n".to_vec(),
    )
    .await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    // A file where the spool directory goes.
    std::fs::write(bulk.path().join("spool"), "in the way").unwrap();
    let runner = receiving_runner(store, db.clone(), bulk.path(), SOURCE_OBJECTS);
    let open = "SELECT message FROM alerts WHERE kind = 'spool' AND cleared_at IS NULL";

    let _ = runner.tick().await;
    let _ = runner.tick().await;
    assert_eq!(rows(&db, "SELECT id FROM files").len(), 0);
    assert_eq!(rows(&db, open).len(), 1);

    std::fs::remove_file(bulk.path().join("spool")).unwrap();
    let _ = runner.tick().await;
    assert_eq!(rows(&db, "SELECT id FROM files").len(), 1);
    assert_eq!(rows(&db, open).len(), 0);
}

/// The files of a zip are held together, so the limit is on what they unpack to,
/// not on any one of them or on the zip itself.
#[tokio::test]
async fn a_zip_that_unpacks_over_the_limit_is_refused() {
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    for name in ["a.ndjson", "b.ndjson"] {
        zip.start_file(name, options).unwrap();
        // 600 KiB each, of blank lines: under 1 MiB alone, over it together.
        std::io::Write::write_all(&mut zip, &vec![b'\n'; 600 << 10]).unwrap();
    }
    let zip = zip.finish().unwrap().into_inner();
    assert!(zip.len() < 1 << 20);
    let store = Arc::new(InMemory::new());
    put(&store, "in/drop.zip", zip).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();

    let limited = "  max_whole_object_mib: 1\n";
    let runner = receiving_runner_with(store, db.clone(), bulk.path(), limited, SOURCE_OBJECTS);
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT name, status, error FROM files");
    assert_eq!(files.len(), 1, "no entry becomes a load: {files:?}");
    assert_eq!(files[0]["status"], "unreadable");
    let error = files[0]["error"].as_str().unwrap();
    assert!(error.contains("max_whole_object_mib"), "{error}");
    assert_eq!(rows(&db, "SELECT id FROM records").len(), 0);
    let alerts = rows(&db, "SELECT kind FROM alerts");
    assert!(alerts.iter().any(|a| a["kind"] == "unreadable_file"));
}

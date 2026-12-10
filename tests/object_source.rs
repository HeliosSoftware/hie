//! End-to-end over an object store (what the S3 source uses), with the in-memory
//! store standing in for a bucket: an NDJSON export is listed, read, passed through
//! and delivered by resource id, then archived under the bucket's processed prefix.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use futures::stream::BoxStream;
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::{ObjectSource, Source};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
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
    store: Arc<dyn ObjectStore>,
    db: Arc<Db>,
    bulk_dir: &std::path::Path,
    delivery: &str,
) -> FeedRunner {
    receiving_runner_with(store, db, bulk_dir, "", delivery)
}

/// `receiving_runner` with more members of the source, as indented YAML lines.
fn receiving_runner_with(
    store: Arc<dyn ObjectStore>,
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

/// An admission that stopped part way (the process died) is removed by the
/// next scan, and the object is read again from the start.
#[tokio::test(flavor = "multi_thread")]
async fn an_admission_left_half_done_is_discarded_and_the_object_taken_again() {
    use hie::db::NewFile;
    let store = Arc::new(InMemory::new());
    let body = many_patients();
    put(&store, "in/many.ndjson", body.clone()).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();

    let sha = hie::reader::sha256_hex(&body);
    let file = NewFile {
        feed: "chunked",
        source_name: "Chunked",
        name: "many.ndjson",
        sha: &sha,
        size: body.len() as u64,
        source_key: None,
        origin: None,
    };
    let mut reads = 0;
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.admit_file_chunked(
            &file,
            &mut || {
                reads += 1;
                if reads > 2 {
                    panic!("the process died");
                }
                Ok(Some(vec![(
                    reads,
                    json!({"resourceType": "Patient"}),
                    None,
                )]))
            },
            None,
        )
    }));
    assert!(crashed.is_err());
    let left = rows(&db, "SELECT status, listed FROM files");
    assert_eq!(
        (&left[0]["status"], &left[0]["listed"]),
        (&json!("admitting"), &json!(0))
    );
    assert_eq!(rows(&db, "SELECT id FROM records").len(), 2);

    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS);
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT status, listed FROM files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["listed"], 1);
    assert_ne!(files[0]["status"], "admitting");
    let records = rows(&db, "SELECT COUNT(*) AS n FROM records");
    assert_eq!(records[0]["n"], 5_000);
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
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        limited,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;

    let files = rows(&db, "SELECT name, status, error FROM files ORDER BY name");
    assert_eq!(files[0]["name"], "streamed.ndjson");
    assert_ne!(files[0]["status"], "unreadable");
    assert_eq!(files[1]["status"], "unreadable");
    let error = files[1]["error"].as_str().unwrap();
    assert!(error.contains("max_whole_object_mib"), "{error}");
    let alerts = rows(&db, "SELECT kind FROM alerts");
    assert!(alerts.iter().any(|a| a["kind"] == "unreadable_file"));
    // Refused for its size, it stays at its source and is not looked at again.
    assert!(
        store
            .head(&ObjectPath::from("in/whole.ndjson"))
            .await
            .is_ok()
    );
    let _ = runner.tick().await;
    assert_eq!(
        rows(&db, "SELECT id FROM files WHERE name = 'whole.ndjson'").len(),
        1
    );

    // A raised limit takes it: a load of its own, not a duplicate.
    let raised = "  max_whole_object_mib: 8\n";
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        raised,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;
    let files = rows(
        &db,
        "SELECT status FROM files WHERE name = 'whole.ndjson' ORDER BY id",
    );
    assert_eq!(files.len(), 2, "{files:?}");
    assert_eq!(files[0]["status"], "unreadable");
    assert_ne!(files[1]["status"], "unreadable");
    assert_ne!(files[1]["status"], "duplicate");
    assert_eq!(
        rows(&db, "SELECT id FROM records WHERE file_id = (SELECT MAX(id) FROM files WHERE name = 'whole.ndjson')").len(),
        30_000
    );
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

/// The limit is on each file of a zip read whole, not on what they unpack to
/// together: every file is unpacked to disk, one at a time. A zip that holds a
/// file over the limit is refused, stays at its source, and is taken again when
/// the limit is raised.
#[tokio::test]
async fn a_zip_is_limited_by_each_entry_not_by_their_total() {
    let zip_of = |entries: &[(&str, Vec<u8>)]| {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        for (name, body) in entries {
            zip.start_file(*name, options).unwrap();
            std::io::Write::write_all(&mut zip, body).unwrap();
        }
        zip.finish().unwrap().into_inner()
    };
    // UTF-8 NDJSON streams, so it is never read whole: 3 MiB in all, over the
    // limit of 1 MiB, still loads.
    let patients = many_patients();
    let streamed = zip_of(&[
        ("a.ndjson", patients.repeat(3)),
        ("b.ndjson", patients.repeat(3)),
    ]);
    assert!(patients.len() * 6 > 1 << 20);
    let store = Arc::new(InMemory::new());
    put(&store, "in/streamed.zip", streamed).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let limited = "  max_whole_object_mib: 1\n";
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        limited,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;
    let files = rows(&db, "SELECT name, status FROM files ORDER BY name");
    assert!(
        files.iter().all(|f| f["status"] != "unreadable"),
        "{files:?}"
    );
    assert_eq!(files.len(), 3, "the zip and its two entries: {files:?}");
    assert_eq!(spooled_files(bulk.path()), 0, "no entry is left on disk");
    assert!(
        store
            .head(&ObjectPath::from("in/streamed.zip"))
            .await
            .is_err()
    );

    // An entry read whole (UTF-16) over the limit is refused with its zip.
    let utf16: Vec<u8> = [0xFF, 0xFE]
        .into_iter()
        .chain(patients.repeat(6).iter().flat_map(|b| [*b, 0]))
        .collect();
    let store = Arc::new(InMemory::new());
    put(&store, "in/whole.zip", zip_of(&[("w.ndjson", utf16)])).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        limited,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;
    // Refused for its size, the zip stays at its source.
    assert!(store.head(&ObjectPath::from("in/whole.zip")).await.is_ok());
    let files = rows(&db, "SELECT name, status, error FROM files ORDER BY id");
    let entry = files.iter().find(|f| f["name"] == "whole.zip!/w.ndjson");
    let entry = entry.unwrap_or_else(|| panic!("{files:?}"));
    assert_eq!(entry["status"], "unreadable");
    assert!(
        entry["error"]
            .as_str()
            .unwrap()
            .contains("max_whole_object_mib")
    );
    let alerts = rows(&db, "SELECT kind FROM alerts");
    assert!(alerts.iter().any(|a| a["kind"] == "unreadable_file"));

    // A raised limit takes the entry.
    let raised = "  max_whole_object_mib: 8\n";
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        raised,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;
    assert_eq!(
        rows(&db, "SELECT id FROM records").len(),
        30_000,
        "{:?}",
        rows(&db, "SELECT name, status FROM files")
    );
    assert!(store.head(&ObjectPath::from("in/whole.zip")).await.is_err());
}

/// A zip that unpacks to far more than it is worth is refused before it fills
/// the disk: by what it declares, before anything is unpacked.
#[tokio::test]
async fn a_zip_bomb_is_refused_before_it_is_unpacked() {
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    zip.start_file("bomb.ndjson", options).unwrap();
    // 100 MiB of blank lines, a few KiB zipped: over 64 times the 1 MiB limit.
    let block = vec![b'\n'; 1 << 20];
    for _ in 0..100 {
        std::io::Write::write_all(&mut zip, &block).unwrap();
    }
    let zip = zip.finish().unwrap().into_inner();
    assert!(zip.len() < 1 << 20);
    let store = Arc::new(InMemory::new());
    put(&store, "in/bomb.zip", zip).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let limited = "  max_whole_object_mib: 1\n";
    let runner = receiving_runner_with(
        store.clone(),
        db.clone(),
        bulk.path(),
        limited,
        SOURCE_OBJECTS,
    );
    let _ = runner.tick().await;
    assert!(store.head(&ObjectPath::from("in/bomb.zip")).await.is_ok());
    let files = rows(&db, "SELECT name, status, error FROM files");
    assert_eq!(files.len(), 1, "no entry becomes a load: {files:?}");
    assert_eq!(files[0]["status"], "unreadable");
    let error = files[0]["error"].as_str().unwrap();
    assert!(error.contains("max_whole_object_mib"), "{error}");
    assert_eq!(spooled_files(bulk.path()), 0);
}

/// What an `On` store does before a read, with the key read.
type BeforeGet = Box<dyn Fn(&str) + Send + Sync>;

/// An in-memory bucket that keeps the keys it is asked to read, in order, and
/// runs `before_get` before each read. It refuses to read the keys in
/// `refused`, as a bucket answering `403` would, and fails on those in
/// `broken` as one that cannot be reached would.
#[derive(Default)]
struct On {
    inner: InMemory,
    got: Mutex<Vec<String>>,
    before_get: Mutex<Option<BeforeGet>>,
    refused: Mutex<Vec<String>>,
    broken: Mutex<Vec<String>>,
}

impl std::fmt::Debug for On {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "On({:?})", self.inner)
    }
}

impl std::fmt::Display for On {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "On({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for On {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let key = location.to_string();
        if let Some(hook) = &*self.before_get.lock().unwrap() {
            hook(&key);
        }
        if self.refused.lock().unwrap().contains(&key) {
            return Err(object_store::Error::PermissionDenied {
                path: key,
                source: "access denied".into(),
            });
        }
        if self.broken.lock().unwrap().contains(&key) {
            return Err(object_store::Error::Generic {
                store: "On",
                source: "connection reset".into(),
            });
        }
        self.got.lock().unwrap().push(key);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

const OPEN_SPOOL_ALERTS: &str =
    "SELECT message FROM alerts WHERE kind = 'spool' AND cleared_at IS NULL";

/// The object that could not be written to disk is removed from the bucket:
/// the next listing finds nothing waiting, and clears the alert although it
/// wrote nothing (the spool still cannot be written).
#[tokio::test]
async fn a_spool_alert_clears_once_nothing_listed_waits_for_the_disk() {
    let store = Arc::new(InMemory::new());
    put(&store, "in/a.ndjson", many_patients()).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    std::fs::write(bulk.path().join("spool"), "in the way").unwrap();
    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS);

    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 1);

    store
        .delete(&ObjectPath::from("in/a.ndjson"))
        .await
        .unwrap();
    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 0);
    assert_eq!(rows(&db, "SELECT id FROM files").len(), 0);
}

/// Once an object cannot be written to disk, the pass does not download the
/// ones at least as large: they stay for the next pass. A smaller one is
/// still tried.
#[tokio::test]
async fn a_pass_does_not_download_what_is_as_large_as_an_object_that_did_not_fit() {
    let store = Arc::new(On::default());
    put(&store.inner, "in/a.ndjson", vec![b'\n'; 100]).await;
    put(&store.inner, "in/b.ndjson", vec![b'\n'; 200]).await;
    // As large as a, not the same content.
    put(&store.inner, "in/c.ndjson", vec![b' '; 100]).await;
    put(&store.inner, "in/d.ndjson", vec![b'\n'; 50]).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    std::fs::write(bulk.path().join("spool"), "in the way").unwrap();
    let runner = receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS);

    let _ = runner.tick().await;
    assert_eq!(*store.got.lock().unwrap(), ["in/a.ndjson", "in/d.ndjson"]);
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 1);

    // The disk can be written again: every object is taken.
    std::fs::remove_file(bulk.path().join("spool")).unwrap();
    let _ = runner.tick().await;
    assert_eq!(rows(&db, "SELECT id FROM files").len(), 4);
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 0);
}

/// A pass under the source's lease renews it before each download; when
/// another instance has taken the source meanwhile, the scan stops there and
/// leaves the rest to it.
#[tokio::test]
async fn a_scan_stops_when_another_instance_takes_the_source() {
    let store = Arc::new(On::default());
    put(&store.inner, "in/a.ndjson", many_patients()).await;
    put(&store.inner, "in/b.ndjson", b"{}\n".to_vec()).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let peer = db.clone();
    // While a is downloaded, the lease runs out and a peer takes the source.
    *store.before_get.lock().unwrap() = Some(Box::new(move |key| {
        if key == "in/a.ndjson" {
            peer.query_json(
                "UPDATE source_leases SET owner = 'peer', until = 9000000000000000 WHERE feed_id = 'chunked' RETURNING feed_id",
                [],
            )
            .unwrap();
        }
    }));
    let runner =
        receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS).as_instance("me");

    assert!(runner.pass().await.unwrap());
    assert_eq!(*store.got.lock().unwrap(), ["in/a.ndjson"]);
    let files = rows(&db, "SELECT name FROM files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["name"], "a.ndjson");
}

/// A runner over `store` whose spool is blocked (a file where it goes): a
/// first pass leaves `in/z.ndjson`, which holds many records, not written to
/// disk, with a `spool` alert open. Then the spool is unblocked.
async fn spool_alert_open(store: Arc<On>, db: Arc<Db>, bulk: &std::path::Path) -> FeedRunner {
    put(&store.inner, "in/z.ndjson", many_patients()).await;
    std::fs::write(bulk.join("spool"), "in the way").unwrap();
    let runner = receiving_runner(store, db.clone(), bulk, SOURCE_OBJECTS);
    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 1);
    std::fs::remove_file(bulk.join("spool")).unwrap();
    runner
}

/// A listing cut short by the bucket, after an object was written to disk,
/// never tried the object that did not fit: the alert stays open until a
/// listing gets through.
#[tokio::test]
async fn a_listing_cut_short_leaves_the_spool_alert_open() {
    let store = Arc::new(On::default());
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let runner = spool_alert_open(store.clone(), db.clone(), bulk.path()).await;

    // a is written to disk and taken; b fails as an unreachable bucket would,
    // so the pass stops before z.
    put(&store.inner, "in/a.ndjson", b"{}\n".to_vec()).await;
    put(&store.inner, "in/b.ndjson", b"[]\n".to_vec()).await;
    store.broken.lock().unwrap().push("in/b.ndjson".into());
    let _ = runner.tick().await;
    assert_eq!(rows(&db, "SELECT name FROM files").len(), 1);
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 1);

    store.broken.lock().unwrap().clear();
    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 0);
}

/// The object that did not fit is refused when the next listing reaches it:
/// it was not taken, so the alert stays open.
#[tokio::test]
async fn an_object_refused_leaves_the_spool_alert_open() {
    let store = Arc::new(On::default());
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let runner = spool_alert_open(store.clone(), db.clone(), bulk.path()).await;

    store.refused.lock().unwrap().push("in/z.ndjson".into());
    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 1);

    store.refused.lock().unwrap().clear();
    let _ = runner.tick().await;
    assert_eq!(rows(&db, OPEN_SPOOL_ALERTS).len(), 0);
}

/// A pass under the source's lease extends it before each download, so a
/// pass over several large objects keeps the source.
#[tokio::test]
async fn a_scan_extends_the_lease_before_each_download() {
    let store = Arc::new(On::default());
    put(&store.inner, "in/a.ndjson", b"{}\n".to_vec()).await;
    put(&store.inner, "in/b.ndjson", b"[]\n".to_vec()).await;
    let db = Arc::new(Db::in_memory().unwrap());
    let bulk = tempfile::tempdir().unwrap();
    let seen = db.clone();
    let until: Arc<Mutex<Vec<i64>>> = Arc::default();
    let untils = until.clone();
    *store.before_get.lock().unwrap() = Some(Box::new(move |key| {
        // While a is downloaded, the lease (still this instance's) runs out.
        if key == "in/a.ndjson" {
            seen.query_json(
                "UPDATE source_leases SET until = 1 WHERE feed_id = 'chunked' RETURNING feed_id",
                [],
            )
            .unwrap();
        }
        let row = seen
            .query_json(
                "SELECT owner, until FROM source_leases WHERE feed_id = 'chunked'",
                [],
            )
            .unwrap();
        assert_eq!(row[0]["owner"], "me");
        untils
            .lock()
            .unwrap()
            .push(row[0]["until"].as_i64().unwrap());
    }));
    let runner =
        receiving_runner(store.clone(), db.clone(), bulk.path(), SOURCE_OBJECTS).as_instance("me");

    let before = hie::db::now_ms();
    assert!(runner.pass().await.unwrap());
    assert_eq!(*store.got.lock().unwrap(), ["in/a.ndjson", "in/b.ndjson"]);
    // a's lease was taken by the pass; it ran out, and b's download renewed it.
    let until = until.lock().unwrap().clone();
    assert_eq!(until[0], 1);
    assert!(until[1] >= before + 30_000, "{until:?}");
}

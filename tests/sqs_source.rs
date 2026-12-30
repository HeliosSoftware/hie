//! An object source with a notification queue: the bucket is listed once at
//! start, then each pass takes only what the queue announced, acknowledging the
//! messages after the objects are in the store. The queue is a stand-in that
//! speaks SQS's JSON protocol and checks the SigV4 signature headers.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use futures::stream::BoxStream;
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::pipeline::FeedRunner;
use hie::source::{ObjectSource, Source};
use hie::sqs::SqsQueue;
use object_store::aws::AwsCredential;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    StaticCredentialProvider,
};
use serde_json::{Value, json};

#[derive(Default)]
struct Queue {
    /// Messages waiting: (receipt, body).
    waiting: Vec<(String, String)>,
    /// Messages handed out and not yet deleted.
    in_flight: Vec<(String, String)>,
    deleted: Vec<String>,
    unsigned_calls: u32,
}

type Shared = Arc<Mutex<Queue>>;

async fn sqs(State(q): State<Shared>, headers: HeaderMap, body: String) -> Json<Value> {
    // SQS speaks `application/x-amz-json-1.0`, which the JSON extractor refuses.
    let body: Value = serde_json::from_str(&body).unwrap();
    let mut q = q.lock().unwrap();
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if !(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIATEST/")
        && auth.contains("/us-east-1/sqs/aws4_request")
        && headers.contains_key("x-amz-date"))
    {
        q.unsigned_calls += 1;
    }
    assert!(body["QueueUrl"].as_str().unwrap().contains("/queue/drops"));
    match headers.get("x-amz-target").unwrap().to_str().unwrap() {
        "AmazonSQS.ReceiveMessage" => {
            let max = body["MaxNumberOfMessages"].as_u64().unwrap() as usize;
            let take = q.waiting.len().min(max);
            let batch: Vec<(String, String)> = q.waiting.drain(..take).collect();
            q.in_flight.extend(batch.iter().cloned());
            let messages: Vec<Value> = batch
                .iter()
                .map(|(r, b)| json!({"MessageId": r, "ReceiptHandle": r, "Body": b}))
                .collect();
            Json(if messages.is_empty() {
                json!({})
            } else {
                json!({"Messages": messages})
            })
        }
        "AmazonSQS.DeleteMessageBatch" => {
            let mut ok = Vec::new();
            for e in body["Entries"].as_array().unwrap() {
                let receipt = e["ReceiptHandle"].as_str().unwrap().to_string();
                q.in_flight.retain(|(r, _)| *r != receipt);
                q.deleted.push(receipt);
                ok.push(json!({"Id": e["Id"]}));
            }
            Json(json!({"Successful": ok, "Failed": []}))
        }
        other => panic!("unexpected target {other}"),
    }
}

fn event(key: &str, size: u64) -> String {
    json!({"Records": [{"eventName": "ObjectCreated:Put", "s3": {"object": {"key": key, "size": size}}}]})
        .to_string()
}

async fn batch(
    State(urls): State<Arc<Mutex<Vec<String>>>>,
    Json(bundle): Json<Value>,
) -> Json<Value> {
    let mut entries = Vec::new();
    for e in bundle["entry"].as_array().unwrap() {
        urls.lock()
            .unwrap()
            .push(e["request"]["url"].as_str().unwrap().to_string());
        entries.push(json!({"response": {"status": "201 Created"}}));
    }
    Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries}))
}

async fn serve(app: Router) -> String {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("hie=warn")
        .with_test_writer()
        .try_init();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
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

async fn put(store: &InMemory, key: &str, id: &str) {
    store
        .put(
            &ObjectPath::from(key),
            PutPayload::from(format!(
                "{{\"resourceType\":\"Patient\",\"id\":\"{id}\"}}\n"
            )),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_queue_announces_objects_between_listings() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let queue: Shared = Arc::default();
    let sqs_base = serve(
        Router::new()
            .route("/queue/drops", post(sqs))
            .with_state(queue.clone()),
    )
    .await;
    let urls: Arc<Mutex<Vec<String>>> = Arc::default();
    let fhir = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;

    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: export\nname: Export\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\n",
        repo.join("transforms/fhir_passthrough.py").display().to_string().replace('\\', "/")
    ))
    .unwrap();

    let store = Arc::new(InMemory::new());
    put(&store, "drops/a.ndjson", "a").await;
    put(&store, "drops/b.ndjson", "b").await;
    let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
        key_id: "AKIATEST".into(),
        secret_key: "secret".into(),
        token: None,
    }));
    let source = Source::Object(
        ObjectSource::new(
            store.clone(),
            "drops",
            "drops/processed",
            "*.ndjson",
            Duration::ZERO,
        )
        .with_queue(SqsQueue::new(
            &format!("{sqs_base}/queue/drops"),
            "us-east-1",
            credentials,
        ))
        .relist_every(Duration::from_secs(3600)),
    );
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(&fhir)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &fhir,
        "http://127.0.0.1:0",
    );

    // First pass: the bucket is listed in full, the queue is not asked.
    runner.tick().await.unwrap();
    assert_eq!(*urls.lock().unwrap(), ["Patient/a", "Patient/b"]);
    assert!(queue.lock().unwrap().deleted.is_empty());

    // Then only what the queue announces is taken: c (announced), not d (silent);
    // a test event, an announcement outside the prefix and one for an object
    // already gone are consumed without effect.
    put(&store, "drops/c.ndjson", "c").await;
    put(&store, "drops/d.ndjson", "d").await;
    put(&store, "elsewhere/e.ndjson", "e").await;
    {
        let mut q = queue.lock().unwrap();
        q.waiting.push(("m-c".into(), event("drops/c.ndjson", 40)));
        q.waiting.push((
            "m-test".into(),
            r#"{"Service":"Amazon S3","Event":"s3:TestEvent"}"#.into(),
        ));
        q.waiting
            .push(("m-e".into(), event("elsewhere/e.ndjson", 40)));
        q.waiting
            .push(("m-gone".into(), event("drops/gone.ndjson", 40)));
    }
    runner.tick().await.unwrap();
    assert_eq!(
        *urls.lock().unwrap(),
        ["Patient/a", "Patient/b", "Patient/c"]
    );
    {
        let q = queue.lock().unwrap();
        let mut deleted = q.deleted.clone();
        deleted.sort();
        assert_eq!(deleted, ["m-c", "m-e", "m-gone", "m-test"]);
        assert!(q.in_flight.is_empty());
        assert_eq!(q.unsigned_calls, 0, "every call to the queue is signed");
    }
    assert!(
        store
            .head(&ObjectPath::from("drops/processed/3-c.ndjson"))
            .await
            .is_ok()
    );
    assert!(
        store
            .head(&ObjectPath::from("drops/d.ndjson"))
            .await
            .is_ok()
    );

    // A quiet queue: nothing is listed, nothing moves.
    runner.tick().await.unwrap();
    assert_eq!(urls.lock().unwrap().len(), 3);
    assert_eq!(db.feed_counts("export").unwrap()["files"], 3);
}

/// A notice for a key that is not an object path (an empty segment) is consumed
/// without effect: the valid objects of the pass are still taken.
#[tokio::test]
async fn an_announced_key_that_is_not_an_object_path_is_skipped() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let queue: Shared = Arc::default();
    let sqs_base = serve(
        Router::new()
            .route("/queue/drops", post(sqs))
            .with_state(queue.clone()),
    )
    .await;
    let urls: Arc<Mutex<Vec<String>>> = Arc::default();
    let fhir = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;

    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: export\nname: Export\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\n",
        repo.join("transforms/fhir_passthrough.py").display().to_string().replace('\\', "/")
    ))
    .unwrap();
    let store = Arc::new(InMemory::new());
    let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
        key_id: "AKIATEST".into(),
        secret_key: "secret".into(),
        token: None,
    }));
    let source = Source::Object(
        ObjectSource::new(
            store.clone(),
            "drops",
            "drops/processed",
            "*.ndjson",
            Duration::ZERO,
        )
        .with_queue(SqsQueue::new(
            &format!("{sqs_base}/queue/drops"),
            "us-east-1",
            credentials,
        ))
        .relist_every(Duration::from_secs(3600)),
    );
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(&fhir)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        &fhir,
        "http://127.0.0.1:0",
    );
    // The first pass lists the (empty) bucket; the next ones read the queue.
    runner.tick().await.unwrap();

    put(&store, "drops/c.ndjson", "c").await;
    {
        let mut q = queue.lock().unwrap();
        q.waiting
            .push(("m-bad".into(), event("drops//b.ndjson", 40)));
        q.waiting.push(("m-c".into(), event("drops/c.ndjson", 40)));
    }
    runner.tick().await.unwrap();
    assert_eq!(*urls.lock().unwrap(), ["Patient/c"]);
    let q = queue.lock().unwrap();
    let mut deleted = q.deleted.clone();
    deleted.sort();
    assert_eq!(deleted, ["m-bad", "m-c"]);
    assert!(q.in_flight.is_empty());
}

/// An in-memory bucket that refuses to read the keys it is told to, as a bucket
/// answering `403` would: the error is not a "not found", so the pass fails.
#[derive(Debug, Default)]
struct Refusing {
    inner: InMemory,
    refused: Mutex<Vec<String>>,
    /// Keys whose read fails as an unreachable store's would.
    broken: Mutex<Vec<String>>,
}

impl std::fmt::Display for Refusing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Refusing({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Refusing {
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
        if self.refused.lock().unwrap().contains(&location.to_string()) {
            return Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "access denied".into(),
            });
        }
        if self.broken.lock().unwrap().contains(&location.to_string()) {
            return Err(object_store::Error::Generic {
                store: "Refusing",
                source: "connection reset".into(),
            });
        }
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

/// A runner over `store` whose queue is the stand-in at `sqs_base`, delivering
/// to the stand-in FHIR server at `fhir`; the bucket is listed again only after
/// an hour.
fn queued_runner(
    store: Arc<Refusing>,
    sqs_base: &str,
    fhir: &str,
    python: &'static str,
) -> (FeedRunner, Arc<Db>) {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: export\nname: Export\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\n",
        repo.join("transforms/fhir_passthrough.py").display().to_string().replace('\\', "/")
    ))
    .unwrap();
    let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
        key_id: "AKIATEST".into(),
        secret_key: "secret".into(),
        token: None,
    }));
    let source = Source::Object(
        ObjectSource::new(
            store,
            "drops",
            "drops/processed",
            "*.ndjson",
            Duration::ZERO,
        )
        .with_queue(SqsQueue::new(
            &format!("{sqs_base}/queue/drops"),
            "us-east-1",
            credentials,
        ))
        .relist_every(Duration::from_secs(3600)),
    );
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(fhir)),
        Arc::new(Alerter::new(db.clone(), None)),
        python,
        &repo.join("hie_runtime"),
        fhir,
        "http://127.0.0.1:0",
    );
    (runner, db)
}

/// The stand-ins a queued runner talks to: the queue and the FHIR server, with
/// what each received.
async fn stand_ins() -> (Shared, String, Arc<Mutex<Vec<String>>>, String) {
    let queue: Shared = Arc::default();
    let sqs_base = serve(
        Router::new()
            .route("/queue/drops", post(sqs))
            .with_state(queue.clone()),
    )
    .await;
    let urls: Arc<Mutex<Vec<String>>> = Arc::default();
    let fhir = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;
    (queue, sqs_base, urls, fhir)
}

/// Messages whose visibility timeout ran out: the queue hands them out again.
fn visible_again(queue: &Shared) {
    let mut q = queue.lock().unwrap();
    let back = std::mem::take(&mut q.in_flight);
    q.waiting.extend(back);
}

/// A pass that cannot fetch an announced object leaves its message in the
/// queue: the next pass deletes only the messages it received itself, and the
/// object is taken when its message comes back.
#[tokio::test]
async fn a_failed_pass_leaves_its_messages_in_the_queue() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let (queue, sqs_base, urls, fhir) = stand_ins().await;
    let store = Arc::new(Refusing::default());
    let (runner, db) = queued_runner(store.clone(), &sqs_base, &fhir, python);
    // The first pass lists the (empty) bucket; the next ones read the queue.
    runner.tick().await.unwrap();

    // Reading b fails: nothing is taken and its message is not deleted.
    put(&store.inner, "drops/b.ndjson", "b").await;
    store.refused.lock().unwrap().push("drops/b.ndjson".into());
    queue
        .lock()
        .unwrap()
        .waiting
        .push(("m-b".into(), event("drops/b.ndjson", 40)));
    runner.tick().await.unwrap();
    assert!(urls.lock().unwrap().is_empty());
    assert!(queue.lock().unwrap().deleted.is_empty());

    // The bucket answers again. Before its visibility timeout runs out, the
    // queue does not hand m-b out again: the next pass takes c alone, and
    // deletes c's message only.
    store.refused.lock().unwrap().clear();
    put(&store.inner, "drops/c.ndjson", "c").await;
    queue
        .lock()
        .unwrap()
        .waiting
        .push(("m-c".into(), event("drops/c.ndjson", 40)));
    runner.tick().await.unwrap();
    assert_eq!(*urls.lock().unwrap(), ["Patient/c"]);
    {
        let q = queue.lock().unwrap();
        assert_eq!(q.deleted, ["m-c"]);
        assert_eq!(
            q.in_flight,
            [("m-b".to_string(), event("drops/b.ndjson", 40))]
        );
    }

    // Its visibility timeout runs out: m-b comes back, and b is taken.
    visible_again(&queue);
    runner.tick().await.unwrap();
    assert_eq!(*urls.lock().unwrap(), ["Patient/c", "Patient/b"]);
    {
        let q = queue.lock().unwrap();
        assert_eq!(q.deleted, ["m-c", "m-b"]);
        assert!(q.in_flight.is_empty() && q.waiting.is_empty());
        assert_eq!(q.unsigned_calls, 0, "every call to the queue is signed");
    }
    assert_eq!(db.feed_counts("export").unwrap()["files"], 2);
}

/// An object the bucket refuses to hand over holds back no other, on a full
/// listing and on a pass that reads the queue: the rest are taken and their
/// messages deleted, and only the refused object's message stays in the queue.
/// Any other failure to fetch stops the pass, its messages left in the queue.
#[tokio::test]
async fn an_object_the_bucket_refuses_holds_back_no_other() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let (queue, sqs_base, urls, fhir) = stand_ins().await;
    let store = Arc::new(Refusing::default());
    // a sorts first and can never be read, as an object under a key the
    // source's identity may not use.
    put(&store.inner, "drops/a.ndjson", "a").await;
    put(&store.inner, "drops/b.ndjson", "b").await;
    store.refused.lock().unwrap().push("drops/a.ndjson".into());
    let (runner, db) = queued_runner(store.clone(), &sqs_base, &fhir, python);

    // The listing at start: b is taken although a fails before it.
    runner.tick().await.unwrap();
    assert_eq!(*urls.lock().unwrap(), ["Patient/b"]);

    // The queue announces a again, with c in the same message and d in its
    // own: c and d are taken. d's message is deleted; the one that announced a
    // and c stays, since a is not taken yet.
    put(&store.inner, "drops/c.ndjson", "c").await;
    put(&store.inner, "drops/d.ndjson", "d").await;
    let a_and_c = json!({"Records": [
        {"eventName": "ObjectCreated:Put", "s3": {"object": {"key": "drops/a.ndjson", "size": 40}}},
        {"eventName": "ObjectCreated:Put", "s3": {"object": {"key": "drops/c.ndjson", "size": 40}}},
    ]})
    .to_string();
    {
        let mut q = queue.lock().unwrap();
        q.waiting.push(("m-ac".into(), a_and_c));
        q.waiting.push(("m-d".into(), event("drops/d.ndjson", 40)));
    }
    runner.tick().await.unwrap();
    assert_eq!(
        *urls.lock().unwrap(),
        ["Patient/b", "Patient/c", "Patient/d"]
    );
    {
        let q = queue.lock().unwrap();
        assert_eq!(q.deleted, ["m-d"]);
        let kept: Vec<&str> = q.in_flight.iter().map(|(r, _)| r.as_str()).collect();
        assert_eq!(kept, ["m-ac"]);
    }

    // a can be read again when its message comes back: a is taken, c (already
    // archived) is gone, and the message is deleted.
    store.refused.lock().unwrap().clear();
    visible_again(&queue);
    runner.tick().await.unwrap();
    assert_eq!(
        *urls.lock().unwrap(),
        ["Patient/b", "Patient/c", "Patient/d", "Patient/a"]
    );
    {
        let q = queue.lock().unwrap();
        assert_eq!(q.deleted, ["m-d", "m-ac"]);
        assert!(q.in_flight.is_empty() && q.waiting.is_empty());
    }
    assert_eq!(db.feed_counts("export").unwrap()["files"], 4);

    // Reading e fails as if the bucket could not be reached: the pass stops
    // there, f is not tried, and both messages stay until they come back.
    put(&store.inner, "drops/e.ndjson", "e").await;
    put(&store.inner, "drops/f.ndjson", "f").await;
    store.broken.lock().unwrap().push("drops/e.ndjson".into());
    {
        let mut q = queue.lock().unwrap();
        q.waiting.push(("m-e".into(), event("drops/e.ndjson", 40)));
        q.waiting.push(("m-f".into(), event("drops/f.ndjson", 40)));
    }
    runner.tick().await.unwrap();
    assert_eq!(urls.lock().unwrap().len(), 4);
    assert_eq!(queue.lock().unwrap().deleted, ["m-d", "m-ac"]);
    store.broken.lock().unwrap().clear();
    visible_again(&queue);
    runner.tick().await.unwrap();
    assert_eq!(
        urls.lock().unwrap()[4..],
        ["Patient/e".to_string(), "Patient/f".to_string()]
    );
    assert_eq!(queue.lock().unwrap().deleted, ["m-d", "m-ac", "m-e", "m-f"]);
}

/// A pass that reads the queue and receives nothing does not clear a `spool`
/// alert: the message of the object that could not be written to disk comes
/// back, so that object may still be waiting.
#[tokio::test]
async fn a_quiet_queue_leaves_a_spool_alert_open() {
    let (_queue, sqs_base, _urls, fhir) = stand_ins().await;
    let store = Arc::new(Refusing::default());
    put(&store.inner, "drops/a.ndjson", "a").await;
    let bulk = tempfile::tempdir().unwrap();
    // A file where the spool directory goes.
    std::fs::write(bulk.path().join("spool"), "in the way").unwrap();
    let (runner, db) = queued_runner(store.clone(), &sqs_base, &fhir, "python3");
    let runner = runner.with_bulk_dir(bulk.path());
    let open = "SELECT id FROM alerts WHERE kind = 'spool' AND cleared_at IS NULL";

    // The listing at start cannot write a to disk.
    let _ = runner.tick().await;
    assert_eq!(db.query_json(open, []).unwrap().len(), 1);

    // a is gone, but this pass only reads the queue, which is quiet.
    store
        .inner
        .delete(&ObjectPath::from("drops/a.ndjson"))
        .await
        .unwrap();
    let _ = runner.tick().await;
    assert_eq!(db.query_json(open, []).unwrap().len(), 1);
}

/// A pass that reads the queue and writes another object to disk does not
/// clear a `spool` alert either: the message of the object that did not fit
/// is invisible meanwhile. The next full listing takes that object and clears
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_spool_alert_clears_at_the_next_listing_not_on_a_queue_pass() {
    let (queue, sqs_base, _urls, _fhir) = stand_ins().await;
    let store = Arc::new(InMemory::new());
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // Handed over as source objects: nothing runs a transform.
    let feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: export\nname: Export\nsource:\n  type: s3\n  bucket: unused\nformat: ndjson\ntransform: {}\ndelivery:\n  method: bulk_submit\n  bulk_from: source_objects\n",
        repo.join("transforms/fhir_passthrough.py").display().to_string().replace('\\', "/")
    ))
    .unwrap();
    let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
        key_id: "AKIATEST".into(),
        secret_key: "secret".into(),
        token: None,
    }));
    let relist = Duration::from_secs(3);
    let source = Source::Object(
        ObjectSource::new(
            store.clone(),
            "drops",
            "drops/processed",
            "*.ndjson",
            Duration::ZERO,
        )
        .with_queue(SqsQueue::new(
            &format!("{sqs_base}/queue/drops"),
            "us-east-1",
            credentials,
        ))
        .relist_every(relist),
    );
    let db = Arc::new(Db::in_memory().unwrap());
    let nowhere = "http://127.0.0.1:1";
    let bulk = tempfile::tempdir().unwrap();
    let runner = FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(nowhere)),
        Arc::new(Alerter::new(db.clone(), None)),
        "python3",
        &repo.join("hie_runtime"),
        nowhere,
        nowhere,
    )
    .with_bulk_dir(bulk.path());
    let open = "SELECT id FROM alerts WHERE kind = 'spool' AND cleared_at IS NULL";

    // The listing at start finds nothing; the relist is due `relist` after it
    // ends, which is some moment between these two instants.
    let before_listing = std::time::Instant::now();
    let _ = runner.tick().await;
    let after_listing = std::time::Instant::now();

    // x is announced but cannot be written to disk: its message stays in flight.
    std::fs::write(bulk.path().join("spool"), "in the way").unwrap();
    put(&store, "drops/x.ndjson", "x").await;
    queue
        .lock()
        .unwrap()
        .waiting
        .push(("m-x".into(), event("drops/x.ndjson", 40)));
    let _ = runner.tick().await;
    assert_eq!(db.query_json(open, []).unwrap().len(), 1);

    // The disk is free again; y is announced and taken, x is not.
    std::fs::remove_file(bulk.path().join("spool")).unwrap();
    put(&store, "drops/y.ndjson", "y").await;
    queue
        .lock()
        .unwrap()
        .waiting
        .push(("m-y".into(), event("drops/y.ndjson", 40)));
    let _ = runner.tick().await;
    assert!(
        before_listing.elapsed() < relist,
        "the passes so far must read the queue"
    );
    assert_eq!(db.feed_counts("export").unwrap()["files"], 1);
    assert_eq!(db.query_json(open, []).unwrap().len(), 1);

    // The next full listing takes x and clears the alert.
    tokio::time::sleep(relist.saturating_sub(after_listing.elapsed())).await;
    let _ = runner.tick().await;
    assert_eq!(db.feed_counts("export").unwrap()["files"], 2);
    assert_eq!(db.query_json(open, []).unwrap().len(), 0);
}

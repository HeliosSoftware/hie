//! HL7 v2 in: a file of messages through a folder source, and messages over
//! MLLP, each spooled to disk before its ACK and then delivered as a Patient.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use hie::alerts::Alerter;
use hie::db::Db;
use hie::fhir::FhirClient;
use hie::hl7;
use hie::pipeline::FeedRunner;
use hie::source::Source;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const A01: &str = "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120000||ADT^A01|MSG0001|P|2.5.1\rEVN|A01|20261021120000\rPID|1||12345^^^NORTH^MR||Doe^Jane^M||19800101|F\r";
const A08: &str = "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120100||ADT^A08|MSG0002|P|2.5.1\rEVN|A08|20261021120100\rPID|1||67890^^^NORTH^MR||Roe^Richard||19751231|M\r";
const ORU: &str = "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120200||ORU^R01|MSG0003|P|2.5.1\rPID|1||12345^^^NORTH^MR\rOBX|1|NM|2345-7^Glucose^LN||99|mg/dL\r";

type Urls = Arc<Mutex<Vec<(String, Value)>>>;

async fn batch(State(urls): State<Urls>, Json(bundle): Json<Value>) -> Json<Value> {
    let mut entries = Vec::new();
    for e in bundle["entry"].as_array().unwrap() {
        urls.lock().unwrap().push((
            e["request"]["url"].as_str().unwrap().to_string(),
            e["resource"].clone(),
        ));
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

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn runner(
    feed: hie::config::FeedConfig,
    source: Source,
    db: Arc<Db>,
    hfs: &str,
    python: &str,
) -> FeedRunner {
    FeedRunner::with_source(
        feed,
        source,
        db.clone(),
        Arc::new(FhirClient::new(hfs)),
        Arc::new(Alerter::new(db, None)),
        python,
        &repo().join("hie_runtime"),
        hfs,
        "http://127.0.0.1:0",
    )
}

#[tokio::test]
async fn a_file_of_messages_becomes_patients() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let urls: Urls = Arc::default();
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("inbox")).unwrap();
    // Three messages, one of them not an ADT, separated the way a file from a
    // Windows editor would be.
    std::fs::write(
        dir.path().join("inbox/adt.hl7"),
        format!(
            "{}\r\n\r\n{}\r\n{}",
            A01.replace('\r', "\r\n"),
            ORU.replace('\r', "\r\n"),
            A08.replace('\r', "\r\n")
        ),
    )
    .unwrap();
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: adt\nname: ADT\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.hl7\"\n  min_file_age_ms: 0\nformat: hl7v2\ntransform: transforms/hl7_adt_patient.py\n",
    )
    .unwrap();
    feed.resolve(&repo()).unwrap();
    if let hie::config::SourceConfig::Folder { path, .. } = &mut feed.source {
        *path = dir.path().join("inbox");
    }
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = runner(
        feed.clone(),
        Source::from_config(&feed).unwrap(),
        db.clone(),
        &hfs,
        python,
    );
    runner.tick().await.unwrap();

    let counts = db.feed_counts("adt").unwrap();
    assert_eq!(
        (counts["sent"].as_i64(), counts["rejected"].as_i64()),
        (Some(2), Some(1)),
        "{counts}"
    );
    let sent = urls.lock().unwrap();
    assert_eq!(sent[0].0, "Patient?identifier=urn:helios:hie:mrn|12345");
    assert_eq!(sent[0].1["name"][0]["family"], "Doe");
    assert_eq!(sent[0].1["name"][0]["given"][0], "Jane");
    assert_eq!(sent[0].1["birthDate"], "1980-01-01");
    assert_eq!(sent[0].1["gender"], "female");
    assert_eq!(sent[1].1["name"][0]["family"], "Roe");
    let rejected = db
        .query_json(
            "SELECT line, error, raw FROM records WHERE status = 'rejected'",
            [],
        )
        .unwrap();
    assert_eq!(rejected[0]["line"], 6);
    assert!(
        rejected[0]["error"]
            .as_str()
            .unwrap()
            .contains("not an ADT message: ORU^R01"),
        "{}",
        rejected[0]
    );
    assert_eq!(rejected[0]["raw"]["control_id"], "MSG0003");
    assert_eq!(rejected[0]["raw"]["segments"][2]["fields"][4], "99");
}

async fn send(stream: &mut tokio::net::TcpStream, message: &str) -> String {
    stream.write_all(&hl7::frame(message)).await.unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed before an ACK");
        buf.extend_from_slice(&chunk[..n]);
        if buf.ends_with(&hl7::END) {
            break;
        }
    }
    assert_eq!(buf[0], hl7::START);
    String::from_utf8(buf[1..buf.len() - 2].to_vec()).unwrap()
}

#[tokio::test]
async fn messages_over_mllp_are_spooled_acknowledged_and_delivered() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let urls: Urls = Arc::default();
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(urls.clone()),
    )
    .await;
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(&format!(
        "id: adt-mllp\nname: ADT over MLLP\nsource:\n  type: mllp\n  listen: 127.0.0.1:{port}\n  spool: spool\ntransform: transforms/hl7_adt_patient.py\n"
    ))
    .unwrap();
    feed.resolve(&repo()).unwrap();
    assert_eq!(feed.format, hie::config::Format::Hl7v2);
    if let hie::config::SourceConfig::Mllp { spool, .. } = &mut feed.source {
        *spool = dir.path().join("spool");
    }
    let db = Arc::new(Db::in_memory().unwrap());
    let runner = runner(
        feed.clone(),
        Source::from_config(&feed).unwrap(),
        db.clone(),
        &hfs,
        python,
    );

    // Nothing listens until the source starts.
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
    );
    runner.source().start().await.unwrap();
    runner.source().start().await.unwrap(); // again is fine

    let mut sender = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let ack = send(&mut sender, A01).await;
    assert!(ack.contains("|ACK^A01^ACK|"), "{ack}");
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");
    // Acknowledged means on disk.
    let spooled: Vec<_> = std::fs::read_dir(dir.path().join("spool"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(spooled.len(), 1);
    assert!(spooled[0].ends_with("-MSG0001.hl7"), "{spooled:?}");

    // Two in one write, then junk, on the same connection.
    let mut both = hl7::frame(A08);
    both.extend(hl7::frame(ORU));
    sender.write_all(&both).await.unwrap();
    let mut acks = String::new();
    while acks.matches("MSA|").count() < 2 {
        let mut chunk = [0u8; 4096];
        let n = sender.read(&mut chunk).await.unwrap();
        acks.push_str(&String::from_utf8_lossy(&chunk[..n]));
    }
    assert!(
        acks.contains("MSA|AA|MSG0002|") && acks.contains("MSA|AA|MSG0003|"),
        "{acks}"
    );
    let nack = send(&mut sender, "hello, not HL7").await;
    assert!(nack.contains("MSA|AR||"), "{nack}");
    assert!(nack.contains("MSH segment"), "{nack}");

    // A pass takes the spool: two Patients, the ORU rejected by the transform.
    runner.tick().await.unwrap();
    let counts = db.feed_counts("adt-mllp").unwrap();
    assert_eq!(
        (
            counts["files"].as_i64(),
            counts["sent"].as_i64(),
            counts["rejected"].as_i64()
        ),
        (Some(3), Some(2), Some(1)),
        "{counts}"
    );
    assert_eq!(urls.lock().unwrap()[1].1["name"][0]["family"], "Roe");
    assert!(
        dir.path()
            .join("spool/processed")
            .read_dir()
            .unwrap()
            .count()
            == 3
    );

    // The same message again is a duplicate, not a second Patient update.
    let ack = send(&mut sender, A01).await;
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"));
    runner.tick().await.unwrap();
    let counts = db.feed_counts("adt-mllp").unwrap();
    assert_eq!(
        (counts["duplicate_files"].as_i64(), counts["sent"].as_i64()),
        (Some(1), Some(2))
    );

    let probe = runner.source().probe().await.unwrap();
    assert!(probe.reachable);
    assert_eq!(probe.objects, 0);
}

/// The connection test of a running MLLP source, through the API: its port is
/// held by its own listener, so the test does not try it again and counts what
/// waits in the spool, nothing while no message has made it. A definition that
/// is not that source's is still told the port is taken.
#[tokio::test]
async fn the_connection_test_of_a_running_mllp_source_does_not_try_its_own_port() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(Urls::default()),
    )
    .await;
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::copy(
        repo().join("transforms/hl7_adt_patient.py"),
        root.join("transforms/hl7_adt_patient.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (_manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    let api = serve(hie::api::router(state)).await;
    let http = reqwest::Client::new();

    let definition = json!({
        "id": "adt", "name": "ADT over MLLP",
        "source": {"type": "mllp", "listen": format!("127.0.0.1:{port}"), "spool": "spool", "poll_seconds": 3600},
        "transform": "transforms/hl7_adt_patient.py",
    });
    let created = http
        .post(format!("{api}/api/sources"))
        .json(&definition)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    // Paused, the source listens and spools but takes nothing. A check asked
    // for after the pause is answered by a pass that starts the listener first.
    let paused = http
        .post(format!("{api}/api/sources/adt/pause"))
        .json(&json!({"by": "test"}))
        .send()
        .await
        .unwrap();
    assert!(paused.status().is_success(), "{}", paused.status());
    let check = http
        .post(format!("{api}/api/sources/adt/check-now"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["check_id"]
        .as_i64()
        .unwrap();
    let started = std::time::Instant::now();
    let answered = loop {
        let v: Value = http
            .get(format!("{api}/api/checks/{check}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if v["status"] != "pending" {
            break v;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "the check was not answered"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    assert_eq!(answered["status"], "failed", "{answered}");

    let test = |body: Value| {
        let (http, api) = (http.clone(), api.clone());
        async move {
            http.post(format!("{api}/api/sources/test"))
                .json(&body)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    // Its own definition with a spool no message has made yet: nothing waits.
    let mut unspooled = definition.clone();
    unspooled["source"]["spool"] = json!("spool-new");
    let own = test(unspooled).await;
    assert_eq!(
        (own["reachable"].as_bool(), own["objects"].as_u64()),
        (Some(true), Some(0)),
        "{own}"
    );
    // A spool that can never be made (under a file) is not taken for empty.
    let mut unusable = definition.clone();
    unusable["source"]["spool"] = json!("hie.yaml/spool");
    let own = test(unusable).await;
    assert_eq!(own["reachable"].as_bool(), Some(false), "{own}");

    let mut sender = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let ack = send(&mut sender, A01).await;
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");
    // The source's own full definition: its port is its own.
    let own = test(definition.clone()).await;
    assert_eq!(
        (own["reachable"].as_bool(), own["objects"].as_u64()),
        (Some(true), Some(1)),
        "{own}"
    );
    // The same settings without an id, or under another id, are not that
    // source: the port is taken.
    let mut other = definition.clone();
    other["id"] = json!("other");
    for body in [json!({"source": definition["source"]}), other] {
        let probe = test(body).await;
        assert_eq!(probe["reachable"].as_bool(), Some(false), "{probe}");
        assert!(
            probe["newest_at"]
                .as_str()
                .is_some_and(|m| m.contains(&format!("127.0.0.1:{port}"))),
            "{probe}"
        );
    }
    // The running listener still takes new connections.
    let mut sender = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let ack = send(&mut sender, A08).await;
    assert!(ack.ends_with("MSA|AA|MSG0002|\r"), "{ack}");
}

#[test]
fn an_mllp_source_is_checked_on_resolve() {
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: x\nname: X\nsource:\n  type: mllp\n  listen: \"2575\"\ntransform: transforms/hl7_adt_patient.py\n",
    )
    .unwrap();
    let err = format!("{:#}", feed.resolve(&repo()).unwrap_err());
    assert!(err.contains("0.0.0.0:2575"), "{err}");
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: x\nname: X\nsource:\n  type: mllp\n  listen: 0.0.0.0:2575\ntransform: transforms/hl7_adt_patient.py\ndelivery:\n  method: bulk_submit\n  bulk_from: source_objects\n",
    )
    .unwrap();
    let err = format!("{:#}", feed.resolve(&repo()).unwrap_err());
    assert!(
        err.contains("mllp source has no file for HFS to fetch"),
        "{err}"
    );
    let mut feed: hie::config::FeedConfig = serde_yaml::from_str(
        "id: x\nname: X\nsource:\n  type: mllp\n  listen: 0.0.0.0:2575\ntransform: transforms/hl7_adt_patient.py\n",
    )
    .unwrap();
    feed.resolve(&repo()).unwrap();
    assert_eq!(
        feed.source.describe(),
        format!(
            "mllp://0.0.0.0:2575 (spool {})",
            repo().join("spool").display()
        )
    );
}

/// An engine behind its API with no source yet, in its own folder. The
/// manager is kept so its runners live as long as the test.
struct Engine {
    api: String,
    http: reqwest::Client,
    root: tempfile::TempDir,
    _manager: Arc<hie::manager::SourceManager>,
}

async fn engine(python: &str) -> Engine {
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(Urls::default()),
    )
    .await;
    engine_with(python, &hfs).await
}

/// An engine as `engine` builds it, delivering to the FHIR server at `hfs`.
async fn engine_with(python: &str, hfs: &str) -> Engine {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("transforms")).unwrap();
    std::fs::copy(
        repo().join("transforms/hl7_adt_patient.py"),
        root.path().join("transforms/hl7_adt_patient.py"),
    )
    .unwrap();
    std::fs::write(
        root.path().join("hie.yaml"),
        format!("fhir_base_url: {hfs}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.path().join("hie.yaml")).unwrap();
    let (manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    Engine {
        api: serve(hie::api::router(state)).await,
        http: reqwest::Client::new(),
        root,
        _manager: manager,
    }
}

fn free_port() -> u16 {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap().port()
}

fn mllp_definition(port: u16, spool: &str) -> Value {
    json!({
        "id": "adt", "name": "ADT over MLLP",
        "source": {"type": "mllp", "listen": format!("127.0.0.1:{port}"), "spool": spool, "poll_seconds": 3600},
        "transform": "transforms/hl7_adt_patient.py",
    })
}

/// Whether the port reaches the wanted state, accepting connections or not,
/// within `within`.
async fn port_reaches(port: u16, accepting: bool, within: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + within;
    loop {
        let open = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok();
        if open == accepting {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// The acknowledgement of `message` on a new connection, or `None` when no
/// one listens or the connection ends first.
async fn try_send(port: u16, message: &str) -> Option<String> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .ok()?;
    stream.write_all(&hl7::frame(message)).await.ok()?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    while !buf.ends_with(&hl7::END) {
        let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut chunk))
            .await
            .ok()?
            .ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(String::from_utf8_lossy(&buf[1..buf.len() - 2]).into_owned())
}

/// The messages a spool folder received: waiting, or taken by a pass.
fn spooled(dir: &std::path::Path) -> usize {
    let count = |dir: &std::path::Path| {
        std::fs::read_dir(dir).map_or(0, |entries| {
            entries
                .filter(|e| {
                    e.as_ref()
                        .is_ok_and(|e| e.file_name().to_string_lossy().ends_with(".hl7"))
                })
                .count()
        })
    };
    count(dir) + count(&dir.join("processed"))
}

/// Deleting an MLLP source closes its port and the connections it had open:
/// nothing acknowledges a message for a source that is gone.
#[tokio::test]
async fn deleting_an_mllp_source_closes_its_port_and_its_connections() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let e = engine(python).await;
    let port = free_port();
    let created = e
        .http
        .post(format!("{}/api/sources", e.api))
        .json(&mllp_definition(port, "spool"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert!(
        port_reaches(port, true, std::time::Duration::from_secs(20)).await,
        "the source never listened on {port}"
    );
    let mut held = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let ack = send(&mut held, A01).await;
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");

    let deleted = e
        .http
        .delete(format!("{}/api/sources/adt", e.api))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 204);
    // Once the delete has answered, the connection opened before it is closed:
    // a message sent on it is not acknowledged.
    let _ = held.write_all(&hl7::frame(A08)).await;
    let mut chunk = [0u8; 4096];
    let answer =
        tokio::time::timeout(std::time::Duration::from_secs(5), held.read(&mut chunk)).await;
    assert!(
        matches!(answer, Ok(Ok(0)) | Ok(Err(_))),
        "a connection of the deleted source still answers: {answer:?}"
    );
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err(),
        "127.0.0.1:{port} still accepts connections after the source was deleted"
    );
    assert_eq!(spooled(&e.root.path().join("spool")), 1);
}

/// Replacing an MLLP source hands its port to the new definition: the old
/// listener stops with the old runner, and the new one listens on the same
/// address, spools where its definition says, and raises no `listener` alert.
#[tokio::test]
async fn replacing_an_mllp_source_hands_its_port_to_the_new_definition() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let e = engine(python).await;
    let port = free_port();
    let created = e
        .http
        .post(format!("{}/api/sources", e.api))
        .json(&mllp_definition(port, "spool-a"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert!(
        port_reaches(port, true, std::time::Duration::from_secs(20)).await,
        "the source never listened on {port}"
    );
    let ack = try_send(port, A01).await.expect("an acknowledgement");
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");
    let (a, b) = (e.root.path().join("spool-a"), e.root.path().join("spool-b"));
    assert_eq!(spooled(&a), 1);

    let replaced = e
        .http
        .put(format!("{}/api/sources/adt", e.api))
        .json(&mllp_definition(port, "spool-b"))
        .send()
        .await
        .unwrap();
    assert!(replaced.status().is_success(), "{}", replaced.status());
    // Once the old runner has ended, the new one takes the port: what is sent
    // from then on goes to the new spool.
    let started = std::time::Instant::now();
    while spooled(&b) == 0 {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "after the replace, messages still go to the old spool ({} there)",
            spooled(&a)
        );
        let _ = try_send(port, A08).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let before = spooled(&a);
    let ack = try_send(port, ORU).await.expect("an acknowledgement");
    assert!(ack.ends_with("MSA|AA|MSG0003|\r"), "{ack}");
    assert_eq!((spooled(&a), spooled(&b)), (before, 2));
    let alerts: Value = e
        .http
        .get(format!("{}/api/alerts?source=adt", e.api))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let listener: Vec<_> = alerts["alerts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["kind"] == "listener")
        .collect();
    assert!(listener.is_empty(), "{listener:?}");
}

/// A FHIR server that holds every request until the test lets it answer, and
/// says when the first one has arrived.
#[derive(Clone)]
struct Held {
    arrived: Arc<tokio::sync::Notify>,
    gate: Arc<tokio::sync::Semaphore>,
}

async fn held_batch(State(held): State<Held>, Json(bundle): Json<Value>) -> Json<Value> {
    held.arrived.notify_one();
    let _permit = held.gate.acquire().await.unwrap();
    let entries: Vec<Value> = bundle["entry"]
        .as_array()
        .unwrap()
        .iter()
        .map(|_| json!({"response": {"status": "201 Created"}}))
        .collect();
    Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries}))
}

/// A source deleted while its runner waits on a delivery stops listening at
/// once, not when the runner has finished that record.
#[tokio::test]
async fn an_mllp_source_deleted_during_a_delivery_stops_listening_at_once() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let held = Held {
        arrived: Arc::default(),
        gate: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let hfs = serve(
        Router::new()
            .route("/", post(held_batch))
            .with_state(held.clone()),
    )
    .await;
    let e = engine_with(python, &hfs).await;
    let port = free_port();
    let created = e
        .http
        .post(format!("{}/api/sources", e.api))
        .json(&mllp_definition(port, "spool"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert!(
        port_reaches(port, true, std::time::Duration::from_secs(20)).await,
        "the source never listened on {port}"
    );
    let ack = try_send(port, A01).await.expect("an acknowledgement");
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");
    let checked = e
        .http
        .post(format!("{}/api/sources/adt/check-now", e.api))
        .send()
        .await
        .unwrap();
    assert_eq!(checked.status(), 202);
    tokio::time::timeout(std::time::Duration::from_secs(30), held.arrived.notified())
        .await
        .expect("the delivery never reached the FHIR server");

    let asked = std::time::Instant::now();
    let deleted = e
        .http
        .delete(format!("{}/api/sources/adt", e.api))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 204);
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err(),
        "127.0.0.1:{port} still accepts connections while the deleted source's runner delivers"
    );
    assert!(
        asked.elapsed() < std::time::Duration::from_secs(5),
        "the delete took {:?}",
        asked.elapsed()
    );
    held.gate.add_permits(1000);
}

/// A replace that keeps the address and the spool keeps the listener: a
/// message is acknowledged while the old runner still waits on a delivery, and
/// the new runner, once it runs, raises no `listener` alert.
#[tokio::test]
async fn a_replace_that_keeps_the_address_and_spool_keeps_listening() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found");
        return;
    };
    let held = Held {
        arrived: Arc::default(),
        gate: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let hfs = serve(
        Router::new()
            .route("/", post(held_batch))
            .with_state(held.clone()),
    )
    .await;
    let e = engine_with(python, &hfs).await;
    let port = free_port();
    let created = e
        .http
        .post(format!("{}/api/sources", e.api))
        .json(&mllp_definition(port, "spool"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert!(
        port_reaches(port, true, std::time::Duration::from_secs(20)).await,
        "the source never listened on {port}"
    );
    let ack = try_send(port, A01).await.expect("an acknowledgement");
    assert!(ack.ends_with("MSA|AA|MSG0001|\r"), "{ack}");
    let checked = e
        .http
        .post(format!("{}/api/sources/adt/check-now", e.api))
        .send()
        .await
        .unwrap();
    assert_eq!(checked.status(), 202);
    tokio::time::timeout(std::time::Duration::from_secs(30), held.arrived.notified())
        .await
        .expect("the delivery never reached the FHIR server");

    let mut renamed = mllp_definition(port, "spool");
    renamed["name"] = json!("ADT over MLLP, renamed");
    let replaced = e
        .http
        .put(format!("{}/api/sources/adt", e.api))
        .json(&renamed)
        .send()
        .await
        .unwrap();
    assert!(replaced.status().is_success(), "{}", replaced.status());
    // The old runner still waits on its delivery; the port still answers.
    let ack = try_send(port, A08)
        .await
        .expect("no acknowledgement while the old runner finishes");
    assert!(ack.ends_with("MSA|AA|MSG0002|\r"), "{ack}");

    held.gate.add_permits(1000);
    // A check the new runner's pass answers: that pass started the source.
    let check = e
        .http
        .post(format!("{}/api/sources/adt/check-now", e.api))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["check_id"]
        .as_i64()
        .unwrap();
    let started = std::time::Instant::now();
    loop {
        let v: Value = e
            .http
            .get(format!("{}/api/checks/{check}", e.api))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if v["status"] != "pending" {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(30),
            "the check was not answered"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let ack = try_send(port, ORU).await.expect("an acknowledgement");
    assert!(ack.ends_with("MSA|AA|MSG0003|\r"), "{ack}");
    let alerts: Value = e
        .http
        .get(format!("{}/api/alerts?source=adt", e.api))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let listener: Vec<_> = alerts["alerts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["kind"] == "listener")
        .collect();
    assert!(listener.is_empty(), "{listener:?}");
}

//! `GET /api/loads` over a real listener: the loads of every source, newest
//! first, filtered, a page at a time while new loads arrive. The loads reach
//! their states through the store calls the pipeline itself makes; the last
//! test runs a real source, deletes it and creates its id again.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hie::db::{Admission, Db, Delivery, NewFile, WorkItem};
use serde_json::{Value, json};

struct Engine {
    api: String,
    http: reqwest::Client,
    db: Arc<Db>,
    dir: tempfile::TempDir,
}

async fn serve(router: axum::Router) -> String {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("hie=warn")
        .with_test_writer()
        .try_init();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

/// An engine with no source running: what the tests list is what they store.
async fn engine() -> Engine {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("hie.yaml"),
        "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&dir.path().join("hie.yaml")).unwrap();
    let (_manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    let db = state.db.clone();
    let api = serve(hie::api::router(state)).await;
    Engine {
        api,
        http: reqwest::Client::new(),
        db,
        dir,
    }
}

impl Engine {
    async fn get(&self, path: &str) -> (u16, Value) {
        let r = self
            .http
            .get(format!("{}{path}", self.api))
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.json().await.unwrap())
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let r = self
            .http
            .post(format!("{}{path}", self.api))
            .json(&body)
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.json().await.unwrap())
    }

    /// Every row of the load's records, and how many events name the load.
    fn stored(&self, file: i64) -> (Vec<Value>, Value) {
        let rows = self
            .db
            .query_json(
                "SELECT * FROM records WHERE file_id = $1 ORDER BY id",
                hie::db::params![file],
            )
            .unwrap();
        let events = self
            .db
            .query_json(
                "SELECT COUNT(*) AS n FROM events WHERE load_id = $1",
                hie::db::params![file],
            )
            .unwrap()[0]["n"]
            .clone();
        (rows, events)
    }

    async fn page(&self, query: &str) -> Value {
        let (status, body) = self.get(&format!("/api/loads?{query}")).await;
        assert_eq!(status, 200, "{query}: {body}");
        body
    }

    /// Every id a walk returns, following `next_cursor` from the first page.
    async fn walk(&self, query: &str) -> Vec<i64> {
        let mut ids = Vec::new();
        let mut cursor = String::new();
        loop {
            let page = self.page(&format!("{query}&cursor={cursor}")).await;
            ids.extend(ids_of(&page));
            match page["next_cursor"].as_str() {
                Some(next) => cursor = next.to_string(),
                None => return ids,
            }
        }
    }

    /// A load of `source` being processed, with `rows` records; the lines in
    /// `bad` did not parse, so they are rejected as they are stored.
    fn load(&self, source: &str, name: &str, rows: i64, bad: &[i64]) -> i64 {
        let id = self
            .db
            .insert_file(
                source,
                &format!("{source} feed"),
                name,
                &format!("sha-{source}-{name}"),
                10,
                "processing",
                None,
                None,
                None,
            )
            .unwrap();
        let rows: Vec<(i64, Value, Option<String>)> = (1..=rows)
            .map(|line| {
                let error = bad
                    .contains(&line)
                    .then(|| format!("line {line} is not CSV"));
                (line, json!({"line": line}), error)
            })
            .collect();
        if !rows.is_empty() {
            self.db.insert_records(id, source, &rows).unwrap();
        }
        id
    }

    /// The id of the record at `line` of load `file`.
    fn record(&self, file: i64, line: i64) -> i64 {
        self.db
            .query_json(
                "SELECT id FROM records WHERE file_id = $1 AND line = $2",
                hie::db::params![file, line],
            )
            .unwrap()[0]["id"]
            .as_i64()
            .unwrap()
    }

    /// The record at `line` of load `file` as the pipeline selects it, among
    /// those of its source that are `received` or due for delivery.
    fn item(&self, file: i64, line: i64, received: bool) -> WorkItem {
        let id = self.record(file, line);
        let source = self
            .db
            .query_json(
                "SELECT feed_id FROM records WHERE id = $1",
                hie::db::params![id],
            )
            .unwrap()[0]["feed_id"]
            .as_str()
            .unwrap()
            .to_string();
        let items = if received {
            self.db.received_records(&source, 10_000)
        } else {
            self.db.due_records(&source, 10_000)
        };
        items.unwrap().into_iter().find(|i| i.id == id).unwrap()
    }

    /// Transformed, through the same guarded write the pipeline makes.
    fn transform(&self, file: i64, line: i64) {
        let item = self.item(file, line, true);
        assert!(self.db.mark_transformed(&item, &json!([]), None).unwrap());
    }

    fn send(&self, file: i64, line: i64) {
        self.transform(file, line);
        let item = self.item(file, line, false);
        self.db
            .delivered(&[(&item, Delivery::Sent(&json!({"status": "201"})))])
            .unwrap();
    }

    fn reject(&self, file: i64, line: i64, reason: &str) {
        let id = self.record(file, line);
        self.db.mark_rejected(id, "data", reason, None).unwrap();
    }

    /// Waiting for another attempt after a delivery that may yet pass.
    fn defer(&self, file: i64, line: i64) {
        self.transform(file, line);
        let item = self.item(file, line, false);
        self.db
            .delivered(&[(
                &item,
                Delivery::Deferred {
                    attempts: 1,
                    next_attempt_at: i64::MAX,
                    error: "503 from the server",
                },
            )])
            .unwrap();
    }

    fn duplicate(&self, source: &str, name: &str, of: i64) -> i64 {
        self.db
            .insert_file(
                source,
                &format!("{source} feed"),
                name,
                "sha-dup",
                10,
                "duplicate",
                Some(of),
                None,
                None,
            )
            .unwrap()
    }
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn ids_of(page: &Value) -> Vec<i64> {
    page["loads"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["id"].as_i64().unwrap())
        .collect()
}

#[tokio::test]
async fn loads_of_every_source_come_newest_first_with_the_per_source_fields() {
    let e = engine().await;
    let a1 = e.load("alpha", "a1.csv", 3, &[2]);
    let b1 = e.load("beta", "b1.csv", 2, &[]);
    let a2 = e.load("alpha", "a2.csv", 1, &[]);
    e.send(a1, 1);
    e.send(b1, 1);
    e.send(b1, 2);
    e.db.finish_files("beta").unwrap();

    let page = e.page("").await;
    assert_eq!(ids_of(&page), [a2, b1, a1]);
    assert_eq!(page["next_cursor"], Value::Null);

    // Each load has exactly the fields its source's list gives it, and the one-load
    // answer the same with its failures.
    for (source, ids) in [("alpha", [a2, a1].as_slice()), ("beta", &[b1])] {
        let (status, own) = e.get(&format!("/api/sources/{source}/loads")).await;
        assert_eq!(status, 200);
        assert_eq!(own["files"], own["loads"], "the legacy envelope stays");
        assert_eq!(ids_of(&own), ids);
        for load in own["loads"].as_array().unwrap() {
            let across = page["loads"]
                .as_array()
                .unwrap()
                .iter()
                .find(|l| l["id"] == load["id"])
                .unwrap();
            assert_eq!(across, load);
            let (_, mut one) = e.get(&format!("/api/loads/{}", load["id"])).await;
            assert!(one["failures"].is_array());
            one.as_object_mut().unwrap().remove("failures");
            assert_eq!(&one, load);
        }
    }
    let a1 = page["loads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["id"] == a1)
        .unwrap();
    assert_eq!(a1["source_id"], "alpha");
    assert_eq!(a1["source_name"], "alpha feed");
    assert_eq!(
        (
            &a1["records"],
            &a1["sent"],
            &a1["rejected"],
            &a1["in_progress"]
        ),
        (&json!(3), &json!(1), &json!(1), &json!(1))
    );
    assert_eq!(a1["status"], "processing");
    assert_eq!(a1["failed"], true);
    assert_eq!(
        a1["method"],
        Value::Null,
        "no source is registered under alpha"
    );

    // The per-source list keeps its own limit: no cursor, no bound.
    let (_, one) = e.get("/api/sources/alpha/loads?limit=1").await;
    assert_eq!(ids_of(&one), [a2]);
    assert!(one.get("next_cursor").is_none());
}

/// Rows of a deleted source are not put back: no runner would take them, and
/// why each one failed would be lost.
#[tokio::test]
async fn rows_of_a_deleted_source_are_not_put_back() {
    let e = engine().await;
    let load = e.load("gone", "a.csv", 2, &[1, 2]);
    e.db.finish_files("gone").unwrap();
    let record = e.record(load, 1);
    let before = (e.get(&format!("/api/loads/{load}")).await, e.stored(load));
    assert_eq!(before.0.1["status"], "done");

    for (path, body) in [
        (format!("/api/loads/{load}/retry"), json!({})),
        (
            format!("/api/loads/{load}/retry"),
            json!({"reason": "line 1 is not CSV"}),
        ),
        (format!("/api/records/{record}/reprocess"), json!({})),
        (
            format!("/api/records/{record}/reprocess"),
            json!({"raw": {"line": "1"}}),
        ),
    ] {
        let (status, refused) = e.post(&path, body.clone()).await;
        assert_eq!(status, 409, "{path} {body}: {refused}");
        assert_eq!(refused["code"], "source_deleted", "{path} {body}");
        assert!(refused["error"].as_str().unwrap().contains("gone"));
    }
    let after = (e.get(&format!("/api/loads/{load}")).await, e.stored(load));
    assert_eq!(after, before, "nothing changed");

    // What does not exist is still not found.
    for path in ["/api/loads/999999/retry", "/api/records/999999/reprocess"] {
        assert_eq!(e.post(path, json!({})).await.0, 404, "{path}");
    }
}

/// Nor are they when the id now belongs to a `manifest` source, which runs no
/// rows: they wait for a source of a kind that does.
#[tokio::test]
async fn rows_whose_id_is_now_a_manifest_sources_are_not_put_back() {
    let e = engine().await;
    let load = e.load("reused", "a.csv", 2, &[1, 2]);
    e.db.finish_files("reused").unwrap();
    let record = e.record(load, 1);
    let manifest = json!({"id": "reused", "name": "Reused", "source": {"type": "manifest"}});
    let (status, body) = e.post("/api/sources", manifest).await;
    assert_eq!(status, 201, "{body}");
    let before = (e.get(&format!("/api/loads/{load}")).await, e.stored(load));
    assert_eq!(before.0.1["source_deleted"], false);

    let retry = format!("/api/loads/{load}/retry");
    let reprocess = format!("/api/records/{record}/reprocess");
    for (path, body) in [
        (&retry, json!({})),
        (&retry, json!({"reason": "line 1 is not CSV"})),
        (&reprocess, json!({})),
        (&reprocess, json!({"raw": {"line": "1"}})),
    ] {
        let (status, refused) = e.post(path, body.clone()).await;
        assert_eq!(status, 409, "{path} {body}: {refused}");
        assert_eq!(refused["code"], "not_retryable", "{path} {body}");
        assert!(refused["error"].as_str().unwrap().contains("reused"));
    }
    let after = (e.get(&format!("/api/loads/{load}")).await, e.stored(load));
    assert_eq!(after, before, "nothing changed");
}

/// A source this instance does not run is not deleted while another instance
/// holds it, or while a definition of it is on disk for the next start.
#[tokio::test]
async fn a_source_run_elsewhere_or_waiting_for_a_start_is_not_deleted() {
    let e = engine().await;
    let deleted = async |load: i64| {
        let page = e.page("").await;
        let listed = page["loads"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["id"] == load)
            .unwrap()["source_deleted"]
            .clone();
        let (_, one) = e.get(&format!("/api/loads/{load}")).await;
        assert_eq!(one["source_deleted"], listed);
        listed
    };

    let held = e.load("held", "a.csv", 1, &[1]);
    assert_eq!(deleted(held).await, true);
    assert!(e.db.acquire_lease("held", "another", 60_000).unwrap());
    assert_eq!(deleted(held).await, false);
    let (status, body) = e.post(&format!("/api/loads/{held}/retry"), json!({})).await;
    assert_eq!((status, &body["retried"]), (202, &json!(1)));
    // Its holder deleted it and waits for its runner to end: the lease is still
    // there, and nothing new would be run under it.
    e.db.delete_source("held", "another").unwrap();
    assert!(e.db.lease("held").unwrap().is_some());
    assert_eq!(deleted(held).await, true);
    let retry = format!("/api/loads/{held}/retry");
    assert_eq!(e.post(&retry, json!({})).await.0, 409);
    // Created again there.
    e.db.source_starts("held", "another").unwrap();
    assert_eq!(deleted(held).await, false);
    // The lease of an instance that stopped renewing it holds nothing.
    assert!(e.db.acquire_lease("held", "another", -1).unwrap());
    assert_eq!(deleted(held).await, true);

    // Its file may have any name, and need not be one that starts.
    let waiting = e.load("waiting", "b.csv", 1, &[1]);
    assert_eq!(deleted(waiting).await, true);
    let sources = e.dir.path().join("sources");
    std::fs::create_dir_all(&sources).unwrap();
    std::fs::write(sources.join("other-name.yaml"), "id: waiting\n").unwrap();
    assert_eq!(deleted(waiting).await, false);
    let record = e.record(waiting, 1);
    let (status, body) = e
        .post(&format!("/api/records/{record}/reprocess"), json!({}))
        .await;
    assert_eq!(status, 202, "{body}");
}

/// When it cannot be told whether the source was deleted, or the store cannot
/// take the change, the rows stay as they are.
#[tokio::test]
async fn rows_stay_when_the_check_or_the_store_fails() {
    let e = engine().await;
    let load = e.load("gone", "a.csv", 1, &[1]);
    e.db.finish_files("gone").unwrap();
    let paths = [
        format!("/api/loads/{load}/retry"),
        format!("/api/records/{}/reprocess", e.record(load, 1)),
    ];
    let before = e.stored(load);

    // A source file that cannot be read may define the source.
    let unreadable = e.dir.path().join("sources/unrelated.yaml");
    std::fs::create_dir_all(&unreadable).unwrap();
    for path in &paths {
        let (status, refused) = e.post(path, json!({})).await;
        assert_eq!(status, 500, "{path}: {refused}");
        let sentence = refused["error"].as_str().unwrap();
        assert!(sentence.contains("sources folder"), "{sentence}");
        assert!(!sentence.contains("unrelated"), "{sentence}");
    }
    assert_eq!(e.stored(load), before);
    let (status, read) = e.get(&format!("/api/loads/{load}")).await;
    assert_eq!((status, &read["source_deleted"]), (200, &json!(false)));
    std::fs::remove_dir(&unreadable).unwrap();

    if e.db.is_postgres() {
        eprintln!("SQLite only: the lock is a SQLite write lock");
        return;
    }
    assert!(e.db.acquire_lease("gone", "another", 60_000).unwrap());
    e.db.set_busy_timeout(Duration::from_millis(50));
    let blocker = rusqlite::Connection::open(e.dir.path().join("data/hie.db")).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    for path in &paths {
        let (status, refused) = e.post(path, json!({})).await;
        assert_eq!((status, &refused["code"]), (503, &json!("store_busy")));
    }
    blocker.execute_batch("ROLLBACK").unwrap();
    assert_eq!(e.stored(load), before);
}

#[tokio::test]
async fn loads_are_filtered_by_source_status_and_failing_now() {
    let e = engine().await;
    // Done, every row sent.
    let clean = e.load("alpha", "clean.csv", 2, &[]);
    e.send(clean, 1);
    e.send(clean, 2);
    // Done with a rejected row.
    let rejected = e.load("alpha", "rejected.csv", 2, &[]);
    e.send(rejected, 1);
    e.reject(rejected, 2, "value 'high' is not a number");
    e.db.finish_files("alpha").unwrap();
    // Still in progress, with a row that did not parse.
    let parsing = e.load("alpha", "parsing.csv", 3, &[1]);
    // In progress, a row waiting for another delivery attempt: not failing.
    let waiting = e.load("beta", "waiting.csv", 1, &[]);
    e.defer(waiting, 1);
    // A file that could not be read.
    let unreadable = e.load("beta", "unreadable.csv", 0, &[]);
    e.db.fail_file(unreadable, "not UTF-8").unwrap();
    // The same content again: no rows, and not failing for its original's rows.
    let duplicate = e.duplicate("alpha", "rejected-again.csv", rejected);
    // A bulk load whose rows were refused before submission.
    let refused = e.load("beta", "refused.ndjson", 1, &[]);
    e.transform(refused, 1);
    e.db.reject_unsubmitted(refused, "server", "the server refused the submission")
        .unwrap();
    // A zip: recorded as unpacked, done once a pass finishes it.
    let zip =
        e.db.insert_file(
            "beta",
            "beta feed",
            "drop.zip",
            "sha-zip",
            10,
            "unpacked",
            None,
            None,
            None,
        )
        .unwrap();

    for limit in [1, 2, 50] {
        assert_eq!(
            e.walk(&format!("status=failed&limit={limit}")).await,
            [refused, unreadable, parsing, rejected],
            "limit {limit}"
        );
    }
    assert_eq!(
        e.walk("status=failed&source=alpha").await,
        [parsing, rejected]
    );
    assert_eq!(
        e.walk("status=failed&source=beta").await,
        [refused, unreadable]
    );
    assert_eq!(e.walk("status=unreadable").await, [unreadable]);
    assert_eq!(e.walk("status=duplicate").await, [duplicate]);
    assert_eq!(e.walk("status=unpacked").await, [zip]);
    assert_eq!(e.walk("status=done").await, [rejected, clean]);
    assert_eq!(
        e.walk("status=processing&source=beta").await,
        [refused, waiting]
    );
    assert_eq!(
        e.walk("source=alpha").await,
        [duplicate, parsing, rejected, clean]
    );
    assert_eq!(e.walk("source=nobody").await, Vec::<i64>::new());
    e.db.finish_files("beta").unwrap();
    assert_eq!(e.walk("status=unpacked").await, Vec::<i64>::new());
    assert_eq!(e.walk("status=done&source=beta").await, [zip, refused]);

    let failed = |page: &Value, id: i64| {
        page["loads"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["id"] == id)
            .unwrap()["failed"]
            .clone()
    };
    let all = e.page("limit=200").await;
    for (id, expected) in [
        (clean, false),
        (rejected, true),
        (parsing, true),
        (waiting, false),
        (unreadable, true),
        (duplicate, false),
        (refused, true),
        (zip, false),
    ] {
        assert_eq!(failed(&all, id), expected, "load {id}");
    }

    // Retrying every rejected row takes a load out until a row fails again.
    assert_eq!(e.db.reprocess_rejected(parsing, None).unwrap(), 1);
    assert_eq!(e.walk("status=failed&source=alpha").await, [rejected]);
    // A Retry of one reason leaves the load failing while another reason remains.
    e.reject(rejected, 1, "a second reason");
    assert_eq!(
        e.db.reprocess_rejected(rejected, Some("a second reason"))
            .unwrap(),
        1
    );
    assert_eq!(e.walk("status=failed&source=alpha").await, [rejected]);
    // Reprocessing its last rejected row takes it out too.
    assert!(e.db.reprocess(e.record(rejected, 2), None).unwrap());
    assert_eq!(
        e.walk("status=failed&source=alpha").await,
        Vec::<i64>::new()
    );
    assert_eq!(
        e.walk("status=processing&source=alpha").await,
        [parsing, rejected]
    );
}

/// A row its transform filtered out on purpose is rejected, but it is not a failure.
#[tokio::test]
async fn rows_filtered_out_on_purpose_do_not_fail_a_load() {
    let e = engine().await;
    let filter = |file: i64, line: i64| {
        let id = e.record(file, line);
        e.db.mark_rejected(id, "filtered", "transform returned no resources", None)
            .unwrap();
    };
    // Done: one row sent, one filtered out.
    let kept = e.load("zeta", "kept.csv", 2, &[]);
    e.send(kept, 1);
    filter(kept, 2);
    // Done: one row filtered out, one rejected for its data.
    let mixed = e.load("zeta", "mixed.csv", 2, &[]);
    filter(mixed, 1);
    e.reject(mixed, 2, "value 'high' is not a number");
    e.db.finish_files("zeta").unwrap();
    // In progress, only filtered out so far.
    let early = e.load("zeta", "early.csv", 2, &[]);
    filter(early, 1);

    for limit in [1, 50] {
        assert_eq!(
            e.walk(&format!("status=failed&source=zeta&limit={limit}"))
                .await,
            [mixed],
            "limit {limit}"
        );
    }
    let page = e.page("source=zeta").await;
    let load = |id: i64| {
        page["loads"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["id"] == id)
            .unwrap()
            .clone()
    };
    // `rejected` still counts every rejected row; `failing` and `failed` leave the
    // filtered ones out, in every load answer.
    for (id, rejected, failing, failed) in [
        (early, 1, 0, false),
        (mixed, 2, 1, true),
        (kept, 1, 0, false),
    ] {
        let l = load(id);
        assert_eq!(
            (&l["rejected"], &l["failing"], &l["failed"]),
            (&json!(rejected), &json!(failing), &json!(failed)),
            "load {id}"
        );
        let (_, one) = e.get(&format!("/api/loads/{id}")).await;
        assert_eq!(
            (&one["failing"], &one["failed"]),
            (&json!(failing), &json!(failed))
        );
    }
    let (_, own) = e.get("/api/sources/zeta/loads").await;
    assert_eq!(own["loads"], page["loads"]);
    // Retrying the data rejection leaves only a filtered row: no longer failing.
    assert_eq!(
        e.db.reprocess_rejected(mixed, Some("value 'high' is not a number"))
            .unwrap(),
        1
    );
    assert_eq!(e.walk("status=failed&source=zeta").await, Vec::<i64>::new());
    let after = e.page("source=zeta").await;
    let mixed = after["loads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["id"] == mixed)
        .unwrap();
    assert_eq!(
        (&mixed["rejected"], &mixed["failing"]),
        (&json!(1), &json!(0))
    );
}

#[tokio::test]
async fn a_walk_holds_while_loads_arrive_and_change() {
    let e = engine().await;
    let ids: Vec<i64> = (1..=5)
        .map(|n| e.load("alpha", &format!("{n}.csv"), 0, &[]))
        .collect();
    let newest_first: Vec<i64> = ids.iter().rev().copied().collect();

    // Pages of two: disjoint, in order, the last one exactly full.
    let first = e.page("limit=2").await;
    assert_eq!(ids_of(&first), newest_first[..2]);
    let cursor = first["next_cursor"].as_str().unwrap().to_string();
    assert!(cursor.starts_with("a1."));

    // Loads recorded meanwhile have higher ids: they stay outside this walk.
    let late = e.load("alpha", "late.csv", 0, &[]);
    e.load("beta", "late.csv", 0, &[]);
    let second = e.page(&format!("limit=2&cursor={cursor}")).await;
    assert_eq!(ids_of(&second), newest_first[2..4]);
    let third = e
        .page(&format!(
            "limit=2&cursor={}",
            second["next_cursor"].as_str().unwrap()
        ))
        .await;
    assert_eq!(ids_of(&third), newest_first[4..]);
    assert_eq!(third["next_cursor"], Value::Null);
    // A new walk finds them; a page exactly full at the end says there is no more.
    let mut all = newest_first.clone();
    all.insert(0, late);
    assert_eq!(e.walk("limit=3&source=alpha").await, all);
    let full = e.page("limit=6&source=alpha").await;
    assert_eq!(ids_of(&full), all);
    assert_eq!(full["next_cursor"], Value::Null);
    let short = e.page("limit=5&source=alpha").await;
    assert!(short["next_cursor"].is_string());

    // With `failed`: a load that starts failing above the cursor is not in this
    // walk, one that stops failing below it is skipped, and when the rest leave
    // the filter the next page is empty and ends the walk.
    let f: Vec<i64> = (1..=4)
        .map(|n| e.load("gamma", &format!("{n}.csv"), 1, &[1]))
        .collect();
    let first = e.page("status=failed&source=gamma&limit=2").await;
    assert_eq!(ids_of(&first), [f[3], f[2]]);
    let above = e.load("gamma", "above.csv", 1, &[1]);
    e.db.reprocess_rejected(f[1], None).unwrap();
    let cursor = first["next_cursor"].as_str().unwrap();
    let second = e
        .page(&format!(
            "status=failed&source=gamma&limit=2&cursor={cursor}"
        ))
        .await;
    assert_eq!(ids_of(&second), [f[0]]);
    assert_eq!(second["next_cursor"], Value::Null);
    assert!(!ids_of(&second).contains(&above));

    let first = e.page("status=failed&source=gamma&limit=1").await;
    assert_eq!(ids_of(&first), [above]);
    for id in [f[3], f[2], f[0]] {
        e.db.reprocess_rejected(id, None).unwrap();
    }
    let cursor = first["next_cursor"].as_str().unwrap();
    let empty = e
        .page(&format!(
            "status=failed&source=gamma&limit=1&cursor={cursor}"
        ))
        .await;
    assert_eq!(ids_of(&empty), Vec::<i64>::new());
    assert_eq!(empty["next_cursor"], Value::Null);

    // A status walk with a cursor.
    assert_eq!(
        e.walk("status=processing&source=gamma&limit=2").await,
        [above, f[3], f[2], f[1], f[0]]
    );

    // Unreadable loads alone page as rejected ones do.
    let u: Vec<i64> = (1..=3)
        .map(|n| {
            let id = e.load("delta", &format!("{n}.csv"), 0, &[]);
            e.db.fail_file(id, "not UTF-8").unwrap();
            id
        })
        .collect();
    let first = e.page("status=failed&source=delta&limit=2").await;
    assert_eq!(ids_of(&first), [u[2], u[1]]);
    assert!(first["next_cursor"].is_string());
    assert_eq!(
        e.walk("status=failed&source=delta&limit=2").await,
        [u[2], u[1], u[0]]
    );

    // Mixed, a load with many rejected rows among them, one load a page.
    let many = e.load("eps", "many.csv", 4, &[1, 2, 3, 4]);
    let unreadable = e.load("eps", "unreadable.csv", 0, &[]);
    e.db.fail_file(unreadable, "not UTF-8").unwrap();
    let clean = e.load("eps", "clean.csv", 1, &[]);
    let two = e.load("eps", "two.csv", 3, &[1, 3]);
    e.send(clean, 1);
    assert_eq!(
        e.walk("status=failed&source=eps&limit=1").await,
        [two, unreadable, many]
    );
    assert_eq!(
        e.walk("status=failed&limit=1").await[..3],
        [two, unreadable, many]
    );
}

#[tokio::test]
async fn limits_and_malformed_queries() {
    let e = engine().await;
    for n in 0..201 {
        e.load("alpha", &format!("{n}.csv"), 0, &[]);
    }
    let page = e.page("").await;
    assert_eq!(ids_of(&page).len(), 50, "50 by default");
    assert!(page["next_cursor"].is_string());
    let page = e.page("limit=200").await;
    assert_eq!(ids_of(&page).len(), 200);
    let rest = e
        .page(&format!(
            "limit=200&cursor={}",
            page["next_cursor"].as_str().unwrap()
        ))
        .await;
    assert_eq!(ids_of(&rest).len(), 1);
    assert_eq!(rest["next_cursor"], Value::Null);
    let one = e.page("limit=1").await;
    assert_eq!(ids_of(&one).len(), 1);
    assert_eq!(e.walk("limit=200").await.len(), 201);

    for (query, field) in [
        ("limit=0", Some("limit")),
        ("limit=201", Some("limit")),
        ("limit=-1", Some("limit")),
        ("status=rejected", Some("status")),
        ("status=FAILED", Some("status")),
        ("cursor=42", Some("cursor")),
        ("cursor=a1.0", Some("cursor")),
        ("cursor=a1.07", Some("cursor")),
        ("cursor=l1.5", Some("cursor")),
        ("limit=abc", None),
        ("limit=1&limit=2", None),
        ("source=lab%00", Some("source")),
        // A parameter the list does not read is refused, not ignored.
        ("state=failed", Some("state")),
        ("status=failed&extra=1", Some("extra")),
        ("a%20b=1", None),
    ] {
        let (status, body) = e.get(&format!("/api/loads?{query}")).await;
        assert_eq!(status, 400, "{query}");
        assert_eq!(body["code"], "invalid_query", "{query}");
        assert_eq!(body["field"].as_str(), field, "{query}");
        let sentence = body["error"].as_str().unwrap();
        let value = query.split('=').nth(1).unwrap();
        assert!(
            !sentence.contains(&format!(" {value}")),
            "{query} echoed: {sentence}"
        );
    }
}

/// A source's own list is bounded too: from 1 to 1000 loads, 50 by default.
#[tokio::test]
async fn a_sources_list_is_bounded() {
    let e = engine().await;
    for n in 0..3 {
        e.load("alpha", &format!("{n}.csv"), 0, &[]);
    }
    for path in ["loads", "files"] {
        let (status, body) = e.get(&format!("/api/sources/alpha/{path}")).await;
        assert_eq!(status, 200);
        assert_eq!(body["loads"].as_array().unwrap().len(), 3);
        let (status, body) = e
            .get(&format!("/api/sources/alpha/{path}?limit=1000"))
            .await;
        assert_eq!(status, 200, "{body}");
        let (status, body) = e.get(&format!("/api/sources/alpha/{path}?limit=2")).await;
        assert_eq!(status, 200);
        assert_eq!(body["loads"].as_array().unwrap().len(), 2);
        for limit in ["0", "1001", "-1"] {
            let (status, body) = e
                .get(&format!("/api/sources/alpha/{path}?limit={limit}"))
                .await;
            assert_eq!(status, 400, "{path} {limit}");
            assert_eq!(body["code"], "invalid_query");
            assert_eq!(body["field"], "limit");
        }
    }
}

/// A source name PostgreSQL cannot hold does not stop its loads: it is not kept.
#[tokio::test]
async fn a_name_that_cannot_be_stored_is_not_kept() {
    let e = engine().await;
    let id =
        e.db.insert_file(
            "alpha",
            "lab\0feed",
            "x.csv",
            "sha-x",
            1,
            "processing",
            None,
            None,
            None,
        )
        .unwrap();
    // The ways the pipeline takes a file in: admitted with its rows, a
    // duplicate, a zip.
    let rows = [(1, json!({"a": 1}), None)];
    let admitted = match e
        .db
        .admit_file(
            &NewFile {
                feed: "alpha",
                source_name: "lab\0feed",
                name: "y.csv",
                sha: "sha-y",
                size: 1,
                source_key: None,
                origin: None,
            },
            Ok(&rows),
            None,
        )
        .unwrap()
    {
        Admission::Admitted(id) => id,
        other => panic!("{other:?}"),
    };
    let duplicate =
        e.db.insert_duplicate("alpha", "lab\0feed", "y-again.csv", "sha-y", 1, admitted)
            .unwrap();
    let zip =
        e.db.insert_container("alpha", "lab\0feed", "drop.zip", "sha-zip", 1)
            .unwrap();
    // And with a name it can hold, each keeps it.
    let named =
        e.db.insert_container("alpha", "Lab feed", "drop2.zip", "sha-zip2", 1)
            .unwrap();
    let page = e.page("source=alpha").await;
    assert_eq!(ids_of(&page), [named, zip, duplicate, admitted, id]);
    for load in &page["loads"].as_array().unwrap()[1..] {
        assert_eq!(load["source_name"], Value::Null, "{load}");
    }
    assert_eq!(page["loads"][0]["source_name"], "Lab feed");
}

/// A store made by an earlier version: its loads have no source name.
#[tokio::test]
async fn loads_recorded_before_the_name_was_kept_have_none() {
    if std::env::var("HIE_TEST_DATABASE_URL").is_ok_and(|v| !v.is_empty()) {
        return; // The earlier schema is written here for SQLite.
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("data")).unwrap();
    let old = rusqlite::Connection::open(dir.path().join("data/hie.db")).unwrap();
    old.execute_batch(
        "CREATE TABLE files (
           id INTEGER PRIMARY KEY, feed_id TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL,
           size INTEGER NOT NULL, status TEXT NOT NULL, duplicate_of INTEGER, received_at INTEGER NOT NULL,
           finished_at INTEGER, error TEXT, rejected_reported INTEGER NOT NULL DEFAULT 0,
           source_key TEXT, archived INTEGER NOT NULL DEFAULT 0, origin TEXT);
         INSERT INTO files (feed_id, name, sha256, size, status, received_at, finished_at)
         VALUES ('alpha', 'old.csv', 'sha', 1, 'done', 1000, 2000);",
    )
    .unwrap();
    drop(old);
    std::fs::write(
        dir.path().join("hie.yaml"),
        "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\n",
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&dir.path().join("hie.yaml")).unwrap();
    let (_manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    let api = serve(hie::api::router(state)).await;
    let page: Value = reqwest::get(format!("{api}/api/loads"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page["loads"].as_array().unwrap().len(), 1);
    let load = &page["loads"][0];
    assert_eq!(
        (&load["source_id"], &load["source_name"]),
        (&json!("alpha"), &Value::Null)
    );
    assert_eq!(
        (&load["status"], &load["failed"]),
        (&json!("done"), &json!(false))
    );
    let failed: Value = reqwest::get(format!("{api}/api/loads?status=failed"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(failed["loads"], json!([]));
}

/// A load finished by an earlier version has no mark of its failing rows:
/// it starts at none, and its mark of rejected rows is kept.
#[test]
fn loads_finished_before_failing_rows_were_marked_start_at_none() {
    if std::env::var("HIE_TEST_DATABASE_URL").is_ok_and(|v| !v.is_empty()) {
        return; // The earlier schema is written here for SQLite.
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hie.db");
    let old = rusqlite::Connection::open(&path).unwrap();
    old.execute_batch(
        "CREATE TABLE files (
           id INTEGER PRIMARY KEY, feed_id TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL,
           size INTEGER NOT NULL, status TEXT NOT NULL, duplicate_of INTEGER, received_at INTEGER NOT NULL,
           finished_at INTEGER, error TEXT, rejected_reported INTEGER NOT NULL DEFAULT 0,
           source_key TEXT, archived INTEGER NOT NULL DEFAULT 0, origin TEXT, source_name TEXT);
         INSERT INTO files (feed_id, name, sha256, size, status, received_at, finished_at, rejected_reported)
         VALUES ('alpha', 'old.csv', 'sha', 1, 'done', 1000, 2000, 10);",
    )
    .unwrap();
    drop(old);
    for _ in 0..2 {
        let db = hie::db::Db::open(&path).unwrap();
        let row = &db
            .query_json("SELECT rejected_reported, failing_reported FROM files", [])
            .unwrap()[0];
        assert_eq!(
            (&row["rejected_reported"], &row["failing_reported"]),
            (&json!(10), &json!(0))
        );
    }
}

/// Records settled by an earlier version name no transform code: the columns
/// are added once, their rows stay null, and their failures still group.
#[tokio::test]
async fn records_settled_before_the_code_was_kept_name_none() {
    if std::env::var("HIE_TEST_DATABASE_URL").is_ok_and(|v| !v.is_empty()) {
        return; // The earlier schema is written here for SQLite.
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("data")).unwrap();
    let old = rusqlite::Connection::open(dir.path().join("data/hie.db")).unwrap();
    old.execute_batch(
        "CREATE TABLE files (
           id INTEGER PRIMARY KEY, feed_id TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL,
           size INTEGER NOT NULL, status TEXT NOT NULL, duplicate_of INTEGER, received_at INTEGER NOT NULL,
           finished_at INTEGER, error TEXT, rejected_reported INTEGER NOT NULL DEFAULT 0,
           source_key TEXT, archived INTEGER NOT NULL DEFAULT 0, origin TEXT, source_name TEXT);
         CREATE TABLE records (
           id INTEGER PRIMARY KEY, file_id INTEGER NOT NULL REFERENCES files(id), feed_id TEXT NOT NULL,
           line INTEGER NOT NULL, raw TEXT NOT NULL, original_raw TEXT, status TEXT NOT NULL,
           resources TEXT, error_kind TEXT, error TEXT, response TEXT,
           attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER NOT NULL DEFAULT 0,
           updated_at INTEGER NOT NULL, submission TEXT, revision INTEGER NOT NULL DEFAULT 0);
         INSERT INTO files (feed_id, name, sha256, size, status, received_at, finished_at)
         VALUES ('alpha', 'old.csv', 'sha', 1, 'done', 1000, 2000);
         INSERT INTO records (file_id, feed_id, line, raw, status, error_kind, error, updated_at)
         VALUES (1, 'alpha', 2, '{\"n\":\"1\"}', 'rejected', 'data', 'a bad value', 2000),
                (1, 'alpha', 3, '{\"n\":\"2\"}', 'rejected', 'data', 'a bad value', 2000);",
    )
    .unwrap();
    drop(old);
    std::fs::write(
        dir.path().join("hie.yaml"),
        "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\n",
    )
    .unwrap();
    for _ in 0..2 {
        let (config, feeds) = hie::config::load(&dir.path().join("hie.yaml")).unwrap();
        let (_manager, state) =
            hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
        let api = serve(hie::api::router(state)).await;
        let record: Value = reqwest::get(format!("{api}/api/records/1"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(record["status"], "rejected", "{record}");
        assert_eq!(record["transform_sha256"], Value::Null, "{record}");
        let listed: Value = reqwest::get(format!("{api}/api/records?file_id=1"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        for r in listed["records"].as_array().unwrap() {
            assert_eq!(r["transform_sha256"], Value::Null, "{r}");
        }
        let load: Value = reqwest::get(format!("{api}/api/loads/1"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            load["failures"],
            json!([{"kind": "data", "reason": "a bad value", "transform_sha256": null,
                    "count": 2, "first_line": 2,
                    "samples": [{"id": 1, "line": 2, "raw": {"n": "1"}}, {"id": 2, "line": 3, "raw": {"n": "2"}}]}]),
            "{load}"
        );
    }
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

async fn batch(axum::Json(bundle): axum::Json<Value>) -> axum::Json<Value> {
    let entries: Vec<Value> = bundle["entry"]
        .as_array()
        .unwrap()
        .iter()
        .map(|_| json!({"response": {"status": "201 Created"}}))
        .collect();
    axum::Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries}))
}

/// A deleted source's loads stay listed under its id and the name it had; a new
/// source under the same id lists them with its own.
#[tokio::test]
async fn a_deleted_source_keeps_its_loads_and_a_reused_id_shares_them() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let fhir = serve(axum::Router::new().route("/", axum::routing::post(batch))).await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for d in ["transforms", "sources", "inbox"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    std::fs::copy(
        repo().join("transforms/lab_results.py"),
        root.join("transforms/lab_results.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {fhir}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (_manager, state) =
        hie::build(&config, feeds, &repo().join("hie_runtime"), None, None).unwrap();
    let api = serve(hie::api::router(state)).await;
    let http = reqwest::Client::new();
    let definition = |name: &str| {
        json!({
            "id": "labs", "name": name,
            "source": {"type": "folder", "path": "inbox", "pattern": "*.csv", "poll_seconds": 60, "min_file_age_ms": 0},
            "transform": "transforms/lab_results.py"
        })
    };
    let loads = |query: &'static str| {
        let (http, api) = (http.clone(), api.clone());
        async move {
            http.get(format!("{api}/api/loads?{query}"))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()["loads"]
                .as_array()
                .unwrap()
                .clone()
        }
    };
    // Passes now, and waits until `count` loads of the id are done.
    let take = |count: usize| {
        let (http, api) = (http.clone(), api.clone());
        async move {
            http.post(format!("{api}/api/sources/labs/check-now"))
                .send()
                .await
                .unwrap();
            let started = Instant::now();
            loop {
                let page: Value = http
                    .get(format!("{api}/api/loads?source=labs&status=done"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if page["loads"].as_array().unwrap().len() == count {
                    return;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(30),
                    "timed out waiting for {count} loads"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };

    let created = http
        .post(format!("{api}/api/sources"))
        .json(&definition("Lab results"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    // Written under another name and renamed, so a pass never reads half a file.
    // One row fails, so a Retry has something to put back.
    let mut first = std::fs::read_to_string(repo().join("examples/data/labs.csv")).unwrap();
    first.push_str("Patient/3,2345-7,Glucose,high,mg/dL,2026-10-15\n");
    std::fs::write(root.join("inbox/first.tmp"), first).unwrap();
    std::fs::rename(root.join("inbox/first.tmp"), root.join("inbox/first.csv")).unwrap();
    take(1).await;
    assert_eq!(loads("source=labs").await[0]["source_deleted"], false);
    let deleted = http
        .delete(format!("{api}/api/sources/labs"))
        .send()
        .await
        .unwrap();
    assert!(deleted.status().is_success());

    let after_delete = loads("source=labs").await;
    assert_eq!(after_delete.len(), 1);
    assert_eq!(after_delete[0]["name"], "first.csv");
    assert_eq!(after_delete[0]["source_name"], "Lab results");
    assert_eq!(after_delete[0]["method"], Value::Null);
    assert_eq!(after_delete[0]["source_deleted"], true);
    let retry = || {
        http.post(format!("{api}/api/loads/{}/retry", after_delete[0]["id"]))
            .send()
    };
    let refused = retry().await.unwrap();
    assert_eq!(refused.status(), 409);
    assert_eq!(
        refused.json::<Value>().await.unwrap()["code"],
        "source_deleted"
    );
    assert_eq!(loads("source=labs").await, after_delete);

    // The same id again, under another name: it shares the earlier history.
    let created = http
        .post(format!("{api}/api/sources"))
        .json(&definition("Lab results v2"))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    // Other content, so it is not a duplicate of the first.
    let mut second = std::fs::read_to_string(repo().join("examples/data/labs.csv")).unwrap();
    second.push('\n');
    std::fs::write(root.join("inbox/second.tmp"), second).unwrap();
    std::fs::rename(root.join("inbox/second.tmp"), root.join("inbox/second.csv")).unwrap();
    take(2).await;
    let both = loads("source=labs").await;
    let names: Vec<(&str, &str)> = both
        .iter()
        .map(|l| {
            (
                l["name"].as_str().unwrap(),
                l["source_name"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            ("second.csv", "Lab results v2"),
            ("first.csv", "Lab results")
        ]
    );
    assert_eq!(loads("").await.len(), 2);
    assert!(both.iter().all(|l| l["source_deleted"] == false));
    // The new source takes over the rows a Retry puts back.
    let retried = retry().await.unwrap();
    assert_eq!(retried.status(), 202);
    assert_eq!(retried.json::<Value>().await.unwrap()["retried"], 1);
    take(2).await;
}

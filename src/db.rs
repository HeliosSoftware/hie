//! The engine's store: every file, record, alert, rule, cursor and lease. One
//! SQL dialect written once, run on SQLite (a file, the default) or PostgreSQL
//! (`postgres://...`, for more than one instance or more than one machine).
//! Placeholders are `$1`, `$2`, ...; SQLite gets them as `?1`, `?2`.

pub mod manifest;
#[cfg(feature = "secrets-native")]
pub mod secrets;

use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result};
use postgres::types::{IsNull, ToSql, Type};
use rusqlite::types::ValueRef;
use serde_json::{Map, Value, json};

use crate::events::Event;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS files (
  id INTEGER PRIMARY KEY,
  feed_id TEXT NOT NULL,
  name TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size INTEGER NOT NULL,
  status TEXT NOT NULL,
  duplicate_of INTEGER,
  received_at INTEGER NOT NULL,
  finished_at INTEGER,
  error TEXT,
  rejected_reported INTEGER NOT NULL DEFAULT 0,
  source_key TEXT,
  archived INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS files_feed_sha ON files(feed_id, sha256);
CREATE INDEX IF NOT EXISTS files_feed_received ON files(feed_id, received_at);
CREATE INDEX IF NOT EXISTS files_feed_id ON files(feed_id, id);
CREATE TABLE IF NOT EXISTS records (
  id INTEGER PRIMARY KEY,
  file_id INTEGER NOT NULL REFERENCES files(id),
  feed_id TEXT NOT NULL,
  line INTEGER NOT NULL,
  raw TEXT NOT NULL,
  original_raw TEXT,
  status TEXT NOT NULL,
  resources TEXT,
  error_kind TEXT,
  error TEXT,
  response TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL,
  submission TEXT
);
CREATE INDEX IF NOT EXISTS records_feed_status ON records(feed_id, status, next_attempt_at);
CREATE INDEX IF NOT EXISTS records_feed_status_id ON records(feed_id, status, id);
CREATE INDEX IF NOT EXISTS records_file ON records(file_id);
CREATE TABLE IF NOT EXISTS alerts (
  id INTEGER PRIMARY KEY,
  feed_id TEXT,
  kind TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  rule_id INTEGER,
  cleared_at INTEGER,
  cleared_reason TEXT,
  notify TEXT,
  channels TEXT,
  raised_by TEXT
);
CREATE INDEX IF NOT EXISTS alerts_feed_kind ON alerts(feed_id, kind, created_at);
CREATE TABLE IF NOT EXISTS source_state (
  feed_id TEXT PRIMARY KEY,
  paused INTEGER NOT NULL DEFAULT 0,
  paused_at INTEGER,
  paused_by TEXT
);
CREATE TABLE IF NOT EXISTS source_cursors (
  feed_id TEXT NOT NULL,
  key TEXT NOT NULL,
  cursor TEXT NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (feed_id, key)
);
CREATE TABLE IF NOT EXISTS source_leases (
  feed_id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  until INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS submissions (
  token TEXT PRIMARY KEY,
  feed_id TEXT NOT NULL,
  submission_id TEXT NOT NULL,
  status TEXT NOT NULL,
  manifest TEXT NOT NULL,
  status_url TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS submissions_feed_status ON submissions(feed_id, status, next_attempt_at);
CREATE TABLE IF NOT EXISTS alert_rules (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source_id TEXT,
  condition TEXT NOT NULL,
  threshold TEXT NOT NULL,
  notify TEXT NOT NULL DEFAULT '[]',
  channels TEXT NOT NULL DEFAULT '[\"app\"]',
  enabled INTEGER NOT NULL DEFAULT 1,
  created_by TEXT,
  created_at INTEGER NOT NULL,
  tz TEXT
);
CREATE TABLE IF NOT EXISTS source_stamping (
  feed_id TEXT PRIMARY KEY,
  untagged_until INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS source_births (
  feed_id TEXT PRIMARY KEY,
  born_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS store_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at INTEGER NOT NULL,
  source_id TEXT,
  kind TEXT NOT NULL,
  load_id INTEGER,
  record_id INTEGER,
  attempt INTEGER,
  error_kind TEXT,
  reason TEXT,
  detail TEXT
);
CREATE INDEX IF NOT EXISTS events_at ON events(at);
CREATE INDEX IF NOT EXISTS events_source ON events(source_id, id);
CREATE INDEX IF NOT EXISTS events_kind ON events(kind, id);
CREATE TABLE IF NOT EXISTS alert_counts_purged (
  feed_id TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL,
  n INTEGER NOT NULL,
  PRIMARY KEY (feed_id, kind)
);
CREATE TABLE IF NOT EXISTS alert_webhooks (
  id INTEGER PRIMARY KEY,
  event_id TEXT NOT NULL UNIQUE,
  alert_id INTEGER NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
  event TEXT NOT NULL,
  destination TEXT NOT NULL,
  payload TEXT NOT NULL,
  state TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  last_status INTEGER,
  delivered_at INTEGER,
  created_at INTEGER NOT NULL,
  UNIQUE (alert_id, event)
);
CREATE INDEX IF NOT EXISTS alert_webhooks_due ON alert_webhooks(state, destination, next_attempt_at);
CREATE INDEX IF NOT EXISTS alert_webhooks_alert ON alert_webhooks(alert_id, id);
CREATE TABLE IF NOT EXISTS checks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  feed_id TEXT NOT NULL,
  status TEXT NOT NULL,
  requested_at INTEGER NOT NULL,
  finished_at INTEGER,
  after_file INTEGER NOT NULL,
  upto_file INTEGER,
  file_count INTEGER,
  reason TEXT
);
CREATE INDEX IF NOT EXISTS checks_feed_status ON checks(feed_id, status);
CREATE INDEX IF NOT EXISTS checks_requested ON checks(requested_at);
";

/// Columns added after a store was first created; each is added when missing.
const ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    ("files", "source_key", "TEXT"),
    ("files", "archived", "INTEGER NOT NULL DEFAULT 0"),
    ("files", "origin", "TEXT"),
    ("files", "source_name", "TEXT"),
    // The `max_whole_object_mib` in force when the object was refused for its
    // size; null on every other file.
    ("files", "refused_over_mib", "INTEGER"),
    // The holder that deleted the source while its runner still finishes: the
    // lease keeps others from running the source, but it takes no more rows.
    // Counts only while it names the lease's owner.
    ("source_leases", "deleted_by", "TEXT"),
    // The failing rows (rejected, not `filtered`) of the file's last finish: a
    // load's alert is raised again only when more rows fail than that.
    // `rejected_reported` counted filtered rows too; it is kept up to date for
    // earlier versions sharing the store, and no longer read.
    ("files", "failing_reported", "INTEGER NOT NULL DEFAULT 0"),
    ("records", "submission", "TEXT"),
    // Bumped when a person puts a record back: an outcome computed for an older
    // revision changes nothing.
    ("records", "revision", "INTEGER NOT NULL DEFAULT 0"),
    // The SHA-256 of the transform code that settled the record, and the
    // revision it settled: an earlier version sharing the store neither writes
    // nor clears them, so the hash counts only while that revision is current
    // (see `transform_sha256_of`).
    ("records", "transform_sha256", "TEXT"),
    ("records", "transform_revision", "INTEGER"),
    // A submission's failed attempts and its settled rows, counted per page.
    ("submissions", "failures", "INTEGER NOT NULL DEFAULT 0"),
    ("submissions", "sent", "INTEGER NOT NULL DEFAULT 0"),
    ("submissions", "rejected", "INTEGER NOT NULL DEFAULT 0"),
    ("alerts", "rule_id", "INTEGER"),
    ("alerts", "cleared_at", "INTEGER"),
    ("alerts", "cleared_reason", "TEXT"),
    ("alerts", "notify", "TEXT"),
    ("alerts", "channels", "TEXT"),
    // The instance that raised an alert of a source file it skipped, which only
    // that instance clears; null on every other alert, and on those an earlier
    // version raised.
    ("alerts", "raised_by", "TEXT"),
    ("alert_rules", "tz", "TEXT"),
    ("submissions", "stamped", "INTEGER NOT NULL DEFAULT 0"),
    // Bumped by every change of a submission's state, and by the claim before
    // each kick-off or poll: an answer to a request claimed before the latest
    // change, by this runner or another, changes nothing.
    ("submissions", "epoch", "INTEGER NOT NULL DEFAULT 0"),
    // A `manifest` source's loads (see `db::manifest`): what the load is (its
    // kind, request key and submission), whether it is listed yet (0 while its
    // kick-off is being sent), and the counts its receipts gave.
    ("files", "manifest", "TEXT"),
    ("files", "request_id", "TEXT"),
    ("files", "listed", "INTEGER NOT NULL DEFAULT 1"),
    ("files", "receipts_sent", "INTEGER NOT NULL DEFAULT 0"),
    ("files", "receipts_rejected", "INTEGER NOT NULL DEFAULT 0"),
    ("files", "receipt_failures", "TEXT"),
    // The load a manifest submission is for, and how far its receipts were read.
    ("submissions", "load_id", "INTEGER"),
    ("submissions", "progress", "TEXT"),
    // When a manifest load was listed; a load recorded otherwise is listed
    // from its `received_at`.
    ("files", "listed_at", "INTEGER"),
    // The instant a check's answer counted the loads listed up to.
    ("checks", "cutoff_at", "INTEGER"),
    // `Type/id` (or conditional URL) of the record's first resource, and the
    // revision that produced it, kept so bulk submission and receipt settling
    // never re-read or re-parse payloads and ignore stale values if an earlier
    // version reprocessed the row.
    ("records", "resource_ref", "TEXT"),
    ("records", "resource_ref_revision", "INTEGER"),
    // JSON array of file ids held by a submission, so archive lookup never
    // scans `records` across unrelated unarchived files.
    ("submissions", "file_ids", "TEXT"),
];

/// The SQL for a record's `transform_sha256` as the API answers it, for the
/// `records` row named `alias`: the stored hash while the record is still at
/// the revision its transform step settled, `NULL` otherwise. A record put
/// back by an earlier version sharing the store (which bumps `revision` but
/// does not clear the hash) and run again by it names no code, rather than
/// the code of the run before.
pub fn transform_sha256_of(alias: &str) -> String {
    format!(
        "CASE WHEN {alias}.transform_revision = {alias}.revision THEN {alias}.transform_sha256 END"
    )
}

/// How long the store write before an untagged REST request may take: a
/// slower one sends nothing, so the bound below always covers the send.
pub const UNTAGGED_WRITE_SLACK_MS: i64 = 10_000;

/// From the moment the engine starts recording an untagged REST request, how
/// long HFS may still be writing it: the store write, the request's own
/// timeout, and as long again for a server that keeps working after the
/// engine stopped waiting.
pub const UNTAGGED_MARGIN_MS: i64 =
    UNTAGGED_WRITE_SLACK_MS + 2 * crate::fhir::HTTP_TIMEOUT.as_millis() as i64;

/// Moves a source's untagged bound to `$2`, never earlier.
const MARK_UNTAGGED: &str = "INSERT INTO source_stamping (feed_id, untagged_until) VALUES ($1, $2)
     ON CONFLICT (feed_id) DO UPDATE SET untagged_until =
       CASE WHEN excluded.untagged_until > source_stamping.untagged_until
            THEN excluded.untagged_until ELSE source_stamping.untagged_until END";

/// The `store_meta` key that says since when the store records untagged
/// deliveries.
const STAMPING_TRACKED: &str = "stamping_tracked";

/// What the store knows about a source's deliveries without the source tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamping {
    /// A delivery without the tag is in progress, or how it ended is unknown:
    /// there is no bound yet.
    pub open: bool,
    /// The latest instant up to which HFS may have written a resource of this
    /// source without the tag (when `open`, only the last known bound); `None`
    /// when nothing was delivered without it.
    pub untagged_until: Option<i64>,
}

/// Indexes made after the added columns, since they may name one.
const ADDED_INDEXES: [&str; 4] = [
    "CREATE INDEX IF NOT EXISTS records_submission_id ON records(submission, id)",
    "CREATE INDEX IF NOT EXISTS events_source_kind_at ON events(source_id, kind, at)",
    // A manifest's request key, once per source, reserved before it is sent.
    "CREATE UNIQUE INDEX IF NOT EXISTS files_feed_request ON files(feed_id, request_id) WHERE request_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS submissions_load ON submissions(load_id)",
];

/// A record that fails: rejected for any reason but `filtered`, which a
/// transform asks for on purpose by returning no resources. `rejected` counts
/// both; `failing` only these. The partial indexes below spell it out, so
/// SQLite matches their predicate to the queries that use this.
pub const FAILING: &str = "status = 'rejected' AND COALESCE(error_kind, '') <> 'filtered'";

/// The indexes the loads list chooses its pages through, each built in a
/// transaction of its own: a build over a large `records` locks that table
/// alone, and never holds `files` while it waits for another instance's
/// writes. The failing ones hold only the rows that make a load fail.
const LOAD_INDEXES: [&str; 6] = [
    "CREATE INDEX IF NOT EXISTS files_status_id ON files(status, id)",
    "CREATE INDEX IF NOT EXISTS files_feed_status_id ON files(feed_id, status, id)",
    "CREATE INDEX IF NOT EXISTS records_failing_file ON records(file_id) WHERE status = 'rejected' AND COALESCE(error_kind, '') <> 'filtered'",
    "CREATE INDEX IF NOT EXISTS records_failing_feed_file ON records(feed_id, file_id) WHERE status = 'rejected' AND COALESCE(error_kind, '') <> 'filtered'",
    // The manifest loads whose receipts hold a failing outcome.
    "CREATE INDEX IF NOT EXISTS files_receipts_failing ON files(id) WHERE receipts_rejected > 0",
    "CREATE INDEX IF NOT EXISTS files_feed_receipts_failing ON files(feed_id, id) WHERE receipts_rejected > 0",
];

/// On PostgreSQL only: on SQLite `records_file` already orders by id, the rowid.
const ADDED_INDEXES_POSTGRES: [&str; 1] =
    ["CREATE INDEX IF NOT EXISTS records_file_id ON records(file_id, id)"];

/// `SCHEMA`'s statements, its tables apart from its indexes.
fn schema_statements() -> impl Iterator<Item = &'static str> {
    SCHEMA.split(';').map(str::trim).filter(|s| !s.is_empty())
}

fn is_index(statement: &str) -> bool {
    statement.starts_with("CREATE INDEX")
}

/// Every index of a PostgreSQL store, in the order they are built: `SCHEMA`'s,
/// then the ones added since. Each is built in a transaction of its own, after
/// the tables and their added columns: `CREATE INDEX IF NOT EXISTS` takes a
/// `SHARE` lock on its table even when the index exists, and a start holding
/// that lock on one table while it waits for another instance's write to a
/// second table, which that write holds while it waits for the first, would
/// deadlock with it.
fn postgres_indexes() -> Vec<&'static str> {
    let mut all: Vec<&'static str> = schema_statements().filter(|s| is_index(s)).collect();
    all.extend(ADDED_INDEXES);
    all.extend(LOAD_INDEXES);
    all.extend(ADDED_INDEXES_POSTGRES);
    all
}

/// When the event log began on this store: set once, at the first start of a
/// version that keeps it, and kept.
const EVENTS_SINCE: &str =
    "INSERT INTO store_meta (key, value) VALUES ('events_since', $1) ON CONFLICT (key) DO NOTHING";

/// A SQLite store made before rule ids came from `AUTOINCREMENT` would give a
/// deleted rule's id again: its `alert_rules` is rebuilt once, in a
/// transaction, with the same columns, rows and ids, and the sequence set past
/// every rule id in use, alerts' included.
fn never_reuse_rule_ids(conn: &rusqlite::Connection) -> Result<()> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let result = (|| {
        let sql: String = conn.query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'alert_rules'",
            [],
            |r| r.get(0),
        )?;
        if sql.to_ascii_uppercase().contains("AUTOINCREMENT") {
            return Ok(());
        }
        let start = SCHEMA
            .find("CREATE TABLE IF NOT EXISTS alert_rules (")
            .context("alert_rules in the schema")?;
        let end = start + SCHEMA[start..].find(");").context("end of alert_rules")? + 2;
        let ddl = SCHEMA[start..end].replace(
            "CREATE TABLE IF NOT EXISTS alert_rules (",
            "CREATE TABLE alert_rules_rebuilt (",
        );
        let columns = "id, source_id, condition, threshold, notify, channels, enabled, created_by, created_at, tz";
        conn.execute_batch(&format!(
            "{ddl}
             INSERT INTO alert_rules_rebuilt ({columns}) SELECT {columns} FROM alert_rules;
             DROP TABLE alert_rules;
             ALTER TABLE alert_rules_rebuilt RENAME TO alert_rules;
             DELETE FROM sqlite_sequence WHERE name IN ('alert_rules', 'alert_rules_rebuilt');
             INSERT INTO sqlite_sequence (name, seq) VALUES ('alert_rules', MAX(
               COALESCE((SELECT MAX(id) FROM alert_rules), 0),
               COALESCE((SELECT MAX(rule_id) FROM alerts), 0)));"
        ))?;
        Ok::<_, anyhow::Error>(())
    })();
    match result {
        Ok(()) => Ok(conn.execute_batch("COMMIT")?),
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// A rule in words: "nothing arrives for 2 hours", "more than 1% of a load's rows
/// fail", "the file is not there by 06:00", "HFS cannot be reached after 5 attempts".
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Rule {
    #[serde(default)]
    pub id: i64,
    /// `None` applies to every source.
    #[serde(default)]
    pub source_id: Option<String>,
    pub condition: String,
    pub threshold: String,
    #[serde(default)]
    pub notify: Vec<String>,
    #[serde(default = "default_channels")]
    pub channels: Vec<String>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub created_by: Option<String>,
    /// The IANA time zone a `missing_by` time of day is in; `None` is UTC.
    #[serde(default)]
    pub tz: Option<String>,
    /// When the rule was made, as an instant; never taken from a request.
    #[serde(default, skip_deserializing)]
    pub created_at: Option<String>,
}

fn default_channels() -> Vec<String> {
    vec!["app".into(), "webhook".into()]
}
fn default_enabled() -> bool {
    true
}

/// Why a check failed. Only these fixed sentences are stored and answered: the
/// error behind one, which may carry a URL, a query or a server's answer, goes
/// to the engine log only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckFailure {
    Paused,
    CredentialNotLoaded,
    Listing,
    Fetching,
    Taking,
    Notifications,
    Deleted,
}

impl CheckFailure {
    pub fn reason(self) -> &'static str {
        match self {
            CheckFailure::Paused => "the source is paused",
            CheckFailure::CredentialNotLoaded => {
                "the source's credential is not loaded; see its credential alert"
            }
            CheckFailure::Listing => "listing the source failed; the engine log has the details",
            CheckFailure::Fetching => {
                "reading an object from the source failed; the engine log has the details"
            }
            CheckFailure::Taking => {
                "taking an object in (recording, unpacking or acknowledging it) failed; the engine log has the details"
            }
            CheckFailure::Notifications => {
                "acknowledging the source's notifications failed; the engine log has the details"
            }
            CheckFailure::Deleted => "the source was deleted",
        }
    }
}

/// A `$bulk-submit` submission the engine handed to HFS and is waiting on.
#[derive(Debug, Clone)]
pub struct Submission {
    pub token: String,
    pub feed_id: String,
    pub submission_id: String,
    pub status: String,
    pub manifest: Value,
    pub status_url: Option<String>,
    pub attempts: u32,
    /// Its NDJSON carries the source tag (a transformed submission only).
    pub stamped: bool,
    /// Moves with every change of its state; see `claim_submission`.
    pub epoch: i64,
}

/// A runner's claim on a submission for one request (a kick-off or a poll):
/// the epoch it set, and the attempts it read. Every write of the request's
/// answer holds only while the submission still has both, so the answer to a
/// request claimed before another runner's claim, or before any change since,
/// changes nothing. `attempts` keeps an earlier version, which changes
/// attempts but not the epoch, fenced as it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    pub epoch: i64,
    pub attempts: u32,
}

/// A file with records waiting to be submitted, and what they are.
#[derive(Debug, Clone)]
pub struct SubmittableFile {
    pub file_id: i64,
    pub name: String,
    /// The SHA-256 of the file's content, as it was taken.
    pub sha256: String,
    pub source_key: Option<String>,
    /// Where the kept file lives: see `Db::insert_file`.
    pub origin: Option<String>,
    /// The resource type of the file's first pending record (an export holds one type per file).
    pub resource_type: String,
    /// Pending records of the file that no submission holds.
    pub count: usize,
}

/// An open alert whose rule no longer watches it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnwatchedAlert {
    pub id: i64,
    pub feed: Option<String>,
    pub kind: String,
    pub why: RuleGone,
}

/// Why a rule no longer watches an alert it raised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleGone {
    Deleted,
    TurnedOff,
    /// Changed in what it watches: its condition, threshold, time zone or source.
    Changed,
}

impl RuleGone {
    /// The alert's clearing reason: a fixed sentence.
    pub fn reason(self) -> &'static str {
        match self {
            RuleGone::Deleted => "its rule was deleted",
            RuleGone::TurnedOff => "its rule was turned off",
            RuleGone::Changed => "its rule was changed",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkItem {
    pub id: i64,
    pub file_id: i64,
    pub line: i64,
    pub file_name: String,
    pub raw: Value,
    pub resources: Option<Value>,
    pub attempts: u32,
    /// The record's revision when it was selected: its outcome is stored only
    /// while the record is still at it.
    pub revision: i64,
}

/// A submitted record's receipt-matching reference (`resource_ref`), falling
/// back to JSON `resources`/`raw` only for rows written before `resource_ref`.
#[derive(Debug, Clone)]
pub struct SubmittedRecordRef {
    pub id: i64,
    pub resource_ref: Option<String>,
    pub fallback_resources: Option<String>,
}

/// An unarchived source file belonging to a submission.
#[derive(Debug, Clone)]
pub struct ArchivableFile {
    pub file_id: i64,
    pub source_key: String,
    pub name: String,
    pub origin: Option<String>,
}

/// A row as read from a file: its line, its data, and why it could not be
/// parsed, if it could not.
pub type ReadRow = (i64, Value, Option<String>);

/// A source's name as a load keeps it: a name PostgreSQL cannot hold as text
/// (with a NUL) is not kept, so that it never stops a load.
fn storable_name(name: &str) -> Option<&str> {
    Some(name).filter(|n| !n.contains('\0'))
}

/// A cached `resource_ref` as the store keeps it: PostgreSQL rejects NUL bytes
/// in `TEXT`, so an unrepresentable reference stays `NULL` and falls back to
/// `COALESCE(resources, '[' || raw || ']')` on read.
fn storable_ref(reference: &str) -> Option<&str> {
    Some(reference).filter(|r| !r.contains('\0'))
}

/// The files of a source (`$1`) that took this content (`$2`), oldest first:
/// only the first, unless a predicate on their names is to pick one.
fn taken_sql(same: Option<&dyn Fn(&str) -> bool>) -> String {
    // A manifest load's hash is of its URL or manifest, never content a
    // file source took. An object refused for its size was not taken either.
    let sql = "SELECT id, name FROM files WHERE feed_id = $1 AND sha256 = $2 AND status <> 'duplicate' AND manifest IS NULL AND refused_over_mib IS NULL ORDER BY id";
    match same {
        Some(_) => sql.to_string(),
        None => format!("{sql} LIMIT 1"),
    }
}

fn first_taken(rows: Vec<Row>, same: Option<&dyn Fn(&str) -> bool>) -> Option<i64> {
    rows.into_iter()
        .find(|r| same.is_none_or(|same| same(&r.string(1))))
        .map(|r| r.i64(0))
}

/// A file as it is recorded on arrival: see `Db::insert_file` for `source_key`
/// and `origin`.
#[derive(Debug, Clone, Copy)]
pub struct NewFile<'a> {
    pub feed: &'a str,
    /// The source's name as the load is recorded: see `Db::insert_file`.
    pub source_name: &'a str,
    pub name: &'a str,
    pub sha: &'a str,
    pub size: u64,
    pub source_key: Option<&'a str>,
    pub origin: Option<&'a str>,
}

/// What `Db::admit_file` did with a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Recorded, with this id.
    Admitted(i64),
    /// Its content was already taken, into this file: nothing was written.
    AlreadyTaken(i64),
}

/// What one admission transaction (`Db::admit_read`) came to.
enum AdmitRead {
    /// It stands: the file is recorded, or its content was already taken.
    Stands(Admission),
    /// Reading the rows failed part way, for this reason: the transaction was
    /// rolled back and nothing was written.
    Failed(String),
}

/// What became of one record of a batch sent to the FHIR server.
#[derive(Debug, Clone, Copy)]
pub enum Delivery<'a> {
    Sent(&'a Value),
    Rejected {
        kind: &'a str,
        error: &'a str,
        response: Option<&'a Value>,
    },
    /// Tried again from `next_attempt_at`, as attempt `attempts`.
    Deferred {
        attempts: u32,
        next_attempt_at: i64,
        error: &'a str,
    },
}

/// What `GET /api/events` asks for.
#[derive(Debug, Clone, Default)]
pub struct EventQuery {
    pub source: Option<String>,
    /// Exact kinds and families (`record`, `load`, `submission`); any of them.
    pub kinds: Vec<String>,
    /// Epoch milliseconds: events at or after it.
    pub since: Option<i64>,
    /// Events after this id.
    pub cursor: Option<i64>,
    pub limit: usize,
    /// The most events a request reads past where it starts; `None` is
    /// `EVENT_SCAN_SPAN`. Tests make it small.
    #[doc(hidden)]
    pub scan: Option<usize>,
}

/// The most events one `GET /api/events` reads past where it starts when no
/// index serves its filters (a source and a kind together, or several kinds):
/// a page whose filters match rarely stops there, with `has_more`, rather
/// than walking the whole log under the store's only connection.
pub const EVENT_SCAN_SPAN: usize = 50_000;

/// How far an event's `at` may be behind that of one stored before it: the
/// clocks of the instances sharing a store (`at` is taken under the write
/// lock). A read with `since` starts at the lowest id among the events from
/// `since` to the first of them plus this margin.
pub const EVENT_CLOCK_MARGIN_MS: i64 = 5 * 60_000;

/// The exact kinds a filter asks for, each once: a family is its exact kinds,
/// which `events_kind` serves (`LIKE` is case-insensitive in SQLite and
/// cannot use it).
fn exact_kinds(kinds: &[String]) -> Vec<&str> {
    let mut exact: Vec<&str> = Vec::new();
    for kind in kinds {
        if crate::events::FAMILIES.contains(&kind.as_str()) {
            exact.extend(crate::events::KINDS.iter().copied().filter(|k| {
                k.strip_prefix(kind.as_str())
                    .is_some_and(|rest| rest.starts_with('.'))
            }));
        } else {
            exact.push(kind);
        }
    }
    exact.sort_unstable();
    exact.dedup();
    exact
}

/// A page of events, oldest first, and where the next poll starts.
#[derive(Debug, Clone)]
pub struct EventPage {
    pub events: Vec<Value>,
    /// The id the next poll continues after; `None` when the log is empty and
    /// no cursor was given.
    pub next: Option<i64>,
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct FinishedFile {
    pub id: i64,
    pub name: String,
    pub total: i64,
    pub sent: i64,
    /// Every rejected row, the `filtered` ones included.
    pub rejected: i64,
    /// The rejected rows that fail the load: every one but the `filtered`.
    pub failing: i64,
    /// Failing rows beyond those the previous finish of the file left.
    pub newly_failing: i64,
    /// The failing row with the lowest line, and its error.
    pub first_failure: Option<(i64, String)>,
}

/// Who holds a source and until when.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Lease {
    pub owner: String,
    pub until: i64,
}

/// An alert as stored, with its times as the API formats them, for the webhook
/// event written with it.
#[derive(Debug, Clone)]
pub struct AlertRow {
    pub id: i64,
    pub feed_id: Option<String>,
    pub kind: String,
    pub message: String,
    pub rule_id: Option<i64>,
    pub notify: Vec<String>,
    /// The rule's channels when it fired; `None` for an alert without a rule.
    pub channels: Option<Vec<String>>,
    pub created_at: String,
    pub cleared_at: Option<String>,
    pub cleared_reason: Option<String>,
}

/// The webhook event written in the same transaction as an alert's change.
#[derive(Debug, Clone)]
pub struct NewWebhook {
    pub event_id: String,
    pub event: &'static str,
    /// Which webhook URL the event is for (a fingerprint, never the URL), or
    /// `""` when nothing is to be sent.
    pub destination: String,
    pub payload: String,
    pub state: &'static str,
}

/// A webhook attempt this instance claimed: `attempt` fences its outcome.
#[derive(Debug, Clone)]
pub struct WebhookClaim {
    pub event_id: String,
    pub alert_id: i64,
    pub event: String,
    pub attempt: u32,
    pub payload: String,
}

/// A `cleared` event waits while the `fired` event of its alert for the same
/// destination is still pending. Written against the unaliased table.
const WEBHOOK_UNBLOCKED: &str = "NOT (alert_webhooks.event = 'cleared' AND EXISTS (
    SELECT 1 FROM alert_webhooks f
    WHERE f.alert_id = alert_webhooks.alert_id AND f.event = 'fired'
      AND f.state = 'pending' AND f.destination = alert_webhooks.destination))";

/// Rows per multi-row statement: well under both engines' parameter limits.
const INSERT_ROWS_PER_STATEMENT: usize = 200;

/// The records of a file being admitted are stored once their text reaches
/// this, however few they are: a line may be as large as 64 MiB.
const SINK_BYTES: usize = 8 << 20;

/// Primary-key updates for SQLite bulk batches: SQLite flips `UPDATE ... FROM
/// (VALUES ...)` to a table or submission-index scan once `VALUES` reaches 200
/// rows, making preflight, submission claim, and settlement quadratic. On
/// SQLite (in-process, no network round trip) a prepared PK lookup per row
/// inside one transaction always seeks `INTEGER PRIMARY KEY`.
const SQLITE_MARK_PASSTHROUGH: &str = "UPDATE records SET status = 'pending', resources = NULL,
            resource_ref = ?1,
            resource_ref_revision = revision,
            error_kind = NULL, error = NULL, attempts = 0, next_attempt_at = 0,
            transform_sha256 = NULL, transform_revision = NULL, updated_at = ?2
     WHERE id = ?3 AND revision = ?4 AND status = 'received'";

const SQLITE_INSERT_RECORD: &str =
    "INSERT INTO records (file_id, feed_id, line, raw, status, resource_ref, resource_ref_revision, error_kind, error, transform_revision, updated_at)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)";

const SQLITE_INSERT_EVENT: &str =
    "INSERT INTO events (at, source_id, kind, load_id, record_id, attempt, error_kind, reason, detail)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)";

const SQLITE_RECEIVED_FOR_PREFLIGHT: &str = "SELECT id, revision, raw FROM records
     WHERE feed_id = ?1 AND status = 'received' ORDER BY id LIMIT ?2";

const SQLITE_SUBMITTED_REFS_AFTER: &str = "SELECT id,
            CASE WHEN resource_ref IS NOT NULL AND resource_ref_revision = revision THEN resource_ref END,
            CASE WHEN resource_ref IS NULL OR resource_ref_revision IS NULL OR resource_ref_revision <> revision
                 THEN COALESCE(resources, '[' || raw || ']') END
     FROM records
     WHERE submission = ?1 AND status = 'submitted' AND id > ?2 ORDER BY id LIMIT ?3";

const SQLITE_CREATE_SUBMISSION_CLAIM: &str =
    "UPDATE records SET status = 'submitted', submission = ?1, updated_at = ?2
     WHERE id = ?3 AND revision = ?4 AND status = 'pending' AND submission IS NULL
     RETURNING file_id";

/// One batch of [`Db::create_submission_for_files`] on SQLite: the pending
/// records of file `$3` after id `$5` and up to id `$6`, as far as
/// [`claim_batch_end`] says. SQLite keeps, in memory (`temp_store`), the former
/// pages of every row one statement of a transaction changes, so a large file
/// is claimed a batch at a time, bounded in rows and in bytes.
const SQLITE_CLAIM_FILE_BATCH: &str =
    "UPDATE records SET status = 'submitted', submission = $1, updated_at = $2
     WHERE id IN (SELECT id FROM records INDEXED BY records_file
                  WHERE file_id = $3 AND (feed_id || '') = $4 AND id > $5 AND id <= $6
                      AND status = 'pending' AND submission IS NULL)
     RETURNING id";

/// The records the next batch can take, with the bytes each one holds:
/// `octet_length` reads a text's size without loading it.
const SQLITE_CLAIM_FILE_SIZES: &str =
    "SELECT id, octet_length(raw) + COALESCE(octet_length(original_raw), 0)
                + COALESCE(octet_length(resources), 0)
     FROM records
     WHERE file_id = ?1 AND (feed_id || '') = ?2 AND id > ?3
         AND status = 'pending' AND submission IS NULL
     ORDER BY id LIMIT 500";

/// The last id of the next [`SQLITE_CLAIM_FILE_BATCH`] after `after`: the batch
/// closes with the record that brings it to [`SINK_BYTES`], so it takes at
/// least one. Rows are stepped one at a time and none past that record is read:
/// testing `status` walks every page of the `raw` stored before it. `None` when
/// nothing is left.
fn claim_batch_end(
    conn: &rusqlite::Connection,
    file_id: i64,
    feed: &str,
    after: i64,
) -> Result<Option<i64>> {
    #[cfg(test)]
    STATEMENTS.with(|n| n.set(n.get() + 1));
    let mut statement = conn.prepare_cached(SQLITE_CLAIM_FILE_SIZES)?;
    let mut rows = statement.query(rusqlite::params![file_id, feed, after])?;
    let (mut end, mut bytes) = (None, 0);
    while bytes < SINK_BYTES {
        let Some(row) = rows.next()? else { break };
        end = Some(row.get(0)?);
        bytes += row.get::<_, i64>(1)? as usize;
    }
    Ok(end)
}

const SQLITE_SETTLE_SENT: &str =
    "UPDATE records SET status = 'sent', response = ?1, error_kind = NULL, error = NULL, updated_at = ?2
     WHERE id = ?3 AND status = 'submitted' AND submission = ?4
     RETURNING id, file_id";

const SQLITE_SETTLE_MISSING: &str =
    "UPDATE records SET status = 'rejected', error_kind = 'server', error = ?1, updated_at = ?2
     WHERE id = ?3 AND status = 'submitted' AND submission = ?4
     RETURNING id, file_id";

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ---- parameters and rows ---------------------------------------------------

/// A bound value. Booleans travel as integers so both engines take them in an
/// integer column.
#[derive(Debug, Clone)]
pub enum Param {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
}

#[allow(clippy::wrong_self_convention)]
pub trait IntoParam {
    fn to_param(&self) -> Param;
}

impl IntoParam for i64 {
    fn to_param(&self) -> Param {
        Param::Int(*self)
    }
}
impl IntoParam for i32 {
    fn to_param(&self) -> Param {
        Param::Int(*self as i64)
    }
}
impl IntoParam for u32 {
    fn to_param(&self) -> Param {
        Param::Int(*self as i64)
    }
}
impl IntoParam for u64 {
    fn to_param(&self) -> Param {
        Param::Int(*self as i64)
    }
}
impl IntoParam for usize {
    fn to_param(&self) -> Param {
        Param::Int(*self as i64)
    }
}
impl IntoParam for f64 {
    fn to_param(&self) -> Param {
        Param::Float(*self)
    }
}
impl IntoParam for bool {
    fn to_param(&self) -> Param {
        Param::Int(*self as i64)
    }
}
impl IntoParam for str {
    fn to_param(&self) -> Param {
        Param::Text(self.to_string())
    }
}
impl IntoParam for String {
    fn to_param(&self) -> Param {
        Param::Text(self.clone())
    }
}
impl<T: IntoParam + ?Sized> IntoParam for &T {
    fn to_param(&self) -> Param {
        (**self).to_param()
    }
}
impl<T: IntoParam> IntoParam for Option<T> {
    fn to_param(&self) -> Param {
        match self {
            Some(v) => v.to_param(),
            None => Param::Null,
        }
    }
}
impl IntoParam for Param {
    fn to_param(&self) -> Param {
        self.clone()
    }
}

/// `params![a, b, c]` builds the bound values of a statement.
#[macro_export]
macro_rules! params {
    () => { ([] as [$crate::db::Param; 0]) };
    ($($x:expr),+ $(,)?) => { [$($crate::db::IntoParam::to_param(&$x)),+] };
}
pub use params;

/// A NULL that fits any column type, for PostgreSQL.
#[derive(Debug)]
struct AnyNull;

impl ToSql for AnyNull {
    fn to_sql(
        &self,
        _: &Type,
        _: &mut postgres::types::private::BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        Ok(IsNull::Yes)
    }
    fn accepts(_: &Type) -> bool {
        true
    }
    postgres::types::to_sql_checked!();
}

impl Param {
    fn pg(&self) -> Box<dyn ToSql + Sync + Send> {
        match self {
            Param::Null => Box::new(AnyNull),
            Param::Int(i) => Box::new(*i),
            Param::Float(f) => Box::new(*f),
            Param::Text(t) => Box::new(t.clone()),
        }
    }
}

impl rusqlite::ToSql for Param {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, Value as V};
        Ok(match self {
            Param::Null => ToSqlOutput::Owned(V::Null),
            Param::Int(i) => ToSqlOutput::Owned(V::Integer(*i)),
            Param::Float(f) => ToSqlOutput::Owned(V::Real(*f)),
            Param::Text(t) => ToSqlOutput::Borrowed(ValueRef::Text(t.as_bytes())),
        })
    }
}

/// One result row: the column names and the values, as JSON.
pub struct Row {
    names: Vec<String>,
    values: Vec<Value>,
}

impl Row {
    fn get(&self, i: usize) -> &Value {
        self.values.get(i).unwrap_or(&Value::Null)
    }
    fn i64(&self, i: usize) -> i64 {
        self.get(i).as_i64().unwrap_or(0)
    }
    fn opt_i64(&self, i: usize) -> Option<i64> {
        self.get(i).as_i64()
    }
    fn string(&self, i: usize) -> String {
        match self.get(i) {
            Value::String(s) => s.clone(),
            Value::Null => String::new(),
            other => other.to_string(),
        }
    }
    fn opt_string(&self, i: usize) -> Option<String> {
        match self.get(i) {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        }
    }
    fn json(&self, i: usize) -> Option<Value> {
        self.opt_string(i)
            .and_then(|s| serde_json::from_str(&s).ok())
    }
    fn object(&self) -> Value {
        let mut obj = Map::new();
        for (name, value) in self.names.iter().zip(&self.values) {
            let v = match value {
                Value::String(s)
                    if matches!(
                        name.as_str(),
                        "raw" | "original_raw" | "resources" | "response"
                    ) =>
                {
                    serde_json::from_str(s).unwrap_or(Value::String(s.clone()))
                }
                other => other.clone(),
            };
            obj.insert(name.clone(), v);
        }
        Value::Object(obj)
    }
}

// ---- the two engines --------------------------------------------------------

enum Conn {
    Sqlite(rusqlite::Connection),
    Postgres(PgHandle),
}

/// What the PostgreSQL thread is asked to do.
enum PgJob {
    Execute(String, Vec<Param>),
    Query(String, Vec<Param>),
    Batch(String),
}

enum PgReply {
    Count(u64),
    Rows(Vec<Row>),
    Done,
}

/// The PostgreSQL client lives on a thread of its own: the synchronous client
/// drives its own runtime, which cannot run on a tokio worker thread, and the
/// store is called from async tasks. Calls block the caller for the round trip,
/// as a SQLite call does.
struct PgHandle {
    jobs: std::sync::mpsc::Sender<(PgJob, std::sync::mpsc::Sender<Result<PgReply>>)>,
}

impl PgHandle {
    fn connect(url: &str) -> Result<Self> {
        let (jobs, inbox) =
            std::sync::mpsc::channel::<(PgJob, std::sync::mpsc::Sender<Result<PgReply>>)>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();
        let url = url.to_string();
        std::thread::Builder::new()
            .name("hie-postgres".into())
            .spawn(move || {
                let mut client = match postgres::Client::connect(&url, postgres::NoTls) {
                    Ok(c) => {
                        let _ = ready_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(anyhow::Error::new(e)
                            .context(format!("connecting to PostgreSQL at {}", redact(&url)))));
                        return;
                    }
                };
                while let Ok((job, reply)) = inbox.recv() {
                    let result = match job {
                        PgJob::Execute(sql, params) => {
                            pg_execute(&mut client, &sql, &params).map(PgReply::Count)
                        }
                        PgJob::Query(sql, params) => {
                            pg_query(&mut client, &sql, &params).map(PgReply::Rows)
                        }
                        PgJob::Batch(sql) => client
                            .batch_execute(&sql)
                            .map(|_| PgReply::Done)
                            .map_err(anyhow::Error::new),
                    };
                    let _ = reply.send(result);
                }
            })
            .context("starting the PostgreSQL thread")?;
        ready_rx
            .recv()
            .context("the PostgreSQL thread went away before connecting")??;
        Ok(Self { jobs })
    }

    fn call(&self, job: PgJob) -> Result<PgReply> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.jobs
            .send((job, tx))
            .map_err(|_| anyhow::anyhow!("the PostgreSQL connection thread has stopped"))?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("the PostgreSQL connection thread has stopped"))?
    }

    fn execute(&self, sql: &str, params: &[Param]) -> Result<u64> {
        match self.call(PgJob::Execute(sql.to_string(), params.to_vec()))? {
            PgReply::Count(n) => Ok(n),
            _ => Ok(0),
        }
    }

    fn query(&self, sql: &str, params: &[Param]) -> Result<Vec<Row>> {
        match self.call(PgJob::Query(sql.to_string(), params.to_vec()))? {
            PgReply::Rows(rows) => Ok(rows),
            _ => Ok(vec![]),
        }
    }

    fn batch(&self, sql: &str) -> Result<()> {
        self.call(PgJob::Batch(sql.to_string())).map(drop)
    }
}

fn pg_execute(client: &mut postgres::Client, sql: &str, params: &[Param]) -> Result<u64> {
    let boxed: Vec<Box<dyn ToSql + Sync + Send>> = params.iter().map(Param::pg).collect();
    let refs: Vec<&(dyn ToSql + Sync)> = boxed
        .iter()
        .map(|b| b.as_ref() as &(dyn ToSql + Sync))
        .collect();
    Ok(client.execute(sql, refs.as_slice())?)
}

fn pg_query(client: &mut postgres::Client, sql: &str, params: &[Param]) -> Result<Vec<Row>> {
    let boxed: Vec<Box<dyn ToSql + Sync + Send>> = params.iter().map(Param::pg).collect();
    let refs: Vec<&(dyn ToSql + Sync)> = boxed
        .iter()
        .map(|b| b.as_ref() as &(dyn ToSql + Sync))
        .collect();
    let rows = client.query(sql, refs.as_slice())?;
    Ok(rows
        .iter()
        .map(|r| {
            let names: Vec<String> = r.columns().iter().map(|c| c.name().to_string()).collect();
            let values = r
                .columns()
                .iter()
                .enumerate()
                .map(|(i, col)| pg_value(r, i, col.type_()))
                .collect();
            Row { names, values }
        })
        .collect())
}

#[cfg(test)]
thread_local! {
    static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The statements this thread has sent to a store, for tests that count them.
#[cfg(all(test, feature = "secrets-native"))]
pub(crate) fn statements_on_this_thread() -> u64 {
    STATEMENTS.with(std::cell::Cell::get)
}

impl Conn {
    fn execute(&mut self, sql: &str, params: &[Param]) -> Result<u64> {
        #[cfg(test)]
        STATEMENTS.with(|n| n.set(n.get() + 1));
        match self {
            Conn::Sqlite(c) => {
                let sql = sql.replace('$', "?");
                let refs: Vec<&dyn rusqlite::ToSql> =
                    params.iter().map(|p| p as &dyn rusqlite::ToSql).collect();
                Ok(c.execute(&sql, refs.as_slice())? as u64)
            }
            Conn::Postgres(h) => h.execute(sql, params),
        }
    }

    fn query(&mut self, sql: &str, params: &[Param]) -> Result<Vec<Row>> {
        #[cfg(test)]
        STATEMENTS.with(|n| n.set(n.get() + 1));
        match self {
            Conn::Sqlite(c) => {
                let sql = sql.replace('$', "?");
                let mut stmt = c.prepare(&sql)?;
                let names: Vec<String> = stmt.column_names().map(str::to_string).collect();
                let refs: Vec<&dyn rusqlite::ToSql> =
                    params.iter().map(|p| p as &dyn rusqlite::ToSql).collect();
                let rows = stmt.query_map(refs.as_slice(), |r| {
                    let mut values = Vec::with_capacity(names.len());
                    for i in 0..names.len() {
                        values.push(match r.get_ref(i)? {
                            ValueRef::Null => Value::Null,
                            ValueRef::Integer(n) => json!(n),
                            ValueRef::Real(f) => json!(f),
                            ValueRef::Text(t) => {
                                Value::String(String::from_utf8_lossy(t).into_owned())
                            }
                            ValueRef::Blob(_) => Value::Null,
                        });
                    }
                    Ok(Row {
                        names: names.clone(),
                        values,
                    })
                })?;
                Ok(rows.collect::<rusqlite::Result<_>>()?)
            }
            Conn::Postgres(h) => h.query(sql, params),
        }
    }

    fn batch(&mut self, sql: &str) -> Result<()> {
        match self {
            Conn::Sqlite(c) => Ok(c.execute_batch(sql)?),
            Conn::Postgres(h) => h.batch(sql),
        }
    }
}

fn pg_value(row: &postgres::Row, i: usize, kind: &Type) -> Value {
    match *kind {
        Type::INT8 => row
            .try_get::<_, Option<i64>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, Value::from),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, |v| Value::from(v as i64)),
        Type::INT2 => row
            .try_get::<_, Option<i16>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, |v| Value::from(v as i64)),
        Type::FLOAT8 => row
            .try_get::<_, Option<f64>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, Value::from),
        Type::FLOAT4 => row
            .try_get::<_, Option<f32>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, |v| Value::from(v as f64)),
        Type::BOOL => row
            .try_get::<_, Option<bool>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, Value::Bool),
        Type::NUMERIC => row
            .try_get::<_, Option<rust_decimal::Decimal>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, |d| {
                serde_json::from_str(&d.to_string()).unwrap_or(Value::String(d.to_string()))
            }),
        _ => row
            .try_get::<_, Option<String>>(i)
            .ok()
            .flatten()
            .map_or(Value::Null, Value::String),
    }
}

// ---- transactions and events ------------------------------------------------

/// One transaction on the store, under the connection's lock: see
/// `Db::transaction`. Events are written only through `insert_events`.
struct Tx<'a> {
    conn: &'a mut Conn,
    postgres: bool,
    /// Whether this transaction holds the event lock (PostgreSQL).
    events_locked: bool,
    /// Ends the transaction with a rollback even when it succeeds.
    rollback: bool,
}

impl Tx<'_> {
    fn execute(&mut self, sql: &str, params: &[Param]) -> Result<u64> {
        self.conn.execute(sql, params)
    }

    fn query(&mut self, sql: &str, params: &[Param]) -> Result<Vec<Row>> {
        self.conn.query(sql, params)
    }

    fn query_one(&mut self, sql: &str, params: &[Param]) -> Result<Option<Row>> {
        Ok(self.query(sql, params)?.into_iter().next())
    }

    /// ` FOR UPDATE` on PostgreSQL. On SQLite `BEGIN IMMEDIATE` already holds
    /// the store's only write lock.
    fn for_update(&self) -> &'static str {
        if self.postgres { " FOR UPDATE" } else { "" }
    }

    /// Appends events. On PostgreSQL the first call takes the event lock, held
    /// until the transaction ends, so ids are given in commit order: a reader
    /// that sees an id knows every lower id is committed or gone. Callers make
    /// every other change of the transaction before the first call, so a holder
    /// of the lock never waits for a row lock.
    fn lock_events(&mut self) -> Result<()> {
        if self.postgres && !self.events_locked {
            // Keyed by schema: stores in other schemas of one database do not
            // wait on each other.
            self.conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext('hie.events'), hashtext(current_schema()))",
                &[],
            )?;
            self.events_locked = true;
        }
        Ok(())
    }

    fn insert_events(&mut self, events: &[Event]) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        self.lock_events()?;
        let at = now_ms();
        match &mut *self.conn {
            Conn::Sqlite(c) => {
                let mut stmt = c.prepare_cached(SQLITE_INSERT_EVENT)?;
                for e in events {
                    #[cfg(test)]
                    STATEMENTS.with(|n| n.set(n.get() + 1));
                    let detail = e.detail.as_ref().map(Value::to_string);
                    stmt.execute(rusqlite::params![
                        at,
                        e.source_id.as_deref(),
                        e.kind,
                        e.load_id,
                        e.record_id,
                        e.attempt,
                        e.error_kind.as_deref(),
                        e.reason.as_deref(),
                        detail.as_deref(),
                    ])?;
                }
            }
            Conn::Postgres(_) => {
                for chunk in events.chunks(INSERT_ROWS_PER_STATEMENT) {
                    let mut sql = String::from(
                        "INSERT INTO events (at, source_id, kind, load_id, record_id, attempt, error_kind, reason, detail) VALUES ",
                    );
                    let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 9);
                    for (i, e) in chunk.iter().enumerate() {
                        if i > 0 {
                            sql.push_str(", ");
                        }
                        let b = i * 9;
                        sql.push_str(&format!(
                            "(CAST(${} AS BIGINT), CAST(${} AS TEXT), CAST(${} AS TEXT), CAST(${} AS BIGINT), CAST(${} AS BIGINT), \
                             CAST(${} AS BIGINT), CAST(${} AS TEXT), CAST(${} AS TEXT), CAST(${} AS TEXT))",
                            b + 1, b + 2, b + 3, b + 4, b + 5, b + 6, b + 7, b + 8, b + 9
                        ));
                        values.extend(params![
                            at,
                            e.source_id,
                            e.kind,
                            e.load_id,
                            e.record_id,
                            e.attempt,
                            e.error_kind,
                            e.reason,
                            e.detail.as_ref().map(Value::to_string)
                        ]);
                    }
                    self.conn.execute(&sql, &values)?;
                }
            }
        }
        Ok(())
    }

    /// Appends settled bulk events in `record_id` order, sharing pre-serialized
    /// JSON `detail` strings across the page instead of allocating one `Value`
    /// map per row.
    #[allow(clippy::too_many_arguments)]
    fn insert_settled_events(
        &mut self,
        feed: &str,
        delivered: &[(i64, i64)],
        rejected: &[(i64, i64)],
        delivered_kind: &'static str,
        delivered_detail: &str,
        rejected_detail: &str,
        rejected_reason: &str,
    ) -> Result<()> {
        if delivered.is_empty() && rejected.is_empty() {
            return Ok(());
        }
        let mut entries: Vec<(i64, i64, bool)> =
            Vec::with_capacity(delivered.len() + rejected.len());
        entries.extend(delivered.iter().map(|&(id, file_id)| (id, file_id, true)));
        entries.extend(rejected.iter().map(|&(id, file_id)| (id, file_id, false)));
        entries.sort_unstable_by_key(|&(id, _, _)| id);

        self.lock_events()?;
        let at = now_ms();
        match &mut *self.conn {
            Conn::Sqlite(c) => {
                let mut stmt = c.prepare_cached(SQLITE_INSERT_EVENT)?;
                for &(record_id, file_id, ok) in &entries {
                    #[cfg(test)]
                    STATEMENTS.with(|n| n.set(n.get() + 1));
                    let (kind, err_kind, reason, detail) = if ok {
                        (delivered_kind, None, None, delivered_detail)
                    } else {
                        (
                            "record.rejected",
                            Some("server"),
                            Some(rejected_reason),
                            rejected_detail,
                        )
                    };
                    stmt.execute(rusqlite::params![
                        at,
                        feed,
                        kind,
                        file_id,
                        record_id,
                        Option::<i64>::None,
                        err_kind,
                        reason,
                        detail,
                    ])?;
                }
            }
            Conn::Postgres(_) => {
                for chunk in entries.chunks(INSERT_ROWS_PER_STATEMENT) {
                    let mut sql = String::from(
                        "INSERT INTO events (at, source_id, kind, load_id, record_id, attempt, error_kind, reason, detail) VALUES ",
                    );
                    let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 9);
                    for (i, &(record_id, file_id, ok)) in chunk.iter().enumerate() {
                        if i > 0 {
                            sql.push_str(", ");
                        }
                        let b = i * 9;
                        sql.push_str(&format!(
                            "(CAST(${} AS BIGINT), CAST(${} AS TEXT), CAST(${} AS TEXT), CAST(${} AS BIGINT), CAST(${} AS BIGINT), \
                             CAST(${} AS BIGINT), CAST(${} AS TEXT), CAST(${} AS TEXT), CAST(${} AS TEXT))",
                            b + 1, b + 2, b + 3, b + 4, b + 5, b + 6, b + 7, b + 8, b + 9
                        ));
                        let (kind, err_kind, reason, detail) = if ok {
                            (delivered_kind, None, None, delivered_detail)
                        } else {
                            (
                                "record.rejected",
                                Some("server"),
                                Some(rejected_reason),
                                rejected_detail,
                            )
                        };
                        values.extend(params![
                            at,
                            feed,
                            kind,
                            file_id,
                            record_id,
                            Option::<i64>::None,
                            err_kind,
                            reason,
                            detail,
                        ]);
                    }
                    self.conn.execute(&sql, &values)?;
                }
            }
        }
        Ok(())
    }
}

impl Tx<'_> {
    /// Appends one event per item, built and written a chunk at a time, so a
    /// large set never holds all its events at once.
    fn insert_each<T>(&mut self, items: &[T], event: impl Fn(&T) -> Event) -> Result<()> {
        for chunk in items.chunks(INSERT_ROWS_PER_STATEMENT) {
            let events: Vec<Event> = chunk.iter().map(&event).collect();
            self.insert_events(&events)?;
        }
        Ok(())
    }
}

/// A record as it is stored on admission: a row read from a file, or a line of
/// passthrough NDJSON already preflighted for `$bulk-submit`.
struct NewRecord {
    line: i64,
    raw: String,
    status: &'static str,
    resource_ref: Option<String>,
    resource_ref_revision: Option<i64>,
    error_kind: Option<&'static str>,
    error: Option<String>,
    transform_revision: Option<i64>,
}

impl NewRecord {
    /// A row read from a file: `received`, or `rejected` when it could not be parsed.
    fn read((line, raw, parse_error): &ReadRow) -> Self {
        Self {
            line: *line,
            raw: raw.to_string(),
            status: if parse_error.is_some() {
                "rejected"
            } else {
                "received"
            },
            resource_ref: None,
            resource_ref_revision: None,
            error_kind: parse_error.as_ref().map(|_| "parse"),
            error: parse_error.clone(),
            transform_revision: None,
        }
    }

    /// A passthrough line: `pending` with its reference when it passed the
    /// preflight, or `rejected` as `admit_file` and `preflight_received` would
    /// have left it.
    fn passthrough(line: i64, row: crate::reader::PassthroughLine) -> Self {
        use crate::reader::PassthroughLine;
        let rejected = |raw, kind, error, transform_revision| Self {
            line,
            raw,
            status: "rejected",
            resource_ref: None,
            resource_ref_revision: None,
            error_kind: Some(kind),
            error: Some(error),
            transform_revision,
        };
        match row {
            PassthroughLine::Ready { raw, resource_ref } => Self {
                line,
                raw,
                status: "pending",
                resource_ref: storable_ref(&resource_ref).map(str::to_string),
                resource_ref_revision: Some(0),
                error_kind: None,
                error: None,
                transform_revision: None,
            },
            PassthroughLine::ParseRejected { raw, error } => rejected(raw, "parse", error, None),
            PassthroughLine::ValidationRejected { raw, error } => {
                rejected(raw, "validation", error, Some(0))
            }
        }
    }
}

/// Stores a file's records. SQLite takes one cached statement per row (a
/// statement of many rows is planned again every time); PostgreSQL takes them by
/// the hundred per statement: one round trip each over a million rows is an
/// hour; this is minutes.
fn insert_record_rows(tx: &mut Tx, file_id: i64, feed: &str, rows: &[NewRecord]) -> Result<()> {
    let now = now_ms();
    match &mut *tx.conn {
        Conn::Sqlite(c) => {
            let mut stmt = c.prepare_cached(SQLITE_INSERT_RECORD)?;
            for r in rows {
                #[cfg(test)]
                STATEMENTS.with(|n| n.set(n.get() + 1));
                stmt.execute(rusqlite::params![
                    file_id,
                    feed,
                    r.line,
                    r.raw,
                    r.status,
                    r.resource_ref,
                    r.resource_ref_revision,
                    r.error_kind,
                    r.error,
                    r.transform_revision,
                    now,
                ])?;
            }
        }
        Conn::Postgres(_) => {
            for chunk in rows.chunks(INSERT_ROWS_PER_STATEMENT) {
                let mut sql = String::from(
                    "INSERT INTO records (file_id, feed_id, line, raw, status, resource_ref, resource_ref_revision, error_kind, error, transform_revision, updated_at) VALUES ",
                );
                let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 11);
                for (i, r) in chunk.iter().enumerate() {
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    sql.push_str(&format!("({})", marks(i * 11 + 1, 11)));
                    values.extend(params![
                        file_id,
                        feed,
                        r.line,
                        r.raw,
                        r.status,
                        r.resource_ref,
                        r.resource_ref_revision,
                        r.error_kind,
                        r.error,
                        r.transform_revision,
                        now
                    ]);
                }
                tx.execute(&sql, &values)?;
            }
        }
    }
    Ok(())
}

/// What gives a file's records to the sink of its admission: `Ok(Err(reason))`
/// when reading them failed part way and the file is unreadable.
type Fill<'f> = &'f mut dyn FnMut(&mut RecordSink) -> Result<std::result::Result<(), String>>;

/// Takes the records of a file being admitted, and stores them
/// `INSERT_ROWS_PER_STATEMENT` at a time, or as soon as their text reaches
/// `SINK_BYTES`, so a file read a chunk or a line at a time is never held whole.
struct RecordSink<'t, 'c> {
    tx: &'t mut Tx<'c>,
    file_id: i64,
    feed: &'t str,
    rows: Vec<NewRecord>,
    /// The text `rows` holds, in bytes.
    bytes: usize,
    /// Every record taken so far.
    records: usize,
}

impl RecordSink<'_, '_> {
    fn push(&mut self, record: NewRecord) -> Result<()> {
        self.records += 1;
        self.bytes += record.raw.len()
            + record.error.as_ref().map_or(0, String::len)
            + record.resource_ref.as_ref().map_or(0, String::len);
        self.rows.push(record);
        if self.rows.len() >= INSERT_ROWS_PER_STATEMENT || self.bytes >= SINK_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        insert_record_rows(self.tx, self.file_id, self.feed, &self.rows)?;
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
}
/// Updates the records that match `guard`, `INSERT_ROWS_PER_STATEMENT` at a
/// time, paged by id: each step selects the next ids that match (locked on
/// PostgreSQL), then updates exactly those, with the guard checked again on
/// each row, so a record changed meanwhile is left alone. `guard` uses the
/// parameters `$1..$g` (`guard_params`), `set` the ones after (`set_params`).
/// Only the ids changed are kept, with the second column `returning` names
/// (or 0): never the rows.
fn update_records_paged(
    tx: &mut Tx,
    guard: &str,
    guard_params: &[Param],
    set: &str,
    set_params: &[Param],
    returning: &str,
) -> Result<Vec<(i64, i64)>> {
    let g = guard_params.len();
    let select = format!(
        "SELECT id FROM records WHERE {guard} AND id > ${} ORDER BY id LIMIT {INSERT_ROWS_PER_STATEMENT}{}",
        g + 1,
        tx.for_update()
    );
    let mut changed = Vec::new();
    let mut last = 0i64;
    loop {
        let mut values = guard_params.to_vec();
        values.push(Param::Int(last));
        let ids: Vec<i64> = tx
            .query(&select, &values)?
            .iter()
            .map(|r| r.i64(0))
            .collect();
        let Some(&end) = ids.last() else {
            break;
        };
        let mut values = guard_params.to_vec();
        values.extend_from_slice(set_params);
        values.extend(ids.iter().map(|id| Param::Int(*id)));
        let rows = tx.query(
            &format!(
                "UPDATE records SET {set} WHERE id IN ({}) AND {guard} RETURNING {returning}",
                marks(g + set_params.len() + 1, ids.len())
            ),
            &values,
        )?;
        changed.extend(rows.iter().map(|r| (r.i64(0), r.opt_i64(1).unwrap_or(0))));
        last = end;
        if ids.len() < INSERT_ROWS_PER_STATEMENT {
            break;
        }
    }
    changed.sort_unstable();
    Ok(changed)
}

/// A new submission's row, waiting for its kick-off; `stamped` when its
/// NDJSON carries the source tag.
#[allow(clippy::too_many_arguments)]
fn insert_submission(
    tx: &mut Tx,
    token: &str,
    feed: &str,
    submission_id: &str,
    manifest: &Value,
    now: i64,
    stamped: bool,
    file_ids: Option<&[i64]>,
) -> Result<()> {
    let file_ids_json = file_ids
        .map(serde_json::to_string)
        .transpose()
        .context("encoding submission file_ids")?;
    tx.execute(
        "INSERT INTO submissions (token, feed_id, submission_id, status, manifest, created_at, updated_at, stamped, file_ids)
         VALUES ($1, $2, $3, 'kickoff', $4, $5, $6, $7, $8)",
        &params![
            token,
            feed,
            submission_id,
            manifest.to_string(),
            now,
            now,
            stamped,
            file_ids_json
        ],
    )
    .map(drop)
}

/// `submission.opened`: the run's public key, never its token.
fn opened(feed: &str, token: &str, submission_id: &str, records: usize, files: usize) -> Event {
    Event::new("submission.opened", feed).detail(json!({
        "submission": submission_id,
        "run": crate::bulk::run_key(token),
        "records": records,
        "files": files,
    }))
}

/// `$first, $first+1, ...` for `n` values.
fn marks(first: usize, n: usize) -> String {
    (first..first + n)
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// An instant in epoch milliseconds as RFC 3339, for an event's detail.
fn iso_ms(ms: i64) -> Option<String> {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

// ---- the store ----------------------------------------------------------------

pub struct Db {
    conn: Mutex<Conn>,
    postgres: bool,
    /// A schema created for one test run on PostgreSQL, dropped with the store.
    test_schema: Option<String>,
    /// What a test runs at a named point (`pause_point!`), to hold a thread there.
    #[cfg(all(test, feature = "secrets-native"))]
    pause: Mutex<Option<PauseHook>>,
}

/// What a test runs at a `pause_point!` of the store.
#[cfg(all(test, feature = "secrets-native"))]
pub(crate) type PauseHook = std::sync::Arc<dyn Fn(&'static str) + Send + Sync>;

/// Whether an error is a lock wait that ran out: SQLite's busy or locked after
/// `busy_timeout`, or PostgreSQL's serialization failure, deadlock or lock
/// not available. The same call may succeed later.
pub fn is_busy(e: &anyhow::Error) -> bool {
    use postgres::error::SqlState;
    e.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<rusqlite::Error>() {
            return matches!(
                e.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
            );
        }
        if let Some(e) = cause.downcast_ref::<postgres::Error>() {
            return e.code().is_some_and(|code| {
                *code == SqlState::T_R_SERIALIZATION_FAILURE
                    || *code == SqlState::T_R_DEADLOCK_DETECTED
                    || *code == SqlState::LOCK_NOT_AVAILABLE
            });
        }
        false
    })
}

impl Db {
    /// Opens the store named by `spec`: a `postgres://` URL, or a SQLite file path.
    pub fn connect(spec: &str) -> Result<Self> {
        if is_postgres_url(spec) {
            Self::open_postgres(&lowercase_scheme(spec), None)
        } else {
            Self::open(Path::new(spec))
        }
    }

    pub fn open(path: &Path) -> Result<Self> {
        if let Some(url) = test_database_url() {
            // The same path opened twice in a test is the same store, as with a
            // SQLite file: the schema is named after the path.
            use sha2::Digest;
            let digest = sha2::Sha256::digest(path.to_string_lossy().as_bytes());
            return Self::open_postgres(
                &url,
                Some(format!("hie_test_{}", hex::encode(&digest[..8]))),
            );
        }
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let conn = rusqlite::Connection::open(path)
            .with_context(|| format!("opening {}", path.display()))?;
        Self::init_sqlite(conn)
    }

    pub fn in_memory() -> Result<Self> {
        if let Some(url) = test_database_url() {
            return Self::open_postgres(&url, Some(test_schema_name()));
        }
        Self::init_sqlite(rusqlite::Connection::open_in_memory()?)
    }

    pub fn is_postgres(&self) -> bool {
        self.postgres
    }

    fn init_sqlite(conn: rusqlite::Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        // 64 MiB page cache and 16 MiB WAL checkpoint interval; synchronous
        // stays at SQLite's durable default.
        conn.pragma_update(None, "cache_size", -65536)?;
        conn.pragma_update(None, "wal_autocheckpoint", 4000)?;
        conn.set_prepared_statement_cache_capacity(64);
        // One opener at a time brings the schema up to date: two at once would
        // otherwise both find a column missing and add it twice.
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let migrated = (|| {
            conn.execute_batch(SCHEMA)?;
            for (table, column, kind) in ADDED_COLUMNS {
                let exists = conn
                    .prepare(&format!("PRAGMA table_info({table})"))?
                    .query_map([], |r| r.get::<_, String>(1))?
                    .filter_map(Result::ok)
                    .any(|c| c == *column);
                if !exists {
                    conn.execute(
                        &format!("ALTER TABLE {table} ADD COLUMN {column} {kind}"),
                        [],
                    )?;
                }
            }
            Ok::<_, rusqlite::Error>(())
        })();
        match migrated {
            Ok(()) => conn.execute_batch("COMMIT")?,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.into());
            }
        }
        // SCHEMA made its own indexes; SQLite has one writer at a time.
        for index in ADDED_INDEXES.into_iter().chain(LOAD_INDEXES) {
            conn.execute(index, [])?;
        }
        // Set after startup index builds so large one-time index sorts can still
        // spill temp files to disk instead of RAM.
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        never_reuse_rule_ids(&conn)?;
        conn.execute(
            &EVENTS_SINCE.replace('$', "?"),
            rusqlite::params![now_ms().to_string()],
        )?;
        let db = Self {
            conn: Mutex::new(Conn::Sqlite(conn)),
            postgres: false,
            test_schema: None,
            #[cfg(all(test, feature = "secrets-native"))]
            pause: Mutex::new(None),
        };
        db.track_stamping()?;
        Ok(db)
    }

    fn open_postgres(url: &str, test_schema: Option<String>) -> Result<Self> {
        let client = PgHandle::connect(url)?;
        let mut test_schema = test_schema;
        if let Some(schema) = test_schema.clone() {
            // Whoever creates the schema drops it; a second handle on the same
            // schema only uses it.
            let existed = !client
                .query(
                    "SELECT 1 FROM information_schema.schemata WHERE schema_name = $1",
                    &params![schema],
                )?
                .is_empty();
            client.batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {schema}; SET search_path TO {schema}"
            ))?;
            if existed {
                test_schema = None;
            }
        }
        // Instances starting together on one schema build it in turn: two
        // `CREATE INDEX IF NOT EXISTS` at once may both try to build it.
        client
            .batch("SELECT pg_advisory_lock(hashtext('hie.schema'), hashtext(current_schema()))")?;
        let built = (|| {
            // A sequence never gives an id twice, as SQLite's AUTOINCREMENT does not.
            // The tables only: the indexes come after, one at a time (`postgres_indexes`).
            let ddl = schema_statements()
                .filter(|s| !is_index(s))
                .collect::<Vec<_>>()
                .join(";\n")
                .replace(" AUTOINCREMENT", "")
                .replace("INTEGER PRIMARY KEY", "BIGSERIAL PRIMARY KEY")
                .replace("INTEGER", "BIGINT");
            client
                .batch(&ddl)
                .context("creating the schema in PostgreSQL")?;
            for (table, column, kind) in ADDED_COLUMNS {
                client.batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {}",
                    kind.replace("INTEGER", "BIGINT")
                ))?;
            }
            for index in postgres_indexes() {
                client.batch(index)?;
            }
            client.execute(EVENTS_SINCE, &params![now_ms().to_string()])?;
            Ok::<_, anyhow::Error>(())
        })();
        let unlocked = client
            .batch("SELECT pg_advisory_unlock(hashtext('hie.schema'), hashtext(current_schema()))");
        built?;
        unlocked?;
        let db = Self {
            conn: Mutex::new(Conn::Postgres(client)),
            postgres: true,
            test_schema,
            #[cfg(all(test, feature = "secrets-native"))]
            pause: Mutex::new(None),
        };
        db.track_stamping()?;
        Ok(db)
    }

    /// How long a SQLite statement waits for another connection's write lock
    /// before it fails as busy (5 s by default). PostgreSQL waits on its locks.
    pub fn set_busy_timeout(&self, wait: std::time::Duration) {
        if let Conn::Sqlite(c) = &mut *self.conn.lock().expect("database mutex poisoned") {
            let _ = c.busy_timeout(wait);
        }
    }

    /// Runs `hook` at every `pause_point!` this store reaches.
    #[cfg(all(test, feature = "secrets-native"))]
    pub(crate) fn on_pause(&self, hook: PauseHook) {
        *self.pause.lock().expect("pause mutex") = Some(hook);
    }

    #[cfg(all(test, feature = "secrets-native"))]
    pub(crate) fn pause_at(&self, name: &'static str) {
        let hook = self.pause.lock().expect("pause mutex").clone();
        if let Some(hook) = hook {
            hook(name);
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Conn) -> Result<T>) -> Result<T> {
        let mut conn = self.conn.lock().expect("database mutex poisoned");
        f(&mut conn)
    }

    /// Runs `f` in one transaction: `BEGIN IMMEDIATE` on SQLite (the write lock
    /// at once, so one writer at a time), `BEGIN` on PostgreSQL. Committed when
    /// `f` succeeds, unless it asked for a rollback; rolled back on any error.
    fn transaction<T>(&self, f: impl FnOnce(&mut Tx) -> Result<T>) -> Result<T> {
        let postgres = self.postgres;
        self.with(|c| {
            c.batch(if postgres { "BEGIN" } else { "BEGIN IMMEDIATE" })?;
            let (result, rollback) = {
                let mut tx = Tx {
                    conn: c,
                    postgres,
                    events_locked: false,
                    rollback: false,
                };
                let result = f(&mut tx);
                (result, tx.rollback)
            };
            match result {
                Ok(value) if !rollback => match c.batch("COMMIT") {
                    Ok(()) => Ok(value),
                    Err(e) => {
                        let _ = c.batch("ROLLBACK");
                        Err(e)
                    }
                },
                Ok(value) => c.batch("ROLLBACK").map(|()| value),
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    /// The schema the store's tables are in, on PostgreSQL.
    pub fn schema(&self) -> Result<Option<String>> {
        if !self.postgres {
            return Ok(None);
        }
        Ok(self
            .query_one("SELECT current_schema()", &[])?
            .and_then(|r| r.opt_string(0)))
    }

    fn execute(&self, sql: &str, params: &[Param]) -> Result<u64> {
        self.with(|c| c.execute(sql, params))
    }

    fn query(&self, sql: &str, params: &[Param]) -> Result<Vec<Row>> {
        self.with(|c| c.query(sql, params))
    }

    fn query_one(&self, sql: &str, params: &[Param]) -> Result<Option<Row>> {
        Ok(self.query(sql, params)?.into_iter().next())
    }

    /// An inserted row's id.
    fn insert_returning_id(&self, sql: &str, params: &[Param]) -> Result<i64> {
        self.query_one(&format!("{sql} RETURNING id"), params)?
            .map(|r| r.i64(0))
            .context("INSERT returned no id")
    }

    /// The SQL that formats an epoch-milliseconds column as an ISO instant.
    pub fn iso(&self, col: &str) -> String {
        if self.postgres {
            format!(
                "to_char(to_timestamp({col} / 1000.0) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')"
            )
        } else {
            format!("strftime('%Y-%m-%dT%H:%M:%fZ', {col} / 1000.0, 'unixepoch')")
        }
    }

    // ---- files -------------------------------------------------------------

    /// Whether a file of this name and size was already taken (not as a duplicate):
    /// what lets a read-only source be skipped without downloading it again.
    pub fn has_file(&self, feed: &str, name: &str, size: u64) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM files WHERE feed_id = $1 AND name = $2 AND size = $3 AND status <> 'duplicate' AND manifest IS NULL AND refused_over_mib IS NULL LIMIT 1",
                &params![feed, name, size],
            )?
            .is_some())
    }

    /// Whether a file of this name and size was refused for its size under a
    /// limit of at least `limit_mib`: it is not downloaded again until the
    /// limit is raised.
    pub fn refused_for_size(
        &self,
        feed: &str,
        name: &str,
        size: u64,
        limit_mib: u64,
    ) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM files WHERE feed_id = $1 AND name = $2 AND size = $3 AND refused_over_mib >= $4 LIMIT 1",
                &params![feed, name, size, limit_mib],
            )?
            .is_some())
    }

    /// Whether this file was refused for its size.
    pub fn is_refused_for_size(&self, file_id: i64) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM files WHERE id = $1 AND refused_over_mib IS NOT NULL",
                &params![file_id],
            )?
            .is_some())
    }

    /// Records a file refused for its size under `limit_mib`, as unreadable, in
    /// one transaction: it never counts as taken (see `refused_for_size`).
    pub fn admit_refused(
        &self,
        file: &NewFile,
        reason: &str,
        limit_mib: u64,
        same: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Admission> {
        match self.admit_read(file, Err((reason, Some(limit_mib))), same)? {
            AdmitRead::Stands(admission) => Ok(admission),
            AdmitRead::Failed(reason) => Err(anyhow::anyhow!(reason)),
        }
    }

    /// The first file of the source that took this content (not as a
    /// duplicate); with `same`, the first whose name it accepts.
    pub fn find_file_by_hash(
        &self,
        feed: &str,
        sha: &str,
        same: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Option<i64>> {
        let rows = self.query(&taken_sql(same), &params![feed, sha])?;
        Ok(first_taken(rows, same))
    }

    /// Records a file. `source_key` is kept when the object must stay at its source
    /// until HFS has fetched it (the `$bulk-submit` path), and `origin` says where
    /// that kept file lives:
    /// - `store`: an object in a store, always handed over by its store's URL;
    /// - `local`: a file of a source that reads from disk (a folder, the MLLP
    ///   spool), served by the engine and acknowledged by its source;
    /// - `staged`: an entry the engine unpacked under its bulk directory, served
    ///   by the engine and removed once settled.
    ///
    /// A row without one (written by an earlier version and not backfilled) is
    /// never served by the engine. `source_name` is the source's name as the
    /// load is recorded, kept with it after the source is renamed or deleted
    /// (see `storable_name`).
    #[allow(clippy::too_many_arguments)]
    pub fn insert_file(
        &self,
        feed: &str,
        source_name: &str,
        name: &str,
        sha: &str,
        size: u64,
        status: &str,
        duplicate_of: Option<i64>,
        source_key: Option<&str>,
        origin: Option<&str>,
    ) -> Result<i64> {
        let now = now_ms();
        let source_name = storable_name(source_name);
        let finished_at = if status == "processing" {
            None
        } else {
            Some(now)
        };
        self.insert_returning_id(
            "INSERT INTO files (feed_id, name, sha256, size, status, duplicate_of, received_at, finished_at, source_key, origin, source_name)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            &params![feed, name, sha, size, status, duplicate_of, now, finished_at, source_key, origin, source_name],
        )
    }

    /// The key, name and origin of a file still waiting at its source (not archived yet).
    pub fn file_source(&self, file_id: i64) -> Result<Option<(String, String, Option<String>)>> {
        Ok(self
            .query_one(
                "SELECT source_key, name, origin FROM files WHERE id = $1 AND source_key IS NOT NULL AND archived = 0",
                &params![file_id],
            )?
            .map(|r| (r.string(0), r.string(1), r.opt_string(2))))
    }

    /// Gives the files of a feed recorded before origins were, and that still name
    /// where they live, their origin, decided once by `bulk::historical_origin`.
    /// Archived files are included: a retry hands them over again. Only missing
    /// origins are filled. Returns how many.
    pub fn backfill_file_origins(
        &self,
        feed: &str,
        local_source: bool,
        bulk_dir: &Path,
    ) -> Result<usize> {
        self.with(|c| {
            c.batch("BEGIN")?;
            let result = (|| {
                // Only an unpacked entry (`zip!/entry`) can have been staged by the
                // engine; every other file takes its source's kind.
                let mut n = c.execute(
                    "UPDATE files SET origin = $2
                     WHERE feed_id = $1 AND origin IS NULL AND source_key IS NOT NULL
                       AND name NOT LIKE '%!/%'",
                    &params![feed, if local_source { "local" } else { "store" }],
                )? as usize;
                let entries = c.query(
                    "SELECT id, name, source_key FROM files
                     WHERE feed_id = $1 AND origin IS NULL AND source_key IS NOT NULL",
                    &params![feed],
                )?;
                for r in &entries {
                    let origin = crate::bulk::historical_origin(
                        &r.string(1),
                        &r.string(2),
                        local_source,
                        bulk_dir,
                    );
                    c.execute(
                        "UPDATE files SET origin = $2 WHERE id = $1 AND origin IS NULL",
                        &params![r.i64(0), origin],
                    )?;
                }
                n += entries.len();
                Ok::<_, anyhow::Error>(n)
            })();
            match result {
                Ok(n) => c.batch("COMMIT").map(|()| n),
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    /// The file was moved out of the way; `key` is where it lives now, so a retry
    /// can still hand it to HFS.
    pub fn mark_file_archived(&self, file_id: i64, key: &str) -> Result<()> {
        self.execute(
            "UPDATE files SET source_key = $2, archived = 1 WHERE id = $1",
            &params![file_id, key],
        )
        .map(drop)
    }

    /// Rejected records of a file, grouped by reason and by the transform code
    /// that rejected them, each with a few sample rows: the `filtered` ones too,
    /// which do not fail the load.
    pub fn failure_groups(&self, file_id: i64) -> Result<Vec<Value>> {
        let code = transform_sha256_of("records");
        let groups = self.query_json(
            &format!(
                "SELECT kind, reason, code, COUNT(*) AS n, MIN(line) AS first_line
                 FROM (SELECT error_kind AS kind, error AS reason, {code} AS code, line
                       FROM records WHERE file_id = $1 AND status = 'rejected') AS rejected
                 GROUP BY kind, reason, code ORDER BY n DESC, first_line"
            ),
            params![file_id],
        )?;
        let mut out = Vec::with_capacity(groups.len());
        for g in groups {
            let samples = self.query_json(
                &format!(
                    "SELECT id, line, raw FROM records
                     WHERE file_id = $1 AND status = 'rejected'
                       AND error_kind IS NOT DISTINCT FROM $2 AND error IS NOT DISTINCT FROM $3
                       AND {code} IS NOT DISTINCT FROM $4
                     ORDER BY line LIMIT 3"
                ),
                params![
                    file_id,
                    g["kind"].as_str(),
                    g["reason"].as_str(),
                    g["code"].as_str()
                ],
            )?;
            out.push(json!({
                "kind": g["kind"],
                "reason": g["reason"],
                "transform_sha256": g["code"],
                "count": g["n"],
                "first_line": g["first_line"],
                "samples": samples,
            }));
        }
        Ok(out)
    }

    /// Records a file and admits what was read from it, in one transaction: its
    /// records, or its unreadable state (`read` is the reason); then
    /// `load.received` (or `load.unreadable`) and a `record.rejected` for each row
    /// that could not be parsed. A failure leaves no file row, so the next scan
    /// takes the object again.
    ///
    /// The source's admissions take turns (on PostgreSQL, a lock per source), and
    /// the content is looked up again under that lock: an instance that took the
    /// source over after a lease lapsed may be reading the same object. When the
    /// content was taken meanwhile nothing is written and the file it went into
    /// comes back, to be handled as a duplicate.
    ///
    /// `same` narrows what counts as the same content, as in `find_file_by_hash`.
    pub fn admit_file(
        &self,
        file: &NewFile,
        read: std::result::Result<&[ReadRow], &str>,
        same: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Admission> {
        let done = match read {
            Ok(rows) => self.admit_read(
                file,
                Ok(&mut |sink| {
                    for row in rows {
                        sink.push(NewRecord::read(row))?;
                    }
                    Ok(Ok(()))
                }),
                same,
            )?,
            Err(reason) => self.admit_read(file, Err((reason, None)), same)?,
        };
        match done {
            AdmitRead::Stands(admission) => Ok(admission),
            // Rows already in memory, or none, are never read part way.
            AdmitRead::Failed(reason) => Err(anyhow::anyhow!(reason)),
        }
    }

    /// `admit_file` for a file read a chunk at a time, so that its rows are
    /// never all held at once. `next` gives the following rows, `None` at the
    /// end, and is not called when the content was already taken.
    ///
    /// The whole file still goes in one transaction. When `next` says the file
    /// cannot be read (`Ok(Err(reason))`), that transaction is rolled back and
    /// the file is recorded as unreadable, with no records, in another; its
    /// reason comes back with the admission. When `next` fails (`Err`), nothing
    /// is recorded and the error comes back, so the file is taken again.
    pub fn admit_file_chunked(
        &self,
        file: &NewFile,
        next: &mut dyn FnMut() -> Result<std::result::Result<Option<Vec<ReadRow>>, String>>,
        same: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<(Admission, Option<String>)> {
        let mut fill = |sink: &mut RecordSink| loop {
            match next()? {
                Ok(Some(chunk)) => {
                    for row in &chunk {
                        sink.push(NewRecord::read(row))?;
                    }
                }
                Ok(None) => return Ok(Ok(())),
                Err(reason) => return Ok(Err(reason)),
            }
        };
        match self.admit_read(file, Ok(&mut fill), same)? {
            AdmitRead::Stands(admission) => Ok((admission, None)),
            AdmitRead::Failed(reason) => {
                let admission = self.admit_file(file, Err(&reason), same)?;
                // Taken meanwhile: a duplicate, not an unreadable file.
                let reason = matches!(admission, Admission::Admitted(_)).then_some(reason);
                Ok((admission, reason))
            }
        }
    }

    /// Streams a passthrough NDJSON file directly into `files` and `records`
    /// with inline `$bulk-submit` preflight in one transaction: valid rows go
    /// straight to `pending` with `resource_ref` set (`resources = NULL`), and
    /// rejected rows go straight to `rejected` with the exact same `parse` and
    /// `validation` errors and `record.rejected` events as `admit_file` +
    /// `preflight_received`.
    ///
    /// `stream_rows` gives each row to the function it is handed, as it reads
    /// it; the rows are stored `INSERT_ROWS_PER_STATEMENT` at a time, so the file
    /// is never held whole. It is not called when the content was already
    /// taken. When it fails, the transaction is rolled back and the error comes
    /// back: nothing is recorded.
    pub fn admit_file_passthrough_stream<F>(
        &self,
        file: &NewFile,
        same: Option<&dyn Fn(&str) -> bool>,
        stream_rows: F,
    ) -> Result<(Admission, usize)>
    where
        F: FnOnce(
            &mut dyn FnMut(i64, crate::reader::PassthroughLine) -> Result<()>,
        ) -> Result<usize>,
    {
        let mut stream_rows = Some(stream_rows);
        let mut records = 0;
        let mut fill = |sink: &mut RecordSink| {
            let stream_rows = stream_rows.take().expect("a file is read once");
            stream_rows(&mut |line, row| sink.push(NewRecord::passthrough(line, row)))?;
            records = sink.records;
            Ok(Ok(()))
        };
        match self.admit_read(file, Ok(&mut fill), same)? {
            AdmitRead::Stands(admission @ Admission::Admitted(_)) => Ok((admission, records)),
            AdmitRead::Stands(admission) => Ok((admission, 0)),
            // `fill` never gives a reason: its failures are errors.
            AdmitRead::Failed(reason) => Err(anyhow::anyhow!(reason)),
        }
    }

    /// One admission transaction, of a file's rows or of why it is unreadable.
    /// `fill` gives the rows to the sink it is handed, and `Ok(Err(reason))`
    /// when reading them failed part way: the transaction is then rolled back.
    fn admit_read(
        &self,
        file: &NewFile,
        read: std::result::Result<Fill<'_>, (&str, Option<u64>)>,
        same: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<AdmitRead> {
        self.transaction(|tx| {
            if tx.postgres {
                tx.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('hie.admit'), hashtext(current_schema() || ':' || $1))",
                    &params![file.feed],
                )?;
            }
            let rows = tx.query(&taken_sql(same), &params![file.feed, file.sha])?;
            if let Some(original) = first_taken(rows, same) {
                tx.rollback = true;
                return Ok(AdmitRead::Stands(Admission::AlreadyTaken(original)));
            }
            let now = now_ms();
            let (status, finished_at, error, refused_over_mib) = match &read {
                Ok(_) => ("processing", None, None, None),
                Err((reason, limit)) => ("unreadable", Some(now), Some(*reason), *limit),
            };
            let file_id = tx
                .query_one(
                    "INSERT INTO files (feed_id, name, sha256, size, status, received_at, finished_at, error, source_key, origin, source_name, refused_over_mib)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING id",
                    &params![
                        file.feed,
                        file.name,
                        file.sha,
                        file.size,
                        status,
                        now,
                        finished_at,
                        error,
                        file.source_key,
                        file.origin,
                        storable_name(file.source_name),
                        refused_over_mib
                    ],
                )?
                .map(|r| r.i64(0))
                .context("INSERT returned no id")?;
            match read {
                Ok(fill) => {
                    let mut sink = RecordSink {
                        tx: &mut *tx,
                        file_id,
                        feed: file.feed,
                        rows: Vec::with_capacity(INSERT_ROWS_PER_STATEMENT),
                        bytes: 0,
                        records: 0,
                    };
                    if let Err(reason) = fill(&mut sink)? {
                        tx.rollback = true;
                        return Ok(AdmitRead::Failed(reason));
                    }
                    sink.flush()?;
                    let records = sink.records;
                    tx.insert_events(&[Event::new("load.received", file.feed)
                        .load(file_id)
                        .detail(json!({"name": file.name, "size": file.size, "records": records}))])?;
                    // Each rejected row's own reason, read back a page at a
                    // time: a file of bad lines is not held to log them. Those
                    // that could not be parsed first, then those the passthrough
                    // preflight refused, as `admit_file` and then
                    // `preflight_received` log them.
                    for kind in ["parse", "validation"] {
                        let mut after = 0;
                        loop {
                            let page = tx.query(
                                "SELECT id, error FROM records
                                 WHERE file_id = $1 AND id > $2 AND status = 'rejected' AND error_kind = $3
                                 ORDER BY id LIMIT $4",
                                &params![file_id, after, kind, INSERT_ROWS_PER_STATEMENT],
                            )?;
                            let Some(last) = page.last() else {
                                break;
                            };
                            after = last.i64(0);
                            tx.insert_each(&page, |r| {
                                Event::new("record.rejected", file.feed)
                                    .load(file_id)
                                    .record(r.i64(0))
                                    .error_kind(kind)
                                    .reason(&r.string(1))
                            })?;
                        }
                    }
                }
                Err((reason, _)) => tx.insert_events(&[Event::new("load.unreadable", file.feed)
                    .load(file_id)
                    .reason(reason)
                    .detail(json!({"name": file.name, "size": file.size}))])?,
            }
            Ok(AdmitRead::Stands(Admission::Admitted(file_id)))
        })
    }

    /// Records a file whose content was already received, with `load.duplicate`.
    pub fn insert_duplicate(
        &self,
        feed: &str,
        source_name: &str,
        name: &str,
        sha: &str,
        size: u64,
        original: i64,
    ) -> Result<i64> {
        self.transaction(|tx| {
            let now = now_ms();
            let id = tx
                .query_one(
                    "INSERT INTO files (feed_id, name, sha256, size, status, duplicate_of, received_at, finished_at, source_name)
                     VALUES ($1, $2, $3, $4, 'duplicate', $5, $6, $7, $8) RETURNING id",
                    &params![feed, name, sha, size, original, now, now, storable_name(source_name)],
                )?
                .map(|r| r.i64(0))
                .context("INSERT returned no id")?;
            tx.insert_events(&[Event::new("load.duplicate", feed)
                .load(id)
                .detail(json!({"name": name, "duplicate_of": original}))])?;
            Ok(id)
        })
    }

    /// Records a zip as `unpacked`, with `load.received` marked as a container;
    /// its entries are loads of their own.
    pub fn insert_container(
        &self,
        feed: &str,
        source_name: &str,
        name: &str,
        sha: &str,
        size: u64,
    ) -> Result<i64> {
        self.transaction(|tx| {
            let now = now_ms();
            let id = tx
                .query_one(
                    "INSERT INTO files (feed_id, name, sha256, size, status, received_at, finished_at, source_name)
                     VALUES ($1, $2, $3, $4, 'unpacked', $5, $6, $7) RETURNING id",
                    &params![feed, name, sha, size, now, now, storable_name(source_name)],
                )?
                .map(|r| r.i64(0))
                .context("INSERT returned no id")?;
            tx.insert_events(&[Event::new("load.received", feed).load(id).detail(
                json!({"name": name, "size": size, "records": 0, "container": true}),
            )])?;
            Ok(id)
        })
    }

    /// Puts a file's rejected records back at the start, all of them or those with
    /// one reason, with `load.retried` and a `record.retried` per record. The
    /// file's row is locked first, so a finish of the same file waits or is seen
    /// waiting. Returns how many; with none, nothing changes.
    pub fn reprocess_rejected(&self, file_id: i64, reason: Option<&str>) -> Result<usize> {
        self.transaction(|tx| {
            let lock = format!(
                "SELECT feed_id FROM files WHERE id = $1{}",
                tx.for_update()
            );
            let Some(feed) = tx.query_one(&lock, &params![file_id])?.map(|r| r.string(0)) else {
                return Ok(0);
            };
            let ids = update_records_paged(
                tx,
                "file_id = $1 AND status = 'rejected' AND (CAST($2 AS TEXT) IS NULL OR error = CAST($2 AS TEXT))",
                &params![file_id, reason],
                "status = 'received', resources = NULL, resource_ref = NULL, resource_ref_revision = NULL, error_kind = NULL, error = NULL,
                 response = NULL, attempts = 0, next_attempt_at = 0, submission = NULL,
                 transform_sha256 = NULL, transform_revision = NULL,
                 revision = revision + 1, updated_at = $3",
                &params![now_ms()],
                "id",
            )?;
            if ids.is_empty() {
                tx.rollback = true;
                return Ok(0);
            }
            tx.execute(
                "UPDATE files SET status = 'processing', finished_at = NULL WHERE id = $1",
                &params![file_id],
            )?;
            let mut retried = Event::new("load.retried", &feed)
                .load(file_id)
                .detail(json!({"retried": ids.len()}));
            if let Some(reason) = reason {
                retried = retried.reason(reason);
            }
            tx.insert_events(&[retried])?;
            let detail = json!({"from_status": "rejected", "corrected": false});
            tx.insert_each(&ids, |(id, _)| {
                Event::new("record.retried", &feed)
                    .load(file_id)
                    .record(*id)
                    .detail(detail.clone())
            })?;
            Ok(ids.len())
        })
    }

    /// A file that could not be read after it was recorded (a zip that does not
    /// open), with `load.unreadable`.
    pub fn fail_file(&self, file_id: i64, error: &str) -> Result<()> {
        self.transaction(|tx| {
            let row = tx.query_one(
                "UPDATE files SET status = 'unreadable', error = $2, finished_at = $3 WHERE id = $1
                 RETURNING feed_id, name, size",
                &params![file_id, error, now_ms()],
            )?;
            if let Some(r) = row {
                tx.insert_events(&[Event::new("load.unreadable", &r.string(0))
                    .load(file_id)
                    .reason(error)
                    .detail(json!({"name": r.string(1), "size": r.i64(2)}))])?;
            }
            Ok(())
        })
    }

    /// Marks files whose records have all reached `sent` or `rejected` as done and
    /// returns them: `finish_candidates`, then `finish_file` for each.
    pub fn finish_files(&self, feed: &str) -> Result<Vec<FinishedFile>> {
        let mut done = Vec::new();
        for candidate in self.finish_candidates(feed)? {
            done.extend(self.finish_file(feed, candidate)?);
        }
        Ok(done)
    }

    /// The files of a feed that look finished: every record sent or rejected.
    pub fn finish_candidates(&self, feed: &str) -> Result<Vec<i64>> {
        Ok(self
            .query(
            "SELECT f.id FROM files f
             WHERE f.feed_id = $1 AND f.status IN ('processing', 'unpacked') AND f.manifest IS NULL
               AND NOT EXISTS (SELECT 1 FROM records r WHERE r.file_id = f.id AND r.status IN ('received', 'pending', 'submitted'))
             ORDER BY f.id",
                &params![feed],
            )?
            .iter()
            .map(|r| r.i64(0))
            .collect())
    }

    /// Finishes one file, with `load.finished`, in a transaction of its own: its
    /// row is locked, then moved to `done` only if no record is in progress, read
    /// after the lock; the counts are read after that. A Retry that put records
    /// back first is seen; one that comes after waits. `None` when the file is
    /// not finished.
    pub fn finish_file(&self, feed: &str, candidate: i64) -> Result<Option<FinishedFile>> {
        self.transaction(|tx| {
                let lock = format!(
                    "SELECT name, status, failing_reported FROM files
                     WHERE id = $1 AND status IN ('processing', 'unpacked') AND manifest IS NULL{}",
                    tx.for_update()
                );
                let Some(file) = tx.query_one(&lock, &params![candidate])? else {
                    return Ok(None);
                };
                // The file's row is already locked above, so a Retry or
                // reprocess waits for this transaction; one aggregate pass
                // checks no row is in progress and computes every count.
                let counts = tx
                    .query_one(
                        &format!(
                            "SELECT COUNT(id),
                                    CAST(COALESCE(SUM(CASE WHEN status = 'sent' THEN 1 ELSE 0 END), 0) AS BIGINT),
                                    CAST(COALESCE(SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END), 0) AS BIGINT),
                                    CAST(COALESCE(SUM(CASE WHEN {FAILING} THEN 1 ELSE 0 END), 0) AS BIGINT),
                                    CAST(COALESCE(SUM(CASE WHEN status IN ('received', 'pending', 'submitted') THEN 1 ELSE 0 END), 0) AS BIGINT)
                             FROM records WHERE file_id = $1"
                        ),
                        &params![candidate],
                    )?
                    .context("no counts")?;
                let (total, sent, rejected, failing, in_progress) = (
                    counts.i64(0),
                    counts.i64(1),
                    counts.i64(2),
                    counts.i64(3),
                    counts.i64(4),
                );
                if in_progress > 0 {
                    return Ok(None);
                }
                // The marks are updated from the counts read under the lock:
                // the failing mark is this finish's count (lower too, once a
                // Retry fixed rows); the rejected mark, kept for earlier
                // versions, only goes up.
                let moved = tx.query_one(
                    "UPDATE files SET status = 'done', finished_at = $2,
                            rejected_reported = CASE
                              WHEN rejected_reported > $3 THEN rejected_reported ELSE $3 END,
                            failing_reported = $4
                     WHERE id = $1 AND status IN ('processing', 'unpacked')
                     RETURNING id",
                    &params![candidate, now_ms(), rejected, failing],
                )?;
                if moved.is_none() {
                    return Ok(None);
                }
                let first_failure = if failing > 0 {
                    tx.query_one(
                        &format!(
                            "SELECT line, error FROM records WHERE file_id = $1 AND {FAILING} ORDER BY line LIMIT 1"
                        ),
                        &params![candidate],
                    )?
                    .map(|r| (r.i64(0), r.string(1)))
                } else {
                    None
                };
                let mut detail = json!({"records": total, "sent": sent, "rejected": rejected, "failing": failing});
                if file.string(1) == "unpacked" {
                    detail["container"] = json!(true);
                }
                tx.insert_events(&[Event::new("load.finished", feed)
                    .load(candidate)
                    .detail(detail)])?;
                Ok(Some(FinishedFile {
                    id: candidate,
                    name: file.string(0),
                    total,
                    sent,
                    rejected,
                    failing,
                    newly_failing: failing - file.i64(2),
                    first_failure,
                }))
            })
    }

    // ---- records -----------------------------------------------------------

    /// Stores a file's records (rows that could not be parsed as rejected), with
    /// no events: the pipeline admits files with `admit_file`.
    pub fn insert_records(
        &self,
        file_id: i64,
        feed: &str,
        rows: &[(i64, Value, Option<String>)],
    ) -> Result<()> {
        let rows: Vec<NewRecord> = rows.iter().map(NewRecord::read).collect();
        self.transaction(|tx| insert_record_rows(tx, file_id, feed, &rows))
    }

    fn work_items(&self, sql: &str, p: &[Param]) -> Result<Vec<WorkItem>> {
        Ok(self
            .query(sql, p)?
            .iter()
            .map(|r| WorkItem {
                id: r.i64(0),
                file_id: r.i64(1),
                line: r.i64(2),
                file_name: r.string(3),
                raw: r.json(4).unwrap_or(Value::Null),
                resources: r.json(5),
                attempts: r.i64(6) as u32,
                revision: r.i64(7),
            })
            .collect())
    }

    pub fn received_records(&self, feed: &str, limit: usize) -> Result<Vec<WorkItem>> {
        self.work_items(
            "SELECT r.id, r.file_id, r.line, f.name, r.raw, r.resources, r.attempts, r.revision
             FROM records r JOIN files f ON f.id = r.file_id
             WHERE r.feed_id = $1 AND r.status = 'received' ORDER BY r.id LIMIT $2",
            &params![feed, limit],
        )
    }

    pub fn due_records(&self, feed: &str, limit: usize) -> Result<Vec<WorkItem>> {
        self.work_items(
            "SELECT r.id, r.file_id, r.line, f.name, r.raw, COALESCE(r.resources, '[' || r.raw || ']'), r.attempts, r.revision
             FROM records r JOIN files f ON f.id = r.file_id
             WHERE r.feed_id = $1 AND r.status = 'pending' AND r.next_attempt_at <= $2
             ORDER BY r.id LIMIT $3",
            &params![feed, now_ms(), limit],
        )
    }

    /// Received records for bulk preflight: `(id, revision, raw_text)`, without
    /// joining `files` or allocating `serde_json::Value` rows up front.
    pub fn received_for_preflight(
        &self,
        feed: &str,
        limit: usize,
    ) -> Result<Vec<(i64, i64, String)>> {
        self.with(|c| match c {
            Conn::Sqlite(conn) => {
                #[cfg(test)]
                STATEMENTS.with(|n| n.set(n.get() + 1));
                let mut stmt = conn.prepare_cached(SQLITE_RECEIVED_FOR_PREFLIGHT)?;
                let mut rows = stmt.query(rusqlite::params![feed, limit as i64])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ));
                }
                Ok(out)
            }
            Conn::Postgres(_) => Ok(c
                .query(
                    "SELECT id, revision, raw FROM records
                     WHERE feed_id = $1 AND status = 'received' ORDER BY id LIMIT $2",
                    &params![feed, limit],
                )?
                .iter()
                .map(|r| (r.i64(0), r.i64(1), r.string(2)))
                .collect()),
        })
    }

    /// Marks records whose source row is the resource to deliver as pending
    /// without duplicating `raw` into `resources`. Each is given as (id,
    /// revision) and changes only while still `received` at that revision.
    pub fn mark_passthrough(&self, items: &[(i64, i64)]) -> Result<()> {
        let rows: Vec<(i64, i64, Option<&str>)> =
            items.iter().map(|&(id, rev)| (id, rev, None)).collect();
        self.mark_passthrough_rows(&rows)
    }

    /// `mark_passthrough`, recording each record's `Type/id` reference in
    /// `resource_ref` so submission and receipt settling never re-parse JSON.
    pub fn mark_passthrough_with_refs(&self, items: &[(i64, i64, String)]) -> Result<()> {
        let rows: Vec<(i64, i64, Option<&str>)> = items
            .iter()
            .map(|(id, rev, rref)| (*id, *rev, storable_ref(rref)))
            .collect();
        self.mark_passthrough_rows(&rows)
    }

    fn mark_passthrough_rows(&self, items: &[(i64, i64, Option<&str>)]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let now = now_ms();
        self.transaction(|tx| match &mut *tx.conn {
            Conn::Sqlite(c) => {
                let mut stmt = c.prepare_cached(SQLITE_MARK_PASSTHROUGH)?;
                for &(id, revision, rref) in items {
                    #[cfg(test)]
                    STATEMENTS.with(|n| n.set(n.get() + 1));
                    stmt.execute(rusqlite::params![rref, now, id, revision])?;
                }
                Ok(())
            }
            Conn::Postgres(_) => {
                for chunk in items.chunks(INSERT_ROWS_PER_STATEMENT) {
                    let rows: Vec<String> = (0..chunk.len())
                        .map(|i| {
                            format!(
                                "(CAST(${} AS BIGINT), CAST(${} AS BIGINT), CAST(${} AS TEXT))",
                                i * 3 + 2,
                                i * 3 + 3,
                                i * 3 + 4
                            )
                        })
                        .collect();
                    let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 3 + 1);
                    values.push(Param::Int(now));
                    for &(id, revision, rref) in chunk {
                        values.push(Param::Int(id));
                        values.push(Param::Int(revision));
                        values.push(rref.to_param());
                    }
                    tx.execute(
                        &format!(
                            "UPDATE records SET status = 'pending', resources = NULL,
                                    resource_ref = v.column3,
                                    resource_ref_revision = records.revision,
                                    error_kind = NULL, error = NULL, attempts = 0, next_attempt_at = 0,
                                    transform_sha256 = NULL, transform_revision = NULL, updated_at = $1
                             FROM (VALUES {}) AS v
                             WHERE records.id = v.column1 AND records.revision = v.column2 AND records.status = 'received'",
                            rows.join(", ")
                        ),
                        &values,
                    )?;
                }
                Ok(())
            }
        })
    }

    /// The transform's resources for a record still `received` at the item's
    /// revision, with the hash of the code that made them. Returns whether it
    /// changed. The transform step writes no event.
    pub fn mark_transformed(
        &self,
        item: &WorkItem,
        resources: &Value,
        transform_sha256: Option<&str>,
    ) -> Result<bool> {
        let resource_ref = resources
            .get(0)
            .and_then(|r| crate::transform::check_resource(r).ok())
            .map(|key| crate::fhir::request_url(&key));
        let stored_ref = resource_ref.as_deref().and_then(storable_ref);
        Ok(self.execute(
            "UPDATE records SET status = 'pending', resources = $2,
                    resource_ref = $6,
                    resource_ref_revision = CASE WHEN CAST($6 AS TEXT) IS NOT NULL THEN revision END,
                    error_kind = NULL, error = NULL,
                    attempts = 0, next_attempt_at = 0, transform_sha256 = $5, transform_revision = revision,
                    updated_at = $3
             WHERE id = $1 AND status = 'received' AND revision = $4",
            &params![
                item.id,
                resources.to_string(),
                now_ms(),
                item.revision,
                transform_sha256,
                stored_ref
            ],
        )? > 0)
    }

    /// Rejects a record still in `from` at the item's revision (`received` for the
    /// transform and the bulk preflight), with `record.rejected` and the hash of
    /// the transform code that rejected it (`None` when no transform ran).
    /// Returns whether it changed: an outcome for a superseded revision changes
    /// nothing.
    pub fn reject_item(
        &self,
        item: &WorkItem,
        from: &str,
        kind: &str,
        error: &str,
        transform_sha256: Option<&str>,
    ) -> Result<bool> {
        self.reject_record(item.id, item.revision, from, kind, error, transform_sha256)
    }

    /// `reject_item` by record id and revision directly.
    pub fn reject_record(
        &self,
        id: i64,
        revision: i64,
        from: &str,
        kind: &str,
        error: &str,
        transform_sha256: Option<&str>,
    ) -> Result<bool> {
        self.transaction(|tx| {
            let Some(r) = tx.query_one(
                "UPDATE records SET status = 'rejected', error_kind = $2, error = $3, transform_sha256 = $7,
                        transform_revision = revision, updated_at = $4
                 WHERE id = $1 AND status = $5 AND revision = $6
                 RETURNING feed_id, file_id",
                &params![id, kind, error, now_ms(), from, revision, transform_sha256],
            )?
            else {
                return Ok(false);
            };
            tx.insert_events(&[Event::new("record.rejected", &r.string(0))
                .load(r.i64(1))
                .record(id)
                .error_kind(kind)
                .reason(error)])?;
            Ok(true)
        })
    }

    /// The transform could not finish a record now and it stays `received`:
    /// `record.attempt_failed`, while the record is still at the item's revision.
    pub fn transform_deferred(&self, item: &WorkItem, reason: &str) -> Result<bool> {
        self.transaction(|tx| {
            let sql = format!(
                "SELECT feed_id, file_id FROM records WHERE id = $1 AND status = 'received' AND revision = $2{}",
                tx.for_update()
            );
            let Some(r) = tx.query_one(&sql, &params![item.id, item.revision])? else {
                return Ok(false);
            };
            tx.insert_events(&[Event::new("record.attempt_failed", &r.string(0))
                .load(r.i64(1))
                .record(item.id)
                .reason(reason)
                .detail(json!({"phase": "transform"}))])?;
            Ok(true)
        })
    }

    /// Rejects a record whatever its state, with `record.rejected`: an
    /// unguarded helper for tests that seed a store. The pipeline never uses it;
    /// its outcomes go through the guarded writes.
    #[doc(hidden)]
    pub fn mark_rejected(
        &self,
        id: i64,
        kind: &str,
        error: &str,
        response: Option<&Value>,
    ) -> Result<()> {
        self.transaction(|tx| {
            let Some(r) = tx.query_one(
                "UPDATE records SET status = 'rejected', error_kind = $2, error = $3, response = $4, updated_at = $5
                 WHERE id = $1 RETURNING feed_id, file_id",
                &params![id, kind, error, response.map(Value::to_string), now_ms()],
            )?
            else {
                return Ok(());
            };
            tx.insert_events(&[Event::new("record.rejected", &r.string(0))
                .load(r.i64(1))
                .record(id)
                .error_kind(kind)
                .reason(error)])
        })
    }

    /// A record read for a submission that is rejected before one holds it:
    /// only while still pending at `revision` and in no submission, with
    /// `record.rejected`. Returns whether it changed.
    pub fn reject_before_submission(
        &self,
        id: i64,
        revision: i64,
        kind: &str,
        error: &str,
    ) -> Result<bool> {
        self.transaction(|tx| {
            let Some(r) = tx.query_one(
                "UPDATE records SET status = 'rejected', error_kind = $2, error = $3, response = NULL, updated_at = $4
                 WHERE id = $1 AND status = 'pending' AND submission IS NULL AND revision = $5
                 RETURNING feed_id, file_id",
                &params![id, kind, error, now_ms(), revision],
            )?
            else {
                return Ok(false);
            };
            tx.insert_events(&[Event::new("record.rejected", &r.string(0))
                .load(r.i64(1))
                .record(id)
                .error_kind(kind)
                .reason(error)])?;
            Ok(true)
        })
    }

    /// Stores what one batch's answer decided for each of its records, in one
    /// transaction, with their events: `record.delivered` (or `record.recovered`
    /// after failed attempts), `record.rejected`, `record.attempt_failed`. Each
    /// changes only while its record is still `pending` at the item's revision
    /// and attempt count, so an older runner's answer can neither roll the count
    /// back nor log an attempt twice.
    pub fn delivered(&self, outcomes: &[(&WorkItem, Delivery)]) -> Result<()> {
        self.transaction(|tx| {
            let now = now_ms();
            let mut events = Vec::with_capacity(outcomes.len());
            for (item, outcome) in outcomes {
                let row = match outcome {
                    Delivery::Sent(response) => tx.query_one(
                        "UPDATE records SET status = 'sent', response = $2, error_kind = NULL, error = NULL, updated_at = $3
                         WHERE id = $1 AND status = 'pending' AND revision = $4 AND attempts = $5
                         RETURNING feed_id, file_id, attempts",
                        &params![item.id, response.to_string(), now, item.revision, item.attempts],
                    )?,
                    Delivery::Rejected {
                        kind,
                        error,
                        response,
                    } => tx.query_one(
                        "UPDATE records SET status = 'rejected', error_kind = $2, error = $3, response = $4, updated_at = $5
                         WHERE id = $1 AND status = 'pending' AND revision = $6 AND attempts = $7
                         RETURNING feed_id, file_id, attempts",
                        &params![item.id, kind, error, response.map(Value::to_string), now, item.revision, item.attempts],
                    )?,
                    Delivery::Deferred {
                        attempts,
                        next_attempt_at,
                        error,
                    } => tx.query_one(
                        "UPDATE records SET attempts = $2, next_attempt_at = $3, error_kind = 'transient', error = $4, updated_at = $5
                         WHERE id = $1 AND status = 'pending' AND revision = $6 AND attempts = $7
                         RETURNING feed_id, file_id, attempts",
                        &params![item.id, attempts, next_attempt_at, error, now, item.revision, item.attempts],
                    )?,
                };
                let Some(r) = row else {
                    continue;
                };
                let (feed, file_id, attempts) = (r.string(0), r.i64(1), r.i64(2));
                let base = |kind| Event::new(kind, &feed).load(file_id).record(item.id);
                events.push(match outcome {
                    Delivery::Sent(_) if attempts > 0 => base("record.recovered").attempt(attempts + 1),
                    Delivery::Sent(_) => base("record.delivered").attempt(attempts + 1),
                    Delivery::Rejected { kind, error, .. } => base("record.rejected")
                        .attempt(attempts + 1)
                        .error_kind(kind)
                        .reason(error),
                    Delivery::Deferred {
                        next_attempt_at,
                        error,
                        ..
                    } => base("record.attempt_failed")
                        .attempt(attempts)
                        .reason(error)
                        .detail(json!({"phase": "delivery", "next_attempt_at": iso_ms(*next_attempt_at)})),
                });
            }
            tx.insert_events(&events)
        })
    }

    /// Puts a record back at the start of the pipeline, optionally with corrected
    /// source data, with `record.retried`. Its file's row is locked first, as a
    /// Retry does. The record keeps the submission it was in, if any.
    pub fn reprocess(&self, id: i64, raw: Option<&Value>) -> Result<bool> {
        self.transaction(|tx| {
            let Some(file_id) = tx
                .query_one("SELECT file_id FROM records WHERE id = $1", &params![id])?
                .map(|r| r.i64(0))
            else {
                return Ok(false);
            };
            let lock_file = format!("SELECT id FROM files WHERE id = $1{}", tx.for_update());
            tx.query(&lock_file, &params![file_id])?;
            let lock_record = format!(
                "SELECT status, feed_id FROM records WHERE id = $1{}",
                tx.for_update()
            );
            let Some(before) = tx.query_one(&lock_record, &params![id])? else {
                return Ok(false);
            };
            let now = now_ms();
            match raw {
                Some(raw) => tx.execute(
                    "UPDATE records SET status = 'received', original_raw = COALESCE(original_raw, raw), raw = $2, resources = NULL, resource_ref = NULL, resource_ref_revision = NULL,
                            error_kind = NULL, error = NULL, response = NULL, attempts = 0, next_attempt_at = 0,
                            transform_sha256 = NULL, transform_revision = NULL,
                            revision = revision + 1, updated_at = $3
                     WHERE id = $1",
                    &params![id, raw.to_string(), now],
                )?,
                None => tx.execute(
                    "UPDATE records SET status = 'received', resources = NULL, resource_ref = NULL, resource_ref_revision = NULL, error_kind = NULL, error = NULL,
                            response = NULL, attempts = 0, next_attempt_at = 0, transform_sha256 = NULL,
                            transform_revision = NULL, revision = revision + 1, updated_at = $2
                     WHERE id = $1",
                    &params![id, now],
                )?,
            };
            tx.execute(
                "UPDATE files SET status = 'processing', finished_at = NULL WHERE id = $1",
                &params![file_id],
            )?;
            tx.insert_events(&[Event::new("record.retried", &before.string(1))
                .load(file_id)
                .record(id)
                .detail(json!({"from_status": before.string(0), "corrected": raw.is_some()}))])?;
            Ok(true)
        })
    }

    // ---- submissions ($bulk-submit) ------------------------------------------

    /// Files of a feed with pending records that no submission holds yet, as the
    /// manifest needs them: driven from the feed's open files so SQLite never
    /// builds a temp B-tree `GROUP BY` across millions of records.
    pub fn submittable_files(&self, feed: &str, limit: usize) -> Result<Vec<SubmittableFile>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // O(1) index probe via `records_feed_status_id` so ticks while a
        // submission is in flight never scan open files with zero pending rows.
        if self
            .query_one(
                "SELECT 1 FROM records
                 WHERE feed_id = $1 AND status = 'pending' AND submission IS NULL
                 LIMIT 1",
                &params![feed],
            )?
            .is_none()
        {
            return Ok(Vec::new());
        }
        let candidates = self.query(
            "SELECT id, name, source_key, origin, sha256
             FROM files
             WHERE feed_id = $1 AND status IN ('processing', 'unpacked') AND manifest IS NULL
             ORDER BY id",
            &params![feed],
        )?;
        let mut files = Vec::with_capacity(candidates.len().min(limit));
        for r in &candidates {
            if files.len() >= limit {
                break;
            }
            let file_id = r.i64(0);
            let Some(summary) = self.query_one(
                "SELECT COUNT(*), MIN(id) FROM records
                 WHERE file_id = $1 AND status = 'pending' AND submission IS NULL",
                &params![file_id],
            )?
            else {
                continue;
            };
            let count = summary.i64(0) as usize;
            let Some(first_id) = summary.opt_i64(1) else {
                continue;
            };
            if count == 0 {
                continue;
            }
            let resource_type = self
                .query_one(
                    "SELECT CASE WHEN resource_ref IS NOT NULL AND resource_ref_revision = revision THEN resource_ref END,
                            CASE WHEN resource_ref IS NULL OR resource_ref_revision IS NULL OR resource_ref_revision <> revision
                                 THEN COALESCE(resources, '[' || raw || ']') END
                     FROM records WHERE id = $1",
                    &params![first_id],
                )?
                .and_then(|row| {
                    if let Some(rref) = row.opt_string(0) {
                        rref.split(['/', '?'])
                            .next()
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    } else {
                        row.json(1).and_then(|v| {
                            v.get(0)
                                .and_then(|res| res.get("resourceType"))
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        })
                    }
                })
                .unwrap_or_else(|| "Resource".to_string());
            files.push(SubmittableFile {
                file_id,
                name: r.string(1),
                sha256: r.string(4),
                source_key: r.opt_string(2),
                origin: r.opt_string(3),
                resource_type,
                count,
            });
        }
        Ok(files)
    }

    /// Pending records of a feed that no submission holds yet, with their
    /// revision and resources: what the engine writes out itself on the
    /// transformed bulk path.
    pub fn submittable_records(&self, feed: &str, limit: usize) -> Result<Vec<(i64, i64, Value)>> {
        Ok(self
            .query(
                "SELECT id, revision, COALESCE(resources, '[' || raw || ']') FROM records
                 WHERE feed_id = $1 AND status = 'pending' AND submission IS NULL
                 ORDER BY id LIMIT $2",
                &params![feed, limit],
            )?
            .iter()
            .map(|r| (r.i64(0), r.i64(1), r.json(2).unwrap_or(Value::Null)))
            .collect())
    }

    /// Opens a submission over every pending record of the given files that no
    /// submission holds, which move to `submitted` (in one statement per file;
    /// in batches on SQLite), with `submission.opened`. `files` names each file with the number of
    /// records its manifest entry was built for; if any file's claim differs
    /// (a record changed meanwhile), nothing is written and `false` comes back,
    /// so the caller builds the submission again from what is pending now.
    pub fn create_submission_for_files(
        &self,
        token: &str,
        feed: &str,
        submission_id: &str,
        manifest: &Value,
        files: &[(i64, usize)],
    ) -> Result<bool> {
        self.transaction(|tx| {
            let now = now_ms();
            let file_ids: Vec<i64> = files.iter().map(|(id, _)| *id).collect();
            insert_submission(
                tx,
                token,
                feed,
                submission_id,
                manifest,
                now,
                false,
                Some(&file_ids),
            )?;
            let mut records = 0;
            for (file_id, expected) in files {
                let claimed = if !tx.postgres {
                    // Each batch starts where the last one ended: looking for
                    // what is still pending from the first row would read the
                    // file again every time.
                    let (mut claimed, mut after) = (0, 0);
                    while let Conn::Sqlite(c) = &*tx.conn
                        && let Some(end) = claim_batch_end(c, *file_id, feed, after)?
                    {
                        let params = params![token, now, file_id, feed, after, end];
                        claimed += tx.query(SQLITE_CLAIM_FILE_BATCH, &params)?.len();
                        after = end;
                    }
                    claimed
                } else {
                    tx.execute(
                        "UPDATE records SET status = 'submitted', submission = $1, updated_at = $2
                         WHERE file_id = $3 AND (feed_id || '') = $4 AND status = 'pending'
                             AND submission IS NULL",
                        &params![token, now, file_id, feed],
                    )? as usize
                };
                if claimed != *expected {
                    tx.rollback = true;
                    return Ok(false);
                }
                records += claimed;
            }
            tx.insert_events(&[opened(feed, token, submission_id, records, files.len())])?;
            Ok(true)
        })
    }

    /// Opens a submission over the given records, given as (id, revision), which
    /// move to `submitted`, with `submission.opened`; `stamped` when its NDJSON
    /// carries the source tag. Each is claimed only while still pending at that
    /// revision and held by no submission; if any is not, nothing is written
    /// and `false` comes back, so the caller builds the submission again from
    /// what is pending now.
    pub fn create_submission(
        &self,
        token: &str,
        feed: &str,
        submission_id: &str,
        manifest: &Value,
        records: &[(i64, i64)],
        stamped: bool,
    ) -> Result<bool> {
        self.transaction(|tx| {
            let now = now_ms();
            insert_submission(tx, token, feed, submission_id, manifest, now, stamped, None)?;
            let mut claimed = 0;
            let mut files = std::collections::BTreeSet::new();
            match &mut *tx.conn {
                Conn::Sqlite(c) => {
                    let mut stmt = c.prepare_cached(SQLITE_CREATE_SUBMISSION_CLAIM)?;
                    for &(id, revision) in records {
                        #[cfg(test)]
                        STATEMENTS.with(|n| n.set(n.get() + 1));
                        let mut rows = stmt.query(rusqlite::params![token, now, id, revision])?;
                        while let Some(row) = rows.next()? {
                            claimed += 1;
                            files.insert(row.get::<_, i64>(0)?);
                        }
                    }
                }
                Conn::Postgres(_) => {
                    for chunk in records.chunks(INSERT_ROWS_PER_STATEMENT) {
                        let rows: Vec<String> = (0..chunk.len())
                            .map(|i| {
                                format!(
                                    "(CAST(${} AS BIGINT), CAST(${} AS BIGINT))",
                                    i * 2 + 3,
                                    i * 2 + 4
                                )
                            })
                            .collect();
                        let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 2 + 2);
                        values.push(Param::Text(token.to_string()));
                        values.push(Param::Int(now));
                        for (id, revision) in chunk {
                            values.push(Param::Int(*id));
                            values.push(Param::Int(*revision));
                        }
                        let taken = tx.query(
                            &format!(
                                "UPDATE records SET status = 'submitted', submission = $1, updated_at = $2
                                 FROM (VALUES {}) AS v
                                 WHERE records.id = v.column1 AND records.revision = v.column2
                                   AND records.status = 'pending' AND records.submission IS NULL
                                 RETURNING file_id",
                                rows.join(", ")
                            ),
                            &values,
                        )?;
                        claimed += taken.len();
                        files.extend(taken.iter().map(|r| r.i64(0)));
                    }
                }
            }
            if claimed < records.len() {
                tx.rollback = true;
                return Ok(false);
            }
            let file_ids: Vec<i64> = files.iter().copied().collect();
            let file_ids_json =
                serde_json::to_string(&file_ids).context("encoding submission file_ids")?;
            tx.execute(
                "UPDATE submissions SET file_ids = $2 WHERE token = $1",
                &params![token, file_ids_json],
            )?;
            tx.insert_events(&[opened(feed, token, submission_id, claimed, files.len())])?;
            Ok(true)
        })
    }

    fn submissions(&self, sql: &str, p: &[Param]) -> Result<Vec<Submission>> {
        Ok(self
            .query(sql, p)?
            .iter()
            .map(|r| Submission {
                token: r.string(0),
                feed_id: r.string(1),
                submission_id: r.string(2),
                status: r.string(3),
                manifest: r.json(4).unwrap_or(Value::Null),
                status_url: r.opt_string(5),
                attempts: r.i64(6) as u32,
                stamped: r.i64(7) != 0,
                epoch: r.i64(8),
            })
            .collect())
    }

    pub fn submission(&self, token: &str) -> Result<Option<Submission>> {
        Ok(self
            .submissions(
                "SELECT token, feed_id, submission_id, status, manifest, status_url, attempts, stamped, epoch FROM submissions WHERE token = $1",
                &params![token],
            )?
            .into_iter()
            .next())
    }

    /// Open submissions of a feed whose next attempt is due.
    pub fn submissions_due(&self, feed: &str) -> Result<Vec<Submission>> {
        self.submissions(
            "SELECT token, feed_id, submission_id, status, manifest, status_url, attempts, stamped, epoch FROM submissions
             WHERE feed_id = $1 AND status IN ('kickoff', 'running') AND next_attempt_at <= $2 ORDER BY created_at",
            &params![feed, now_ms()],
        )
    }

    // ---- source stamping ---------------------------------------------------

    /// Starts recording untagged deliveries in a store that did not: every
    /// delivery an earlier version made was untagged, so each source with a
    /// file gets the bound `now` plus the margin. Done once per store, in one
    /// transaction whose first write claims the mark, so instances opening the
    /// store at once backfill it once.
    fn track_stamping(&self) -> Result<()> {
        let postgres = self.postgres;
        self.with(|c| {
            c.batch(if postgres { "BEGIN" } else { "BEGIN IMMEDIATE" })?;
            let now = now_ms();
            let result = (|| {
                let claimed = c.execute(
                    "INSERT INTO store_meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING",
                    &params![STAMPING_TRACKED, now.to_string()],
                )?;
                if claimed > 0 {
                    // `WHERE` keeps SQLite from reading `ON CONFLICT` as a join's `ON`.
                    c.execute(
                        "INSERT INTO source_stamping (feed_id, untagged_until)
                         SELECT DISTINCT feed_id, CAST($1 AS BIGINT) FROM files WHERE 1 = 1
                         ON CONFLICT (feed_id) DO UPDATE SET untagged_until =
                           CASE WHEN excluded.untagged_until > source_stamping.untagged_until
                                THEN excluded.untagged_until ELSE source_stamping.untagged_until END",
                        &params![now + UNTAGGED_MARGIN_MS],
                    )?;
                }
                Ok::<_, anyhow::Error>(())
            })();
            match result {
                Ok(()) => c.batch("COMMIT"),
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    /// Records the bound before an untagged REST request leaves: `margin`
    /// after an instant taken once this call holds the store's connection, so
    /// a wait for the connection (another source's large file, a reprocess)
    /// is not counted. Returns that instant, monotonic, for the caller to
    /// check the write's slack against right before it sends; the statement's
    /// own wait (SQLite's write lock, a PostgreSQL row lock) counts.
    pub fn mark_untagged_from_now(&self, feed: &str, margin: i64) -> Result<std::time::Instant> {
        self.with(|c| {
            let started = std::time::Instant::now();
            c.execute(MARK_UNTAGGED, &params![feed, now_ms() + margin])?;
            Ok(started)
        })
    }

    /// HFS may write resources of `feed` without the source tag until `until`.
    /// The bound only ever moves later.
    pub fn mark_untagged(&self, feed: &str, until: i64) -> Result<()> {
        self.execute(MARK_UNTAGGED, &params![feed, until]).map(drop)
    }

    /// What the store knows about `feed`'s deliveries without the tag, read in
    /// one statement. A manifest load is one: the FHIR server stores the
    /// provider's resources as they are (`m_*` statuses, never stamped); a
    /// kick-off it refused is not. Untagged submissions count whatever the source's path
    /// is now: one nobody polls any more stays open. One that is done is a
    /// bound at its last update; one still to send or running is open, from
    /// whichever version wrote it. A failed one may have left HFS importing (a
    /// refusal can answer a repeat of a kick-off HFS took, or cross another
    /// runner's), so it is open, unless it was last touched before the store
    /// began recording (`stamping_tracked`): taking that mark assumes the
    /// server runs nothing that ended before it. Without the mark (deleted,
    /// until the next start takes it again) every failure counts.
    pub fn stamping(&self, feed: &str, now: i64) -> Result<Stamping> {
        let row = self
            .query_one(
                "SELECT
                   (SELECT untagged_until FROM source_stamping WHERE feed_id = $1) AS rest,
                   (SELECT MAX(updated_at) FROM submissions
                     WHERE feed_id = $1 AND stamped = 0
                       AND status IN ('done', 'm_done')) AS bulk,
                   (SELECT COUNT(*) FROM submissions
                     WHERE feed_id = $1 AND stamped = 0
                       AND (status IN ('kickoff', 'running', 'm_sending', 'm_status', 'm_polling')
                            OR (status IN ('failed', 'm_failed')
                                AND updated_at >= COALESCE((SELECT CAST(value AS BIGINT) FROM store_meta WHERE key = $2), 0)))) AS open",
                &params![feed, STAMPING_TRACKED],
            )?
            .context("the stamping read returned no row")?;
        let rest = row.opt_i64(0);
        let untagged_until = rest.max(row.opt_i64(1));
        Ok(Stamping {
            open: row.i64(2) > 0 || rest.is_some_and(|r| r > now),
            untagged_until,
        })
    }

    /// Moves an open submission on (kicked off, polled, still running). These
    /// steps write no event.
    pub fn update_submission(
        &self,
        token: &str,
        status: &str,
        status_url: Option<&str>,
        attempts: u32,
        next_attempt_at: i64,
        error: Option<&str>,
    ) -> Result<()> {
        self.progress_submission(
            token,
            None,
            status,
            status_url,
            attempts,
            next_attempt_at,
            error,
        )
        .map(drop)
    }

    /// `update_submission`, only while the submission is still under `claim`,
    /// the claim of the request it answers: the answer to a request claimed
    /// before (by a runner that held the source before a lease lapsed, or
    /// before any change since) changes nothing. Returns whether it changed.
    #[allow(clippy::too_many_arguments)]
    pub fn progress_submission(
        &self,
        token: &str,
        claim: Option<Claim>,
        status: &str,
        status_url: Option<&str>,
        attempts: u32,
        next_attempt_at: i64,
        error: Option<&str>,
    ) -> Result<bool> {
        Ok(self.execute(
            "UPDATE submissions SET status = $2,
                    status_url = COALESCE(CAST($3 AS TEXT), status_url),
                    attempts = $4, next_attempt_at = $5, error = $6, updated_at = $7, epoch = epoch + 1
             WHERE token = $1 AND status IN ('kickoff', 'running')
               AND (CAST($8 AS BIGINT) IS NULL
                    OR (epoch = CAST($8 AS BIGINT) AND attempts = CAST($9 AS BIGINT)))",
            &params![
                token,
                status,
                status_url,
                attempts,
                next_attempt_at,
                error,
                now_ms(),
                claim.map(|c| c.epoch),
                claim.map(|c| c.attempts)
            ],
        )? > 0)
    }

    /// Claims an open submission for one request, before it is sent: only
    /// while it is still as `read` it (the same epoch, attempts and status, so
    /// no answer and no other claim came in between, from this version or an
    /// earlier one) and due at `now`; for a runner that `leased` its source,
    /// only while `owner` still holds that lease, so a runner whose lease
    /// lapsed mid-pass cannot take the submission from the one that took the
    /// source over; otherwise (a runner driven without a lease), only while no
    /// other instance holds it. The claim moves the epoch, so the answer to
    /// any request claimed before it changes nothing. `None`: another runner
    /// moved it or holds the source; this pass leaves it.
    pub fn claim_submission(
        &self,
        read: &Submission,
        owner: &str,
        leased: bool,
    ) -> Result<Option<Claim>> {
        let lease = if leased {
            "EXISTS (SELECT 1 FROM source_leases l
                     WHERE l.feed_id = submissions.feed_id AND l.owner = $6 AND l.until >= $4)"
        } else {
            "NOT EXISTS (SELECT 1 FROM source_leases l
                         WHERE l.feed_id = submissions.feed_id AND l.owner <> $6 AND l.until >= $4)"
        };
        let sql = format!(
            "UPDATE submissions SET epoch = epoch + 1
             WHERE token = $1 AND status IN ('kickoff', 'running') AND status = $5
               AND epoch = $2 AND attempts = $3 AND next_attempt_at <= $4
               AND {lease}
             RETURNING epoch, attempts"
        );
        // The instant is taken once the store's connection is held: a claim
        // that waited for it is judged against the lease, and the due time,
        // as they are when it runs.
        Ok(self
            .with(|c| {
                let now = now_ms();
                Ok(c.query(
                    &sql,
                    &params![
                        read.token,
                        read.epoch,
                        read.attempts,
                        now,
                        read.status,
                        owner
                    ],
                )?
                .into_iter()
                .next())
            })?
            .map(|r: Row| Claim {
                epoch: r.i64(0),
                attempts: r.i64(1) as u32,
            }))
    }

    /// A kick-off or status poll failed for a reason that may pass: the next
    /// attempt is due at `next_attempt_at`, with `submission.attempt_failed`.
    /// `reason` is already scrubbed of URLs and the token. Only while the
    /// submission is still under the request's `claim`; returns whether it
    /// changed.
    pub fn submission_attempt_failed(
        &self,
        token: &str,
        claim: Claim,
        next_attempt_at: i64,
        reason: &str,
    ) -> Result<bool> {
        let attempts = claim.attempts + 1;
        self.transaction(|tx| {
            let Some(r) = tx.query_one(
                "UPDATE submissions SET attempts = $2, next_attempt_at = $3, error = $4, failures = failures + 1, updated_at = $5,
                        epoch = epoch + 1
                 WHERE token = $1 AND status IN ('kickoff', 'running') AND epoch = $6 AND attempts = $7
                 RETURNING feed_id, submission_id",
                &params![token, attempts, next_attempt_at, reason, now_ms(), claim.epoch, claim.attempts],
            )?
            else {
                return Ok(false);
            };
            tx.insert_events(&[Event::new("submission.attempt_failed", &r.string(0))
                .attempt(attempts as i64)
                .reason(reason)
                .detail(json!({"submission": r.string(1), "run": crate::bulk::run_key(token),
                               "next_attempt_at": iso_ms(next_attempt_at)}))])?;
            Ok(true)
        })
    }

    /// Settles one page of a submission's records from the receipts, in one
    /// transaction: `sent` with their responses, `missing` rejected with
    /// `error`, each only while still `submitted` under this token; the rows
    /// that changed are added to the submission's tallies, and each gets
    /// `record.delivered` (`record.recovered` when the submission had failed
    /// attempts) or `record.rejected`. Only while the submission is still open
    /// under the poll's `claim`: otherwise nothing changes and `false` comes
    /// back.
    pub fn settle_page(
        &self,
        token: &str,
        claim: Claim,
        sent: &[(i64, Value)],
        missing: &[i64],
        error: &str,
    ) -> Result<bool> {
        let sent_json: Vec<(i64, String)> = sent
            .iter()
            .map(|(id, response)| (*id, response.to_string()))
            .collect();
        self.settle_page_json(token, claim, &sent_json, missing, error)
    }

    /// `settle_page` taking pre-serialized JSON response strings so the bulk
    /// settlement loop avoids allocating a `serde_json::Value` per record.
    pub fn settle_page_json(
        &self,
        token: &str,
        claim: Claim,
        sent: &[(i64, String)],
        missing: &[i64],
        error: &str,
    ) -> Result<bool> {
        self.transaction(|tx| {
            // The submission's row first, still under the poll's claim, as a
            // refusal takes it: then its records. Pages leave the epoch as it
            // is: one poll settles several.
            let lock = format!(
                "SELECT feed_id, submission_id, failures FROM submissions
                 WHERE token = $1 AND status IN ('kickoff', 'running') AND epoch = $2 AND attempts = $3{}",
                tx.for_update()
            );
            let Some(sub) = tx.query_one(&lock, &params![token, claim.epoch, claim.attempts])? else {
                return Ok(false);
            };
            let (feed, submission_id, failures) = (sub.string(0), sub.string(1), sub.i64(2));
            let now = now_ms();
            let mut delivered: Vec<(i64, i64)> = Vec::with_capacity(sent.len());
            let mut rejected: Vec<(i64, i64)> = Vec::with_capacity(missing.len());
            match &mut *tx.conn {
                Conn::Sqlite(c) => {
                    {
                        let mut stmt = c.prepare_cached(SQLITE_SETTLE_SENT)?;
                        for (id, body) in sent {
                            #[cfg(test)]
                            STATEMENTS.with(|n| n.set(n.get() + 1));
                            let mut rows =
                                stmt.query(rusqlite::params![body.as_str(), now, *id, token])?;
                            while let Some(row) = rows.next()? {
                                delivered.push((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?));
                            }
                        }
                    }
                    {
                        let mut stmt = c.prepare_cached(SQLITE_SETTLE_MISSING)?;
                        for &id in missing {
                            #[cfg(test)]
                            STATEMENTS.with(|n| n.set(n.get() + 1));
                            let mut rows =
                                stmt.query(rusqlite::params![error, now, id, token])?;
                            while let Some(row) = rows.next()? {
                                rejected.push((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?));
                            }
                        }
                    }
                }
                Conn::Postgres(_) => {
                    for chunk in sent.chunks(INSERT_ROWS_PER_STATEMENT) {
                        let rows: Vec<String> = (0..chunk.len())
                            .map(|i| {
                                format!(
                                    "(CAST(${} AS BIGINT), CAST(${} AS TEXT))",
                                    i * 2 + 3,
                                    i * 2 + 4
                                )
                            })
                            .collect();
                        let mut values: Vec<Param> = Vec::with_capacity(chunk.len() * 2 + 2);
                        values.push(Param::Int(now));
                        values.push(Param::Text(token.to_string()));
                        for (id, body) in chunk {
                            values.push(Param::Int(*id));
                            values.push(Param::Text(body.clone()));
                        }
                        delivered.extend(
                            tx.query(
                                &format!(
                                    "UPDATE records SET status = 'sent', response = v.column2, error_kind = NULL, error = NULL, updated_at = $1
                                     FROM (VALUES {}) AS v
                                     WHERE records.id = v.column1 AND records.status = 'submitted' AND records.submission = $2
                                     RETURNING id, file_id",
                                    rows.join(", ")
                                ),
                                &values,
                            )?
                            .iter()
                            .map(|r| (r.i64(0), r.i64(1))),
                        );
                    }
                    for chunk in missing.chunks(INSERT_ROWS_PER_STATEMENT) {
                        let mut values = params![now, token, error].to_vec();
                        values.extend(chunk.iter().map(|id| Param::Int(*id)));
                        rejected.extend(
                            tx.query(
                                &format!(
                                    "UPDATE records SET status = 'rejected', error_kind = 'server', error = $3, updated_at = $1
                                     WHERE status = 'submitted' AND submission = $2 AND id IN ({})
                                     RETURNING id, file_id",
                                    marks(4, chunk.len())
                                ),
                                &values,
                            )?
                            .iter()
                            .map(|r| (r.i64(0), r.i64(1))),
                        );
                    }
                }
            }
            tx.execute(
                "UPDATE submissions SET sent = sent + $2, rejected = rejected + $3 WHERE token = $1",
                &params![token, delivered.len(), rejected.len()],
            )?;
            let run = crate::bulk::run_key(token);
            let (delivered_kind, delivered_detail) = if failures > 0 {
                (
                    "record.recovered",
                    json!({"submission": submission_id, "run": run, "failures": failures})
                        .to_string(),
                )
            } else {
                (
                    "record.delivered",
                    json!({"submission": submission_id, "run": run}).to_string(),
                )
            };
            let rejected_detail =
                json!({"submission": submission_id, "run": run}).to_string();
            let rejected_reason = crate::events::reason_text(error);
            tx.insert_settled_events(
                &feed,
                &delivered,
                &rejected,
                delivered_kind,
                &delivered_detail,
                &rejected_detail,
                &rejected_reason,
            )?;
            Ok(true)
        })
    }

    /// Closes a submission whose receipts are all applied, with
    /// `submission.settled` and its tallies. Only a submission still open under
    /// the poll's `claim` moves, so the event is written once and an older
    /// poll's answer changes nothing. Returns whether
    /// it moved.
    pub fn settle_submission(&self, token: &str, claim: Claim) -> Result<bool> {
        self.transaction(|tx| {
            let lock = format!(
                "SELECT token FROM submissions
                 WHERE token = $1 AND status IN ('kickoff', 'running') AND epoch = $2 AND attempts = $3{}",
                tx.for_update()
            );
            if tx
                .query_one(&lock, &params![token, claim.epoch, claim.attempts])?
                .is_none()
            {
                return Ok(false);
            }
            let Some(r) = tx.query_one(
                "UPDATE submissions SET status = 'done', attempts = 0, next_attempt_at = 0, error = NULL, updated_at = $2,
                        epoch = epoch + 1
                 WHERE token = $1 AND status IN ('kickoff', 'running')
                 RETURNING feed_id, submission_id, sent, rejected, failures",
                &params![token, now_ms()],
            )?
            else {
                return Ok(false);
            };
            tx.insert_events(&[Event::new("submission.settled", &r.string(0)).detail(json!({
                "submission": r.string(1),
                "run": crate::bulk::run_key(token),
                "sent": r.i64(2),
                "rejected": r.i64(3),
                "failures": r.i64(4),
            }))])?;
            Ok(true)
        })
    }

    /// The server refused a submission: it fails, and every record it still
    /// holds is rejected with `reason` and the server's `response`, in one
    /// transaction, with a `record.rejected` each and one `submission.refused`.
    /// `reason` and `response` are already scrubbed; the events never carry the
    /// response. Nothing happens unless the submission is open under the
    /// request's `claim` (an older request's answer changes nothing). Returns how many records were rejected, or `None`.
    pub fn reject_submission(
        &self,
        token: &str,
        claim: Claim,
        kind: &str,
        reason: &str,
        response: &Value,
    ) -> Result<Option<usize>> {
        self.transaction(|tx| {
            let now = now_ms();
            let Some(sub) = tx.query_one(
                "UPDATE submissions SET status = 'failed', next_attempt_at = 0, error = $2, updated_at = $3, epoch = epoch + 1
                 WHERE token = $1 AND status IN ('kickoff', 'running') AND epoch = $4 AND attempts = $5
                 RETURNING feed_id, submission_id",
                &params![token, reason, now, claim.epoch, claim.attempts],
            )?
            else {
                return Ok(None);
            };
            let (feed, submission_id) = (sub.string(0), sub.string(1));
            let rows = update_records_paged(
                tx,
                "submission = $1 AND status = 'submitted'",
                &params![token],
                "status = 'rejected', error_kind = $2, error = $3, response = $4, updated_at = $5",
                &params![kind, reason, response.to_string(), now],
                "id, file_id",
            )?;
            let text = crate::events::reason_text(reason);
            let detail = json!({"submission": submission_id, "run": crate::bulk::run_key(token)});
            tx.insert_each(&rows, |(id, file_id)| {
                Event::new("record.rejected", &feed)
                    .load(*file_id)
                    .record(*id)
                    .error_kind(kind)
                    .prepared_reason(&text)
                    .detail(detail.clone())
            })?;
            let mut refused = detail.clone();
            refused["records"] = json!(rows.len());
            tx.insert_events(&[Event::new("submission.refused", &feed)
                .prepared_reason(&text)
                .detail(refused)])?;
            Ok(Some(rows.len()))
        })
    }

    /// The records a submission holds: (record id, file id, resources).
    pub fn submitted_records(&self, token: &str) -> Result<Vec<(i64, i64, Value)>> {
        self.submitted_records_after(token, 0, usize::MAX)
    }

    /// A page of a submission's records past `after_id`, so a million-record
    /// submission is settled in chunks rather than held in memory at once.
    pub fn submitted_records_after(
        &self,
        token: &str,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<(i64, i64, Value)>> {
        Ok(self
            .query(
                "SELECT id, file_id, COALESCE(resources, '[' || raw || ']') FROM records
                 WHERE submission = $1 AND status = 'submitted' AND id > $2 ORDER BY id LIMIT $3",
                &params![token, after_id, limit.min(i64::MAX as usize) as i64],
            )?
            .iter()
            .map(|r| (r.i64(0), r.i64(1), r.json(2).unwrap_or(Value::Null)))
            .collect())
    }

    /// A page of a submission's records past `after_id` for receipt settling.
    /// When `resource_ref` is populated, `fallback_resources` is `None` so no
    /// payload is read.
    pub fn submitted_record_refs_after(
        &self,
        token: &str,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<SubmittedRecordRef>> {
        let cap = limit.min(i64::MAX as usize) as i64;
        self.with(|c| match c {
            Conn::Sqlite(conn) => {
                #[cfg(test)]
                STATEMENTS.with(|n| n.set(n.get() + 1));
                let mut stmt = conn.prepare_cached(SQLITE_SUBMITTED_REFS_AFTER)?;
                let mut rows = stmt.query(rusqlite::params![token, after_id, cap])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push(SubmittedRecordRef {
                        id: row.get::<_, i64>(0)?,
                        resource_ref: row.get::<_, Option<String>>(1)?,
                        fallback_resources: row.get::<_, Option<String>>(2)?,
                    });
                }
                Ok(out)
            }
            Conn::Postgres(_) => Ok(c
                .query(
                    "SELECT id,
                            CASE WHEN resource_ref IS NOT NULL AND resource_ref_revision = revision THEN resource_ref END,
                            CASE WHEN resource_ref IS NULL OR resource_ref_revision IS NULL OR resource_ref_revision <> revision
                                 THEN COALESCE(resources, '[' || raw || ']') END
                     FROM records
                     WHERE submission = $1 AND status = 'submitted' AND id > $2 ORDER BY id LIMIT $3",
                    &params![token, after_id, cap],
                )?
                .iter()
                .map(|r| SubmittedRecordRef {
                    id: r.i64(0),
                    resource_ref: r.opt_string(1),
                    fallback_resources: r.opt_string(2),
                })
                .collect()),
        })
    }

    /// Unarchived source files of `feed` that belong to `token`. Uses the
    /// `submissions.file_ids` list recorded when the submission opened (O(files
    /// in this submission), zero `records` probes), falling back to an `EXISTS`
    /// probe only for pre-upgrade submissions whose `file_ids` is `NULL`.
    pub fn submission_files_to_archive(
        &self,
        feed: &str,
        token: &str,
    ) -> Result<Vec<ArchivableFile>> {
        if let Some(file_ids) = self
            .query_one(
                "SELECT file_ids FROM submissions WHERE token = $1",
                &params![token],
            )?
            .and_then(|r| r.opt_string(0))
            .and_then(|raw| serde_json::from_str::<Vec<i64>>(&raw).ok())
        {
            if file_ids.is_empty() {
                return Ok(Vec::new());
            }
            let mut out = Vec::new();
            for chunk in file_ids.chunks(INSERT_ROWS_PER_STATEMENT) {
                let mut values: Vec<Param> = Vec::with_capacity(chunk.len() + 1);
                values.push(Param::Text(feed.to_string()));
                for &id in chunk {
                    values.push(Param::Int(id));
                }
                let rows = self.query(
                    &format!(
                        "SELECT id, source_key, name, origin
                         FROM files
                         WHERE feed_id = $1 AND source_key IS NOT NULL AND archived = 0
                           AND id IN ({})
                         ORDER BY id",
                        marks(2, chunk.len())
                    ),
                    &values,
                )?;
                out.extend(rows.iter().map(|r| ArchivableFile {
                    file_id: r.i64(0),
                    source_key: r.string(1),
                    name: r.string(2),
                    origin: r.opt_string(3),
                }));
            }
            out.sort_by_key(|f| f.file_id);
            return Ok(out);
        }
        Ok(self
            .query(
                "SELECT f.id, f.source_key, f.name, f.origin
                 FROM files f
                 WHERE f.feed_id = $1 AND f.source_key IS NOT NULL AND f.archived = 0
                   AND EXISTS (SELECT 1 FROM records r WHERE r.file_id = f.id AND (r.submission || '') = $2)
                 ORDER BY f.id",
                &params![feed, token],
            )?
            .iter()
            .map(|r| ArchivableFile {
                file_id: r.i64(0),
                source_key: r.string(1),
                name: r.string(2),
                origin: r.opt_string(3),
            })
            .collect())
    }

    /// The source key and origin of a file, only when that file is part of the submission.
    pub fn submission_file(
        &self,
        token: &str,
        file_id: i64,
    ) -> Result<Option<(String, Option<String>)>> {
        Ok(self
            .query_one(
                "SELECT f.source_key, f.origin FROM files f
                 WHERE f.id = $2 AND f.source_key IS NOT NULL
                   AND EXISTS (SELECT 1 FROM records r WHERE r.file_id = f.id AND r.submission = $1)",
                &params![token, file_id],
            )?
            .map(|r| (r.string(0), r.opt_string(1))))
    }

    /// Rejects a file's pending records that no submission holds: the file cannot
    /// be handed over at all. Each gets `record.rejected`. Returns how many.
    pub fn reject_unsubmitted(&self, file_id: i64, kind: &str, error: &str) -> Result<usize> {
        self.transaction(|tx| {
            let Some(feed) = tx
                .query_one("SELECT feed_id FROM files WHERE id = $1", &params![file_id])?
                .map(|r| r.string(0))
            else {
                return Ok(0);
            };
            let ids = update_records_paged(
                tx,
                "file_id = $1 AND status = 'pending' AND submission IS NULL",
                &params![file_id],
                "status = 'rejected', error_kind = $2, error = $3, updated_at = $4",
                &params![kind, error, now_ms()],
                "id",
            )?;
            let text = crate::events::reason_text(error);
            tx.insert_each(&ids, |(id, _)| {
                Event::new("record.rejected", &feed)
                    .load(file_id)
                    .record(*id)
                    .error_kind(kind)
                    .prepared_reason(&text)
            })?;
            Ok(ids.len())
        })
    }

    // ---- source state, cursors, leases ------------------------------------------

    /// Pauses or resumes a source. Paused is an operational state kept here, not
    /// in the source's definition file.
    /// On PostgreSQL it takes the source's manifest admission lock first
    /// (`manifest::admission_lock`), so a manifest sent at the same moment is
    /// admitted either before the pause or not at all; on SQLite the write
    /// lock already orders them.
    pub fn set_paused(&self, feed: &str, paused: bool, by: Option<&str>) -> Result<()> {
        self.transaction(|tx| {
            manifest::admission_lock(tx, feed)?;
            tx.execute(
                "INSERT INTO source_state (feed_id, paused, paused_at, paused_by) VALUES ($1, $2, $3, $4)
                 ON CONFLICT(feed_id) DO UPDATE SET paused = excluded.paused, paused_at = excluded.paused_at, paused_by = excluded.paused_by",
                &params![feed, paused, paused.then(now_ms), if paused { by } else { None }],
            )
            .map(drop)
        })
    }

    /// When and by whom a source was paused, if it is.
    pub fn paused_state(&self, feed: &str) -> Result<Option<(i64, Option<String>)>> {
        Ok(self
            .query_one(
                "SELECT paused_at, paused_by FROM source_state WHERE feed_id = $1 AND paused = 1",
                &params![feed],
            )?
            .map(|r| (r.i64(0), r.opt_string(1))))
    }

    pub fn is_paused(&self, feed: &str) -> Result<bool> {
        Ok(self.paused_state(feed)?.is_some())
    }

    /// Where a pulling source left off, per key (a resource type for a FHIR server).
    pub fn cursor(&self, feed: &str, key: &str) -> Result<Option<String>> {
        Ok(self
            .query_one(
                "SELECT cursor FROM source_cursors WHERE feed_id = $1 AND key = $2",
                &params![feed, key],
            )?
            .and_then(|r| r.opt_string(0)))
    }

    pub fn set_cursor(&self, feed: &str, key: &str, cursor: &str) -> Result<()> {
        self.execute(
            "INSERT INTO source_cursors (feed_id, key, cursor, updated_at) VALUES ($1, $2, $3, $4)
             ON CONFLICT(feed_id, key) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at",
            &params![feed, key, cursor, now_ms()],
        )
        .map(drop)
    }

    pub fn cursors(&self, feed: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .query(
                "SELECT key, cursor FROM source_cursors WHERE feed_id = $1 ORDER BY key",
                &params![feed],
            )?
            .iter()
            .map(|r| (r.string(0), r.string(1)))
            .collect())
    }

    /// Takes or renews the lease on a source for `ttl_ms`: granted when nobody holds
    /// it, when `owner` already does, or when the holder's lease has run out.
    pub fn acquire_lease(&self, feed: &str, owner: &str, ttl_ms: i64) -> Result<bool> {
        let now = now_ms();
        let n = self.execute(
            "INSERT INTO source_leases (feed_id, owner, until) VALUES ($1, $2, $3)
             ON CONFLICT(feed_id) DO UPDATE SET owner = excluded.owner, until = excluded.until
             WHERE source_leases.owner = excluded.owner OR source_leases.until < $4",
            &params![feed, owner, now + ttl_ms, now],
        )?;
        Ok(n > 0)
    }

    /// Renews the lease `owner` has on a source for `ttl_ms`, even one that ran
    /// out and nobody took. `false` when it has none: none is taken.
    pub fn renew_lease(&self, feed: &str, owner: &str, ttl_ms: i64) -> Result<bool> {
        let n = self.execute(
            "UPDATE source_leases SET until = $3 WHERE feed_id = $1 AND owner = $2",
            &params![feed, owner, now_ms() + ttl_ms],
        )?;
        Ok(n > 0)
    }

    /// Lets go of a source, so another instance may take it at once.
    pub fn release_lease(&self, feed: &str, owner: &str) -> Result<()> {
        self.execute(
            "DELETE FROM source_leases WHERE feed_id = $1 AND owner = $2",
            &params![feed, owner],
        )
        .map(drop)
    }

    /// The source starts on instance `owner`: a mark an earlier delete there left
    /// on the lease (`delete_source`) no longer holds, whoever has the lease now.
    pub fn source_starts(&self, feed: &str, owner: &str) -> Result<()> {
        self.execute(
            "UPDATE source_leases SET deleted_by = NULL WHERE feed_id = $1 AND deleted_by = $2",
            &params![feed, owner],
        )
        .map(drop)
    }

    /// Whether an instance other than `owner` holds the source and still runs
    /// it: one that deleted it and waits for its runner to end does not.
    pub fn runs_elsewhere(&self, feed: &str, owner: &str) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM source_leases
                 WHERE feed_id = $1 AND owner <> $2 AND until >= $3
                   AND (deleted_by IS NULL OR deleted_by <> owner)",
                &params![feed, owner, now_ms()],
            )?
            .is_some())
    }

    /// Who holds a source now, if anyone still does.
    pub fn lease(&self, feed: &str) -> Result<Option<Lease>> {
        Ok(self
            .query_one(
                "SELECT owner, until FROM source_leases WHERE feed_id = $1 AND until >= $2",
                &params![feed, now_ms()],
            )?
            .map(|r| Lease {
                owner: r.string(0),
                until: r.i64(1),
            }))
    }

    pub fn last_received_at(&self, feed: &str) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                "SELECT MAX(received_at) FROM files WHERE feed_id = $1 AND status <> 'duplicate' AND listed = 1",
                &params![feed],
            )?
            .and_then(|r| r.opt_i64(0)))
    }

    /// Whether a file (not a duplicate) was received in `[from, to)`, epoch ms.
    pub fn received_between(&self, feed: &str, from: i64, to: i64) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM files WHERE feed_id = $1 AND status <> 'duplicate' AND listed = 1 AND received_at >= $2 AND received_at < $3 LIMIT 1",
                &params![feed, from, to],
            )?
            .is_some())
    }

    /// Whether an alert of a rule was open at `at` (epoch ms) or raised since.
    /// One the rule's own change, turning off or deletion cleared does not
    /// count: it watched the rule as it was.
    pub fn rule_alert_alive_since(
        &self,
        feed: &str,
        kind: &str,
        rule_id: i64,
        at: i64,
    ) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM alerts WHERE feed_id = $1 AND kind = $2 AND rule_id = $3
                   AND (cleared_at IS NULL
                        OR (cleared_at >= $4 AND COALESCE(cleared_reason, '') NOT IN ($5, $6, $7)))
                 LIMIT 1",
                &params![
                    feed,
                    kind,
                    rule_id,
                    at,
                    RuleGone::Changed.reason(),
                    RuleGone::TurnedOff.reason(),
                    RuleGone::Deleted.reason()
                ],
            )?
            .is_some())
    }

    /// Any statement, for tests that set up rows by hand.
    #[cfg(test)]
    pub(crate) fn execute_for_test(&self, sql: &str, params: &[Param]) -> Result<u64> {
        self.execute(sql, params)
    }

    pub fn last_alert_at(&self, feed: &str, kind: &str) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                "SELECT MAX(created_at) FROM alerts WHERE feed_id = $1 AND kind = $2",
                &params![feed, kind],
            )?
            .and_then(|r| r.opt_i64(0)))
    }

    // ---- alerts ----------------------------------------------------------------

    /// The columns `AlertRow` is read from, as a `RETURNING` or `SELECT` list.
    fn alert_columns(&self) -> String {
        format!(
            "id, feed_id, kind, message, rule_id, notify, channels, {} AS created_at, {} AS cleared_at, cleared_reason",
            self.iso("created_at"),
            self.iso("cleared_at")
        )
    }

    fn alert_row(r: &Row) -> AlertRow {
        let list = |i: usize| -> Option<Vec<String>> {
            r.json(i).and_then(|v| serde_json::from_value(v).ok())
        };
        AlertRow {
            id: r.i64(0),
            feed_id: r.opt_string(1),
            kind: r.string(2),
            message: r.string(3),
            rule_id: r.opt_i64(4),
            notify: list(5).unwrap_or_default(),
            channels: list(6),
            created_at: r.string(7),
            cleared_at: r.opt_string(8),
            cleared_reason: r.opt_string(9),
        }
    }

    fn insert_webhook(c: &mut Conn, alert_id: i64, w: &NewWebhook, now: i64) -> Result<()> {
        c.execute(
            "INSERT INTO alert_webhooks (event_id, alert_id, event, destination, payload, state, attempts, next_attempt_at, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $7)",
            &params![w.event_id, alert_id, w.event, w.destination, w.payload, w.state, now],
        )
        .map(drop)
    }

    /// Records an alert with no webhook event, as alerts were before events
    /// were: for tests and imports. The engine raises alerts through `Alerter`.
    pub fn insert_alert(
        &self,
        feed: Option<&str>,
        kind: &str,
        message: &str,
        rule: Option<&Rule>,
    ) -> Result<i64> {
        self.insert_returning_id(
            "INSERT INTO alerts (feed_id, kind, message, created_at, rule_id, notify, channels)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &params![
                feed,
                kind,
                message,
                now_ms(),
                rule.map(|r| r.id),
                rule.map(|r| serde_json::to_string(&r.notify).unwrap_or_default()),
                rule.map(|r| serde_json::to_string(&r.channels).unwrap_or_default()),
            ],
        )
    }

    /// Clears an open alert with no webhook event: for tests and imports, like
    /// `insert_alert`.
    pub fn clear_alert(&self, id: i64, reason: &str) -> Result<()> {
        self.execute(
            "UPDATE alerts SET cleared_at = $2, cleared_reason = $3 WHERE id = $1 AND cleared_at IS NULL",
            &params![id, now_ms(), reason],
        )
        .map(drop)
    }

    /// Records an alert and, in the same transaction, the webhook event `webhook`
    /// builds from the stored row. An alert of a rule is recorded only while
    /// the rule is still on and watches what it did when it was read (its
    /// condition, threshold, time zone and source): `None` when it does not
    /// any more. On
    /// PostgreSQL the rule's row stays locked to the commit, so a change of the
    /// rule waits for the alert and then clears it.
    #[allow(clippy::too_many_arguments)]
    pub fn insert_alert_with_webhook(
        &self,
        feed: Option<&str>,
        kind: &str,
        message: &str,
        rule: Option<&Rule>,
        raised_by: Option<&str>,
        now: i64,
        webhook: impl FnOnce(&AlertRow) -> NewWebhook,
    ) -> Result<Option<AlertRow>> {
        let columns = self.alert_columns();
        let postgres = self.postgres;
        self.with(|c| {
            // Immediate on SQLite: the rule is read under the write lock.
            c.batch(if postgres { "BEGIN" } else { "BEGIN IMMEDIATE" })?;
            let result = (|| {
                if let Some(rule) = rule {
                    let lock = if postgres { " FOR SHARE" } else { "" };
                    let current = c.query(
                        &format!(
                            "SELECT 1 FROM alert_rules
                             WHERE id = $1 AND enabled = 1 AND condition = $2 AND threshold = $3
                               AND source_id IS NOT DISTINCT FROM $4
                               AND tz IS NOT DISTINCT FROM $5{lock}"
                        ),
                        &params![rule.id, rule.condition, rule.threshold, rule.source_id, rule.tz],
                    )?;
                    if current.is_empty() {
                        return Ok(None);
                    }
                }
                let row = c
                    .query(
                        &format!(
                            "INSERT INTO alerts (feed_id, kind, message, created_at, rule_id, notify, channels, raised_by)
                             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING {columns}"
                        ),
                        &params![
                            feed,
                            kind,
                            message,
                            now,
                            rule.map(|r| r.id),
                            rule.map(|r| serde_json::to_string(&r.notify).unwrap_or_default()),
                            rule.map(|r| serde_json::to_string(&r.channels).unwrap_or_default()),
                            raised_by,
                        ],
                    )?
                    .first()
                    .map(Self::alert_row)
                    .context("INSERT returned no alert")?;
                Self::insert_webhook(c, row.id, &webhook(&row), now)?;
                Ok::<_, anyhow::Error>(Some(row))
            })();
            match result {
                Ok(row) => match c.batch("COMMIT") {
                    Ok(()) => Ok(row),
                    Err(e) => {
                        let _ = c.batch("ROLLBACK");
                        Err(e)
                    }
                },
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    /// The open alerts of `kind` without a rule, oldest first, as (id, source
    /// id, the instance that raised it when one is recorded).
    pub fn open_rule_less_alerts(&self, kind: &str) -> Result<Vec<(i64, String, Option<String>)>> {
        Ok(self
            .query(
                "SELECT id, feed_id, raised_by FROM alerts
                 WHERE kind = $1 AND rule_id IS NULL AND cleared_at IS NULL AND feed_id IS NOT NULL
                 ORDER BY id",
                &params![kind],
            )?
            .iter()
            .map(|r| (r.i64(0), r.string(1), r.opt_string(2)))
            .collect())
    }

    /// The open alerts of `kind` without a rule of source `feed`, oldest
    /// first, as (id, the instance that raised it when one is recorded).
    pub fn open_rule_less_alerts_of(
        &self,
        feed: &str,
        kind: &str,
    ) -> Result<Vec<(i64, Option<String>)>> {
        Ok(self
            .query(
                "SELECT id, raised_by FROM alerts
                 WHERE feed_id = $1 AND kind = $2 AND rule_id IS NULL AND cleared_at IS NULL
                 ORDER BY id",
                &params![feed, kind],
            )?
            .iter()
            .map(|r| (r.i64(0), r.opt_string(1)))
            .collect())
    }

    /// Whether source `feed` has an open alert of `kind` without a rule
    /// (its outage, its credential) raised since its current definition was
    /// born (a create through the API sets the birth again): one an earlier
    /// definition of its id left open does not stand for this one's.
    pub fn open_alert_since_birth(&self, feed: &str, kind: &str) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM alerts
                 WHERE feed_id = $1 AND kind = $2 AND rule_id IS NULL AND cleared_at IS NULL
                   AND created_at >= COALESCE((SELECT born_at FROM source_births WHERE feed_id = $1), 0)
                 LIMIT 1",
                &params![feed, kind],
            )?
            .is_some())
    }

    /// The open alerts of source `feed` that only its runner would clear,
    /// `delivery` (with a rule or without), `credential`, `spool`, and those of
    /// a rule that its passes weigh (`silence`, `missing`, `rejected_share`),
    /// raised at or before `before`: none while an instance other than `owner`
    /// holds the source's lease, read in the same statement.
    pub fn orphan_alerts(
        &self,
        feed: &str,
        before: i64,
        owner: &str,
    ) -> Result<Vec<(i64, String)>> {
        Ok(self
            .query(
                "SELECT id, kind FROM alerts
                 WHERE feed_id = $1 AND cleared_at IS NULL
                   AND (kind IN ('delivery', 'credential', 'spool')
                        OR (rule_id IS NOT NULL AND kind IN ('silence', 'missing', 'rejected_share')))
                   AND created_at <= $2
                   AND NOT EXISTS (SELECT 1 FROM source_leases l
                                   WHERE l.feed_id = $1 AND l.owner <> $3 AND l.until >= $4)
                 ORDER BY id",
                &params![feed, before, owner, now_ms()],
            )?
            .iter()
            .map(|r| (r.i64(0), r.string(1)))
            .collect())
    }

    /// The open alert (not cleared) of this kind for a source and rule, if any.
    pub fn open_alert(
        &self,
        feed: &str,
        kind: &str,
        rule_id: Option<i64>,
    ) -> Result<Option<(i64, i64)>> {
        Ok(self
            .query_one(
                "SELECT id, created_at FROM alerts
                 WHERE feed_id = $1 AND kind = $2 AND cleared_at IS NULL AND rule_id IS NOT DISTINCT FROM $3
                 ORDER BY id DESC LIMIT 1",
                &params![feed, kind, rule_id],
            )?
            .map(|r| (r.i64(0), r.i64(1))))
    }

    /// Clears an open alert and, in the same transaction, records the webhook
    /// event `webhook` builds from the cleared row. `None` when the alert was
    /// already cleared (by another instance, say): then nothing is written.
    pub fn clear_alert_with_webhook(
        &self,
        id: i64,
        reason: &str,
        now: i64,
        webhook: impl FnOnce(&AlertRow) -> NewWebhook,
    ) -> Result<Option<AlertRow>> {
        self.clear_alert_guarded(id, reason, now, None, webhook)
    }

    /// `clear_alert_with_webhook`, only while no instance but `owner` holds
    /// the lease of the alert's source, whose row stays locked to the commit:
    /// a deleted source's alert is not cleared once another instance runs it,
    /// and one that takes the source meanwhile starts with the alert cleared.
    /// The lease is left as it was.
    pub fn clear_orphan_with_webhook(
        &self,
        id: i64,
        owner: &str,
        reason: &str,
        now: i64,
        webhook: impl FnOnce(&AlertRow) -> NewWebhook,
    ) -> Result<Option<AlertRow>> {
        self.clear_alert_guarded(id, reason, now, Some(owner), webhook)
    }

    fn clear_alert_guarded(
        &self,
        id: i64,
        reason: &str,
        now: i64,
        owner: Option<&str>,
        webhook: impl FnOnce(&AlertRow) -> NewWebhook,
    ) -> Result<Option<AlertRow>> {
        let columns = self.alert_columns();
        self.with(|c| {
            c.batch("BEGIN")?;
            let result = (|| {
                if let Some(owner) = owner
                    && !Self::lock_free_lease(c, id, owner, now)?
                {
                    return Ok(None);
                }
                let cleared = c
                    .query(
                        &format!(
                            "UPDATE alerts SET cleared_at = $2, cleared_reason = $3
                             WHERE id = $1 AND cleared_at IS NULL RETURNING {columns}"
                        ),
                        &params![id, now, reason],
                    )?
                    .first()
                    .map(Self::alert_row);
                if let Some(owner) = owner {
                    // The row `lock_free_lease` made, if it made one: a lease
                    // never ends at 0.
                    c.execute(
                        "DELETE FROM source_leases
                         WHERE owner = $2 AND until = 0
                           AND feed_id = (SELECT feed_id FROM alerts WHERE id = $1)",
                        &params![id, owner],
                    )?;
                }
                let Some(row) = cleared else {
                    return Ok(None);
                };
                Self::insert_webhook(c, row.id, &webhook(&row), now)?;
                Ok::<_, anyhow::Error>(Some(row))
            })();
            match result {
                // Nothing cleared, nothing kept: the alert may be purged by now,
                // and the lease row made for it is no longer found by its source.
                Ok(None) => c.batch("ROLLBACK").map(|()| None),
                Ok(row) => match c.batch("COMMIT") {
                    Ok(()) => Ok(row),
                    Err(e) => {
                        let _ = c.batch("ROLLBACK");
                        Err(e)
                    }
                },
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    /// Locks the lease row of open alert `id`'s source to the end of the
    /// transaction, unless an instance other than `owner` holds the source:
    /// then, or with no such alert, `false`. A source with no row gets one that
    /// has lapsed (`until` 0), so that there is one to lock; the caller deletes
    /// it in the same transaction, and no one else ever sees it. An instance
    /// taking the source (`acquire_lease`) waits on the row. Taken before the
    /// alert's row; no transaction takes the two the other way round.
    fn lock_free_lease(c: &mut Conn, id: i64, owner: &str, now: i64) -> Result<bool> {
        let n = c.execute(
            "INSERT INTO source_leases (feed_id, owner, until)
             SELECT feed_id, CAST($2 AS TEXT), 0 FROM alerts
             WHERE id = $1 AND cleared_at IS NULL AND feed_id IS NOT NULL
             ON CONFLICT(feed_id) DO UPDATE SET until = source_leases.until
             WHERE source_leases.owner = excluded.owner OR source_leases.until < $3",
            &params![id, owner, now],
        )?;
        Ok(n > 0)
    }

    /// The open alerts a rule raised, oldest first: (id, source, kind).
    pub fn open_alerts_of_rule(&self, rule_id: i64) -> Result<Vec<(i64, Option<String>, String)>> {
        Ok(self
            .query(
                "SELECT id, feed_id, kind FROM alerts WHERE rule_id = $1 AND cleared_at IS NULL ORDER BY id",
                &params![rule_id],
            )?
            .iter()
            .map(|r| (r.i64(0), r.opt_string(1), r.string(2)))
            .collect())
    }

    /// The open alerts whose rule no longer watches them, oldest first, each
    /// with why: the rule was deleted, turned off, or changed to another
    /// condition or to a source that is not the alert's, alerts about no
    /// source included. A rule made after the alert is another rule given the
    /// deleted one's id (a SQLite store before ids came from `AUTOINCREMENT`),
    /// as retention reads it. A change of threshold alone cannot be told from
    /// here.
    pub fn unwatched_alerts(&self) -> Result<Vec<UnwatchedAlert>> {
        Ok(self
            .query(
                "SELECT a.id, a.feed_id, a.kind,
                    CASE WHEN r.id IS NULL OR r.created_at > a.created_at THEN 'deleted'
                         WHEN r.enabled = 0 THEN 'off' ELSE 'changed' END
             FROM alerts a LEFT JOIN alert_rules r ON r.id = a.rule_id
             WHERE a.cleared_at IS NULL AND a.rule_id IS NOT NULL
               AND (r.id IS NULL OR r.created_at > a.created_at OR r.enabled = 0
                    OR (r.source_id IS NOT NULL AND (a.feed_id IS NULL OR r.source_id <> a.feed_id))
                    OR a.kind <> CASE r.condition WHEN 'unreachable' THEN 'delivery'
                                                  WHEN 'missing_by' THEN 'missing'
                                                  ELSE r.condition END)
             ORDER BY a.id",
                &[],
            )?
            .iter()
            .map(|r| UnwatchedAlert {
                id: r.i64(0),
                feed: r.opt_string(1),
                kind: r.string(2),
                why: match r.string(3).as_str() {
                    "deleted" => RuleGone::Deleted,
                    "off" => RuleGone::TurnedOff,
                    _ => RuleGone::Changed,
                },
            })
            .collect())
    }

    /// The open alerts of a kind for a source, with a rule or without, oldest first.
    pub fn open_alert_ids(&self, feed: &str, kind: &str) -> Result<Vec<i64>> {
        Ok(self
            .query(
                "SELECT id FROM alerts WHERE feed_id = $1 AND kind = $2 AND cleared_at IS NULL ORDER BY id",
                &params![feed, kind],
            )?
            .iter()
            .map(|r| r.i64(0))
            .collect())
    }

    /// Closes what versions before recovery cleared the `delivery` alert left
    /// open, once per store: every `delivery_recovered` alert (a notice, never
    /// a condition), and every rule-less `delivery` alert shown to be over, by
    /// a later `delivery_recovered` of its source or by a record of the source
    /// delivered after it. A rule-less `delivery` alert with neither may be an
    /// outage still going on: it stays, for the next successful delivery to
    /// clear. Later starts change nothing, so an outage alert this version
    /// raised is cleared only by its recovery. Only the store changes. Returns
    /// how many alerts were closed.
    pub fn close_legacy_recoveries(&self) -> Result<u64> {
        let now = now_ms();
        self.transaction(|tx| {
            let first = tx.execute(
                "INSERT INTO store_meta (key, value) VALUES ('delivery_alerts_reconciled', $1)
                 ON CONFLICT (key) DO NOTHING",
                &params![now.to_string()],
            )?;
            if first == 0 {
                return Ok(0);
            }
            let over = tx.execute(
                "UPDATE alerts SET cleared_at = $1, cleared_reason = $2
                 WHERE kind = 'delivery' AND rule_id IS NULL AND cleared_at IS NULL AND feed_id IS NOT NULL
                   AND (EXISTS (SELECT 1 FROM alerts later WHERE later.feed_id = alerts.feed_id
                                AND later.kind = 'delivery_recovered' AND later.id > alerts.id)
                        OR EXISTS (SELECT 1 FROM records r WHERE r.feed_id = alerts.feed_id
                                   AND r.status = 'sent' AND r.updated_at > alerts.created_at))",
                &params![
                    now,
                    "delivery to HFS recovered (recorded before recovery cleared this alert)"
                ],
            )?;
            let notices = tx.execute(
                "UPDATE alerts SET cleared_at = $1, cleared_reason = $2
                 WHERE kind = 'delivery_recovered' AND cleared_at IS NULL",
                &params![
                    now,
                    "a recovery notice; recovery now clears the delivery alert instead"
                ],
            )?;
            Ok(over + notices)
        })
    }

    // ---- alert webhook deliveries --------------------------------------------

    /// Ends the rows whose last allowed attempt was claimed and never recorded
    /// (the process died during it): `failed`, never sent again. Returns how many.
    pub fn webhook_expire_exhausted(&self, now: i64, max_attempts: u32) -> Result<u64> {
        self.execute(
            "UPDATE alert_webhooks SET state = 'failed', last_error = $1, last_status = NULL
             WHERE state = 'pending' AND attempts >= $2 AND next_attempt_at <= $3",
            &params![
                "no outcome recorded for the last attempt",
                max_attempts,
                now
            ],
        )
    }

    /// The events for `destination` that may be attempted now, oldest first.
    pub fn webhook_due(
        &self,
        destination: &str,
        now: i64,
        max_attempts: u32,
        limit: usize,
    ) -> Result<Vec<String>> {
        Ok(self
            .query(
                &format!(
                    "SELECT event_id FROM alert_webhooks
                     WHERE state = 'pending' AND destination = $1 AND next_attempt_at <= $2
                       AND attempts < $3 AND {WEBHOOK_UNBLOCKED}
                     ORDER BY id LIMIT $4"
                ),
                &params![destination, now, max_attempts, limit],
            )?
            .iter()
            .map(|r| r.string(0))
            .collect())
    }

    /// When the next event for `destination` falls due (or a claim on one runs
    /// out), counting only events the ordering rule does not hold back.
    pub fn webhook_next_due(&self, destination: &str) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                &format!(
                    "SELECT MIN(next_attempt_at) FROM alert_webhooks
                     WHERE state = 'pending' AND destination = $1 AND {WEBHOOK_UNBLOCKED}"
                ),
                &params![destination],
            )?
            .and_then(|r| r.opt_i64(0)))
    }

    /// Claims the next attempt of an event until `lease_until`: one statement,
    /// so of several instances on the store only one gets it. `None` when the
    /// event is not due (any more), is held back, or belongs to another
    /// destination.
    pub fn webhook_claim(
        &self,
        event_id: &str,
        destination: &str,
        now: i64,
        lease_until: i64,
        max_attempts: u32,
    ) -> Result<Option<WebhookClaim>> {
        Ok(self
            .query_one(
                &format!(
                    "UPDATE alert_webhooks SET attempts = attempts + 1, next_attempt_at = $3, last_status = NULL
                     WHERE event_id = $1 AND destination = $2 AND state = 'pending'
                       AND next_attempt_at <= $4 AND attempts < $5 AND {WEBHOOK_UNBLOCKED}
                     RETURNING event_id, alert_id, event, attempts, payload"
                ),
                &params![event_id, destination, lease_until, now, max_attempts],
            )?
            .map(|r| WebhookClaim {
                event_id: r.string(0),
                alert_id: r.i64(1),
                event: r.string(2),
                attempt: r.i64(3) as u32,
                payload: r.string(4),
            }))
    }

    /// Records that a claimed attempt was delivered. `false` when the claim is
    /// no longer this attempt's (it ran out and was taken again, or the alert
    /// was removed): nothing changes.
    pub fn webhook_delivered(
        &self,
        event_id: &str,
        attempt: u32,
        status: u16,
        now: i64,
    ) -> Result<bool> {
        Ok(self.execute(
            "UPDATE alert_webhooks SET state = 'delivered', delivered_at = $3, last_status = $4
             WHERE event_id = $1 AND state = 'pending' AND attempts = $2",
            &params![event_id, attempt, now, status as i64],
        )? > 0)
    }

    /// Records a failed claimed attempt, with the receiver's HTTP status when
    /// it answered: due again at `retry_at`, or `failed` for good when there is
    /// none. Fenced like `webhook_delivered`.
    pub fn webhook_attempt_failed(
        &self,
        event_id: &str,
        attempt: u32,
        error: &str,
        status: Option<u16>,
        retry_at: Option<i64>,
    ) -> Result<bool> {
        let status = status.map(i64::from);
        let n = match retry_at {
            Some(at) => self.execute(
                "UPDATE alert_webhooks SET last_error = $3, last_status = $4, next_attempt_at = $5
                 WHERE event_id = $1 AND state = 'pending' AND attempts = $2",
                &params![event_id, attempt, error, status, at],
            )?,
            None => self.execute(
                "UPDATE alert_webhooks SET state = 'failed', last_error = $3, last_status = $4
                 WHERE event_id = $1 AND state = 'pending' AND attempts = $2",
                &params![event_id, attempt, error, status],
            )?,
        };
        Ok(n > 0)
    }

    /// Alerts raised so far, by source and kind, the purged ones included, so
    /// the totals never go down: (source or "", kind, count).
    pub fn alert_totals(&self) -> Result<Vec<(String, String, i64)>> {
        Ok(self
            .query(
                "SELECT source, kind, CAST(SUM(n) AS BIGINT) FROM (
                   SELECT COALESCE(feed_id, '') AS source, kind, COUNT(*) AS n FROM alerts GROUP BY feed_id, kind
                   UNION ALL
                   SELECT feed_id AS source, kind, n FROM alert_counts_purged
                 ) t GROUP BY source, kind ORDER BY source, kind",
                &[],
            )?
            .iter()
            .map(|r| (r.string(0), r.string(1), r.i64(2)))
            .collect())
    }

    // ---- history: events and their retention --------------------------------

    /// Whether a submission is still open under `claim`.
    pub fn submission_open_at(&self, token: &str, claim: Claim) -> Result<bool> {
        Ok(self
            .query_one(
                "SELECT 1 FROM submissions WHERE token = $1 AND status IN ('kickoff', 'running') AND epoch = $2 AND attempts = $3",
                &params![token, claim.epoch, claim.attempts],
            )?
            .is_some())
    }

    /// When the event log began on this store, in epoch milliseconds.
    pub fn events_since(&self) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                "SELECT value FROM store_meta WHERE key = 'events_since'",
                &[],
            )?
            .and_then(|r| r.string(0).parse().ok()))
    }

    /// Distinct records of a source with a `record.rejected` event stored in
    /// `[from, to)`: those rejected for any reason but `filtered`, and those
    /// filtered out. A record rejected twice counts once.
    pub fn rejected_records(&self, source: &str, from: i64, to: i64) -> Result<(i64, i64)> {
        Ok(self
            .query_one(
                "SELECT COUNT(DISTINCT CASE WHEN COALESCE(error_kind, '') <> 'filtered' THEN record_id END),
                        COUNT(DISTINCT CASE WHEN error_kind = 'filtered' THEN record_id END)
                 FROM events
                 WHERE source_id = $1 AND kind = 'record.rejected' AND at >= $2 AND at < $3",
                &params![source, from, to],
            )?
            .map_or((0, 0), |r| (r.i64(0), r.i64(1))))
    }

    /// A page of events, oldest first by id: see `docs/api.md` (Events). The
    /// newest id is read first and nothing past it is listed, so a page never
    /// skips an event that commits later with a lower id.
    pub fn list_events(&self, q: &EventQuery) -> Result<EventPage> {
        let mark = self
            .query_one("SELECT MAX(id) FROM events", &[])?
            .and_then(|r| r.opt_i64(0));
        let Some(mark) = mark else {
            return Ok(EventPage {
                events: vec![],
                next: q.cursor,
                has_more: false,
            });
        };
        let forward = |next: i64| Some(q.cursor.map_or(next, |c| c.max(next)));
        // From the cursor; without one, from where `since` starts, or from
        // the start of the log. A cursor is never moved by `since`: an event
        // stored after it is listed, whatever the clock of its instance.
        let start = match (q.cursor, q.since) {
            (Some(cursor), _) => cursor,
            (None, Some(since)) => match self.since_start(since)? {
                Some(start) => start,
                // Nothing stored at or after `since`.
                None => {
                    return Ok(EventPage {
                        events: vec![],
                        next: Some(mark),
                        has_more: false,
                    });
                }
            },
            (None, None) => 0,
        };
        // Filters that no index serves in id order (`since`, a source and a
        // kind together, or several kinds) read at most `span` events past
        // the start, whatever they keep; a gap left by the purge costs
        // nothing. Otherwise the page's own `LIMIT` bounds the read: without a
        // filter every event read is listed; a source alone, or one kind, is
        // read through `events_source` or `events_kind`.
        let kinds = exact_kinds(&q.kinds);
        let spanned =
            q.since.is_some() || kinds.len() > 1 || (q.source.is_some() && !kinds.is_empty());
        let span = q.scan.unwrap_or(EVENT_SCAN_SPAN).max(1);
        let end = if spanned {
            self.query_one(
                "SELECT MAX(id) FROM (SELECT id FROM events WHERE id > $1 AND id <= $2 ORDER BY id LIMIT $3) span",
                &params![start, mark, span as i64],
            )?
            .and_then(|r| r.opt_i64(0))
        } else {
            (start < mark).then_some(mark)
        };
        let Some(end) = end else {
            // Nothing past the start (an empty log after a purge, a cursor
            // at or past the newest id).
            return Ok(EventPage {
                events: vec![],
                next: forward(mark),
                has_more: false,
            });
        };
        let (sql, values) = self.event_page_sql(q, start, end);
        let mut events: Vec<Value> = self
            .query(&sql, &values)?
            .iter()
            .map(|r| {
                let mut e = r.object();
                if let Some(Value::String(text)) = e.get("detail") {
                    e["detail"] = serde_json::from_str(text).unwrap_or(Value::Null);
                }
                e
            })
            .collect();
        let full = events.len() > q.limit;
        events.truncate(q.limit);
        // A full page goes on after its last event; one that stopped at the
        // end of its span, before the newest id, goes on from there, even
        // with nothing listed; otherwise the log was read to the newest id.
        let (next, has_more) = match events.last() {
            Some(last) if full => (last["id"].as_i64(), true),
            _ if end < mark => (forward(end), true),
            _ => (forward(mark), false),
        };
        Ok(EventPage {
            events,
            next,
            has_more,
        })
    }

    /// Where a read of the events at or after `since` starts without a cursor:
    /// just before the lowest id among the events from `since` to the first
    /// of them plus `EVENT_CLOCK_MARGIN_MS`, read through `events_at`. An
    /// event stored after another carries an `at` at most the margin behind
    /// it, so no event at or after `since` has a lower id. `None` when no
    /// event is at or after `since`.
    fn since_start(&self, since: i64) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                &self.since_start_sql(),
                &params![since, EVENT_CLOCK_MARGIN_MS],
            )?
            .and_then(|r| r.opt_i64(0)))
    }

    /// The statement of `since_start`. The window is read through `events_at`
    /// on both stores: `id + 0` keeps either planner from finding the lowest
    /// id by walking the primary key from the start of the log until an
    /// event of the window, and SQLite is told the index.
    fn since_start_sql(&self) -> String {
        let index = if self.is_postgres() {
            ""
        } else {
            " INDEXED BY events_at"
        };
        format!(
            "SELECT MIN(id + 0) - 1 FROM events{index}
             WHERE at >= $1 AND at <= (SELECT MIN(at) FROM events WHERE at >= $1) + $2"
        )
    }

    /// The statement of a page of events in `(start, end]` with `q`'s filters,
    /// and its parameters.
    fn event_page_sql(&self, q: &EventQuery, start: i64, end: i64) -> (String, Vec<Param>) {
        let kinds = exact_kinds(&q.kinds);
        let mut values = params![start, end].to_vec();
        // A source alone, or one kind, is read through its index in id order,
        // however its events lie in the log: SQLite is told the index (its
        // statistics weigh an average source or kind), and PostgreSQL gets
        // the range as a row value over the index's columns, which the
        // primary key cannot serve (with an equality on the first column it
        // would walk the primary key towards events far from the start).
        let served = match (q.source.as_deref(), kinds.as_slice()) {
            (Some(source), []) => Some(("source_id", "events_source", source)),
            (None, [kind]) => Some(("kind", "events_kind", *kind)),
            _ => None,
        };
        let (index, range, order) = match served {
            Some((column, index, value)) => {
                values.push(Param::Text(value.to_string()));
                let v = values.len();
                if self.is_postgres() {
                    (
                        String::new(),
                        format!("({column}, id) > (${v}, $1) AND ({column}, id) <= (${v}, $2)"),
                        format!("{column}, id"),
                    )
                } else {
                    (
                        format!(" INDEXED BY {index}"),
                        format!("id > $1 AND id <= $2 AND {column} = ${v}"),
                        "id".to_string(),
                    )
                }
            }
            None => (
                String::new(),
                "id > $1 AND id <= $2".to_string(),
                "id".to_string(),
            ),
        };
        let mut sql = format!(
            "SELECT id, {} AS at, source_id, kind, load_id, record_id, attempt, error_kind, reason, detail
             FROM events{index} WHERE {range}",
            self.iso("at"),
        );
        if served.is_none() {
            if let Some(source) = &q.source {
                values.push(Param::Text(source.clone()));
                sql.push_str(&format!(" AND source_id = ${}", values.len()));
            }
            if !kinds.is_empty() {
                let mut marks = Vec::with_capacity(kinds.len());
                for kind in &kinds {
                    values.push(Param::Text(kind.to_string()));
                    marks.push(format!("${}", values.len()));
                }
                sql.push_str(&format!(" AND kind IN ({})", marks.join(", ")));
            }
        }
        if let Some(since) = q.since {
            values.push(Param::Int(since));
            sql.push_str(&format!(" AND at >= ${}", values.len()));
        }
        values.push(Param::Int(q.limit as i64 + 1));
        sql.push_str(&format!(" ORDER BY {order} LIMIT ${}", values.len()));
        (sql, values)
    }

    /// Removes up to `limit` events older than `cutoff_ms` in one transaction.
    /// Returns how many went.
    /// Whatever the instance's retention, the store records the latest cutoff
    /// any purge removed events under (`events_purged_before`), so a reader on
    /// a store shared with an instance of shorter retention knows the log no
    /// longer covers what came before it.
    pub fn purge_events(&self, cutoff_ms: i64, limit: usize) -> Result<usize> {
        self.transaction(|tx| {
            let gone = tx
                .query(
                    "DELETE FROM events WHERE id IN (SELECT id FROM events WHERE at < $1 ORDER BY id LIMIT $2)
                     RETURNING id",
                    &params![cutoff_ms, limit],
                )?
                .len();
            if gone > 0 {
                tx.execute(
                    "INSERT INTO store_meta (key, value) VALUES ('events_purged_before', $1)
                     ON CONFLICT (key) DO UPDATE SET value = CASE
                       WHEN CAST(excluded.value AS BIGINT) > CAST(store_meta.value AS BIGINT)
                       THEN excluded.value ELSE store_meta.value END",
                    &params![cutoff_ms.to_string()],
                )?;
            }
            Ok(gone)
        })
    }

    /// The latest cutoff a purge removed events under, by any instance of this
    /// version on the store: the log holds nothing stored before it.
    pub fn events_purged_before(&self) -> Result<Option<i64>> {
        Ok(self
            .query_one(
                "SELECT value FROM store_meta WHERE key = 'events_purged_before'",
                &[],
            )?
            .and_then(|r| r.string(0).parse().ok()))
    }

    /// Removes up to `limit` alerts older than `cutoff_ms` (since they cleared, or
    /// since they were raised while open) in one transaction, and adds what went
    /// to the purged tallies `/metrics` counts. Kept at any age: open alerts of a
    /// rule that exists, is enabled and is older than the alert (a SQLite rule id
    /// may be given again after a rule is deleted), open `credential` and `spool` alerts, open
    /// `definition` alerts an instance raised (one an earlier version raised
    /// names none, and no start clears it), and the alert with the highest id,
    /// so no alert id is ever given again. Returns how many went.
    pub fn purge_alerts(&self, cutoff_ms: i64, limit: usize) -> Result<usize> {
        self.transaction(|tx| {
            // The predicate is checked again on the row deleted: on PostgreSQL an
            // alert cleared meanwhile is read again once its lock is free.
            let eligible = |a: &str| {
                format!(
                    "COALESCE({a}.cleared_at, {a}.created_at) < $1
                     AND {a}.id < (SELECT MAX(id) FROM alerts)
                     AND NOT ({a}.cleared_at IS NULL AND (
                           {a}.kind IN ('credential', 'spool')
                           OR ({a}.kind = 'definition' AND {a}.raised_by IS NOT NULL)
                           OR ({a}.kind = 'delivery' AND {a}.rule_id IS NULL)
                           OR EXISTS (SELECT 1 FROM alert_rules r
                                      WHERE r.id = {a}.rule_id AND r.enabled = 1
                                        AND r.created_at <= {a}.created_at)))"
                )
            };
            let gone = tx.query(
                &format!(
                    "DELETE FROM alerts WHERE id IN (
                       SELECT a.id FROM alerts a WHERE {} ORDER BY a.id LIMIT $2)
                     AND {}
                     RETURNING feed_id, kind",
                    eligible("a"),
                    eligible("alerts")
                ),
                &params![cutoff_ms, limit],
            )?;
            let mut tallies: std::collections::BTreeMap<(String, String), i64> = Default::default();
            for r in &gone {
                *tallies.entry((r.string(0), r.string(1))).or_default() += 1;
            }
            for ((feed, kind), n) in tallies {
                tx.execute(
                    "INSERT INTO alert_counts_purged (feed_id, kind, n) VALUES ($1, $2, $3)
                     ON CONFLICT(feed_id, kind) DO UPDATE SET n = alert_counts_purged.n + excluded.n",
                    &params![feed, kind, n],
                )?;
            }
            Ok(gone.len())
        })
    }

    // ---- checks ------------------------------------------------------------

    /// Records a check of a source, pending, with its baseline: the source's
    /// newest load when it was asked for.
    pub fn insert_check(&self, feed: &str) -> Result<i64> {
        // One statement: no load can be recorded between the baseline and the check.
        self.insert_returning_id(
            "INSERT INTO checks (feed_id, status, requested_at, after_file)
             VALUES ($1, 'pending', $2, (SELECT COALESCE(MAX(id), 0) FROM files WHERE feed_id = $1))",
            &params![feed, now_ms()],
        )
    }

    /// The source's checks waiting for an answer, as they are now: what the scan
    /// about to start answers. Checks recorded after this wait for the next one.
    pub fn pending_checks(&self, feed: &str) -> Result<Vec<i64>> {
        Ok(self
            .query(
                "SELECT id FROM checks WHERE feed_id = $1 AND status = 'pending' ORDER BY id",
                &params![feed],
            )?
            .iter()
            .map(|r| r.i64(0))
            .collect())
    }

    /// Answers the checks of `snapshot` still pending: `failed` with the
    /// failure's fixed reason, or else `found` or `nothing_new` by the loads the
    /// source recorded after each check's baseline, up to now. A check another
    /// pass answered first keeps that answer.
    pub fn answer_checks(
        &self,
        feed: &str,
        snapshot: &[i64],
        failure: Option<CheckFailure>,
    ) -> Result<()> {
        if snapshot.is_empty() {
            return Ok(());
        }
        // The loads up to `upto`, a manifest load only when listed before
        // `now`, the answer's cutoff: one listed later (its kick-off was still
        // being sent) is never the check's, here or in its pages (`check`), which use the same strict
        // predicate. The cutoff is taken under the source's manifest lock,
        // which a listing takes too, so a listing commits wholly before or
        // after it.
        const COUNT: &str = "(SELECT COUNT(*) FROM files WHERE files.feed_id = checks.feed_id
                               AND files.id > checks.after_file AND files.id <= $3 AND files.listed = 1
                               AND (files.listed_at IS NULL OR files.listed_at < $4))";
        let status = match failure {
            Some(_) => "'failed'".to_string(),
            None => format!("CASE WHEN {COUNT} > 0 THEN 'found' ELSE 'nothing_new' END"),
        };
        let sql = format!(
            "UPDATE checks SET status = {status}, file_count = {COUNT}, upto_file = $3, cutoff_at = $4,
               finished_at = CASE WHEN requested_at > $4 THEN requested_at ELSE $4 END,
               reason = $5
             WHERE id = $1 AND feed_id = $2 AND status = 'pending'"
        );
        self.transaction(|tx| {
            manifest::admission_lock(tx, feed)?;
            let upto = tx
                .query_one(
                    "SELECT MAX(id) FROM files WHERE feed_id = $1",
                    &params![feed],
                )?
                .and_then(|r| r.opt_i64(0))
                .unwrap_or(0);
            let now = now_ms();
            for &id in snapshot {
                tx.execute(
                    &sql,
                    &params![id, feed, upto, now, failure.map(CheckFailure::reason)],
                )?;
            }
            Ok(())
        })
    }

    /// What a delete of the source on instance `owner` leaves in the store, both
    /// or neither, and nothing while another instance holds the source:
    /// - every pending check fails, with the loads since each was asked for:
    ///   another holder may still answer them;
    /// - the lease `owner` has, if any, names it in `deleted_by` too. Its runner
    ///   may renew that lease until it has ended (it takes no other:
    ///   `RunnerControl::stop_recorded`); only this tells the other instances
    ///   that nothing new will be run under it.
    pub fn delete_source(&self, feed: &str, owner: &str) -> Result<()> {
        self.transaction(|tx| {
            let now = now_ms();
            tx.execute(
                "UPDATE source_leases SET deleted_by = $2 WHERE feed_id = $1 AND owner = $2",
                &params![feed, owner],
            )?;
            tx.execute(
                "UPDATE checks SET status = 'failed',
                   file_count = (SELECT COUNT(*) FROM files
                                 WHERE files.feed_id = checks.feed_id AND files.id > checks.after_file AND files.listed = 1
                                   AND (files.listed_at IS NULL OR files.listed_at < $4)),
                   upto_file = (SELECT COALESCE(MAX(id), 0) FROM files WHERE feed_id = $1), cutoff_at = $4,
                   finished_at = CASE WHEN requested_at > $4 THEN requested_at ELSE $4 END,
                   reason = $2
                 WHERE feed_id = $1 AND status = 'pending'
                   AND NOT EXISTS (SELECT 1 FROM source_leases
                                   WHERE feed_id = $1 AND owner <> $3 AND until >= $4)",
                &params![feed, CheckFailure::Deleted.reason(), owner, now],
            )?;
            Ok(())
        })
    }

    /// One check, with up to `limit` of its loads after load `after` (each with
    /// its current status), or `None` when there is no such check.
    pub fn check(&self, id: i64, after: i64, limit: i64) -> Result<Option<Value>> {
        let Some(mut check) = self
            .query_json(
                &format!(
                    "SELECT id AS check_id, feed_id AS source, status, {} AS requested_at, {} AS finished_at,
                            file_count, reason, after_file, upto_file, cutoff_at
                     FROM checks WHERE id = $1",
                    self.iso("requested_at"),
                    self.iso("finished_at")
                ),
                params![id],
            )?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let from = check["after_file"].as_i64().unwrap_or(0).max(after);
        let files = match check["upto_file"].as_i64() {
            Some(upto) => self.query_json(
                "SELECT id, name, status, duplicate_of FROM files
                 WHERE feed_id = $1 AND id > $2 AND id <= $3 AND listed = 1
                   AND (CAST($5 AS BIGINT) IS NULL OR listed_at IS NULL OR listed_at < CAST($5 AS BIGINT))
                 ORDER BY id LIMIT $4",
                params![
                    check["source"].as_str().unwrap_or(""),
                    from,
                    upto,
                    limit + 1,
                    check["cutoff_at"].as_i64()
                ],
            )?,
            None => Vec::new(),
        };
        let more = files.len() as i64 > limit;
        let files: Vec<Value> = files.into_iter().take(limit as usize).collect();
        let next = if more {
            files.last().and_then(|f| f["id"].as_i64())
        } else {
            None
        };
        let object = check.as_object_mut().expect("a row is an object");
        object.remove("after_file");
        object.remove("upto_file");
        object.remove("cutoff_at");
        if object["file_count"].is_null() {
            object.insert("file_count".into(), json!(0));
        }
        object.insert("files".into(), Value::Array(files));
        object.insert("next_after".into(), json!(next));
        Ok(Some(check))
    }

    /// Removes up to `limit` checks asked for before `cutoff_ms`, answered or
    /// not, in one transaction; returns how many went. Their ids are never
    /// given again (`AUTOINCREMENT`, a sequence on PostgreSQL).
    pub fn purge_checks(&self, cutoff_ms: i64, limit: usize) -> Result<usize> {
        self.transaction(|tx| {
            // Locked as they are chosen: on PostgreSQL a purge running at the
            // same time waits, then chooses the next rows instead of counting
            // none and stopping early.
            Ok(tx
                .query(
                    &format!(
                        "DELETE FROM checks WHERE id IN (SELECT id FROM checks WHERE requested_at < $1 ORDER BY id LIMIT $2{})
                         RETURNING id",
                        tx.for_update()
                    ),
                    &params![cutoff_ms, limit],
                )?
                .len())
        })
    }

    // ---- alert rules -------------------------------------------------------

    const RULE_SELECT: &'static str = "SELECT id, source_id, condition, threshold, notify, channels, enabled, created_by, created_at, tz FROM alert_rules";

    fn rule_from(r: &Row) -> Rule {
        Rule {
            id: r.i64(0),
            source_id: r.opt_string(1),
            condition: r.string(2),
            threshold: r.string(3),
            notify: r
                .json(4)
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default(),
            channels: r
                .json(5)
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default(),
            enabled: r.i64(6) != 0,
            created_by: r.opt_string(7),
            created_at: r.opt_i64(8).and_then(iso_ms),
            tz: r.opt_string(9),
        }
    }

    fn rule_rows(&self, sql: &str, p: &[Param]) -> Result<Vec<Rule>> {
        Ok(self.query(sql, p)?.iter().map(Self::rule_from).collect())
    }

    /// Replaces a rule and, in the same transaction, clears its open alerts
    /// with the reason `ends` gives from the rule as it was (`None`: they stay),
    /// each with the webhook event `webhook` builds from the cleared row. `None`
    /// when there is no such rule. The rule's row is locked first, so an alert
    /// being raised under it (`insert_alert_with_webhook`) is either committed
    /// before, and cleared here, or checked against the rule as replaced.
    pub fn update_rule_ending_alerts(
        &self,
        id: i64,
        rule: &Rule,
        now: i64,
        ends: impl FnOnce(&Rule) -> Option<&'static str>,
        webhook: impl FnMut(&AlertRow) -> NewWebhook,
    ) -> Result<Option<Vec<AlertRow>>> {
        let columns = self.alert_columns();
        self.transaction(|tx| {
            let lock = tx.for_update();
            let Some(before) = tx
                .query_one(
                    &format!("{} WHERE id = $1{lock}", Self::RULE_SELECT),
                    &params![id],
                )?
                .map(|r| Self::rule_from(&r))
            else {
                return Ok(None);
            };
            tx.execute(
                "UPDATE alert_rules SET source_id = $2, condition = $3, threshold = $4, notify = $5, channels = $6, enabled = $7, tz = $8
                 WHERE id = $1",
                &params![
                    id,
                    rule.source_id,
                    rule.condition,
                    rule.threshold,
                    serde_json::to_string(&rule.notify).unwrap_or_default(),
                    serde_json::to_string(&rule.channels).unwrap_or_default(),
                    rule.enabled,
                    rule.tz
                ],
            )?;
            match ends(&before) {
                Some(reason) => Self::clear_rule_alerts(tx, &columns, id, reason, now, webhook).map(Some),
                None => Ok(Some(vec![])),
            }
        })
    }

    /// Deletes a rule and, in the same transaction, clears its open alerts
    /// with `reason`, as `update_rule_ending_alerts` does. `None` when there is
    /// no such rule.
    pub fn delete_rule_ending_alerts(
        &self,
        id: i64,
        reason: &str,
        now: i64,
        webhook: impl FnMut(&AlertRow) -> NewWebhook,
    ) -> Result<Option<Vec<AlertRow>>> {
        let columns = self.alert_columns();
        self.transaction(|tx| {
            if tx.execute("DELETE FROM alert_rules WHERE id = $1", &params![id])? == 0 {
                return Ok(None);
            }
            Self::clear_rule_alerts(tx, &columns, id, reason, now, webhook).map(Some)
        })
    }

    fn clear_rule_alerts(
        tx: &mut Tx,
        columns: &str,
        rule_id: i64,
        reason: &str,
        now: i64,
        mut webhook: impl FnMut(&AlertRow) -> NewWebhook,
    ) -> Result<Vec<AlertRow>> {
        let cleared: Vec<AlertRow> = tx
            .query(
                &format!(
                    "UPDATE alerts SET cleared_at = $2, cleared_reason = $3
                     WHERE rule_id = $1 AND cleared_at IS NULL RETURNING {columns}"
                ),
                &params![rule_id, now, reason],
            )?
            .iter()
            .map(Self::alert_row)
            .collect();
        for row in &cleared {
            Self::insert_webhook(tx.conn, row.id, &webhook(row), now)?;
        }
        Ok(cleared)
    }

    pub fn rules(&self) -> Result<Vec<Rule>> {
        self.rule_rows(&format!("{} ORDER BY id", Self::RULE_SELECT), &[])
    }

    pub fn rule(&self, id: i64) -> Result<Option<Rule>> {
        Ok(self
            .rule_rows(
                &format!("{} WHERE id = $1", Self::RULE_SELECT),
                &params![id],
            )?
            .into_iter()
            .next())
    }

    /// The enabled rules that watch a source: its own and the ones for every source.
    pub fn rules_for(&self, feed: &str) -> Result<Vec<Rule>> {
        self.rule_rows(
            &format!(
                "{} WHERE enabled = 1 AND (source_id IS NULL OR source_id = $1) ORDER BY id",
                Self::RULE_SELECT
            ),
            &params![feed],
        )
    }

    pub fn insert_rule(&self, rule: &Rule) -> Result<i64> {
        self.with(|c| Self::insert_rule_in(c, rule))
    }

    fn insert_rule_in(c: &mut Conn, rule: &Rule) -> Result<i64> {
        c.query(
            "INSERT INTO alert_rules (source_id, condition, threshold, notify, channels, enabled, created_by, created_at, tz)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
            &params![
                rule.source_id,
                rule.condition,
                rule.threshold,
                serde_json::to_string(&rule.notify).unwrap_or_default(),
                serde_json::to_string(&rule.channels).unwrap_or_default(),
                rule.enabled,
                rule.created_by,
                now_ms(),
                rule.tz
            ],
        )?
        .first()
        .map(|r| r.i64(0))
        .context("INSERT returned no id")
    }

    pub fn update_rule(&self, id: i64, rule: &Rule) -> Result<bool> {
        let n = self.execute(
            "UPDATE alert_rules SET source_id = $2, condition = $3, threshold = $4, notify = $5, channels = $6, enabled = $7, tz = $8
             WHERE id = $1",
            &params![
                id,
                rule.source_id,
                rule.condition,
                rule.threshold,
                serde_json::to_string(&rule.notify).unwrap_or_default(),
                serde_json::to_string(&rule.channels).unwrap_or_default(),
                rule.enabled,
                rule.tz
            ],
        )?;
        Ok(n > 0)
    }

    pub fn delete_rule(&self, id: i64) -> Result<bool> {
        Ok(self.execute("DELETE FROM alert_rules WHERE id = $1", &params![id])? > 0)
    }

    /// Records the birth of source `rule.source_id` and gives it `rule`, its
    /// default rule, when this is its first appearance in the store: returns the
    /// rule's id when one was added. An id the store has seen before gets
    /// nothing, whatever its rules are now. An id it has no birth of but holds
    /// something of (a rule, an alert, a file, a pause, a cursor, a check, an
    /// event, a count of purged alerts) is a source from before births were recorded: it is marked born and gets nothing.
    /// `force` (a create through the API) gives the rule whatever the store
    /// remembers, unless the source already has a rule of that condition. One
    /// transaction, read committed on PostgreSQL: on a failure nothing is
    /// recorded. Two instances giving the same source at once add one rule: the
    /// second waits on the first's birth row, then sees what it committed.
    pub fn give_default_rule(&self, rule: &Rule, force: bool) -> Result<Option<i64>> {
        let feed = rule
            .source_id
            .as_deref()
            .context("a default rule names its source")?;
        self.birth(feed, Some(rule), force)
    }

    /// Records the birth of a source that is born without a rule (a
    /// `manifest` source), as `give_default_rule` does, and adds nothing else.
    pub fn record_birth(&self, feed: &str, force: bool) -> Result<()> {
        self.birth(feed, None, force).map(drop)
    }

    /// `give_default_rule`, with no rule to give when `rule` is `None`.
    fn birth(&self, feed: &str, rule: Option<&Rule>, force: bool) -> Result<Option<i64>> {
        // A start of a source the store has seen is the common case: answered
        // by a read, with no write transaction, so a start does not wait for
        // the write lock of a SQLite file another instance holds. Births are
        // never removed, so a row read here stays.
        if !force
            && self
                .query_one(
                    "SELECT 1 FROM source_births WHERE feed_id = $1",
                    &params![feed],
                )?
                .is_some()
        {
            return Ok(None);
        }
        self.with(|c| {
            c.batch(match c {
                Conn::Postgres(_) => "BEGIN ISOLATION LEVEL READ COMMITTED",
                Conn::Sqlite(_) => "BEGIN",
            })?;
            let result = (|| {
                let conflict = if force {
                    "DO UPDATE SET born_at = excluded.born_at"
                } else {
                    "DO NOTHING"
                };
                let born = c.execute(
                    &format!(
                        "INSERT INTO source_births (feed_id, born_at) VALUES ($1, $2)
                         ON CONFLICT (feed_id) {conflict}"
                    ),
                    &params![feed, now_ms()],
                )? == 1;
                pause_point!(self, "birth:after-insert");
                let Some(rule) = rule else {
                    return Ok(None);
                };
                let new = if force {
                    c.query(
                        "SELECT 1 FROM alert_rules WHERE source_id = $1 AND condition = $2 LIMIT 1",
                        &params![feed, rule.condition],
                    )?
                    .is_empty()
                } else {
                    born && c
                        .query(
                            "SELECT 1 FROM alert_rules WHERE source_id = $1
                             UNION ALL SELECT 1 FROM alerts WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM files WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM source_state WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM source_cursors WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM checks WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM alert_counts_purged WHERE feed_id = $1
                             UNION ALL SELECT 1 FROM events WHERE source_id = $1
                             LIMIT 1",
                            &params![feed],
                        )?
                        .is_empty()
                };
                if !new {
                    return Ok(None);
                }
                Ok::<_, anyhow::Error>(Some(Self::insert_rule_in(c, rule)?))
            })();
            match result {
                Ok(v) => match c.batch("COMMIT") {
                    Ok(()) => Ok(v),
                    Err(e) => {
                        let _ = c.batch("ROLLBACK");
                        Err(e)
                    }
                },
                Err(e) => {
                    let _ = c.batch("ROLLBACK");
                    Err(e)
                }
            }
        })
    }

    // ---- counts and free queries -------------------------------------------------

    pub fn feed_counts(&self, feed: &str) -> Result<Value> {
        let mut counts = Map::new();
        for status in ["received", "pending", "submitted", "sent", "rejected"] {
            counts.insert(status.into(), json!(0));
        }
        for r in self.query(
            "SELECT status, COUNT(*) FROM records WHERE feed_id = $1 GROUP BY status",
            &params![feed],
        )? {
            counts.insert(r.string(0), json!(r.i64(1)));
        }
        let files = self
            .query_one(
                "SELECT COUNT(*) FROM files WHERE feed_id = $1 AND status <> 'duplicate' AND listed = 1",
                &params![feed],
            )?
            .map_or(0, |r| r.i64(0));
        let duplicates = self
            .query_one(
                "SELECT COUNT(*) FROM files WHERE feed_id = $1 AND status = 'duplicate'",
                &params![feed],
            )?
            .map_or(0, |r| r.i64(0));
        counts.insert("files".into(), json!(files));
        counts.insert("duplicate_files".into(), json!(duplicates));
        Ok(Value::Object(counts))
    }

    /// Runs a read-only query and returns each row as a JSON object keyed by column
    /// name; the JSON columns (`raw`, `original_raw`, `resources`, `response`) come
    /// back parsed.
    pub fn query_json(&self, sql: &str, p: impl Into<Vec<Param>>) -> Result<Vec<Value>> {
        let p = p.into();
        Ok(self.query(sql, &p)?.iter().map(Row::object).collect())
    }

    /// `query_json` once for each id, as `$1`, each in a store call of its
    /// own, in order: the store's only connection is let go between two, and
    /// the thread yields, so another source or API call waits for one id's
    /// statement, not for all of them. Each row agrees with itself; rows of
    /// different ids may have been read at different moments.
    pub fn query_json_each(&self, sql: &str, ids: &[i64]) -> Result<Vec<Value>> {
        let mut rows = Vec::with_capacity(ids.len());
        for (n, id) in ids.iter().enumerate() {
            if n > 0 {
                pause_point!(self, "each:between");
                // The mutex is not fair: unlocked and locked again at once, it
                // would stay this thread's. A moment off it lets a caller
                // waiting for it in.
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            rows.extend(self.query_json(sql, vec![Param::Int(*id)])?);
        }
        Ok(rows)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if let Some(schema) = self.test_schema.take()
            && let Ok(mut conn) = self.conn.lock()
            && let Conn::Postgres(h) = &mut *conn
        {
            let _ = h.batch(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
        }
    }
}

/// `HIE_TEST_DATABASE_URL` runs every store the tests open on that PostgreSQL,
/// each in a schema of its own. Only a build with `test-database` (what a
/// build of the tests has) reads it: a released engine opens the store its
/// configuration names, whatever the environment holds.
fn test_database_url() -> Option<String> {
    if !cfg!(feature = "test-database") {
        return None;
    }
    std::env::var("HIE_TEST_DATABASE_URL")
        .ok()
        .filter(|u| !u.trim().is_empty())
}

fn test_schema_name() -> String {
    use rand::Rng;
    format!("hie_test_{:016x}", rand::thread_rng().r#gen::<u64>())
}

/// Whether a `database:` value names a PostgreSQL store rather than a SQLite
/// file. A URL scheme is case-insensitive.
pub(crate) fn is_postgres_url(spec: &str) -> bool {
    spec.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql")
    })
}

/// The URL with its scheme in lower case, the only one the client reads.
fn lowercase_scheme(url: &str) -> String {
    match url.split_once("://") {
        Some((scheme, rest)) => format!("{}://{rest}", scheme.to_ascii_lowercase()),
        None => url.to_string(),
    }
}

/// A connection URL without its password, for messages.
fn redact(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut u) => {
            if u.password().is_some() {
                let _ = u.set_password(Some("***"));
            }
            u.to_string()
        }
        Err(_) => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- admission by chunks ----------------------------------------------

    fn new_file<'a>(name: &'a str, sha: &'a str) -> NewFile<'a> {
        NewFile {
            feed: "src",
            source_name: "Source",
            name,
            sha,
            size: 10,
            source_key: None,
            origin: None,
        }
    }

    /// A good row, or a rejected one when `error` says why.
    fn row(line: i64, error: Option<&str>) -> ReadRow {
        (line, json!({ "line": line }), error.map(String::from))
    }

    /// Admits a file whose reader gives `reads` in turn, then the end.
    fn admit_chunks(
        db: &Db,
        file: &NewFile,
        reads: Vec<std::result::Result<Vec<ReadRow>, String>>,
    ) -> (Admission, Option<String>) {
        let mut reads = reads.into_iter();
        db.admit_file_chunked(file, &mut || Ok(reads.next().transpose()), None)
            .unwrap()
    }

    fn count(db: &Db, table: &str) -> i64 {
        db.query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
            .unwrap()
            .unwrap()
            .i64(0)
    }

    /// (kind, line of its record, reason, detail).
    type Logged = (String, Option<i64>, Option<String>, Option<String>);

    /// Every event, oldest first.
    fn admission_events(db: &Db) -> Vec<Logged> {
        db.query(
            "SELECT e.kind, r.line, e.reason, e.detail FROM events e
             LEFT JOIN records r ON r.id = e.record_id ORDER BY e.id",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.string(0), r.opt_i64(1), r.opt_string(2), r.opt_string(3)))
        .collect()
    }

    #[test]
    fn chunks_are_admitted_as_one_file() {
        let db = Db::in_memory().unwrap();
        let (admission, unreadable) = admit_chunks(
            &db,
            &new_file("a.ndjson", "sha"),
            vec![
                Ok(vec![row(1, None), row(2, Some("first"))]),
                Ok(vec![]),
                Ok(vec![row(3, None), row(4, Some("second"))]),
                Ok(vec![row(5, None)]),
            ],
        );
        assert!(matches!(admission, Admission::Admitted(_)));
        assert_eq!(unreadable, None);
        assert_eq!(count(&db, "files"), 1);
        assert_eq!(count(&db, "records"), 5);
        let events = admission_events(&db);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].0, "load.received");
        let detail: Value = serde_json::from_str(events[0].3.as_deref().unwrap()).unwrap();
        assert_eq!(detail["records"], 5);
        for (event, line, reason) in [(&events[1], 2, "first"), (&events[2], 4, "second")] {
            assert_eq!(event.0, "record.rejected");
            assert_eq!(event.1, Some(line));
            assert_eq!(event.2.as_deref(), Some(reason));
        }
    }

    #[test]
    fn a_read_that_fails_midway_leaves_an_unreadable_file_without_records() {
        let db = Db::in_memory().unwrap();
        let (admission, unreadable) = admit_chunks(
            &db,
            &new_file("a.ndjson", "sha"),
            vec![
                Ok(vec![row(1, None), row(2, Some("bad line"))]),
                Err("not UTF-8".into()),
            ],
        );
        assert!(matches!(admission, Admission::Admitted(_)));
        assert_eq!(unreadable.as_deref(), Some("not UTF-8"));
        assert_eq!(count(&db, "files"), 1);
        assert_eq!(count(&db, "records"), 0);
        let file = db
            .query_one("SELECT status, error FROM files", &[])
            .unwrap()
            .unwrap();
        assert_eq!(file.string(0), "unreadable");
        assert_eq!(file.opt_string(1).as_deref(), Some("not UTF-8"));
        let events = admission_events(&db);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "load.unreadable");
    }

    /// Large lines are stored as their text reaches the sink's bytes, long
    /// before there are enough of them for a statement.
    #[test]
    fn large_records_are_stored_by_their_bytes() {
        let db = Db::in_memory().unwrap();
        let file = new_file("a.ndjson", "sha");
        db.transaction(|tx| {
            let file_id = tx
                .query_one(
                    "INSERT INTO files (feed_id, name, sha256, size, status, received_at)
                     VALUES ('src', 'a.ndjson', 'sha', 10, 'processing', 0) RETURNING id",
                    &[],
                )?
                .map(|r| r.i64(0))
                .context("INSERT returned no id")?;
            let mut sink = RecordSink {
                tx: &mut *tx,
                file_id,
                feed: file.feed,
                rows: Vec::new(),
                bytes: 0,
                records: 0,
            };
            let stored = |sink: &mut RecordSink| -> Result<i64> {
                Ok(sink
                    .tx
                    .query_one("SELECT COUNT(*) FROM records", &[])?
                    .context("no count")?
                    .i64(0))
            };
            let large = |line| {
                NewRecord::read(&(line, json!({ "text": "x".repeat(SINK_BYTES / 4) }), None))
            };
            for line in 1..=3 {
                sink.push(large(line))?;
            }
            assert_eq!((sink.rows.len(), stored(&mut sink)?), (3, 0));
            sink.push(large(4))?;
            assert_eq!((sink.rows.len(), stored(&mut sink)?), (0, 4));
            // The count starts again after a flush.
            sink.push(large(5))?;
            assert_eq!((sink.rows.len(), stored(&mut sink)?), (1, 4));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn content_already_taken_is_not_read_again() {
        let db = Db::in_memory().unwrap();
        let (first, _) = admit_chunks(&db, &new_file("a", "sha"), vec![Ok(vec![row(1, None)])]);
        let Admission::Admitted(id) = first else {
            panic!("{first:?}");
        };
        let second = db
            .admit_file_chunked(
                &new_file("b", "sha"),
                &mut || panic!("a taken file is not read"),
                None,
            )
            .unwrap();
        assert_eq!(second, (Admission::AlreadyTaken(id), None));
        assert_eq!(count(&db, "files"), 1);
        assert_eq!(count(&db, "records"), 1);
        assert_eq!(count(&db, "events"), 1);
    }

    #[test]
    fn a_postgres_url_is_recognised_whatever_the_case_of_its_scheme() {
        assert!(is_postgres_url("PostgreSQL://u:P@Host/Db"));
        assert_eq!(
            lowercase_scheme("PostgreSQL://u:P@Host/Db"),
            "postgresql://u:P@Host/Db"
        );
        for path in ["data/hie.db", ":memory:", "postgres.db", "file://x.db"] {
            assert!(!is_postgres_url(path), "{path}");
        }
    }

    // ---- alert webhook events: the store's side, with time passed in -------

    fn hook(event_id: &str, event: &'static str, destination: &str) -> NewWebhook {
        NewWebhook {
            event_id: event_id.into(),
            event,
            destination: destination.into(),
            payload: format!("{{\"event_id\":\"{event_id}\"}}"),
            state: "pending",
        }
    }

    /// Two handles on one store, as two engine instances have.
    fn two_handles() -> (tempfile::TempDir, Db, Db) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hie.db");
        let (a, b) = (Db::open(&path).unwrap(), Db::open(&path).unwrap());
        (dir, a, b)
    }

    fn fire(db: &Db, event_id: &str, destination: &str) -> i64 {
        db.insert_alert_with_webhook(Some("src"), "silence", "quiet", None, None, 1_000, |_| {
            hook(event_id, "fired", destination)
        })
        .unwrap()
        .unwrap()
        .id
    }

    fn state(db: &Db, event_id: &str) -> (String, i64, Option<String>) {
        let r = db
            .query_one(
                "SELECT state, attempts, last_error FROM alert_webhooks WHERE event_id = $1",
                &params![event_id],
            )
            .unwrap()
            .unwrap();
        (r.string(0), r.i64(1), r.opt_string(2))
    }

    #[test]
    fn one_instance_wins_a_claim() {
        let (_dir, a, b) = two_handles();
        fire(&a, "e1", "d");
        let first = a.webhook_claim("e1", "d", 2_000, 62_000, 6).unwrap();
        let second = b.webhook_claim("e1", "d", 2_000, 62_000, 6).unwrap();
        assert_eq!(first.as_ref().map(|c| c.attempt), Some(1));
        assert!(second.is_none());
        assert!(b.webhook_due("d", 2_000, 6, 10).unwrap().is_empty());
        // Another destination's sender never takes it.
        assert!(
            b.webhook_claim("e1", "other", 70_000, 130_000, 6)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn concurrent_claims_on_two_connections_have_one_winner() {
        let (_dir, a, b) = two_handles();
        let (a, b) = (std::sync::Arc::new(a), std::sync::Arc::new(b));
        for round in 0..40 {
            let event_id = format!("race-{round}");
            fire(&a, &event_id, "d");
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let contenders: Vec<_> = [a.clone(), b.clone()]
                .into_iter()
                .map(|db| {
                    let (barrier, event_id) = (barrier.clone(), event_id.clone());
                    // Both see the event due before either claims it.
                    assert_eq!(
                        db.webhook_due("d", 2_000, 6, 100).unwrap(),
                        std::slice::from_ref(&event_id)
                    );
                    std::thread::spawn(move || {
                        barrier.wait();
                        db.webhook_claim(&event_id, "d", 2_000, 62_000, 6).unwrap()
                    })
                })
                .collect();
            let won: Vec<_> = contenders
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect();
            assert_eq!(won.len(), 1, "round {round}");
            assert_eq!(state(&a, &event_id).1, 1);
            a.webhook_delivered(&event_id, 1, 200, 3_000).unwrap();
        }
    }

    #[test]
    fn a_claimed_attempt_has_no_status_until_it_is_answered() {
        let (_dir, a, _b) = two_handles();
        fire(&a, "e1", "d");
        a.webhook_claim("e1", "d", 2_000, 62_000, 6)
            .unwrap()
            .unwrap();
        a.webhook_attempt_failed(
            "e1",
            1,
            "HTTP 503 Service Unavailable",
            Some(503),
            Some(2_100),
        )
        .unwrap();
        a.webhook_claim("e1", "d", 2_200, 62_200, 6)
            .unwrap()
            .unwrap();
        let r = a
            .query_one(
                "SELECT last_status, last_error FROM alert_webhooks WHERE event_id = 'e1'",
                &[],
            )
            .unwrap()
            .unwrap();
        assert_eq!(r.opt_i64(0), None, "the running attempt has no answer yet");
        assert_eq!(
            r.opt_string(1).as_deref(),
            Some("HTTP 503 Service Unavailable")
        );
    }

    #[test]
    fn a_late_outcome_after_the_claim_ran_out_changes_nothing() {
        let (_dir, a, b) = two_handles();
        fire(&a, "e1", "d");
        let stale = a
            .webhook_claim("e1", "d", 2_000, 62_000, 6)
            .unwrap()
            .unwrap();
        // The lease runs out; the other instance takes the next attempt.
        let fresh = b
            .webhook_claim("e1", "d", 63_000, 123_000, 6)
            .unwrap()
            .unwrap();
        assert_eq!(fresh.attempt, 2);
        // While that attempt runs, the stale one's outcomes change nothing.
        assert!(
            !a.webhook_delivered("e1", stale.attempt, 200, 64_000)
                .unwrap()
        );
        assert!(
            !a.webhook_attempt_failed("e1", stale.attempt, "timeout", None, Some(70_000))
                .unwrap()
        );
        assert!(
            !a.webhook_attempt_failed("e1", stale.attempt, "timeout", None, None)
                .unwrap()
        );
        let r = a
            .query_one(
                "SELECT state, attempts, next_attempt_at, delivered_at, last_error FROM alert_webhooks WHERE event_id = 'e1'",
                &[],
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                r.string(0),
                r.i64(1),
                r.i64(2),
                r.opt_i64(3),
                r.opt_string(4)
            ),
            ("pending".to_string(), 2, 123_000, None, None)
        );
        assert!(
            b.webhook_delivered("e1", fresh.attempt, 200, 65_000)
                .unwrap()
        );
        assert_eq!(state(&a, "e1").0, "delivered");
    }

    #[test]
    fn a_late_outcome_never_touches_a_replacement_event() {
        let (_dir, a, _b) = two_handles();
        let alert = fire(&a, "old", "d");
        let stale = a
            .webhook_claim("old", "d", 2_000, 62_000, 6)
            .unwrap()
            .unwrap();
        a.execute("DELETE FROM alerts WHERE id = $1", &params![alert])
            .unwrap();
        assert!(state_missing(&a, "old"), "the event goes with its alert");
        fire(&a, "new", "d");
        let fresh = a
            .webhook_claim("new", "d", 3_000, 63_000, 6)
            .unwrap()
            .unwrap();
        assert_eq!(fresh.attempt, stale.attempt);
        assert!(
            !a.webhook_delivered("old", stale.attempt, 200, 4_000)
                .unwrap()
        );
        assert_eq!(state(&a, "new").0, "pending");
    }

    fn state_missing(db: &Db, event_id: &str) -> bool {
        db.query_one(
            "SELECT 1 FROM alert_webhooks WHERE event_id = $1",
            &params![event_id],
        )
        .unwrap()
        .is_none()
    }

    #[test]
    fn a_last_attempt_with_no_outcome_ends_failed_and_frees_the_clear() {
        let (_dir, a, _b) = two_handles();
        let alert = fire(&a, "f", "d");
        let mut now = 2_000;
        for attempt in 1..=5 {
            let c = a
                .webhook_claim("f", "d", now, now + 60_000, 6)
                .unwrap()
                .unwrap();
            assert_eq!(c.attempt, attempt);
            a.webhook_attempt_failed(
                "f",
                attempt,
                "HTTP 500 Internal Server Error",
                Some(500),
                Some(now + 1),
            )
            .unwrap();
            now += 10;
        }
        a.clear_alert_with_webhook(alert, "back", now, |_| hook("c", "cleared", "d"))
            .unwrap()
            .unwrap();
        assert_eq!(
            a.webhook_due("d", now, 6, 10).unwrap(),
            ["f"],
            "the clear waits"
        );
        // The sixth attempt is claimed and the process dies before recording it.
        a.webhook_claim("f", "d", now, now + 60_000, 6)
            .unwrap()
            .unwrap();
        assert!(a.webhook_due("d", now + 61_000, 6, 10).unwrap().is_empty());
        assert_eq!(a.webhook_expire_exhausted(now + 61_000, 6).unwrap(), 1);
        let (st, attempts, error) = state(&a, "f");
        assert_eq!((st.as_str(), attempts), ("failed", 6));
        assert_eq!(
            error.as_deref(),
            Some("no outcome recorded for the last attempt")
        );
        assert!(
            a.webhook_claim("f", "d", now + 62_000, now + 122_000, 6)
                .unwrap()
                .is_none()
        );
        assert_eq!(a.webhook_due("d", now + 62_000, 6, 10).unwrap(), ["c"]);
    }

    #[test]
    fn a_clear_waits_only_for_its_fire_at_the_same_destination() {
        let (_dir, a, _b) = two_handles();
        let one = fire(&a, "f1", "d");
        a.clear_alert_with_webhook(one, "back", 2_000, |_| hook("c1", "cleared", "d"))
            .unwrap()
            .unwrap();
        assert!(
            a.webhook_claim("c1", "d", 3_000, 63_000, 6)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            a.webhook_next_due("d").unwrap(),
            Some(1_000),
            "only the fire counts"
        );
        // Fired for an earlier URL, parked; cleared for the current one: not held back.
        let two = fire(&a, "f2", "old");
        a.clear_alert_with_webhook(two, "back", 2_000, |_| hook("c2", "cleared", "new"))
            .unwrap()
            .unwrap();
        assert_eq!(a.webhook_due("new", 3_000, 6, 10).unwrap(), ["c2"]);
    }

    #[test]
    fn an_alert_clears_once_and_rolls_back_whole() {
        let (_dir, a, b) = two_handles();
        let id = fire(&a, "f", "");
        let cleared = a
            .clear_alert_with_webhook(id, "back", 2_000, |row| {
                assert_eq!(row.cleared_reason.as_deref(), Some("back"));
                assert!(row.cleared_at.is_some());
                hook("c", "cleared", "")
            })
            .unwrap();
        assert!(cleared.is_some());
        assert!(
            b.clear_alert_with_webhook(id, "again", 3_000, |_| hook("c2", "cleared", ""))
                .unwrap()
                .is_none()
        );
        assert!(state_missing(&a, "c2"));
        // An event that cannot be written (its id is taken) leaves no alert behind.
        let before = a.query("SELECT id FROM alerts", &[]).unwrap().len();
        assert!(
            a.insert_alert_with_webhook(Some("src"), "silence", "quiet", None, None, 4_000, |_| {
                hook("f", "fired", "")
            })
            .is_err()
        );
        assert_eq!(a.query("SELECT id FROM alerts", &[]).unwrap().len(), before);
    }

    #[test]
    fn params_take_the_usual_values() {
        let p = params![
            1i64,
            "a",
            String::from("b"),
            Some(2i64),
            None::<String>,
            true,
            3usize
        ];
        assert!(matches!(p[0], Param::Int(1)));
        assert!(matches!(&p[1], Param::Text(t) if t == "a"));
        assert!(matches!(&p[2], Param::Text(t) if t == "b"));
        assert!(matches!(p[3], Param::Int(2)));
        assert!(matches!(p[4], Param::Null));
        assert!(matches!(p[5], Param::Int(1)));
        assert!(matches!(p[6], Param::Int(3)));
    }

    #[test]
    fn a_receipt_counts_in_its_half_open_interval() {
        let db = Db::in_memory().unwrap();
        let at = |id: i64, ms: i64| {
            db.execute(
                "UPDATE files SET received_at = $2 WHERE id = $1",
                &params![id, ms],
            )
            .unwrap();
        };
        let file = db
            .insert_file("lab", "lab", "a.csv", "sha-a", 1, "done", None, None, None)
            .unwrap();
        at(file, 1_000);
        assert!(db.received_between("lab", 1_000, 2_000).unwrap());
        assert!(!db.received_between("lab", 0, 1_000).unwrap());
        assert!(!db.received_between("lab", 1_001, 2_000).unwrap());
        assert!(!db.received_between("other", 0, 2_000).unwrap());
        let duplicate = db
            .insert_file(
                "lab",
                "lab",
                "b.csv",
                "sha-a",
                1,
                "duplicate",
                Some(file),
                None,
                None,
            )
            .unwrap();
        at(duplicate, 5_000);
        assert!(!db.received_between("lab", 5_000, 6_000).unwrap());
    }

    #[test]
    fn rules_of_an_older_store_read_back_without_a_zone() {
        // A store made before rules had a zone: its rule is read as UTC.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE alert_rules (id INTEGER PRIMARY KEY, source_id TEXT, condition TEXT NOT NULL,
               threshold TEXT NOT NULL, notify TEXT NOT NULL DEFAULT '[]', channels TEXT NOT NULL DEFAULT '[\"app\"]',
               enabled INTEGER NOT NULL DEFAULT 1, created_by TEXT, created_at INTEGER NOT NULL);
             INSERT INTO alert_rules (source_id, condition, threshold, created_at) VALUES ('lab', 'missing_by', '06:00', 0);",
        )
        .unwrap();
        let db = Db::init_sqlite(conn).unwrap();
        let rules = db.rules().unwrap();
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].tz, None);
        // And a zone written now reads back.
        let mut rule = rules[0].clone();
        rule.tz = Some("Europe/Madrid".into());
        assert!(db.update_rule(rule.id, &rule).unwrap());
        assert_eq!(
            db.rule(rule.id).unwrap().unwrap().tz.as_deref(),
            Some("Europe/Madrid")
        );
        rule.tz = None;
        assert!(db.update_rule(rule.id, &rule).unwrap());
        assert_eq!(db.rule(rule.id).unwrap().unwrap().tz, None);
    }

    #[test]
    fn leases_are_held_renewed_and_taken_over() {
        let db = Db::in_memory().unwrap();
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
        assert!(!db.acquire_lease("lab", "b", 60_000).unwrap());
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
        assert_eq!(db.lease("lab").unwrap().unwrap().owner, "a");
        // Expired: b takes it.
        assert!(db.acquire_lease("lab", "a", -1).unwrap());
        assert!(db.lease("lab").unwrap().is_none());
        assert!(db.acquire_lease("lab", "b", 60_000).unwrap());
        assert!(!db.acquire_lease("lab", "a", 60_000).unwrap());
        db.release_lease("lab", "b").unwrap();
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
    }

    /// A delete is told to the other instances whatever its runner does with the
    /// lease afterwards, and stops being told once the source starts again.
    #[test]
    fn a_delete_marks_the_lease_until_the_source_starts_again() {
        let db = Db::in_memory().unwrap();
        let runs = || db.runs_elsewhere("lab", "c").unwrap();

        // Deleted while its runner holds the lease, which it renews and ends.
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
        assert!(runs());
        db.delete_source("lab", "a").unwrap();
        assert_eq!(db.lease("lab").unwrap().unwrap().owner, "a");
        assert!(!runs());
        assert!(db.renew_lease("lab", "a", 60_000).unwrap());
        assert!(!runs(), "renewed by the runner that ends");
        // Created again there: that runner's lease counts.
        db.source_starts("lab", "a").unwrap();
        assert!(runs());
        db.release_lease("lab", "a").unwrap();

        // Nothing to mark: no lease, or one another instance let run out.
        db.delete_source("lab", "a").unwrap();
        assert!(!db.renew_lease("lab", "a", 60_000).unwrap());
        assert!(db.acquire_lease("lab", "a", -1).unwrap());
        db.delete_source("lab", "b").unwrap();
        assert!(!db.renew_lease("lab", "b", 60_000).unwrap());
        // Its owner, back before anyone took it, has it still; deleted there
        // too, its lease says so whatever the other delete was.
        assert!(db.renew_lease("lab", "a", 60_000).unwrap());
        assert!(runs());
        db.delete_source("lab", "a").unwrap();
        db.delete_source("lab", "b").unwrap();
        assert!(!runs());

        // The instance that deleted it went away; another runs it, and keeps it
        // when the first, which has it no more, deletes nothing of its own.
        assert!(db.renew_lease("lab", "a", -1).unwrap());
        assert!(db.acquire_lease("lab", "b", 60_000).unwrap());
        assert!(runs());
        db.delete_source("lab", "a").unwrap();
        assert!(runs());
        assert!(db.acquire_lease("lab", "b", -1).unwrap());
        db.delete_source("lab", "b").unwrap();
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
        assert!(runs());
        db.delete_source("lab", "b").unwrap();
        assert!(runs());
        // The first starts it again while the other holds it, and takes it later:
        // its old mark does not come back.
        db.source_starts("lab", "b").unwrap();
        assert!(db.acquire_lease("lab", "a", -1).unwrap());
        assert!(db.acquire_lease("lab", "b", 60_000).unwrap());
        assert!(runs());
    }

    /// A delete the store refuses leaves the checks waiting and the lease as it was.
    #[test]
    fn a_delete_the_store_refuses_changes_nothing() {
        let db = Db::in_memory().unwrap();
        if db.is_postgres() {
            eprintln!("SQLite only: the triggers that refuse are SQLite's");
            return;
        }
        assert!(db.acquire_lease("lab", "a", 60_000).unwrap());
        let check = db.insert_check("lab").unwrap();
        db.execute(
            "CREATE TRIGGER no_failing BEFORE UPDATE ON checks
             BEGIN SELECT RAISE(ABORT, 'a test refuses the checks'); END",
            &params![],
        )
        .unwrap();
        assert!(db.delete_source("lab", "a").is_err());
        assert!(db.runs_elsewhere("lab", "c").unwrap());
        db.execute("DROP TRIGGER no_failing", &params![]).unwrap();
        db.execute(
            "CREATE TRIGGER no_mark BEFORE UPDATE OF deleted_by ON source_leases
             BEGIN SELECT RAISE(ABORT, 'a test refuses the mark'); END",
            &params![],
        )
        .unwrap();
        assert!(db.delete_source("lab", "a").is_err());
        let left = db.check(check, 0, 10).unwrap().unwrap();
        assert_eq!(left["status"], "pending");
    }

    /// What a deleted source's sweep takes: the open alerts its runner would
    /// clear, `silence`, `missing` and `rejected_share` only with a rule, of
    /// that source, raised up to the runner's end, and none while another
    /// instance holds the lease, asked again as each one clears.
    #[test]
    fn a_deleted_sources_open_alerts_are_its_runners_and_its_rules() {
        let (_dir, a, b) = two_handles();
        let mut rule = default_rule("lab");
        rule.source_id = None;
        rule.id = a.insert_rule(&rule).unwrap();
        let raise = |feed: &str, kind: &str, rule: Option<i64>, at: i64| {
            a.insert_returning_id(
                "INSERT INTO alerts (feed_id, kind, message, created_at, rule_id) VALUES ($1, $2, 'm', $3, $4)",
                &params![feed, kind, at, rule],
            )
            .unwrap()
        };
        let mut theirs = Vec::new();
        for kind in ["delivery", "silence", "missing", "rejected_share"] {
            theirs.push((raise("lab", kind, Some(rule.id), 1_000), kind.to_string()));
            raise("lab", kind, Some(rule.id), 1_001);
            raise("other", kind, Some(rule.id), 1_000);
        }
        for kind in ["delivery", "credential", "spool"] {
            theirs.push((raise("lab", kind, None, 1_000), kind.to_string()));
        }
        for kind in ["rejected_share", "rejected_records", "unreadable_file"] {
            raise("lab", kind, None, 1_000);
        }
        assert_eq!(a.orphan_alerts("lab", 1_000, "a").unwrap(), theirs);

        // Another instance takes the source between the list and a clear.
        assert!(b.acquire_lease("lab", "b", 60_000).unwrap());
        assert_eq!(a.orphan_alerts("lab", 1_000, "a").unwrap(), []);
        let clear = |id: i64, event: &str| {
            a.clear_orphan_with_webhook(id, "a", "gone", now_ms(), |_| hook(event, "cleared", ""))
                .unwrap()
                .is_some()
        };
        assert!(!clear(theirs[1].0, "held"));
        assert!(state_missing(&a, "held"));
        b.release_lease("lab", "b").unwrap();
        assert!(clear(theirs[1].0, "free"));
        theirs.remove(1);
        assert_eq!(a.orphan_alerts("lab", 1_000, "a").unwrap(), theirs);
    }

    /// The lease row of source `lab` as stored: its owner and end.
    fn lease_row(db: &Db) -> Option<(String, i64)> {
        db.query_one(
            "SELECT owner, until FROM source_leases WHERE feed_id = 'lab'",
            &[],
        )
        .unwrap()
        .map(|r| (r.string(0), r.i64(1)))
    }

    /// The lease rows a deleted source's clear may find with the source free:
    /// none, this instance's own, and another instance's that has lapsed.
    fn free_leases() -> [Option<(String, i64)>; 3] {
        [
            None,
            Some(("a".into(), now_ms() + 600_000)),
            Some(("b".into(), 1)),
        ]
    }

    fn set_lease(db: &Db, lease: &Option<(String, i64)>) {
        db.execute("DELETE FROM source_leases WHERE feed_id = 'lab'", &[])
            .unwrap();
        if let Some((owner, until)) = lease {
            db.execute(
                "INSERT INTO source_leases (feed_id, owner, until) VALUES ('lab', $1, $2)",
                &params![owner.as_str(), *until],
            )
            .unwrap();
        }
    }

    /// Another instance that takes a deleted source while its alert is being
    /// cleared gets it once the clear has committed: its first pass sees the
    /// alert cleared, not open and about to end, which would keep it from
    /// raising its own.
    #[test]
    fn a_source_is_taken_only_after_a_clear_under_way_commits() {
        let (dir, a, b) = two_handles();
        let watcher = Db::open(&dir.path().join("hie.db")).unwrap();
        let b = std::sync::Arc::new(b);
        let pid = a.is_postgres().then(|| {
            a.query_one("SELECT CAST(pg_backend_pid() AS BIGINT)", &[])
                .unwrap()
                .unwrap()
                .i64(0)
        });
        for (round, lease) in free_leases().into_iter().enumerate() {
            // This instance's own lease keeps the other out in any case.
            if lease.as_ref().is_some_and(|(owner, _)| owner == "a") {
                continue;
            }
            set_lease(&a, &lease);
            let id = a
                .insert_alert(Some("lab"), "rejected_share", "old", None)
                .unwrap();
            let mut taker = None;
            // Called between the clearing statement and the commit.
            let cleared = a
                .clear_orphan_with_webhook(id, "a", "gone", now_ms(), |_| {
                    let other = b.clone();
                    let thread = std::thread::spawn(move || {
                        let took = other.acquire_lease("lab", "b", 60_000).unwrap();
                        (took, other.open_alert("lab", "rejected_share", None).unwrap())
                    });
                    // Until it waits for this transaction, or got through.
                    let started = std::time::Instant::now();
                    while !thread.is_finished() {
                        let waits = match pid {
                            Some(pid) => watcher
                                .query_one(
                                    "SELECT 1 FROM pg_stat_activity
                                     WHERE CAST($1 AS BIGINT) = ANY(CAST(pg_blocking_pids(pid) AS BIGINT[]))",
                                    &params![pid],
                                )
                                .unwrap()
                                .is_some(),
                            // One writer at a time: it waits for the file's lock.
                            None => started.elapsed() > std::time::Duration::from_millis(200),
                        };
                        if waits {
                            break;
                        }
                        assert!(started.elapsed() < std::time::Duration::from_secs(20));
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    taker = Some(thread);
                    hook(&format!("c{round}"), "cleared", "")
                })
                .unwrap();
            assert!(cleared.is_some(), "{lease:?}");
            let (took, open) = taker.unwrap().join().unwrap();
            assert!(took, "{lease:?}: a free source is taken");
            assert_eq!(open, None, "{lease:?}: the alert was still open to it");
        }
    }

    /// A clear of a deleted source's alert leaves the source's lease as it
    /// was, whether it clears, finds the alert cleared, is refused or fails.
    #[test]
    fn clearing_a_deleted_sources_alert_leaves_its_lease_as_it_was() {
        let (_dir, a, _b) = two_handles();
        let raise = || {
            a.insert_alert(Some("lab"), "rejected_share", "old", None)
                .unwrap()
        };
        for (round, lease) in free_leases().into_iter().enumerate() {
            set_lease(&a, &lease);
            let id = raise();
            let event = format!("c{round}");
            let clear = |event: &str| {
                a.clear_orphan_with_webhook(id, "a", "gone", now_ms(), |_| {
                    hook(event, "cleared", "")
                })
            };
            assert!(clear(&event).unwrap().is_some(), "{lease:?}");
            assert_eq!(lease_row(&a), lease);
            assert!(clear("again").unwrap().is_none(), "{lease:?}");
            assert_eq!(lease_row(&a), lease);
            assert!(state_missing(&a, "again"));
            // Its event cannot be written (the id is taken): nothing stays.
            let id = raise();
            assert!(
                a.clear_orphan_with_webhook(id, "a", "gone", now_ms(), |_| {
                    hook(&event, "cleared", "")
                })
                .is_err(),
                "{lease:?}"
            );
            assert_eq!(lease_row(&a), lease);
            assert_eq!(a.open_alert_ids("lab", "rejected_share").unwrap(), [id]);
            a.clear_alert(id, "over").unwrap();
        }
        // Held by another instance: nothing is cleared, the lease is its own.
        let held = Some(("b".to_string(), now_ms() + 600_000));
        set_lease(&a, &held);
        let id = raise();
        assert!(
            a.clear_orphan_with_webhook(id, "a", "gone", now_ms(), |_| hook("held", "cleared", ""))
                .unwrap()
                .is_none()
        );
        assert_eq!(a.open_alert_ids("lab", "rejected_share").unwrap(), [id]);
        assert!(state_missing(&a, "held"));
        assert_eq!(lease_row(&a), held);
    }

    /// A submission row as a pass would have left it.
    fn submission_row(db: &Db, token: &str, status: &str, stamped: bool, at: i64) {
        db.execute(
            "INSERT INTO submissions (token, feed_id, submission_id, status, manifest, created_at, updated_at, stamped)
             VALUES ($1, 'lab', $1, $2, '{}', $3, $3, $4)",
            &params![token, status, at, stamped],
        )
        .unwrap();
    }

    /// Between two ids the store's connection is free: another caller's write
    /// lands there, and the next id's row sees it. A page of loads read this
    /// way holds the connection for one load at a time.
    #[cfg(feature = "secrets-native")]
    #[test]
    fn each_id_is_read_with_the_connection_let_go_between() {
        let db = std::sync::Arc::new(Db::in_memory().unwrap());
        let other = db.clone();
        let once = std::sync::atomic::AtomicBool::new(false);
        db.on_pause(std::sync::Arc::new(move |at| {
            if at == "each:between" && !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let other = other.clone();
                let (done, landed) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    other
                        .execute_for_test(
                            "INSERT INTO store_meta (key, value) VALUES ('probe', '1')",
                            &[],
                        )
                        .unwrap();
                    done.send(()).unwrap();
                });
                landed
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .expect("another caller got the connection between two ids");
            }
        }));
        let rows = db
            .query_json_each(
                "SELECT CAST($1 AS BIGINT) AS id,
                        (SELECT COUNT(*) FROM store_meta WHERE key = 'probe') AS seen",
                &[7, 8, 9],
            )
            .unwrap();
        let seen: Vec<(i64, i64)> = rows
            .iter()
            .map(|r| (r["id"].as_i64().unwrap(), r["seen"].as_i64().unwrap()))
            .collect();
        assert_eq!(seen, [(7, 0), (8, 1), (9, 1)]);
    }

    /// Events with `at` and `kind`, in that order; their ids.
    fn log(db: &Db, events: &[(i64, &str)]) -> Vec<i64> {
        events
            .iter()
            .map(|(at, kind)| {
                db.query_one(
                    "INSERT INTO events (at, source_id, kind) VALUES ($1, 's', $2) RETURNING id",
                    &params![*at, *kind],
                )
                .unwrap()
                .unwrap()
                .i64(0)
            })
            .collect()
    }

    fn page(
        db: &Db,
        kinds: &[&str],
        since: Option<i64>,
        cursor: Option<i64>,
        limit: usize,
    ) -> EventPage {
        db.list_events(&EventQuery {
            kinds: kinds.iter().map(|k| k.to_string()).collect(),
            since,
            cursor,
            limit,
            scan: Some(10),
            ..Default::default()
        })
        .unwrap()
    }

    fn listed(page: &EventPage) -> Vec<i64> {
        page.events
            .iter()
            .map(|e| e["id"].as_i64().unwrap())
            .collect()
    }

    /// A request reads at most its span of the log, whatever its filters keep:
    /// one that matches rarely stops at the end of the span with `has_more`
    /// and goes on from there, and following it reaches the match.
    #[test]
    fn a_rare_filter_reads_one_span_per_request() {
        let db = Db::in_memory().unwrap();
        let mut events = vec![(1, "load.received"); 25];
        events.push((1, "submission.opened"));
        let ids = log(&db, &events);
        let first = page(&db, &["submission"], None, None, 100);
        assert!(first.events.is_empty());
        assert!(first.has_more);
        assert_eq!(first.next, Some(ids[9]), "the end of the first span");
        let second = page(&db, &["submission"], None, first.next, 100);
        assert!(second.events.is_empty() && second.has_more);
        assert_eq!(second.next, Some(ids[19]));
        let third = page(&db, &["submission"], None, second.next, 100);
        assert_eq!(listed(&third), [ids[25]]);
        assert!(!third.has_more);
        assert_eq!(third.next, Some(ids[25]));
        // Read to the newest id: nothing more, and the cursor stays.
        let after = page(&db, &["submission"], None, third.next, 100);
        assert!(after.events.is_empty() && !after.has_more);
        assert_eq!(after.next, third.next);
        // A cursor past the log does not move back.
        let ahead = page(&db, &[], None, Some(ids[25] + 50), 100);
        assert_eq!((ahead.next, ahead.has_more), (Some(ids[25] + 50), false));
    }

    /// Matches inside a span page by `limit`, from the last one listed.
    #[test]
    fn dense_matches_page_by_limit_inside_a_span() {
        let db = Db::in_memory().unwrap();
        let ids = log(&db, &[(1, "record.delivered"); 8]);
        let first = page(&db, &["record"], None, None, 3);
        assert_eq!(listed(&first), ids[..3]);
        assert_eq!((first.next, first.has_more), (Some(ids[2]), true));
        let second = page(&db, &["record.delivered"], None, first.next, 3);
        assert_eq!(listed(&second), ids[3..6]);
        let third = page(&db, &["record"], None, second.next, 3);
        assert_eq!(listed(&third), ids[6..]);
        assert!(!third.has_more);
    }

    /// A span counts events, not ids: a gap the purge left costs nothing.
    #[test]
    fn a_purged_gap_is_not_a_span() {
        let db = Db::in_memory().unwrap();
        let ids = log(&db, &[(1, "load.received"); 30]);
        db.execute_for_test("DELETE FROM events WHERE id <= $1", &params![ids[24]])
            .unwrap();
        let all = page(&db, &[], None, None, 100);
        assert_eq!(listed(&all), ids[25..]);
        assert!(!all.has_more);
    }

    /// A family is its exact kinds, which SQLite reads through `events_kind`;
    /// a `LIKE` could not use it.
    #[test]
    fn a_family_filter_reads_the_kind_index() {
        let db = Db::in_memory().unwrap();
        if db.is_postgres() {
            return;
        }
        let mut events = vec![(1, "load.received"); 3000];
        events.push((1, "submission.opened"));
        log(&db, &events);
        db.execute_for_test("ANALYZE", &[]).unwrap();
        // The statement `list_events` runs for `kind=submission`.
        let (sql, p) = db.event_page_sql(
            &EventQuery {
                kinds: vec!["submission".into()],
                limit: 100,
                ..Default::default()
            },
            0,
            i64::MAX,
        );
        let plan: Vec<String> = db
            .query_json(&format!("EXPLAIN QUERY PLAN {sql}"), p)
            .unwrap()
            .iter()
            .map(|r| r["detail"].as_str().unwrap_or_default().to_string())
            .collect();
        assert!(
            plan.iter().any(|line| line.contains("events_kind")),
            "{plan:#?}"
        );
        // And a request with the default span lists it.
        let found = db
            .list_events(&EventQuery {
                kinds: vec!["submission".into()],
                limit: 100,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(found.events.len(), 1);
        assert!(!found.has_more);
    }

    /// `since` without a cursor starts within the margin of its first event:
    /// an event at or after it is listed even when later ids were stored
    /// earlier (another instance's clock behind), more than a span of them.
    #[test]
    fn since_never_passes_over_an_earlier_id_stored_after_it() {
        let db = Db::in_memory().unwrap();
        let mut events = vec![(99, "load.received"), (101, "load.received")];
        events.extend(vec![(100, "load.received"); 30]);
        let ids = log(&db, &events);
        let mut got = Vec::new();
        let mut cursor = None;
        loop {
            let p = page(&db, &[], Some(100), cursor, 100);
            got.extend(listed(&p));
            cursor = p.next;
            if !p.has_more {
                break;
            }
        }
        assert_eq!(got, ids[1..]);
    }

    /// `since` without a cursor starts at its first event, however long the
    /// log before it: the first page lists it.
    #[test]
    fn since_starts_at_its_first_event() {
        let db = Db::in_memory().unwrap();
        let mut events = vec![(1, "load.received"); 25];
        events.push((1_000_000, "load.received"));
        let ids = log(&db, &events);
        let first = page(&db, &[], Some(1_000_000), None, 100);
        assert_eq!(listed(&first), [ids[25]]);
        assert_eq!((first.next, first.has_more), (Some(ids[25]), false));
        // A poll from its cursor lists every event stored since at or after
        // `since`, an earlier `at` stored after a later one included.
        let more = log(
            &db,
            &[
                (1_000_000 + 2 * EVENT_CLOCK_MARGIN_MS, "load.received"),
                (1_000_001, "load.received"),
            ],
        );
        let next = page(&db, &[], Some(1_000_000), first.next, 100);
        assert_eq!(listed(&next), more);
        // Nothing at or after it: an empty page at the newest id.
        let none = page(
            &db,
            &[],
            Some(1_000_000 + 3 * EVENT_CLOCK_MARGIN_MS),
            None,
            100,
        );
        assert!(none.events.is_empty() && !none.has_more);
        assert_eq!(none.next, Some(more[1]));
    }

    /// An event stored before the first one at or after `since`, whose clock
    /// was ahead by less than the margin, is listed too; one before `since`
    /// stored in between is not.
    #[test]
    fn since_lists_an_earlier_id_within_the_clock_margin() {
        let db = Db::in_memory().unwrap();
        let since = 10 * EVENT_CLOCK_MARGIN_MS;
        // More than a span of events before `since`, then the window.
        let mut events = vec![(1, "load.received"); 25];
        events.extend([
            (since + EVENT_CLOCK_MARGIN_MS / 2, "load.received"),
            (since - 10, "load.received"),
            (since + 1, "load.received"),
        ]);
        let ids = log(&db, &events);
        let first = page(&db, &[], Some(since), None, 100);
        assert_eq!(listed(&first), [ids[25], ids[27]]);
        assert!(!first.has_more);
    }

    /// A source alone, or one kind, is read through its index in id order:
    /// a rare match is listed on the first page, past more than a span.
    #[test]
    fn an_indexed_filter_reads_past_the_span() {
        let db = Db::in_memory().unwrap();
        let mut events = vec![(1, "load.received"); 25];
        events.push((1, "submission.opened"));
        let ids = log(&db, &events);
        let other = db
            .query_one(
                "INSERT INTO events (at, source_id, kind) VALUES (1, 'other', 'load.received') RETURNING id",
                &[],
            )
            .unwrap()
            .unwrap()
            .i64(0);
        let one_kind = page(&db, &["submission.opened"], None, None, 100);
        assert_eq!(listed(&one_kind), [ids[25]]);
        assert!(!one_kind.has_more);
        let source = db
            .list_events(&EventQuery {
                source: Some("other".into()),
                limit: 100,
                scan: Some(10),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(listed(&source), [other]);
        assert!(!source.has_more);
        // A source and a kind together are still read a span at a time.
        let both = db
            .list_events(&EventQuery {
                source: Some("s".into()),
                kinds: vec!["submission.opened".into()],
                limit: 100,
                scan: Some(10),
                ..Default::default()
            })
            .unwrap();
        assert!(both.events.is_empty() && both.has_more);
    }

    /// The plan of a statement, one line per step, on either store.
    fn plan(db: &Db, sql: &str, p: Vec<Param>) -> Vec<String> {
        let (explain, column) = if db.is_postgres() {
            ("EXPLAIN", "QUERY PLAN")
        } else {
            ("EXPLAIN QUERY PLAN", "detail")
        };
        db.query_json(&format!("{explain} {sql}"), p)
            .unwrap()
            .iter()
            .map(|r| r[column].as_str().unwrap_or_default().to_string())
            .collect()
    }

    /// The statements an unspanned read runs are served by an index in id
    /// order, and where `since` starts is found through `events_at`, on a log
    /// with a long stretch before what they look for.
    #[test]
    fn unspanned_reads_use_an_index() {
        let db = Db::in_memory().unwrap();
        // The source and the kind looked for first appear late in the log,
        // and are not rare from there on.
        let events: Vec<(i64, &str)> = (0..3000).map(|i| (i, "load.received")).collect();
        log(&db, &events);
        for at in 3000..4000 {
            db.execute_for_test(
                "INSERT INTO events (at, source_id, kind) VALUES ($1, 'other', 'submission.opened')",
                &params![at],
            )
            .unwrap();
        }
        // As the engine leaves the store (it never analyzes it), then with
        // statistics.
        for analyzed in [false, true] {
            if analyzed {
                db.execute_for_test("ANALYZE", &[]).unwrap();
            }
            plans_use_an_index(&db);
        }
    }

    fn plans_use_an_index(db: &Db) {
        let page_plan = |q: EventQuery| {
            let (sql, p) = db.event_page_sql(&EventQuery { limit: 100, ..q }, 0, i64::MAX);
            plan(db, &sql, p)
        };
        let kind = page_plan(EventQuery {
            kinds: vec!["submission.opened".into()],
            ..Default::default()
        });
        assert!(kind.iter().any(|l| l.contains("events_kind")), "{kind:#?}");
        let source = page_plan(EventQuery {
            source: Some("other".into()),
            ..Default::default()
        });
        assert!(
            source.iter().any(|l| l.contains("events_source")),
            "{source:#?}"
        );
        // Where `since` starts: its window is read through `events_at`, never
        // by walking the primary key from the start of the log.
        let start = plan(
            db,
            &db.since_start_sql(),
            params![2990, EVENT_CLOCK_MARGIN_MS].to_vec(),
        );
        assert!(
            start.iter().filter(|l| l.contains("events_at")).count() >= 2,
            "{start:#?}"
        );
        assert!(
            !start
                .iter()
                .any(|l| l.contains("PRIMARY KEY") || l.contains("events_pkey")),
            "{start:#?}"
        );
    }

    #[test]
    fn the_untagged_slack_starts_once_the_connection_is_held() {
        let db = std::sync::Arc::new(Db::in_memory().unwrap());
        let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let holder = {
            let db = db.clone();
            let held = held.0;
            std::thread::spawn(move || {
                let _conn = db.conn.lock().unwrap();
                held.send(()).unwrap();
                release.1.recv().unwrap();
            })
        };
        held.1.recv().unwrap();
        // The caller asks while another holds the connection, which it keeps
        // for longer than the slack.
        let caller = {
            let db = db.clone();
            std::thread::spawn(move || {
                let asked = std::time::Instant::now();
                let started = db.mark_untagged_from_now("lab", 1_000).unwrap();
                (asked, started, std::time::Instant::now())
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(400));
        let (released_at, released) = (now_ms(), std::time::Instant::now());
        release.0.send(()).unwrap();
        holder.join().unwrap();
        let (asked, started, done) = caller.join().unwrap();
        assert!(asked < released, "the caller waited for the connection");
        assert!(started >= released, "the slack starts once it is held");
        assert!(
            done.duration_since(started) < std::time::Duration::from_millis(400),
            "only the statement counts, not the wait for the connection"
        );
        let until = db.stamping("lab", 0).unwrap().untagged_until.unwrap();
        assert!(
            until >= released_at + 1_000,
            "the bound is from after the wait"
        );
    }

    #[test]
    fn the_rest_bound_only_moves_later_and_is_open_while_in_the_future() {
        let db = Db::in_memory().unwrap();
        let now = now_ms();
        let none = Stamping {
            open: false,
            untagged_until: None,
        };
        assert_eq!(db.stamping("lab", now).unwrap(), none);
        // Two requests in flight at once (two instances during a handover):
        // whichever is recorded last, the later bound stays.
        db.mark_untagged("lab", now + 200).unwrap();
        db.mark_untagged("lab", now + 100).unwrap();
        assert_eq!(
            db.stamping("lab", now).unwrap(),
            Stamping {
                open: true,
                untagged_until: Some(now + 200)
            }
        );
        assert_eq!(
            db.stamping("lab", now + 201).unwrap(),
            Stamping {
                open: false,
                untagged_until: Some(now + 200)
            }
        );
        assert_eq!(db.stamping("other", now).unwrap(), none);
    }

    #[test]
    fn untagged_submissions_are_open_until_they_end_and_tagged_ones_never_count() {
        let db = Db::in_memory().unwrap();
        let now = now_ms();
        let read = |db: &Db| db.stamping("lab", now + 1_000).unwrap();
        submission_row(&db, "tagged", "running", true, now);
        submission_row(&db, "tagged-failed", "failed", true, now);
        assert_eq!(read(&db).untagged_until, None);
        assert!(!read(&db).open);

        // To send, running, or failed (a refusal may answer a repeat of a
        // kick-off HFS took): HFS may be importing, so there is no date.
        for status in ["kickoff", "running", "failed"] {
            submission_row(&db, status, status, false, now);
            assert!(read(&db).open, "{status}");
            db.execute("DELETE FROM submissions WHERE token = $1", &params![status])
                .unwrap();
        }
        // Done: HFS said so, so its writes ended before the engine recorded it.
        submission_row(&db, "done", "done", false, now + 5);
        assert_eq!(
            read(&db),
            Stamping {
                open: false,
                untagged_until: Some(now + 5)
            }
        );
        // A later failure keeps the date known so far, and no more.
        submission_row(&db, "refused", "failed", false, now + 7);
        assert_eq!(
            read(&db),
            Stamping {
                open: true,
                untagged_until: Some(now + 5)
            }
        );
    }

    #[test]
    fn an_existing_store_gets_one_bound_per_source_once_and_a_fresh_one_none() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hie.db");
        let db = Db::open(&path).unwrap();
        let now = now_ms();
        assert_eq!(db.stamping("lab", now).unwrap().untagged_until, None);
        // As the previous version leaves a store: files, a failed submission
        // whose end it could not know, and none of this version's schema.
        db.insert_file("lab", "a.csv", "a.csv", "h", 1, "done", None, None, None)
            .unwrap();
        db.execute(
            "INSERT INTO submissions (token, feed_id, submission_id, status, manifest, status_url, created_at, updated_at)
             VALUES ('old', 'lab', 'old', 'failed', '{}', 'u', $1, $1)",
            &params![now - 86_400_000],
        )
        .unwrap();
        for statement in [
            "DROP TABLE source_stamping",
            "DELETE FROM store_meta WHERE key = 'stamping_tracked'",
            "ALTER TABLE submissions DROP COLUMN stamped",
        ] {
            db.execute(statement, &[]).unwrap();
        }
        let before = now_ms();
        // Two instances upgrade it at once: both start, one takes the mark.
        let opened: Vec<Db> = std::thread::scope(|s| {
            let a = s.spawn(|| Db::open(&path).unwrap());
            let b = s.spawn(|| Db::open(&path).unwrap());
            vec![a.join().unwrap(), b.join().unwrap()]
        });
        let after = now_ms();
        let marks = db
            .query_json(
                "SELECT value FROM store_meta WHERE key = 'stamping_tracked'",
                [],
            )
            .unwrap();
        assert_eq!(marks.len(), 1);
        let mark: i64 = marks[0]["value"].as_str().unwrap().parse().unwrap();
        assert!(mark >= before && mark <= after);
        let until = db.stamping("lab", after).unwrap().untagged_until.unwrap();
        assert_eq!(until, mark + UNTAGGED_MARGIN_MS, "taken from the mark");
        // The old failure is inside the upgrade's bound: taking the mark
        // assumes the server runs nothing the older version started.
        assert!(!db.stamping("lab", until + 1).unwrap().open);
        // One the older version left to send or running is not: this version
        // may still send it, so it stays open until it ends.
        for status in ["kickoff", "running"] {
            submission_row(&db, "unsent", status, false, now - 86_400_000);
            assert!(db.stamping("lab", until + 1).unwrap().open, "{status}");
            db.execute("DELETE FROM submissions WHERE token = 'unsent'", &[])
                .unwrap();
        }
        drop(opened);
        // Opening again changes nothing.
        let again = Db::open(&path).unwrap();
        assert_eq!(
            again.stamping("lab", after).unwrap().untagged_until,
            Some(until)
        );
        assert_eq!(
            again
                .stamping("never-delivered", after)
                .unwrap()
                .untagged_until,
            None
        );
        // A failure after the mark keeps its source open, until the mark is
        // taken again once the server is known to run nothing of it.
        submission_row(&again, "later", "failed", false, now_ms());
        assert!(again.stamping("lab", until + 1).unwrap().open);
        again
            .execute("DELETE FROM store_meta WHERE key = 'stamping_tracked'", &[])
            .unwrap();
        // Until the next start takes it again, every failure counts.
        submission_row(&again, "legacy", "failed", false, now - 86_400_000);
        assert!(again.stamping("lab", until + 1).unwrap().open);
        again
            .execute("DELETE FROM submissions WHERE token = 'legacy'", &[])
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let reset = Db::open(&path).unwrap();
        let later = reset
            .stamping("lab", now_ms() + UNTAGGED_MARGIN_MS + 1)
            .unwrap();
        assert!(!later.open);
        assert!(later.untagged_until.unwrap() > until);
    }

    fn default_rule(feed: &str) -> Rule {
        Rule {
            id: 0,
            source_id: Some(feed.into()),
            condition: "silence".into(),
            threshold: "2h".into(),
            notify: vec![],
            channels: vec!["app".into()],
            enabled: true,
            created_by: None,
            tz: None,
            created_at: None,
        }
    }

    fn silence_rules(db: &Db, feed: &str) -> Vec<i64> {
        db.rules()
            .unwrap()
            .into_iter()
            .filter(|r| r.source_id.as_deref() == Some(feed) && r.condition == "silence")
            .map(|r| r.id)
            .collect()
    }

    fn born(db: &Db, feed: &str) -> bool {
        db.query_one(
            "SELECT 1 FROM source_births WHERE feed_id = $1",
            &params![feed],
        )
        .unwrap()
        .is_some()
    }

    #[test]
    fn a_source_gets_its_default_rule_at_its_birth_only() {
        let db = Db::in_memory().unwrap();
        let first = db.give_default_rule(&default_rule("lab"), false).unwrap();
        assert!(first.is_some());
        assert_eq!(silence_rules(&db, "lab"), [first.unwrap()]);
        // Seen before: nothing, even once its rule is deleted.
        assert_eq!(
            db.give_default_rule(&default_rule("lab"), false).unwrap(),
            None
        );
        db.delete_rule(first.unwrap()).unwrap();
        assert_eq!(
            db.give_default_rule(&default_rule("lab"), false).unwrap(),
            None
        );
        assert!(silence_rules(&db, "lab").is_empty());
        // A create gets it again, and never a second one.
        let again = db.give_default_rule(&default_rule("lab"), true).unwrap();
        assert!(again.is_some());
        assert_eq!(
            db.give_default_rule(&default_rule("lab"), true).unwrap(),
            None
        );
        assert_eq!(silence_rules(&db, "lab"), [again.unwrap()]);
        // A forced birth of a source never seen records it.
        assert!(
            db.give_default_rule(&default_rule("new"), true)
                .unwrap()
                .is_some()
        );
        assert!(born(&db, "new"));
        assert_eq!(
            db.give_default_rule(&default_rule("new"), false).unwrap(),
            None
        );
    }

    #[test]
    fn a_born_sources_default_rule_is_answered_without_a_write_lock() {
        let (_dir, a, b) = two_handles();
        if a.is_postgres() {
            return;
        }
        assert!(
            a.give_default_rule(&default_rule("lab"), false)
                .unwrap()
                .is_some()
        );
        // Another instance holds SQLite's write lock; this one waits for it at
        // most briefly.
        a.set_busy_timeout(std::time::Duration::from_millis(50));
        b.with(|c| c.batch("BEGIN IMMEDIATE")).unwrap();
        assert_eq!(
            a.give_default_rule(&default_rule("lab"), false).unwrap(),
            None,
            "a born source is answered without the write lock"
        );
        // A source never seen still needs it, and waits.
        assert!(a.give_default_rule(&default_rule("new"), false).is_err());
        b.with(|c| c.batch("ROLLBACK")).unwrap();
        assert!(
            a.give_default_rule(&default_rule("new"), false)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_source_from_before_births_were_recorded_gets_no_rule() {
        let db = Db::in_memory().unwrap();
        // What an earlier version left: a source whose silence rule was deleted
        // but that has another rule, one with a file, one paused, one with a
        // cursor, one with an alert, one with a check, one with an event, one
        // whose alerts were all purged.
        let mut other = default_rule("ruled");
        other.condition = "rejected_share".into();
        other.threshold = "10%".into();
        db.insert_rule(&other).unwrap();
        db.insert_file("filed", "filed", "a.csv", "00", 1, "done", None, None, None)
            .unwrap();
        db.set_paused("paused", true, None).unwrap();
        db.set_cursor("cursored", "k", "1").unwrap();
        db.execute(
            "INSERT INTO alerts (feed_id, kind, message, created_at) VALUES ($1, 'silence', 'm', 0)",
            &params!["alerted"],
        )
        .unwrap();
        db.insert_check("checked").unwrap();
        db.execute(
            "INSERT INTO events (at, source_id, kind) VALUES (0, $1, 'load.received')",
            &params!["evented"],
        )
        .unwrap();
        db.execute(
            "INSERT INTO alert_counts_purged (feed_id, kind, n) VALUES ($1, 'silence', 1)",
            &params!["purged"],
        )
        .unwrap();
        for feed in [
            "ruled", "filed", "paused", "cursored", "alerted", "checked", "evented", "purged",
        ] {
            assert_eq!(
                db.give_default_rule(&default_rule(feed), false).unwrap(),
                None,
                "{feed}"
            );
            assert!(born(&db, feed), "{feed}");
            assert!(silence_rules(&db, feed).is_empty(), "{feed}");
        }
        // A source the store holds nothing of is new.
        assert!(
            db.give_default_rule(&default_rule("fresh"), false)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_failed_birth_records_nothing() {
        let db = Db::in_memory().unwrap();
        db.execute("DROP TABLE alert_rules", &[]).unwrap();
        for force in [false, true] {
            assert!(db.give_default_rule(&default_rule("lab"), force).is_err());
            assert!(!born(&db, "lab"), "force {force}");
        }
    }

    /// Two handles on one store, each with its own connection, one source
    /// given its default rule by both at once in every order that matters: the
    /// first holds its transaction open after writing the birth, the second
    /// waits on it, then adds nothing.
    #[cfg(feature = "secrets-native")]
    #[test]
    fn two_handles_on_one_store_give_one_default_rule() {
        use std::sync::{Arc, Barrier};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hie.db");
        let a = Arc::new(Db::open(&path).unwrap());
        let b = Arc::new(Db::open(&path).unwrap());
        // (first, second, the source already born with its rule deleted)
        for (round, (first, second, known)) in [
            (false, false, false),
            (false, true, false),
            (true, false, false),
            (true, true, true),
        ]
        .into_iter()
        .enumerate()
        {
            let feed = format!("s{round}");
            if known {
                a.give_default_rule(&default_rule(&feed), false).unwrap();
                for id in silence_rules(&a, &feed) {
                    a.delete_rule(id).unwrap();
                }
            }
            let reached = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));
            let (r, l) = (reached.clone(), release.clone());
            let once = std::sync::atomic::AtomicBool::new(false);
            a.on_pause(Arc::new(move |at| {
                if at == "birth:after-insert"
                    && !once.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    r.wait();
                    l.wait();
                }
            }));
            let holder = {
                let (a, rule) = (a.clone(), default_rule(&feed));
                std::thread::spawn(move || a.give_default_rule(&rule, first))
            };
            reached.wait();
            let waiter = {
                let (b, rule) = (b.clone(), default_rule(&feed));
                std::thread::spawn(move || b.give_default_rule(&rule, second))
            };
            std::thread::sleep(std::time::Duration::from_millis(200));
            assert!(!waiter.is_finished(), "round {round}: the second waits");
            release.wait();
            assert!(holder.join().unwrap().unwrap().is_some(), "round {round}");
            assert_eq!(waiter.join().unwrap().unwrap(), None, "round {round}");
            assert_eq!(silence_rules(&a, &feed).len(), 1, "round {round}");
        }
    }

    fn file(db: &Db, feed: &str, name: &str) -> i64 {
        db.insert_file(feed, feed, name, name, 1, "processing", None, None, None)
            .unwrap()
    }

    fn status(db: &Db, check: i64) -> Value {
        db.check(check, 0, 1000).unwrap().unwrap()
    }

    #[test]
    fn a_check_is_answered_by_the_scan_whose_snapshot_holds_it() {
        let db = Db::in_memory().unwrap();
        file(&db, "lab", "old.csv");
        let first = db.insert_check("lab").unwrap();
        let snapshot = db.pending_checks("lab").unwrap();
        assert_eq!(snapshot, vec![first]);
        // Asked for while that scan runs: not in its snapshot.
        let second = db.insert_check("lab").unwrap();
        let new = file(&db, "lab", "new.csv");
        file(&db, "other", "elsewhere.csv");
        db.answer_checks("lab", &snapshot, None).unwrap();

        let answered = status(&db, first);
        assert_eq!(answered["status"], "found");
        assert_eq!(answered["source"], "lab");
        assert_eq!(answered["file_count"], 1);
        assert_eq!(answered["files"][0]["id"], new);
        assert_eq!(answered["files"][0]["name"], "new.csv");
        assert_eq!(answered["files"][0]["status"], "processing");
        assert!(answered["reason"].is_null());
        assert!(
            answered["finished_at"].as_str().unwrap() >= answered["requested_at"].as_str().unwrap()
        );
        assert!(answered["next_after"].is_null());

        let waiting = status(&db, second);
        assert_eq!(waiting["status"], "pending");
        assert!(waiting["finished_at"].is_null());
        assert_eq!(waiting["files"], json!([]));
        assert_eq!(waiting["file_count"], 0);

        // The next scan answers it with the load taken after it was asked for,
        // though an earlier scan recorded that load.
        let snapshot = db.pending_checks("lab").unwrap();
        assert_eq!(snapshot, vec![second]);
        db.answer_checks("lab", &snapshot, None).unwrap();
        assert_eq!(status(&db, second)["status"], "found");
        assert_eq!(status(&db, second)["files"][0]["id"], new);

        // Nothing since.
        let third = db.insert_check("lab").unwrap();
        db.answer_checks("lab", &[third], None).unwrap();
        let empty = status(&db, third);
        assert_eq!(empty["status"], "nothing_new");
        assert_eq!(empty["files"], json!([]));
    }

    #[test]
    fn the_first_answer_stays_and_a_failure_keeps_what_was_taken() {
        let db = Db::in_memory().unwrap();
        let check = db.insert_check("lab").unwrap();
        let taken = file(&db, "lab", "a.csv");
        db.answer_checks("lab", &[check], Some(CheckFailure::Listing))
            .unwrap();
        db.answer_checks("lab", &[check], None).unwrap();
        db.delete_source("lab", "me").unwrap();
        let answered = status(&db, check);
        assert_eq!(answered["status"], "failed");
        assert_eq!(answered["reason"], CheckFailure::Listing.reason());
        assert_eq!(answered["files"][0]["id"], taken);

        // Another instance holding the source keeps its checks; once nobody
        // else holds it, they fail with the loads since they were asked for.
        let deleted = db.insert_check("lab").unwrap();
        let since = file(&db, "lab", "b.csv");
        assert!(db.acquire_lease("lab", "other", 60_000).unwrap());
        db.delete_source("lab", "me").unwrap();
        assert_eq!(status(&db, deleted)["status"], "pending");
        db.release_lease("lab", "other").unwrap();
        assert!(db.acquire_lease("lab", "me", 60_000).unwrap());
        db.delete_source("lab", "me").unwrap();
        let failed = status(&db, deleted);
        assert_eq!(failed["reason"], "the source was deleted");
        assert_eq!(failed["file_count"], 1);
        assert_eq!(failed["files"][0]["id"], since);
        // An unknown check.
        assert!(db.check(deleted + 100, 0, 10).unwrap().is_none());
    }

    #[test]
    fn a_check_with_many_loads_lists_them_in_pages() {
        let db = Db::in_memory().unwrap();
        let check = db.insert_check("lab").unwrap();
        let ids: Vec<i64> = (0..5)
            .map(|i| file(&db, "lab", &format!("{i}.csv")))
            .collect();
        db.answer_checks("lab", &[check], None).unwrap();
        // Recorded after the answer: never part of it.
        file(&db, "lab", "later.csv");
        let page = db.check(check, 0, 2).unwrap().unwrap();
        assert_eq!(page["file_count"], 5);
        assert_eq!(page["files"].as_array().unwrap().len(), 2);
        assert_eq!(page["next_after"], ids[1]);
        let rest = db.check(check, ids[1], 10).unwrap().unwrap();
        let rest: Vec<i64> = rest["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_i64().unwrap())
            .collect();
        assert_eq!(rest, ids[2..]);
    }

    #[test]
    fn checks_are_purged_by_age_and_their_ids_never_come_back() {
        let db = Db::in_memory().unwrap();
        let old = db.insert_check("lab").unwrap();
        let newest = db.insert_check("lab").unwrap();
        db.execute(
            "UPDATE checks SET requested_at = 1000 WHERE id = $1",
            &params![old],
        )
        .unwrap();
        db.execute(
            "UPDATE checks SET requested_at = 2000 WHERE id = $1",
            &params![newest],
        )
        .unwrap();
        // The cutoff itself is kept.
        assert_eq!(db.purge_checks(1000, 10).unwrap(), 0);
        assert_eq!(db.purge_checks(1001, 10).unwrap(), 1);
        assert!(db.check(old, 0, 10).unwrap().is_none());
        assert_eq!(status(&db, newest)["status"], "pending");
        // Purging the newest does not hand its id to the next check.
        assert_eq!(db.purge_checks(i64::MAX, 10).unwrap(), 1);
        assert!(db.insert_check("lab").unwrap() > newest);
    }

    #[test]
    fn sqlite_bulk_record_updates_seek_primary_key() {
        let db = Db::in_memory().unwrap();
        if db.is_postgres() {
            return;
        }
        // Populate multiple files (> INSERT_ROWS_PER_STATEMENT rows total) so
        // the planner sees realistic file selectivity both before and after ANALYZE.
        let mut first_file = 0;
        for f in 1..=10_i64 {
            let file = db
                .insert_file(
                    "feed",
                    "Feed",
                    &format!("batch-{f}.ndjson"),
                    &format!("sha-plan-{f}"),
                    1000,
                    "processing",
                    None,
                    Some(&format!("s3/batch-{f}.ndjson")),
                    Some("store"),
                )
                .unwrap();
            if f == 1 {
                first_file = file;
            }
            let rows: Vec<ReadRow> = (1..=50)
                .map(|i| {
                    (
                        i,
                        json!({"resourceType": "Patient", "id": format!("p-{f}-{i}")}),
                        None,
                    )
                })
                .collect();
            db.insert_records(file, "feed", &rows).unwrap();
        }
        let file = first_file;

        let assert_pk_seek = |label: &str, sql: &str, params: &[Param]| {
            let plan: Vec<String> = db
                .query(&format!("EXPLAIN QUERY PLAN {sql}"), params)
                .unwrap()
                .iter()
                .map(|r| r.string(3))
                .collect();
            assert!(
                plan.iter()
                    .any(|line| line.contains("SEARCH records USING INTEGER PRIMARY KEY")),
                "{label} did not seek INTEGER PRIMARY KEY: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| {
                    line.starts_with("SCAN records")
                        || line.contains("records_submission_id")
                        || line.contains("AUTOMATIC COVERING INDEX")
                }),
                "{label} scanned records or submission index: {plan:#?}"
            );
        };

        for phase in ["before ANALYZE", "after ANALYZE"] {
            if phase == "after ANALYZE" {
                db.with(|c| c.batch("ANALYZE")).unwrap();
            }
            assert_pk_seek(
                &format!("mark_passthrough ({phase})"),
                &SQLITE_MARK_PASSTHROUGH.replace('?', "$"),
                &params!["Patient/p-1", 1000_i64, 1_i64, 0_i64],
            );
            assert_pk_seek(
                &format!("create_submission ({phase})"),
                &SQLITE_CREATE_SUBMISSION_CLAIM.replace('?', "$"),
                &params!["tok", 1000_i64, 1_i64, 0_i64],
            );
            assert_pk_seek(
                &format!("claim_file_batch ({phase})"),
                SQLITE_CLAIM_FILE_BATCH,
                &params!["tok", 1000_i64, 1_i64, "feed", 0_i64, 500_i64],
            );
            assert_pk_seek(
                &format!("settle_sent ({phase})"),
                &SQLITE_SETTLE_SENT.replace('?', "$"),
                &params!["[]", 1000_i64, 1_i64, "tok"],
            );
            assert_pk_seek(
                &format!("settle_missing ({phase})"),
                &SQLITE_SETTLE_MISSING.replace('?', "$"),
                &params!["missing", 1000_i64, 1_i64, "tok"],
            );
            // archive_submission probes files + EXISTS via records_file instead
            // of scanning every record of the submission.
            let assert_uses_records_file = |label: &str, sql: &str, params: &[Param]| {
                let plan: Vec<String> = db
                    .query(&format!("EXPLAIN QUERY PLAN {sql}"), params)
                    .unwrap()
                    .iter()
                    .map(|r| r.string(3))
                    .collect();
                assert!(
                    plan.iter().any(|line| line.contains("records_file")),
                    "{label} did not use records_file: {plan:#?}"
                );
                assert!(
                    !plan.iter().any(|line| {
                        line.starts_with("SCAN records")
                            || line.contains("records_submission_id")
                            || line.contains("records_feed_status")
                    }),
                    "{label} scanned records, feed_status, or submission index: {plan:#?}"
                );
            };
            assert_uses_records_file(
                &format!("submission_files_to_archive ({phase})"),
                "SELECT f.id, f.source_key, f.name, f.origin
                 FROM files f
                 WHERE f.feed_id = $1 AND f.source_key IS NOT NULL AND f.archived = 0
                   AND EXISTS (SELECT 1 FROM records r WHERE r.file_id = f.id AND (r.submission || '') = $2)
                 ORDER BY f.id",
                &params!["feed", "tok"],
            );
            assert_uses_records_file(
                &format!("submittable_files count ({phase})"),
                "SELECT COUNT(*), MIN(id) FROM records
                 WHERE file_id = $1 AND status = 'pending' AND submission IS NULL",
                &params![file],
            );
            assert_uses_records_file(
                &format!("create_submission_for_files ({phase})"),
                SQLITE_CLAIM_FILE_BATCH,
                &params!["tok", 1000_i64, file, "feed", 0_i64, 500_i64],
            );
            assert_uses_records_file(
                &format!("claim_batch_end ({phase})"),
                SQLITE_CLAIM_FILE_SIZES,
                &params![file, "feed", 0_i64],
            );
            // submittable_files fast-exit probe uses records_feed_status* and never scans records.
            let probe_plan: Vec<String> = db
                .query(
                    "EXPLAIN QUERY PLAN
                     SELECT 1 FROM records
                     WHERE feed_id = $1 AND status = 'pending' AND submission IS NULL
                     LIMIT 1",
                    &params!["feed"],
                )
                .unwrap()
                .iter()
                .map(|r| r.string(3))
                .collect();
            assert!(
                probe_plan
                    .iter()
                    .any(|line| line.contains("records_feed_status")),
                "submittable_files probe ({phase}) did not use records_feed_status*: {probe_plan:#?}"
            );
            assert!(
                !probe_plan
                    .iter()
                    .any(|line| line.starts_with("SCAN records")),
                "submittable_files probe ({phase}) scanned records: {probe_plan:#?}"
            );
        }
    }

    #[test]
    fn nul_in_resource_type_stale_ref_revision_and_submission_file_ids() {
        let db = Db::in_memory().unwrap();
        let file1 = NewFile {
            feed: "feed",
            source_name: "Feed",
            name: "f1.ndjson",
            sha: "sha-f1",
            size: 100,
            source_key: Some("s3/f1.ndjson"),
            origin: Some("store"),
        };
        let (adm1, count1) = db
            .admit_file_passthrough_stream(&file1, None, |emit| {
                emit(
                    1,
                    crate::reader::PassthroughLine::Ready {
                        raw: r#"{"resourceType":"Patient","id":"p1"}"#.into(),
                        resource_ref: "Patient/p1".into(),
                    },
                )?;
                emit(
                    2,
                    crate::reader::PassthroughLine::Ready {
                        raw: r#"{"resourceType":"Pat\u0000ient","id":"n1"}"#.into(),
                        resource_ref: "Pat\0ient/n1".into(),
                    },
                )?;
                Ok(2)
            })
            .unwrap();
        let f1_id = match adm1 {
            Admission::Admitted(id) => id,
            other => panic!("expected Admitted, got {other:?}"),
        };
        assert_eq!(count1, 2);

        // Second unarchived file that must NOT be returned when archiving f1's submission.
        let f2_id = db
            .insert_file(
                "feed",
                "Feed",
                "f2.ndjson",
                "sha-f2",
                50,
                "processing",
                None,
                Some("s3/f2.ndjson"),
                Some("store"),
            )
            .unwrap();
        db.insert_records(
            f2_id,
            "feed",
            &[(1, json!({"resourceType": "Patient", "id": "other"}), None)],
        )
        .unwrap();

        let submittable = db.submittable_files("feed", 10).unwrap();
        assert_eq!(submittable.len(), 1);
        assert_eq!(submittable[0].file_id, f1_id);
        assert_eq!(submittable[0].resource_type, "Patient");
        assert_eq!(submittable[0].count, 2);

        assert!(
            db.create_submission_for_files("tok-1", "feed", "sub-1", &json!({}), &[(f1_id, 2)])
                .unwrap()
        );
        // After claiming all pending records, submittable_files exits fast with empty.
        assert!(db.submittable_files("feed", 10).unwrap().is_empty());

        // submission_files_to_archive uses submissions.file_ids and ignores unrelated f2.
        let to_archive = db.submission_files_to_archive("feed", "tok-1").unwrap();
        assert_eq!(to_archive.len(), 1);
        assert_eq!(to_archive[0].file_id, f1_id);

        // Row 1 uses cached resource_ref without fallback; row 2 (\u0000) falls back to raw JSON.
        let refs = db.submitted_record_refs_after("tok-1", 0, 10).unwrap();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].resource_ref.as_deref(), Some("Patient/p1"));
        assert!(refs[0].fallback_resources.is_none());
        assert!(refs[1].resource_ref.is_none());
        assert_eq!(
            refs[1].fallback_resources.as_deref(),
            Some(r#"[{"resourceType":"Pat\u0000ient","id":"n1"}]"#)
        );

        // Simulate an older instance bumping revision without clearing resource_ref:
        // submitted_record_refs_after must ignore the stale resource_ref and fall back.
        db.execute(
            "UPDATE records SET revision = revision + 1 WHERE id = $1",
            &params![refs[0].id],
        )
        .unwrap();
        let refs_after = db.submitted_record_refs_after("tok-1", 0, 10).unwrap();
        assert!(refs_after[0].resource_ref.is_none());
        assert_eq!(
            refs_after[0].fallback_resources.as_deref(),
            Some(r#"[{"resourceType":"Patient","id":"p1"}]"#)
        );
    }

    #[test]
    fn a_file_larger_than_a_claim_batch_is_claimed_whole_or_not_at_all() {
        let db = Db::in_memory().unwrap();
        let file = db
            .insert_file(
                "feed",
                "Feed",
                "large.ndjson",
                "sha-large",
                1000,
                "processing",
                None,
                Some("s3/large.ndjson"),
                Some("store"),
            )
            .unwrap();
        let rows: Vec<ReadRow> = (1..=1201)
            .map(|i| {
                (
                    i,
                    json!({"resourceType": "Patient", "id": format!("p-{i}")}),
                    None,
                )
            })
            .collect();
        db.insert_records(file, "feed", &rows).unwrap();
        db.execute("UPDATE records SET status = 'pending'", &[])
            .unwrap();
        let submitted = || {
            db.query_one(
                "SELECT COUNT(*) FROM records WHERE status = 'submitted'",
                &[],
            )
            .unwrap()
            .unwrap()
            .i64(0)
        };

        // A claim that comes out different undoes every batch.
        assert!(
            !db.create_submission_for_files("tok-1", "feed", "sub-1", &json!({}), &[(file, 1200)])
                .unwrap()
        );
        assert_eq!(submitted(), 0);

        let statements = || STATEMENTS.with(std::cell::Cell::get);
        let before = statements();
        assert!(
            db.create_submission_for_files("tok-2", "feed", "sub-2", &json!({}), &[(file, 1201)])
                .unwrap()
        );
        let large = statements() - before;
        assert_eq!(submitted(), 1201);

        // SQLite takes it in three batches, not in one statement whose former
        // pages it would hold in memory all at once: two more batches than a
        // file that fits one, each a look at the sizes and a claim.
        if !db.is_postgres() {
            db.execute(
                "UPDATE records SET status = 'pending', submission = NULL WHERE id = 1",
                &[],
            )
            .unwrap();
            let before = statements();
            assert!(
                db.create_submission_for_files("tok-3", "feed", "sub-3", &json!({}), &[(file, 1)])
                    .unwrap()
            );
            assert_eq!(large - (statements() - before), 4);
        }
    }

    /// SQLite counts its memory for the whole process, so the measurement runs
    /// in a child process of its own, where no other test adds to it.
    #[test]
    fn a_claim_statement_is_bounded_by_bytes() {
        const CHILD: &str = "HIE_TEST_CLAIM_MEMORY";
        if test_database_url().is_some() {
            return;
        }
        if std::env::var_os(CHILD).is_none() {
            let (_, module) = module_path!().split_once("::").unwrap();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .arg(format!("{module}::a_claim_statement_is_bounded_by_bytes"))
                .args(["--exact", "--nocapture"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let out = String::from_utf8_lossy(&child.stdout);
            assert!(
                child.status.success() && out.contains("1 passed"),
                "{out}{}",
                String::from_utf8_lossy(&child.stderr)
            );
            return;
        }

        // Each record is under SINK_BYTES, so two make a batch.
        const RECORDS: usize = 24;
        const RECORD_BYTES: usize = SINK_BYTES / 2;
        const CACHE_KIB: i64 = 2048;
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("hie.db")).unwrap();
        let file = db
            .insert_file(
                "feed",
                "Feed",
                "wide.ndjson",
                "sha-wide",
                1000,
                "processing",
                None,
                Some("s3/wide.ndjson"),
                Some("store"),
            )
            .unwrap();
        let filler = "x".repeat(RECORD_BYTES);
        for line in 1..=RECORDS {
            let row = json!({"resourceType": "Patient", "id": format!("p-{line}"), "x": filler});
            db.insert_records(file, "feed", &[(line as i64, row, None)])
                .unwrap();
        }
        db.execute("UPDATE records SET status = 'pending'", &[])
            .unwrap();
        // A small page cache, so that what is left to measure is what the
        // claim itself holds.
        db.with(|c| {
            c.batch(&format!(
                "PRAGMA cache_size = -{CACHE_KIB}; PRAGMA shrink_memory"
            ))
        })
        .unwrap();

        // SAFETY: both calls only read SQLite's global memory counters.
        let (before, statements) = unsafe {
            rusqlite::ffi::sqlite3_memory_highwater(1);
            (
                rusqlite::ffi::sqlite3_memory_used(),
                STATEMENTS.with(std::cell::Cell::get),
            )
        };
        assert!(
            db.create_submission_for_files("tok", "feed", "sub", &json!({}), &[(file, RECORDS)])
                .unwrap()
        );
        let grew = unsafe { rusqlite::ffi::sqlite3_memory_highwater(0) } - before;
        let statements = STATEMENTS.with(std::cell::Cell::get) - statements;
        println!(
            "claim: {statements} statements, SQLite peak +{} KiB",
            grew / 1024
        );

        let bound = CACHE_KIB * 1024 + 3 * SINK_BYTES as i64;
        assert!(grew < bound, "the claim held {grew} bytes, over {bound}");
        assert!(
            statements > RECORDS as u64,
            "{statements} statements: a batch took more than two records"
        );
    }

    #[test]
    fn postgres_upgrades_0_3_2_schema_in_place() {
        let Some(url) = test_database_url() else {
            return;
        };
        let schema = test_schema_name();
        // Keep `_owner` alive so Drop cleans up the test schema at the end of
        // the test; roll back the columns added after 0.3.2 to reproduce a live
        // 0.3.2 PostgreSQL store before running the in-place migration twice.
        let _owner = Db::open_postgres(&url, Some(schema.clone())).unwrap();
        {
            let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            client
                .batch_execute(&format!(
                    "SET search_path TO {schema};
                     ALTER TABLE records DROP COLUMN resource_ref, DROP COLUMN resource_ref_revision;
                     ALTER TABLE submissions DROP COLUMN file_ids;
                     INSERT INTO files (id, feed_id, name, sha256, size, status, received_at, source_key, archived, origin, source_name)
                     VALUES (10, 'feed', 'old-open.ndjson', 'sha-10', 40, 'processing', 1000, 's3/old-open.ndjson', 0, 'store', 'Feed'),
                            (11, 'feed', 'old-pend.ndjson', 'sha-11', 42, 'processing', 1001, 's3/old-pend.ndjson', 0, 'store', 'Feed'),
                            (12, 'feed', 'unrelated.ndjson', 'sha-12', 40, 'processing', 1002, 's3/unrelated.ndjson', 0, 'store', 'Feed');
                     SELECT setval(pg_get_serial_sequence('files', 'id'), 20);
                     INSERT INTO submissions (token, feed_id, submission_id, status, manifest, status_url, attempts, next_attempt_at, created_at, updated_at, epoch)
                     VALUES ('tok-032', 'feed', 'sub-032', 'running', '{{}}', 'http://hfs/status', 0, 0, 1000, 1000, 0);
                     INSERT INTO records (id, file_id, feed_id, line, raw, status, resources, updated_at, submission, revision)
                     VALUES (100, 10, 'feed', 1, '{{\"resourceType\":\"Patient\",\"id\":\"old-sub\"}}', 'submitted', '[{{\"resourceType\":\"Patient\",\"id\":\"old-sub\"}}]', 1000, 'tok-032', 0),
                            (101, 11, 'feed', 1, '{{\"resourceType\":\"Observation\",\"id\":\"old-pend\"}}', 'pending', '[{{\"resourceType\":\"Observation\",\"id\":\"old-pend\"}}]', 1001, NULL, 0),
                            (102, 12, 'feed', 1, '{{\"resourceType\":\"Encounter\",\"id\":\"other\"}}', 'received', NULL, 1002, NULL, 0);
                     SELECT setval(pg_get_serial_sequence('records', 'id'), 200);"
                ))
                .unwrap();
        }

        // Open twice to confirm PostgreSQL in-place migration is idempotent.
        {
            let _first = Db::open_postgres(&url, Some(schema.clone())).unwrap();
        }
        let db = Db::open_postgres(&url, Some(schema.clone())).unwrap();

        // Pre-upgrade submission has file_ids = NULL and falls back cleanly to EXISTS.
        let archivable = db.submission_files_to_archive("feed", "tok-032").unwrap();
        assert_eq!(archivable.len(), 1);
        assert_eq!(archivable[0].file_id, 10);

        // Pre-upgrade submitted row falls back cleanly to resources JSON and settles.
        let refs = db.submitted_record_refs_after("tok-032", 0, 10).unwrap();
        assert_eq!(refs.len(), 1);
        assert!(refs[0].resource_ref.is_none());
        assert!(refs[0].fallback_resources.is_some());
        let sub = db.submission("tok-032").unwrap().unwrap();
        let claim = db.claim_submission(&sub, "inst-1", false).unwrap().unwrap();
        assert!(
            db.settle_page_json(
                "tok-032",
                claim,
                &[(
                    100,
                    r#"[{"reference":"Patient/old-sub","via":"$bulk-submit"}]"#.into()
                )],
                &[],
                "no receipt",
            )
            .unwrap()
        );
        assert!(db.settle_submission("tok-032", claim).unwrap());

        // Pre-upgrade pending row is still submittable and resolves its resourceType.
        let subs = db.submittable_files("feed", 10).unwrap();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0].file_id, 11);
        assert_eq!(subs[0].resource_type, "Observation");

        // Newly created submission persists file_ids and settles via resource_ref.
        db.mark_passthrough_with_refs(&[(102, 0, "Encounter/other".into())])
            .unwrap();
        assert!(
            db.create_submission_for_files("tok-new", "feed", "sub-new", &json!({}), &[(12, 1)])
                .unwrap()
        );
        let new_refs = db.submitted_record_refs_after("tok-new", 0, 10).unwrap();
        assert_eq!(new_refs.len(), 1);
        assert_eq!(new_refs[0].resource_ref.as_deref(), Some("Encounter/other"));
        assert!(new_refs[0].fallback_resources.is_none());
        let new_archivable = db.submission_files_to_archive("feed", "tok-new").unwrap();
        assert_eq!(new_archivable.len(), 1);
        assert_eq!(new_archivable[0].file_id, 12);
    }

    #[test]
    fn bulk_updates_handle_batches_larger_than_statement_chunk_and_respect_guards() {
        let db = Db::in_memory().unwrap();
        let file = db
            .insert_file(
                "feed",
                "Feed",
                "many.ndjson",
                "sha-many",
                1000,
                "processing",
                None,
                None,
                None,
            )
            .unwrap();
        let n = 450i64;
        let rows: Vec<ReadRow> = (1..=n)
            .map(|i| {
                (
                    i,
                    json!({"resourceType": "Patient", "id": format!("p-{i}")}),
                    None,
                )
            })
            .collect();
        db.insert_records(file, "feed", &rows).unwrap();
        let ids: Vec<i64> = db
            .query(
                "SELECT id FROM records WHERE file_id = $1 ORDER BY id",
                &params![file],
            )
            .unwrap()
            .iter()
            .map(|r| r.i64(0))
            .collect();
        assert_eq!(ids.len(), n as usize);

        // Revision guard on mark_passthrough: last row given stale revision stays received.
        let mut passthrough: Vec<(i64, i64)> = ids.iter().map(|&id| (id, 0)).collect();
        passthrough.last_mut().unwrap().1 = 99;
        db.mark_passthrough(&passthrough).unwrap();
        let counts = db.feed_counts("feed").unwrap();
        assert_eq!(counts["pending"], n - 1);
        assert_eq!(counts["received"], 1);
        db.mark_passthrough(&[(*ids.last().unwrap(), 0)]).unwrap();
        assert_eq!(db.feed_counts("feed").unwrap()["pending"], n);

        // create_submission claims all 450 rows in one go.
        let claims: Vec<(i64, i64)> = ids.iter().map(|&id| (id, 0)).collect();
        assert!(
            db.create_submission("tok-many", "feed", "sub-many", &json!({}), &claims, false)
                .unwrap()
        );
        assert_eq!(db.feed_counts("feed").unwrap()["submitted"], n);

        // settle_page settles 440 as sent and 10 as missing.
        let sub = db.submission("tok-many").unwrap().unwrap();
        let claim = db.claim_submission(&sub, "inst-1", false).unwrap().unwrap();
        let sent: Vec<(i64, Value)> = ids[..440]
            .iter()
            .enumerate()
            .map(|(i, &id)| {
                (
                    id,
                    json!([{"reference": format!("Patient/p-{}", i + 1), "via": "$bulk-submit"}]),
                )
            })
            .collect();
        let missing = &ids[440..];
        assert!(
            db.settle_page("tok-many", claim, &sent, missing, "no receipt")
                .unwrap()
        );
        let counts = db.feed_counts("feed").unwrap();
        assert_eq!(counts["sent"], 440);
        assert_eq!(counts["rejected"], 10);
        assert_eq!(counts["submitted"], 0);
    }

    #[test]
    fn urls_are_redacted() {
        assert_eq!(
            redact("postgres://hie:secret@db:5432/hie"),
            "postgres://hie:***@db:5432/hie"
        );
    }

    // ---- starting on a store in use ------------------------------------------

    /// The tables `postgres_indexes` builds an index on.
    fn indexed_tables() -> Vec<&'static str> {
        let mut tables: Vec<&'static str> = postgres_indexes()
            .into_iter()
            .filter_map(|i| i.split(" ON ").nth(1)?.split('(').next())
            .collect();
        tables.sort_unstable();
        tables.dedup();
        tables
    }

    /// A second instance starts while a write on another holds one table and
    /// then takes every other one, as a write spanning tables does. The start
    /// waits for the held table without holding any other, so the write goes
    /// through and neither is ended as a deadlock. Once for each indexed table.
    /// A table with added columns stops the start at its `ALTER TABLE`; the
    /// others stop it at an index, which the test checks by the lock awaited.
    #[test]
    fn a_start_on_postgres_waits_for_a_write_without_holding_what_it_needs() {
        let Some(url) = test_database_url() else {
            return;
        };
        let schema = test_schema_name();
        let _first = Db::open_postgres(&url, Some(schema.clone())).unwrap();
        let tables = indexed_tables();
        assert!(tables.len() >= 7, "{tables:?}");
        let mut watch = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        for held in &tables {
            let mut write = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            write
                .batch_execute(&format!("SET search_path TO {schema}"))
                .unwrap();
            write.batch_execute("BEGIN").unwrap();
            write
                .batch_execute(&format!("LOCK TABLE {held} IN ROW EXCLUSIVE MODE"))
                .unwrap();
            let start = {
                let (url, schema) = (url.clone(), schema.clone());
                std::thread::spawn(move || Db::open_postgres(&url, Some(schema)).map(drop))
            };
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                let waiting = watch
                    .query(
                        "SELECT l.mode FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
                           JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE NOT l.granted AND n.nspname = $1 AND c.relname = $2",
                        &[&schema, held],
                    )
                    .unwrap();
                if let Some(row) = waiting.first() {
                    let mode: String = row.get(0);
                    let altered = ADDED_COLUMNS.iter().any(|(table, ..)| table == held);
                    let expected = if altered {
                        "AccessExclusiveLock"
                    } else {
                        "ShareLock"
                    };
                    assert_eq!(mode, expected, "{held}");
                    break;
                }
                assert!(!start.is_finished(), "the start did not wait for {held}");
                assert!(
                    std::time::Instant::now() < deadline,
                    "the start never reached {held}"
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            for other in tables.iter().filter(|t| *t != held) {
                write
                    .batch_execute(&format!("LOCK TABLE {other} IN ROW EXCLUSIVE MODE"))
                    .unwrap_or_else(|e| panic!("holding {held}, taking {other}: {e}"));
            }
            write.batch_execute("COMMIT").unwrap();
            start
                .join()
                .unwrap()
                .unwrap_or_else(|e| panic!("starting while {held} was held: {e:#}"));
        }
    }
}

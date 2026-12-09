//! Runs a selection of scenarios in parallel, each in a fresh environment:
//! its body, the guard (oracles), goldens, expected failures, artifacts.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;

use crate::harness::{Ctx, RunEnv};
use crate::registry::{Profile, Scenario};
use crate::report::{self, Failure, FailureKind, Format, RunReport, ScenarioResult, Status};

/// A strict expected failure: the scenario must fail at exactly this assertion.
#[derive(Clone, Debug, Deserialize)]
pub struct ExpectedFailure {
    pub id: String,
    pub scenario: String,
    pub assertion: String,
    #[serde(default)]
    pub profiles: Vec<String>,
    pub review_date: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub engine_refs: Vec<String>,
    /// Further failures the same bug causes (`oracle:secret_canary` when the
    /// bug is an echoed secret). Any other failure after the named one fails
    /// the run.
    #[serde(default)]
    pub also: Vec<String>,
}

/// The older binary of `cargo verify upgrade --from`, for the upgrade
/// scenarios.
pub struct UpgradeFrom {
    pub bin: PathBuf,
    pub bundle: PathBuf,
    pub label: String,
}

pub static UPGRADE_FROM: std::sync::OnceLock<UpgradeFrom> = std::sync::OnceLock::new();

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ExpectedFailures {
    #[serde(default)]
    pub expected_failure: Vec<ExpectedFailure>,
}

impl ExpectedFailures {
    pub fn load(repo: &std::path::Path) -> Result<ExpectedFailures> {
        let p = repo.join("verify/expected_failures.toml");
        if !p.exists() {
            return Ok(ExpectedFailures::default());
        }
        Ok(toml::from_str(&std::fs::read_to_string(p)?)?)
    }

    pub fn find(&self, scenario: &str, profile: Profile) -> Option<&ExpectedFailure> {
        self.expected_failure.iter().find(|x| {
            x.scenario == scenario
                && (x.profiles.is_empty() || x.profiles.iter().any(|p| p == profile.name()))
        })
    }
}

pub struct RunOpts {
    pub jobs: usize,
    pub retries: u32,
    pub soak: u32,
    pub format: Format,
    pub xfails: ExpectedFailures,
    /// Print each result as it finishes (`diff` prints its candidate's
    /// results once the comparison has been added to them).
    pub stream: bool,
}

/// What one scenario run produced besides its result (for differential runs).
pub struct RunOutput {
    pub result: ScenarioResult,
    pub transcripts: BTreeMap<String, Value>,
}

pub async fn run_all(
    env: Arc<RunEnv>,
    items: Vec<(Scenario, Profile)>,
    opts: &RunOpts,
) -> (
    Vec<ScenarioResult>,
    BTreeMap<String, BTreeMap<String, Value>>,
) {
    let sem = Arc::new(tokio::sync::Semaphore::new(opts.jobs.max(1)));
    let mut set = tokio::task::JoinSet::new();
    let rounds = opts.soak.max(1);
    for (idx, (s, p)) in items.into_iter().enumerate() {
        let env = env.clone();
        let sem = sem.clone();
        let xf = opts.xfails.find(s.id, p).cloned();
        let retries = opts.retries;
        set.spawn(async move {
            let mut results = Vec::new();
            let mut transcripts = BTreeMap::new();
            for round in 0..rounds {
                let mut attempt = 0;
                loop {
                    let permit = sem.clone().acquire_owned().await.expect("semaphore");
                    let n = round * 100 + attempt;
                    // Its own task, so a panic in a scenario or an oracle is
                    // an error result instead of a run that vanishes.
                    let out = match tokio::spawn(run_one(env.clone(), s.clone(), p, n, xf.clone()))
                        .await
                    {
                        Ok(out) => out,
                        Err(e) => RunOutput {
                            result: panicked(&env, &s, p, n, &xf, &e),
                            transcripts: BTreeMap::new(),
                        },
                    };
                    drop(permit);
                    let ok = out.result.ok();
                    transcripts = out.transcripts;
                    results.push(out.result);
                    if ok || attempt >= retries {
                        break;
                    }
                    attempt += 1;
                }
            }
            (idx, results, format!("{}/{}", s.id, p.name()), transcripts)
        });
    }
    let mut collected = Vec::new();
    let mut all_transcripts = BTreeMap::new();
    while let Some(j) = set.join_next().await {
        match j {
            Ok((idx, results, key, tr)) => {
                if opts.stream {
                    for r in &results {
                        report::print_result(opts.format, r);
                    }
                }
                collected.push((idx, results));
                all_transcripts.insert(key, tr);
            }
            // Only the runner's own code runs here (scenarios run in their
            // own tasks); a failure of it still must not pass the run.
            Err(e) => {
                let mut r = ScenarioResult::error("hie-verify", "runner", format!("{e}"));
                r.failures[0].location = Some(format!("{}:{}", file!(), line!()));
                if opts.stream {
                    report::print_result(opts.format, &r);
                }
                collected.push((usize::MAX, vec![r]));
            }
        }
    }
    collected.sort_by_key(|(i, _)| *i);
    (
        collected.into_iter().flat_map(|(_, r)| r).collect(),
        all_transcripts,
    )
}

/// The result of a scenario whose task panicked.
fn panicked(
    env: &RunEnv,
    s: &Scenario,
    profile: Profile,
    attempt: u32,
    xf: &Option<ExpectedFailure>,
    e: &tokio::task::JoinError,
) -> ScenarioResult {
    let mut r = ScenarioResult::error(
        s.id,
        profile.name(),
        format!("the scenario's task panicked: {e} (see the engine and harness output above)"),
    );
    r.capabilities = s.capabilities.iter().map(|c| c.to_string()).collect();
    r.attempt = attempt;
    r.budget_ms = s.budget.as_millis();
    r.location = format!("{}:{}", s.file, s.line);
    r.failures[0].location = Some(r.location.clone());
    r.repro_cmd = format!(
        "{} --scenario {} --profile {}",
        env.repro_prefix,
        s.id,
        profile.name()
    );
    r.artifact_dir = env
        .out
        .join(format!("{}.{}.{attempt}", slug(s.id), profile.name()))
        .join("artifacts")
        .display()
        .to_string();
    r.expected_failure = xf.as_ref().map(|x| x.id.clone());
    r
}

fn slug(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub async fn run_one(
    env: Arc<RunEnv>,
    s: Scenario,
    profile: Profile,
    attempt: u32,
    xf: Option<ExpectedFailure>,
) -> RunOutput {
    let started = Instant::now();
    let base = env
        .out
        .join(format!("{}.{}.{attempt}", slug(s.id), profile.name()));
    let root = base.join("work");
    let artifacts = base.join("artifacts");
    let _ = std::fs::remove_dir_all(&base);
    let _ = std::fs::create_dir_all(&root);
    let _ = std::fs::create_dir_all(&artifacts);
    let location = format!("{}:{}", s.file, s.line);
    let repro_cmd = format!(
        "{} --scenario {} --profile {}",
        env.repro_prefix,
        s.id,
        profile.name()
    );
    let mut result = ScenarioResult {
        scenario: s.id.to_string(),
        profile: profile.name().to_string(),
        capabilities: s.capabilities.iter().map(|c| c.to_string()).collect(),
        status: Status::Pass,
        attempt,
        duration_ms: 0,
        budget_ms: s.budget.as_millis(),
        failures: Vec::new(),
        assertions: Vec::new(),
        location,
        repro_cmd,
        artifact_dir: artifacts.display().to_string(),
        expected_failure: xf.as_ref().map(|x| x.id.clone()),
    };

    // An isolated database per scenario on PostgreSQL.
    let mut pg_db = None;
    if profile.uses_postgres() {
        match &env.pg {
            Some(pg) => match pg.create_db().await {
                Ok(url) => pg_db = Some(url),
                Err(e) => {
                    result.status = Status::Error;
                    result.failures.push(Failure::setup(format!("{e:#}")));
                    return RunOutput {
                        result,
                        transcripts: BTreeMap::new(),
                    };
                }
            },
            None => {
                result.status = Status::Error;
                result.failures.push(Failure::setup(
                    "the postgres profile needs PostgreSQL (none was provisioned)",
                ));
                return RunOutput {
                    result,
                    transcripts: BTreeMap::new(),
                };
            }
        }
    }

    let cx = Ctx::new(
        env.clone(),
        s.clone(),
        profile,
        root.clone(),
        artifacts.clone(),
        pg_db.clone(),
    );
    let run = s.run.clone().expect("run fn");
    let owned = Arc::new(crate::fakes::Owned::default());
    // A panic in the scenario is caught here, so its instances, stand-ins
    // and database still go through the teardown below.
    let body = tokio::time::timeout(
        s.budget,
        futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(crate::fakes::scoped(
            owned.clone(),
            {
                // Called inside the boundary: a callback that panics before
                // returning its future is caught too.
                let cx = cx.clone();
                async move { run(cx).await }
            },
        ))),
    )
    .await;
    let mut failures: Vec<Failure> = Vec::new();
    let mut setup_error = false;
    match body {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => {
            let f = report::classify(&e);
            setup_error = f.kind == FailureKind::Setup;
            failures.push(f);
        }
        Ok(Err(panic)) => {
            let what = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "a non-string payload".into());
            setup_error = true;
            failures.push(Failure::setup(format!("the scenario panicked: {what}")));
        }
        Err(_) => failures.push(Failure::timeout(format!(
            "the scenario did not finish within its budget of {:?}",
            s.budget
        ))),
    }

    // The guard: observe, stop, then the oracles.
    if !setup_error {
        let mut obs = Vec::new();
        for h in cx.instances() {
            obs.push(crate::oracles::observe(&h).await);
        }
        for (h, o) in cx.instances().iter().zip(obs.iter_mut()) {
            o.exit = h.finish().await;
        }
        let violations = crate::oracles::check_all(&cx, &obs).await;
        failures.extend(crate::oracles::failures(violations));
        if failures.is_empty() && env.check_goldens {
            failures.extend(crate::golden::compare(&cx, &env));
        }
        if failures.is_empty() {
            cx.transcript(
                "event_log",
                event_transcript(obs.iter().flat_map(|o| o.events.clone()).collect()),
            );
        }
    } else {
        for h in cx.instances() {
            let _ = h.finish().await;
        }
    }
    for f in &mut failures {
        if f.location.is_none() {
            f.location = Some(result.location.clone());
        }
    }

    result.assertions = cx.assertions();
    result.status = if setup_error {
        Status::Error
    } else if let Some(x) = &xf {
        match failures.first() {
            None => {
                failures.push(Failure::new(
                    FailureKind::Xpass,
                    format!(
                        "expected failure {} ({}) passed: the bug may be fixed; remove it from verify/expected_failures.toml",
                        x.id, x.summary
                    ),
                ));
                Status::Xpass
            }
            Some(f) if f.assertion.as_deref() == Some(x.assertion.as_str()) => {
                // Only the failures the entry lists may follow the named one.
                let others = failures[1..]
                    .iter()
                    .filter(|g| {
                        !g.assertion
                            .as_deref()
                            .is_some_and(|a| x.also.iter().any(|o| o == a))
                    })
                    .count();
                if others == 0 {
                    Status::Xfail
                } else {
                    failures.push(Failure::new(
                        FailureKind::Assertion,
                        format!(
                            "expected failure {} failed at its assertion, but {others} other failure(s) are not in its `also` list",
                            x.id
                        ),
                    ));
                    Status::Fail
                }
            }
            Some(_) => Status::Fail,
        }
    } else if failures.is_empty() {
        Status::Pass
    } else {
        Status::Fail
    };
    result.failures = failures;
    result.duration_ms = started.elapsed().as_millis();
    write_artifacts(&cx, &result);
    owned.stop_all();
    let transcripts = cx.transcripts();
    // Clean up passing runs unless asked to keep them.
    if result.ok() && !env.keep {
        let _ = std::fs::remove_dir_all(&root);
    }
    if let (Some(pg), Some(url)) = (&env.pg, &pg_db)
        && (result.ok() || !env.keep)
    {
        pg.drop_db(url).await;
    }
    RunOutput {
        result,
        transcripts,
    }
}

/// Events without the fields that vary between two runs of the same input.
fn strip_event(mut e: Value) -> Value {
    if let Some(o) = e.as_object_mut() {
        o.remove("at");
        o.remove("id");
        if let Some(Value::String(r)) = o.get_mut("reason") {
            *r = without_traceback(r);
        }
        if let Some(d) = o.get_mut("detail").and_then(Value::as_object_mut) {
            d.remove("next_attempt_at");
        }
    }
    e
}

/// A reason with its Python traceback replaced: the traceback names paths
/// and library lines of the host, and the engine cuts the whole text at a
/// fixed length, so only the sentence before it is comparable.
fn without_traceback(r: &str) -> String {
    match r.find("\nTraceback (most recent call last):") {
        Some(i) => format!("{}\n<TRACEBACK>", &r[..i]),
        None => r.to_string(),
    }
}

/// The events of a scenario as a transcript that does not depend on how
/// independent sources and loads interleave: grouped by source and load
/// (each load's own order kept), and load and record ids renumbered by first
/// appearance.
fn event_transcript(events: Vec<Value>) -> Value {
    let mut events: Vec<Value> = events.into_iter().map(strip_event).collect();
    // Stable: each load's own events keep their order.
    events.sort_by(|a, b| {
        let key = |e: &Value| {
            (
                e["source_id"].as_str().unwrap_or("").to_string(),
                e["load_id"].as_i64().unwrap_or(-1),
            )
        };
        key(a).cmp(&key(b))
    });
    let mut ids: std::collections::BTreeMap<(&'static str, i64), i64> = Default::default();
    let mut next: std::collections::BTreeMap<&'static str, i64> = Default::default();
    for e in &mut events {
        for field in ["load_id", "record_id"] {
            if let Some(n) = e.get(field).and_then(Value::as_i64) {
                let id = *ids.entry((field, n)).or_insert_with(|| {
                    let c = next.entry(field).or_insert(0);
                    *c += 1;
                    *c
                });
                e[field] = Value::from(id);
            }
        }
    }
    Value::Array(events)
}

fn write_artifacts(cx: &Ctx, result: &ScenarioResult) {
    let dir = cx.artifacts().to_path_buf();
    let jsonl = |name: &str, items: Vec<Value>| {
        let mut s = String::new();
        for i in items {
            s.push_str(&i.to_string());
            s.push('\n');
        }
        let _ = std::fs::write(dir.join(name), s);
    };
    jsonl(
        "api_trace.jsonl",
        cx.trace()
            .lock()
            .unwrap()
            .iter()
            .map(|c| serde_json::to_value(c).unwrap_or(Value::Null))
            .collect(),
    );
    let mut hfs = Vec::new();
    for h in cx.hfs_list() {
        for r in h.all.all() {
            hfs.push(serde_json::to_value(&r).unwrap_or(Value::Null));
        }
    }
    jsonl("hfs_requests.jsonl", hfs);
    let mut hooks = Vec::new();
    for w in cx.webhooks() {
        for r in w.server.journal.all() {
            hooks.push(serde_json::to_value(&r).unwrap_or(Value::Null));
        }
    }
    jsonl("webhooks.jsonl", hooks);
    let mut other = Vec::new();
    for s in cx.servers() {
        if s.name().starts_with("hfs") || s.name() == "webhook" {
            continue;
        }
        for r in s.requests() {
            other.push(serde_json::to_value(&r).unwrap_or(Value::Null));
        }
    }
    jsonl("stand_in_requests.jsonl", other);
    for h in cx.instances() {
        let _ = std::fs::copy(
            h.path("hie.yaml"),
            dir.join(format!("{}.hie.yaml", h.name())),
        );
    }
    if cx.instances().len() == 1 {
        let h = &cx.instances()[0];
        // An instance named `hie` already logs to `hie.log` here: copying
        // a file onto itself would empty it.
        if h.log_file() != dir.join("hie.log") {
            let _ = std::fs::copy(h.log_file(), dir.join("hie.log"));
        }
        let _ = std::fs::copy(h.path("hie.yaml"), dir.join("hie.yaml"));
    }
    let _ = std::fs::write(
        dir.join("result.json"),
        serde_json::to_vec_pretty(result).unwrap_or_default(),
    );
    let notes = cx.notes();
    if !notes.is_empty() {
        let _ = std::fs::write(dir.join("notes.txt"), notes.join("\n"));
    }
}

/// Builds the final report and prints its summary.
pub fn finish_report(
    results: Vec<ScenarioResult>,
    target: &str,
    tier: Option<&str>,
    started: Instant,
    notes: Vec<String>,
) -> RunReport {
    RunReport {
        tier: tier.map(str::to_string),
        target: target.to_string(),
        started_at: chrono::Utc::now().to_rfc3339(),
        duration_ms: started.elapsed().as_millis(),
        results,
        notes,
    }
}

pub fn default_jobs() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(8)
}

/// Where a run's results go for `coverage`. `HIE_VERIFY_RESULTS_DIR` moves
/// them (`mutate` does, so a mutant's passes never count as coverage).
pub fn results_path(repo: &std::path::Path, tag: &str) -> PathBuf {
    std::env::var_os("HIE_VERIFY_RESULTS_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo.join("target/hie-verify/results"))
        .join(format!("{tag}.json"))
}

pub fn budget_note(tier: crate::registry::Tier, took: Duration) -> Option<String> {
    tier.budget().map(|b| {
        if took <= b {
            format!(
                "tier {} took {:.1} s, within its budget of {} s",
                tier.name(),
                took.as_secs_f64(),
                b.as_secs()
            )
        } else {
            format!(
                "tier {} took {:.1} s, OVER its budget of {} s",
                tier.name(),
                took.as_secs_f64(),
                b.as_secs()
            )
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn event_transcript_ignores_source_interleaving() {
        let a = json!({"source_id": "a", "load_id": 7, "kind": "load.received"});
        let b = json!({"source_id": "b", "load_id": 3, "kind": "load.received"});
        let one = event_transcript(vec![a.clone(), b.clone()]);
        let mut a2 = a.clone();
        a2["load_id"] = json!(4);
        let mut b2 = b.clone();
        b2["load_id"] = json!(9);
        let two = event_transcript(vec![b2, a2]);
        assert_eq!(one, two);
    }

    #[test]
    fn tracebacks_are_cut() {
        let r = "boom\nTraceback (most recent call last):\n  File \"/x/y.py\"";
        assert_eq!(without_traceback(r), "boom\n<TRACEBACK>");
    }
}

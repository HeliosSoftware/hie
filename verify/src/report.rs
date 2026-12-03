//! Outcomes, failures and the report: text, JSON, NDJSON and JUnit.

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Why a scenario failed. Exit 1 for every kind but `Setup`, which is exit 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    Assertion,
    GoldenDiff,
    OracleViolation,
    DiffRegression,
    Timeout,
    Xpass,
    Setup,
}

impl fmt::Display for FailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            FailureKind::Assertion => "assertion",
            FailureKind::GoldenDiff => "golden_diff",
            FailureKind::OracleViolation => "oracle_violation",
            FailureKind::DiffRegression => "diff_regression",
            FailureKind::Timeout => "timeout",
            FailureKind::Xpass => "xpass",
            FailureKind::Setup => "setup",
        };
        f.write_str(s)
    }
}

/// One failure, with what an agent needs to act on it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Failure {
    pub kind: FailureKind,
    /// The named assertion (or oracle) that failed.
    pub assertion: Option<String>,
    pub message: String,
    /// `verify/src/scenarios/<file>.rs:<line>` of the failing check.
    pub location: Option<String>,
    /// JSON-path differences, `$.a.b: expected X, got Y`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub json_diff: Vec<String>,
}

impl Failure {
    pub fn new(kind: FailureKind, message: impl Into<String>) -> Self {
        Failure {
            kind,
            assertion: None,
            message: message.into(),
            location: None,
            json_diff: Vec::new(),
        }
    }

    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.assertion = Some(name.into());
        self
    }

    pub fn at(mut self, location: impl Into<String>) -> Self {
        self.location = Some(location.into());
        self
    }

    pub fn diff(mut self, d: Vec<String>) -> Self {
        self.json_diff = d;
        self
    }

    pub fn setup(message: impl Into<String>) -> Self {
        Failure::new(FailureKind::Setup, message)
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Failure::new(FailureKind::Timeout, message)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]", self.kind)?;
        if let Some(a) = &self.assertion {
            write!(f, " {a}:")?;
        }
        write!(f, " {}", self.message)?;
        if let Some(l) = &self.location {
            write!(f, " ({l})")?;
        }
        for d in self.json_diff.iter().take(20) {
            write!(f, "\n      {d}")?;
        }
        if self.json_diff.len() > 20 {
            write!(f, "\n      ... {} more", self.json_diff.len() - 20)?;
        }
        Ok(())
    }
}

impl std::error::Error for Failure {}

/// Turns any scenario error into a failure: a `Failure` keeps its kind, a
/// setup error stays a setup error, anything else is an assertion failure.
pub fn classify(err: &anyhow::Error) -> Failure {
    if let Some(f) = err.downcast_ref::<Failure>() {
        return f.clone();
    }
    for cause in err.chain() {
        if let Some(f) = cause.downcast_ref::<Failure>() {
            let mut f = f.clone();
            f.message = format!("{err:#}");
            return f;
        }
    }
    Failure::new(FailureKind::Assertion, format!("{err:#}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Pass,
    Fail,
    /// Failed exactly at its registered expected failure.
    Xfail,
    /// Expected to fail and passed: a failure of the run.
    Xpass,
    /// Environment or harness error.
    Error,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssertionRec {
    pub name: String,
    pub passed: bool,
}

/// The result of one scenario in one profile (one attempt).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub scenario: String,
    pub profile: String,
    pub capabilities: Vec<String>,
    pub status: Status,
    pub attempt: u32,
    pub duration_ms: u128,
    pub budget_ms: u128,
    pub failures: Vec<Failure>,
    pub assertions: Vec<AssertionRec>,
    pub location: String,
    pub repro_cmd: String,
    pub artifact_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_failure: Option<String>,
}

impl ScenarioResult {
    pub fn ok(&self) -> bool {
        matches!(self.status, Status::Pass | Status::Xfail)
    }

    /// A run that could not be judged (status `error`).
    pub fn error(scenario: &str, profile: &str, message: String) -> ScenarioResult {
        ScenarioResult {
            scenario: scenario.to_string(),
            profile: profile.to_string(),
            capabilities: Vec::new(),
            status: Status::Error,
            attempt: 0,
            duration_ms: 0,
            budget_ms: 0,
            failures: vec![Failure::setup(message)],
            assertions: Vec::new(),
            location: String::new(),
            repro_cmd: String::new(),
            artifact_dir: String::new(),
            expected_failure: None,
        }
    }
}

/// Every result of one invocation, written to `results.json` for `coverage`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunReport {
    pub tier: Option<String>,
    pub target: String,
    pub started_at: String,
    pub duration_ms: u128,
    pub results: Vec<ScenarioResult>,
    #[serde(default)]
    pub notes: Vec<String>,
}

impl RunReport {
    pub fn exit_code(&self) -> i32 {
        if self.results.iter().any(|r| r.status == Status::Error) {
            return 2;
        }
        if self.results.iter().any(|r| !r.ok()) {
            return 1;
        }
        0
    }

    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(path, serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }

    pub fn load(path: &Path) -> anyhow::Result<RunReport> {
        Ok(serde_json::from_slice(&std::fs::read(path)?)?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Text,
    Json,
    Ndjson,
}

impl Format {
    pub fn parse(s: &str) -> Option<Format> {
        Some(match s {
            "text" => Format::Text,
            "json" => Format::Json,
            "ndjson" => Format::Ndjson,
            _ => return None,
        })
    }
}

/// Prints one result as it finishes (text and NDJSON stream; JSON waits).
pub fn print_result(format: Format, r: &ScenarioResult) {
    match format {
        Format::Text => {
            let tag = match r.status {
                Status::Pass => "PASS ",
                Status::Fail => "FAIL ",
                Status::Xfail => "XFAIL",
                Status::Xpass => "XPASS",
                Status::Error => "ERROR",
            };
            println!(
                "{tag} {:<58} {:<10} {:>6} ms",
                r.scenario, r.profile, r.duration_ms
            );
            if !matches!(r.status, Status::Pass) {
                for f in &r.failures {
                    println!("      {f}");
                }
                if !matches!(r.status, Status::Xfail) {
                    // A result of the tool itself has no location, repro or
                    // artifacts.
                    for (k, v) in [
                        ("at", &r.location),
                        ("repro:", &r.repro_cmd),
                        ("artifacts:", &r.artifact_dir),
                    ] {
                        if !v.is_empty() {
                            println!("      {k} {v}");
                        }
                    }
                }
            }
        }
        Format::Ndjson => {
            if let Ok(s) = serde_json::to_string(r) {
                println!("{s}");
            }
        }
        Format::Json => {}
    }
}

pub fn print_summary(format: Format, report: &RunReport, budget: Option<Duration>) {
    match format {
        Format::Json => {
            if let Ok(s) = serde_json::to_string_pretty(report) {
                println!("{s}");
            }
        }
        Format::Ndjson => {
            let summary = summary_json(report, budget);
            println!("{summary}");
        }
        Format::Text => {
            let count = |s: Status| report.results.iter().filter(|r| r.status == s).count();
            println!();
            println!(
                "{} scenario runs: {} passed, {} failed, {} expected failures, {} unexpected passes, {} errors in {:.1} s{}",
                report.results.len(),
                count(Status::Pass),
                count(Status::Fail),
                count(Status::Xfail),
                count(Status::Xpass),
                count(Status::Error),
                report.duration_ms as f64 / 1000.0,
                budget
                    .map(|b| format!(" (budget {} s)", b.as_secs()))
                    .unwrap_or_default()
            );
            for n in &report.notes {
                println!("note: {n}");
            }
        }
    }
}

fn summary_json(report: &RunReport, budget: Option<Duration>) -> serde_json::Value {
    let count = |s: Status| report.results.iter().filter(|r| r.status == s).count();
    serde_json::json!({
        "summary": true,
        "runs": report.results.len(),
        "passed": count(Status::Pass),
        "failed": count(Status::Fail),
        "xfail": count(Status::Xfail),
        "xpass": count(Status::Xpass),
        "errors": count(Status::Error),
        "duration_ms": report.duration_ms,
        "budget_ms": budget.map(|b| b.as_millis()),
        "notes": report.notes,
        "exit_code": report.exit_code(),
    })
}

/// JUnit XML, one testcase per scenario run.
pub fn write_junit(report: &RunReport, path: &PathBuf) -> anyhow::Result<()> {
    let mut out = String::new();
    let failures = report.results.iter().filter(|r| !r.ok()).count();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str(&format!(
        "<testsuite name=\"hie-verify\" tests=\"{}\" failures=\"{}\" time=\"{:.3}\">\n",
        report.results.len(),
        failures,
        report.duration_ms as f64 / 1000.0
    ));
    for r in &report.results {
        out.push_str(&format!(
            "  <testcase classname=\"{}\" name=\"{}\" time=\"{:.3}\">\n",
            xml(&r.profile),
            xml(&r.scenario),
            r.duration_ms as f64 / 1000.0
        ));
        match r.status {
            Status::Pass => {}
            Status::Xfail => out.push_str("    <skipped message=\"expected failure\"/>\n"),
            _ => {
                let msg = r
                    .failures
                    .iter()
                    .map(|f| f.to_string())
                    .collect::<Vec<_>>()
                    .join("\n");
                let kind = r
                    .failures
                    .first()
                    .map(|f| f.kind.to_string())
                    .unwrap_or_default();
                out.push_str(&format!(
                    "    <failure type=\"{}\" message=\"{}\">{}\nrepro: {}\nartifacts: {}</failure>\n",
                    xml(&kind),
                    xml(msg.lines().next().unwrap_or_default()),
                    xml(&msg),
                    xml(&r.repro_cmd),
                    xml(&r.artifact_dir)
                ));
            }
        }
        out.push_str("  </testcase>\n");
    }
    out.push_str("</testsuite>\n");
    std::fs::write(path, out)?;
    Ok(())
}

fn xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

//! JSON-path differences, and the differential mode: the same scenarios,
//! seeds and fault schedules against a baseline and a candidate, compared on
//! their normalised transcripts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Every difference between two JSON values, as `$.path: expected X, got Y`.
pub fn json_diff(expected: &Value, actual: &Value) -> Vec<String> {
    deltas(expected, actual)
        .iter()
        .map(Delta::describe)
        .collect()
}

/// One difference: where, and the values on each side (`None`: absent).
#[derive(Clone, Debug, PartialEq)]
pub struct Delta {
    pub path: String,
    pub old: Option<Value>,
    pub new: Option<Value>,
}

impl Delta {
    pub fn describe(&self) -> String {
        let p = &self.path;
        match (&self.old, &self.new) {
            (Some(e), None) => format!("{p}: expected {}, missing", short(e)),
            (None, Some(a)) => format!("{p}: unexpected {}", short(a)),
            (Some(Value::String(e)), Some(Value::String(a))) => {
                let (x, y) = around_first_difference(e, a);
                format!("{p}: expected {x}, got {y}")
            }
            (Some(e), Some(a)) => format!("{p}: expected {}, got {}", short(e), short(a)),
            (None, None) => format!("{p}: no difference"),
        }
    }
}

/// Every difference between two JSON values.
pub fn deltas(expected: &Value, actual: &Value) -> Vec<Delta> {
    let mut out = Vec::new();
    walk("$", expected, actual, &mut out);
    out
}

fn short(v: &Value) -> String {
    let s = v.to_string();
    if s.len() > 160 {
        format!(
            "{}…",
            &s[..s.char_indices().nth(160).map(|(i, _)| i).unwrap_or(s.len())]
        )
    } else {
        s
    }
}

fn walk(path: &str, e: &Value, a: &Value, out: &mut Vec<Delta>) {
    let delta = |p: String, old: Option<&Value>, new: Option<&Value>| Delta {
        path: p,
        old: old.cloned(),
        new: new.cloned(),
    };
    match (e, a) {
        (Value::Object(eo), Value::Object(ao)) => {
            for (k, ev) in eo {
                let p = format!("{path}.{k}");
                match ao.get(k) {
                    Some(av) => walk(&p, ev, av, out),
                    None => out.push(delta(p, Some(ev), None)),
                }
            }
            for (k, av) in ao {
                if !eo.contains_key(k) {
                    out.push(delta(format!("{path}.{k}"), None, Some(av)));
                }
            }
        }
        (Value::Array(ea), Value::Array(aa)) => {
            for i in 0..ea.len().max(aa.len()) {
                let p = format!("{path}[{i}]");
                match (ea.get(i), aa.get(i)) {
                    (Some(x), Some(y)) => walk(&p, x, y, out),
                    (x, y) if x.is_some() || y.is_some() => out.push(delta(p, x, y)),
                    _ => {}
                }
            }
        }
        _ if e == a => {}
        _ => out.push(delta(path.to_string(), Some(e), Some(a))),
    }
}

/// Two long strings cut around where they first differ, so the difference
/// shows instead of a shared prefix.
fn around_first_difference(e: &str, a: &str) -> (String, String) {
    const BEFORE: usize = 40;
    const SPAN: usize = 160;
    let first = e
        .char_indices()
        .zip(a.chars())
        .find(|((_, x), y)| x != y)
        .map(|((i, _), _)| i)
        .unwrap_or_else(|| e.len().min(a.len()));
    let cut = |s: &str| {
        let start = s[..first.min(s.len())]
            .char_indices()
            .rev()
            .nth(BEFORE)
            .map(|(i, _)| i)
            .unwrap_or(0);
        let tail = &s[start..];
        let end = tail
            .char_indices()
            .nth(SPAN)
            .map(|(i, _)| i)
            .unwrap_or(tail.len());
        let mut out = String::new();
        if start > 0 {
            out.push('…');
        }
        out.push_str(&tail[..end]);
        if end < tail.len() {
            out.push('…');
        }
        serde_json::to_string(&out).unwrap_or(out)
    };
    if e.chars().count() <= SPAN && a.chars().count() <= SPAN {
        return (
            serde_json::to_string(e).unwrap_or_default(),
            serde_json::to_string(a).unwrap_or_default(),
        );
    }
    (cut(e), cut(a))
}

/// Differences where `expected`'s members are missing or different in
/// `actual`; members only in `actual` are fine.
pub fn subset_diff(path: &str, expected: &Value, actual: &Value, out: &mut Vec<String>) {
    match (expected, actual) {
        (Value::Object(eo), Value::Object(ao)) => {
            for (k, ev) in eo {
                let p = format!("{path}.{k}");
                match ao.get(k) {
                    Some(av) => subset_diff(&p, ev, av, out),
                    None => out.push(format!("{p}: expected {}, missing", short(ev))),
                }
            }
        }
        _ if expected == actual => {}
        _ => out.push(format!(
            "{path}: expected {}, got {}",
            short(expected),
            short(actual)
        )),
    }
}

/// An intended difference between the baseline and the candidate.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AllowedDelta {
    pub scenario: String,
    #[serde(default)]
    pub profile: Option<String>,
    /// A JSON path prefix in the transcript (`golden.hfs_requests[0].body`).
    pub field: String,
    /// The exact baseline value (absent: any; `null`: JSON null).
    #[serde(default, deserialize_with = "present")]
    pub old: Option<Value>,
    /// The exact candidate value (absent: any; `null`: JSON null).
    #[serde(default, deserialize_with = "present")]
    pub new: Option<Value>,
    #[serde(default)]
    pub reason: String,
}

/// A field that is present is `Some`, even when it is `null`.
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct AllowFile {
    #[serde(default)]
    pub allow: Vec<AllowedDelta>,
}

pub fn load_allow(path: Option<&Path>) -> Result<AllowFile> {
    match path {
        None => Ok(AllowFile::default()),
        Some(p) => {
            let text =
                std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
            Ok(serde_yaml::from_str(&text)?)
        }
    }
}

/// The transcripts of one side: `scenario/profile` → name → value.
pub type Transcripts = BTreeMap<String, BTreeMap<String, Value>>;

#[derive(Clone, Debug, Serialize)]
pub struct DiffFinding {
    pub scenario: String,
    pub profile: String,
    pub transcript: String,
    pub differences: Vec<String>,
}

/// Compares two sides. Returns the unexpected differences and the scenarios
/// only one side has.
pub fn compare(
    base: &Transcripts,
    cand: &Transcripts,
    allow: &AllowFile,
) -> (Vec<DiffFinding>, Vec<String>) {
    let mut findings = Vec::new();
    let mut only = Vec::new();
    for (key, ct) in cand {
        let Some(bt) = base.get(key) else {
            only.push(format!(
                "{key}: new in the candidate (absent from the baseline)"
            ));
            continue;
        };
        let (scenario, profile) = key.split_once('/').unwrap_or((key, ""));
        let names: std::collections::BTreeSet<&String> = bt.keys().chain(ct.keys()).collect();
        for name in names {
            // A transcript only one side has is absent on the other, which an
            // allow-list `null` does not stand for.
            let all = match (bt.get(name), ct.get(name)) {
                (Some(e), Some(a)) => deltas(e, a),
                (e, a) => vec![Delta {
                    path: "$".into(),
                    old: e.cloned(),
                    new: a.cloned(),
                }],
            };
            let diffs: Vec<String> = all
                .iter()
                .filter(|d| !allowed(allow, scenario, profile, name, d))
                .map(Delta::describe)
                .collect();
            if !diffs.is_empty() {
                findings.push(DiffFinding {
                    scenario: scenario.to_string(),
                    profile: profile.to_string(),
                    transcript: name.clone(),
                    differences: diffs,
                });
            }
        }
    }
    for key in base.keys() {
        if !cand.contains_key(key) {
            only.push(format!("{key}: only in the baseline"));
        }
    }
    (findings, only)
}

/// Whether `path` is `field` or lies under it (a whole segment, so `$.a`
/// covers `$.a.b` and `$.a[0]` but not `$.ab`).
fn under(path: &str, field: &str) -> bool {
    path == field
        || path
            .strip_prefix(field)
            .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('['))
}

/// Whether an allow-list entry covers this difference: same scenario (and
/// profile when given), a path at or under `field` (the transcript's name,
/// then the path inside it), and the exact old and new values when given.
fn allowed(allow: &AllowFile, scenario: &str, profile: &str, name: &str, d: &Delta) -> bool {
    allow.allow.iter().any(|a| {
        let field = format!("$.{}", a.field.trim_start_matches("$."));
        let named = format!("$.{name}{}", d.path.trim_start_matches('$'));
        a.scenario == scenario
            && a.profile.as_deref().is_none_or(|p| p == profile)
            && under(&named, &field)
            && a.old.as_ref().is_none_or(|o| d.old.as_ref() == Some(o))
            && a.new.as_ref().is_none_or(|n| d.new.as_ref() == Some(n))
    })
}

/// Resolves `--baseline <ref|path>` to a binary and its bundle directory,
/// building a ref in a scratch worktree cached by SHA.
pub fn resolve_baseline(
    repo: &Path,
    spec: &str,
    features_off: bool,
) -> Result<(PathBuf, PathBuf, String)> {
    // Scenarios start the engine from their own directories: a path is made
    // absolute here.
    let p = &if Path::new(spec).exists() {
        std::path::absolute(spec).with_context(|| format!("resolving {spec}"))?
    } else {
        PathBuf::from(spec)
    };
    // A prebuilt baseline is one build: the no-secrets profile needs its
    // own, which only a ref can provide.
    if features_off && p.exists() {
        bail!(
            "--baseline {spec}: the no-secrets profile needs a --no-default-features build; give a git ref, or leave the no-secrets profile out"
        );
    }
    if p.is_file() {
        let bundle = p
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        let bundle = if bundle.join("hie_runtime").is_dir() {
            bundle
        } else {
            repo.to_path_buf()
        };
        return Ok((p.to_path_buf(), bundle, spec.to_string()));
    }
    if p.is_dir() && p.join("hie").is_file() {
        return Ok((p.join("hie"), p.to_path_buf(), spec.to_string()));
    }
    let out = std::process::Command::new("git")
        .args(["rev-parse", "--verify", &format!("{spec}^{{commit}}")])
        .current_dir(repo)
        .output()?;
    if !out.status.success() {
        bail!("--baseline {spec}: not a file, a directory with `hie`, or a git ref");
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let dir = repo.join("target/hie-verify-baselines").join(&sha);
    let tree = dir.join("src");
    if !tree.join("Cargo.toml").is_file() {
        std::fs::create_dir_all(&dir)?;
        let _ = std::process::Command::new("git")
            .args(["worktree", "prune"])
            .current_dir(repo)
            .status();
        let st = std::process::Command::new("git")
            .args([
                "worktree",
                "add",
                "--detach",
                &tree.display().to_string(),
                &sha,
            ])
            .current_dir(repo)
            // Its summary would land in a JSON report on stdout.
            .stdout(std::process::Stdio::null())
            .status()?;
        if !st.success() {
            bail!("could not check out {sha} into {}", tree.display());
        }
    }
    // The checkout sits under this workspace's target/. A version from
    // before the workspace has no [workspace] table of its own, and cargo
    // would take it for a member of this one: give the scratch copy one.
    let manifest = tree.join("Cargo.toml");
    let text = std::fs::read_to_string(&manifest)?;
    if !text.lines().any(|l| l.trim() == "[workspace]") {
        std::fs::write(&manifest, format!("{text}\n[workspace]\n"))?;
    }
    // The two feature sets build into separate directories: one would
    // overwrite the other's `debug/hie`.
    let target_dir = dir.join(if features_off {
        "target-no-secrets"
    } else {
        "target"
    });
    let mut cmd = std::process::Command::new("cargo");
    cmd.args(["build", "--bin", "hie", "-p", "helios-hie", "--target-dir"])
        .arg(&target_dir)
        .current_dir(&tree);
    if features_off {
        cmd.arg("--no-default-features");
    }
    eprintln!(
        "hie-verify: building the baseline {sha} in {}",
        tree.display()
    );
    let st = cmd.status()?;
    if !st.success() {
        bail!("building the baseline {sha} failed");
    }
    Ok((target_dir.join("debug/hie"), tree, sha))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_strings_show_where_they_differ() {
        let base = "x".repeat(300);
        let e = serde_json::json!(format!("{base}AAA tail"));
        let a = serde_json::json!(format!("{base}BBB tail"));
        let d = json_diff(&e, &a);
        assert_eq!(d.len(), 1);
        assert!(d[0].contains("AAA") && d[0].contains("BBB"), "{}", d[0]);
    }

    /// An allow-list entry covers its own field and values only: not a
    /// sibling sharing a prefix, not other old or new values.
    #[test]
    fn allow_list_matches_fields_and_values_exactly() {
        let allow = |field: &str, old: Option<Value>, new: Option<Value>| AllowFile {
            allow: vec![AllowedDelta {
                scenario: "s".into(),
                profile: None,
                field: field.into(),
                old,
                new,
                reason: String::new(),
            }],
        };
        let d = |path: &str, old: i64, new: i64| Delta {
            path: path.into(),
            old: Some(old.into()),
            new: Some(new.into()),
        };
        let a = allow("t.a", Some(0.into()), Some(1.into()));
        assert!(allowed(&a, "s", "sqlite", "t", &d("$.a", 0, 1)));
        assert!(!allowed(&a, "s", "sqlite", "t", &d("$.ab", 0, 1)));
        assert!(!allowed(&a, "s", "sqlite", "t", &d("$.a", 0, 10)));
        assert!(!allowed(&a, "s", "sqlite", "t", &d("$.a", 5, 1)));
        assert!(!allowed(&a, "other", "sqlite", "t", &d("$.a", 0, 1)));
        let any = allow("t.a", None, None);
        assert!(allowed(&any, "s", "sqlite", "t", &d("$.a.b", 3, 4)));
        assert!(allowed(&any, "s", "sqlite", "t", &d("$.a[2]", 3, 4)));
        assert!(!allowed(&any, "s", "sqlite", "u", &d("$.a", 3, 4)));
    }

    /// `old: null` in the YAML means the value null, not any value.
    #[test]
    fn explicit_null_is_a_value() {
        let f: AllowFile =
            serde_yaml::from_str("allow:\n  - {scenario: s, field: t.a, old: null}\n").unwrap();
        assert_eq!(f.allow[0].old, Some(Value::Null));
        assert_eq!(f.allow[0].new, None);
        let d = Delta {
            path: "$.a".into(),
            old: Some(1.into()),
            new: Some(2.into()),
        };
        assert!(!allowed(&f, "s", "sqlite", "t", &d));
    }

    /// A transcript the candidate no longer records is a difference that an
    /// allow-list `new: null` does not cover (null is a value, not absence).
    #[test]
    fn missing_transcript_is_not_an_allowed_null() {
        let side = |t: Option<Value>| -> Transcripts {
            let mut m = BTreeMap::new();
            if let Some(v) = t {
                m.insert("t".to_string(), v);
            }
            BTreeMap::from([("s/sqlite".to_string(), m)])
        };
        let f: AllowFile =
            serde_yaml::from_str("allow:\n  - {scenario: s, field: t, new: null}\n").unwrap();
        let (findings, _) = compare(&side(Some(serde_json::json!({"a": 1}))), &side(None), &f);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].transcript, "t");
        let (findings, _) = compare(
            &side(Some(serde_json::json!({"a": 1}))),
            &side(Some(Value::Null)),
            &f,
        );
        assert!(findings.is_empty(), "{findings:?}");
    }
}

//! Normalised golden snapshots: `verify/goldens/<scenario>.snap.json`, with an
//! optional per-profile override `<scenario>.<profile>.snap.json`. Rewritten
//! only for scenarios named with `--update-goldens`, after their assertions
//! and oracles passed; CI runs with them locked.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;

use crate::harness::{Ctx, RunEnv};
use crate::report::{Failure, FailureKind};

pub fn file_for(env: &RunEnv, scenario: &str, profile: Option<&str>) -> PathBuf {
    let dir = env.repo.join("verify/goldens");
    match profile {
        Some(p) => dir.join(format!("{scenario}.{p}.snap.json")),
        None => dir.join(format!("{scenario}.snap.json")),
    }
}

pub fn compare(cx: &Ctx, env: &RunEnv) -> Vec<Failure> {
    let goldens = cx.goldens();
    if goldens.is_empty() {
        return Vec::new();
    }
    let id = cx.id();
    let profile_file = file_for(env, id, Some(cx.profile().name()));
    let shared = file_for(env, id, None);
    let path = if profile_file.exists() {
        profile_file
    } else {
        shared.clone()
    };
    let update = env.update_all_goldens || env.update_goldens.contains(id);
    if update {
        let target = if path.exists() { path } else { shared };
        let text = serde_json::to_string_pretty(&goldens).unwrap_or_default() + "\n";
        if let Some(d) = target.parent() {
            let _ = std::fs::create_dir_all(d);
        }
        if let Err(e) = std::fs::write(&target, text) {
            return vec![Failure::setup(format!("writing {}: {e}", target.display()))];
        }
        cx.note(format!("golden written: {}", target.display()));
        return Vec::new();
    }
    let Ok(text) = std::fs::read_to_string(&path) else {
        return vec![
            Failure::new(
                FailureKind::GoldenDiff,
                format!(
                    "no golden at {}; review the transcript and run with --update-goldens {id}",
                    path.display()
                ),
            )
            .named("golden"),
        ];
    };
    let stored: BTreeMap<String, Value> = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            return vec![
                Failure::new(
                    FailureKind::GoldenDiff,
                    format!("{} is not valid JSON: {e}", path.display()),
                )
                .named("golden"),
            ];
        }
    };
    let mut out = Vec::new();
    let names: std::collections::BTreeSet<&String> = stored.keys().chain(goldens.keys()).collect();
    for name in names {
        let e = stored.get(name).cloned().unwrap_or(Value::Null);
        let a = goldens.get(name).cloned().unwrap_or(Value::Null);
        let d = crate::diff::json_diff(&e, &a);
        if !d.is_empty() {
            out.push(
                Failure::new(
                    FailureKind::GoldenDiff,
                    format!("transcript {name} differs from {}", path.display()),
                )
                .named(format!("golden:{name}"))
                .diff(d),
            );
        }
    }
    out
}

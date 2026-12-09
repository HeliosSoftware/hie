//! The curated mutation kill-set: each `verify/mutations/*.patch` breaks one
//! contract in `src/`; `cargo verify mutate` applies it in a disposable
//! worktree, builds that engine, runs the scenarios its header names, and
//! requires them to fail. Target: every mutant killed.
//!
//! Header lines of a patch (before its first `diff --git`):
//! ```text
//! # mutation: bypass a scope check
//! # scenario: auth.scope.read_cannot_manage
//! # profile: sqlite
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

#[derive(Debug)]
pub struct Mutation {
    pub name: String,
    pub path: PathBuf,
    pub title: String,
    pub scenarios: Vec<String>,
    pub profile: String,
}

pub fn load(repo: &Path) -> Result<Vec<Mutation>> {
    let dir = repo.join("verify/mutations");
    let mut out = Vec::new();
    let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|e| e == "patch"))
        .collect();
    entries.sort();
    for p in entries {
        let text = std::fs::read_to_string(&p)?;
        let mut m = Mutation {
            name: p.file_stem().unwrap().to_string_lossy().into_owned(),
            path: p.clone(),
            title: String::new(),
            scenarios: Vec::new(),
            profile: "sqlite".into(),
        };
        for line in text.lines() {
            if line.starts_with("diff --git") {
                break;
            }
            if let Some(v) = line.strip_prefix("# mutation:") {
                m.title = v.trim().to_string();
            } else if let Some(v) = line.strip_prefix("# scenario:") {
                m.scenarios.push(v.trim().to_string());
            } else if let Some(v) = line.strip_prefix("# profile:") {
                m.profile = v.trim().to_string();
            }
        }
        if m.scenarios.is_empty() {
            bail!("{} names no `# scenario:`", p.display());
        }
        out.push(m);
    }
    Ok(out)
}

fn git(dir: &Path, args: &[&str]) -> Result<()> {
    let st = Command::new("git").args(args).current_dir(dir).status()?;
    if !st.success() {
        bail!("git {} failed in {}", args.join(" "), dir.display());
    }
    Ok(())
}

pub async fn run(repo: &Path, only: &[String], log: &str) -> Result<i32> {
    let muts: Vec<Mutation> = load(repo)?
        .into_iter()
        .filter(|m| only.is_empty() || only.contains(&m.name))
        .collect();
    if muts.is_empty() {
        bail!("no mutation selected");
    }
    let base = repo.join("target/hie-verify/mutants");
    let tree = base.join("tree");
    let target_dir = base.join("target");
    std::fs::create_dir_all(&base)?;
    if !tree.join("Cargo.toml").exists() {
        let _ = Command::new("git")
            .args(["worktree", "prune"])
            .current_dir(repo)
            .status();
        git(
            repo,
            &[
                "worktree",
                "add",
                "--detach",
                &tree.display().to_string(),
                "HEAD",
            ],
        )?;
    }
    // The mutants start from the engine as it is in this checkout, committed
    // or not: `src/` and the manifests are copied over the worktree.
    git(&tree, &["checkout", "--detach", "-q", "HEAD"])?;
    let head = String::from_utf8(
        Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(repo)
            .output()?
            .stdout,
    )?;
    git(&tree, &["reset", "--hard", "-q", head.trim()])?;
    let me = std::env::current_exe()?;
    let results = base.join("results");
    let mut killed = 0;
    let mut survived = Vec::new();
    let mut errors = Vec::new();
    // Control: every selected scenario passes on the engine as it is, so a
    // failure under a mutant is the mutant's doing.
    git(&tree, &["reset", "--hard", "-q"])?;
    git(&tree, &["clean", "-fdq", "src"])?;
    sync_src(repo, &tree)?;
    let mut by_profile: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
    for m in &muts {
        let list = by_profile.entry(m.profile.as_str()).or_default();
        for s in &m.scenarios {
            if !list.contains(&s.as_str()) {
                list.push(s);
            }
        }
    }
    for (profile, scenarios) in &by_profile {
        let Some(bin) = build(&tree, &target_dir, *profile == "no-secrets")? else {
            errors.push(format!("control ({profile}): the engine does not build"));
            continue;
        };
        let (code, tail) = run_scenarios(&me, repo, &bin, profile, scenarios, log, &results)?;
        if code != 0 {
            errors.push(format!(
                "control ({profile}): the scenarios fail without a mutation (exit {code}), so a kill would prove nothing: {tail}"
            ));
        }
    }
    if !errors.is_empty() {
        for e in &errors {
            println!("error: {e}");
        }
        return Ok(2);
    }
    for m in &muts {
        git(&tree, &["reset", "--hard", "-q"])?;
        git(&tree, &["clean", "-fdq", "src"])?;
        sync_src(repo, &tree)?;
        let st = Command::new("git")
            .args(["apply", "--whitespace=nowarn"])
            .arg(&m.path)
            .current_dir(&tree)
            .status()?;
        if !st.success() {
            errors.push(format!("{}: the patch no longer applies to src/", m.name));
            continue;
        }
        let Some(bin) = build(&tree, &target_dir, m.profile == "no-secrets")? else {
            errors.push(format!("{}: the mutant does not build", m.name));
            continue;
        };
        let scenarios: Vec<&str> = m.scenarios.iter().map(String::as_str).collect();
        let (code, tail) = run_scenarios(&me, repo, &bin, &m.profile, &scenarios, log, &results)?;
        match code {
            1 => {
                killed += 1;
                println!("KILLED   {:<44} {}", m.name, m.title);
            }
            0 => {
                survived.push(m.name.clone());
                println!(
                    "SURVIVED {:<44} {} (scenarios: {})",
                    m.name,
                    m.title,
                    m.scenarios.join(", ")
                );
            }
            _ => {
                errors.push(format!(
                    "{}: the run failed to set up (exit {code}): {tail}",
                    m.name
                ));
            }
        }
    }
    git(&tree, &["reset", "--hard", "-q"])?;
    println!(
        "\nmutation kill-set: {killed}/{} killed{}",
        muts.len(),
        if survived.is_empty() {
            String::new()
        } else {
            format!(", survived: {}", survived.join(", "))
        }
    );
    for e in &errors {
        println!("error: {e}");
    }
    Ok(if !errors.is_empty() {
        2
    } else if survived.is_empty() {
        0
    } else {
        1
    })
}

/// Builds the engine in `tree`; `None` when it does not build.
fn build(tree: &Path, target_dir: &Path, no_secrets: bool) -> Result<Option<PathBuf>> {
    let dir = if no_secrets {
        target_dir.join("no-secrets")
    } else {
        target_dir.to_path_buf()
    };
    let mut cmd = Command::new("cargo");
    cmd.args(["build", "--bin", "hie", "-p", "helios-hie"]);
    if no_secrets {
        cmd.arg("--no-default-features");
    }
    let st = cmd
        .arg("--target-dir")
        .arg(&dir)
        .current_dir(tree)
        .status()?;
    Ok(st.success().then(|| dir.join("debug/hie")))
}

/// Runs `scenarios` on `profile` against `bin`; returns the exit code and
/// the last lines of the output. Its results go to `results`, never to the
/// checkout's coverage results.
fn run_scenarios(
    me: &Path,
    repo: &Path,
    bin: &Path,
    profile: &str,
    scenarios: &[&str],
    log: &str,
    results: &Path,
) -> Result<(i32, String)> {
    let mut cmd = Command::new(me);
    cmd.env_remove("HIE_VERIFY_BINARY")
        .env_remove("HIE_VERIFY_NO_SECRETS_BINARY");
    if profile == "no-secrets" {
        // The no-secrets profile runs this build; the default build is only
        // the bundle's launcher and is not exercised.
        cmd.arg("--no-secrets-binary").arg(bin);
    }
    cmd.arg("run")
        .arg("--binary")
        .arg(bin)
        .arg("--profile")
        .arg(profile)
        .arg("--no-coverage")
        .arg("--log")
        .arg(log)
        .env("HIE_VERIFY_REPO", repo)
        .env("HIE_VERIFY_RESULTS_DIR", results);
    for s in scenarios {
        cmd.arg("--scenario").arg(s);
    }
    let out = cmd.output()?;
    let tail = String::from_utf8_lossy(&out.stdout)
        .lines()
        .rev()
        .take(5)
        .collect::<Vec<_>>()
        .join(" | ");
    Ok((out.status.code().unwrap_or(2), tail))
}

/// Copies the checkout's `src/`, `Cargo.lock` and `hie_runtime/limits.pin`
/// over the tree.
fn sync_src(repo: &Path, tree: &Path) -> Result<()> {
    for e in walkdir::WalkDir::new(repo.join("src"))
        .into_iter()
        .flatten()
    {
        let rel = e.path().strip_prefix(repo)?;
        let dst = tree.join(rel);
        if e.file_type().is_dir() {
            std::fs::create_dir_all(&dst)?;
        } else {
            std::fs::copy(e.path(), &dst)?;
        }
    }
    for f in ["Cargo.lock", "hie_runtime/limits.pin"] {
        let _ = std::fs::copy(repo.join(f), tree.join(f));
    }
    Ok(())
}

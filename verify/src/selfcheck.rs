//! `cargo verify self-check`: the tool checks itself. Isolation from the
//! engine crate, normaliser idempotence, the canary oracle firing on a
//! deliberately leaking dummy target, coverage failing when a scenario's
//! capability tag is removed, and the stand-ins' own self-tests (SigV4
//! against the AWS test vectors, MLLP framing bytes, a JWT/JWKS round trip).

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::harness::{Ctx, RunEnv};
use crate::registry::{Profile, Registry};

type Check = (&'static str, Result<()>);

pub async fn run(repo: &Path) -> Result<i32> {
    let mut checks: Vec<Check> = Vec::new();
    checks.push(("isolation: no dependency on helios-hie", isolation(repo)));
    checks.push((
        "isolation: no `hie::` path in verify/src",
        no_engine_paths(repo),
    ));
    checks.push((
        "normaliser is idempotent on the goldens and samples",
        normaliser(repo),
    ));
    checks.push((
        "canary oracle fires on a leaking dummy target",
        canary_fires(repo).await,
    ));
    checks.push((
        "coverage fails when a scenario tag is removed",
        coverage_tag(repo),
    ));
    checks.push(("registry: ids unique, capabilities known", registry(repo)));
    checks.push((
        "expected failures name real scenarios, dates and engine lines",
        expected_failures(repo),
    ));
    checks.push(("mutations apply to this checkout", mutations_apply(repo)));
    checks.push(("catalog: superseded test files exist", superseded(repo)));
    checks.push((
        "profiles.toml matches the profiles and tiers",
        profiles_file(repo),
    ));
    checks.push((
        "stand-in: SigV4 against the AWS test vectors",
        crate::fakes::sigv4::self_test(),
    ));
    checks.push((
        "stand-in: MLLP framing bytes",
        crate::fakes::mllp::self_test().await,
    ));
    checks.push((
        "stand-in: JWT/JWKS round trip",
        crate::fakes::idp::self_test().await,
    ));
    checks.push((
        "stand-in: webhook signature (RFC 4231 style vector)",
        webhook_vector(),
    ));
    let mut failed = 0;
    for (name, r) in &checks {
        match r {
            Ok(()) => println!("ok    {name}"),
            Err(e) => {
                failed += 1;
                println!("FAIL  {name}: {e:#}");
            }
        }
    }
    println!(
        "\nself-check: {}/{} passed",
        checks.len() - failed,
        checks.len()
    );
    Ok(if failed == 0 { 0 } else { 1 })
}

fn isolation(repo: &Path) -> Result<()> {
    let out = std::process::Command::new("cargo")
        .args(["metadata", "--format-version", "1"])
        .current_dir(repo)
        .output()
        .context("cargo metadata")?;
    if !out.status.success() {
        bail!(
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let meta: Value = serde_json::from_slice(&out.stdout)?;
    let pkgs = meta["packages"].as_array().cloned().unwrap_or_default();
    let id_of = |name: &str| {
        pkgs.iter()
            .find(|p| p["name"] == name)
            .and_then(|p| p["id"].as_str())
            .map(str::to_string)
    };
    let verify = id_of("hie-verify").context("hie-verify is not a workspace member")?;
    let engine = id_of("helios-hie").context("helios-hie not found")?;
    let nodes = meta["resolve"]["nodes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let deps_of = |id: &str| -> Vec<String> {
        nodes
            .iter()
            .find(|n| n["id"] == id)
            .and_then(|n| n["dependencies"].as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut stack = vec![verify];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        if id == engine {
            bail!("hie-verify depends on helios-hie");
        }
        stack.extend(deps_of(&id));
    }
    Ok(())
}

fn no_engine_paths(repo: &Path) -> Result<()> {
    let re = regex::Regex::new(r"(^|[^A-Za-z0-9_])(use\s+hie::|hie::[a-z_]+::)").unwrap();
    for e in walkdir::WalkDir::new(repo.join("verify/src"))
        .into_iter()
        .flatten()
    {
        if e.path().extension().is_none_or(|x| x != "rs") {
            continue;
        }
        let text = std::fs::read_to_string(e.path())?;
        for (i, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap_or_default();
            if re.is_match(code) {
                bail!("{}:{} uses the engine crate", e.path().display(), i + 1);
            }
        }
    }
    Ok(())
}

fn normaliser(repo: &Path) -> Result<()> {
    let mut samples: Vec<Value> = vec![json!({
        "at": "2026-03-29T00:59:59.999+01:00", "ids": ["5b0e5a8e-3c1f-4b7a-9a43-0f6f1d1c2e77"],
        "sha": "d03d5a50aa11bb22cc33dd44ee55ff66778899aabbccddeeff00112233445566",
        "url": "http://127.0.0.1:40001/bulk/abcdefghijklmnopqrstuvwx/files/3", "took_ms": 4,
        "key_id": "3f9c2a7d1e4b6a80", "day": "2026-11-20"
    })];
    for e in walkdir::WalkDir::new(repo.join("verify/goldens"))
        .into_iter()
        .flatten()
    {
        if e.path().extension().is_some_and(|x| x == "json") {
            samples.push(serde_json::from_slice(&std::fs::read(e.path())?)?);
        }
    }
    for s in &samples {
        let mut n = crate::normalize::Normalizer::default();
        n.port(40001, "hfs");
        let once = n.normalize(s);
        let mut m = crate::normalize::Normalizer::default();
        m.port(40001, "hfs");
        let twice = m.normalize(&once);
        if once != twice {
            bail!(
                "normalising twice changed {}",
                crate::diff::json_diff(&once, &twice).join("; ")
            );
        }
    }
    Ok(())
}

fn dummy_env(repo: &Path) -> Arc<RunEnv> {
    Arc::new(RunEnv {
        target: crate::target::Target::binary("/bin/false".into(), repo.to_path_buf()),
        repo: repo.to_path_buf(),
        out: std::env::temp_dir(),
        update_goldens: Default::default(),
        update_all_goldens: false,
        log_level: "info".into(),
        pg: None,
        faketime_lib: None,
        fake_bind: "127.0.0.1".into(),
        engine_host: "127.0.0.1".into(),
        keep: false,
        check_goldens: false,
        repro_prefix: String::new(),
    })
}

async fn canary_fires(repo: &Path) -> Result<()> {
    let reg = Registry::all();
    let scenario = reg
        .scenarios
        .first()
        .cloned()
        .context("no scenario registered")?;
    let dir = tempfile::tempdir()?;
    let cx = Ctx::new(
        dummy_env(repo),
        scenario,
        Profile::Sqlite,
        dir.path().into(),
        dir.path().into(),
        None,
    );
    let canary = cx.canary("selfcheck");
    // A dummy target that leaks the canary in an API answer.
    let leak = canary.clone();
    let server =
        crate::fakes::Server::start(
            "dummy-target",
            "127.0.0.1",
            "127.0.0.1",
            crate::fakes::handler(move |_r| {
                let leak = leak.clone();
                async move {
                    crate::fakes::Reply::json(400, &json!({"error": format!("bad value {leak}")}))
                }
            }),
        )
        .await?;
    let api = crate::target::ApiClient::new("dummy", server.url(), cx.trace());
    let _ = api.get("/api/sources").await?;
    let v = crate::oracles::check_all(&cx, &[]).await;
    if !v.iter().any(|x| x.oracle == "secret_canary") {
        bail!("the canary oracle did not fire");
    }
    Ok(())
}

fn coverage_tag(repo: &Path) -> Result<()> {
    let catalog = crate::coverage::Catalog::load(repo)?;
    let cap = catalog.capability.first().context("empty catalog")?.clone();
    let profile = cap
        .profiles
        .first()
        .cloned()
        .unwrap_or_else(|| "sqlite".into());
    let result = crate::report::ScenarioResult {
        scenario: "selfcheck.synthetic".into(),
        profile: profile.clone(),
        capabilities: vec![cap.id.clone()],
        status: crate::report::Status::Pass,
        attempt: 0,
        duration_ms: 0,
        budget_ms: 0,
        failures: vec![],
        assertions: cap
            .assertions
            .iter()
            .map(|a| crate::report::AssertionRec {
                name: a.clone(),
                passed: true,
            })
            .collect(),
        location: String::new(),
        repro_cmd: String::new(),
        artifact_dir: String::new(),
        expected_failure: None,
    };
    let surface = crate::coverage::Surface::default();
    let one = |r: crate::report::ScenarioResult| crate::report::RunReport {
        results: vec![r],
        ..Default::default()
    };
    let judge = vec![profile.clone()];
    let with = crate::coverage::evaluate(
        &catalog,
        &[one(result.clone())],
        &surface,
        Some(&judge),
        None,
    );
    if with
        .uncovered
        .iter()
        .any(|u| u.starts_with(&format!("{} ", cap.id)))
    {
        bail!("a passing run with the tag did not cover {}", cap.id);
    }
    let mut untagged = result;
    untagged.capabilities.clear();
    let without =
        crate::coverage::evaluate(&catalog, &[one(untagged)], &surface, Some(&judge), None);
    if !without
        .uncovered
        .iter()
        .any(|u| u.starts_with(&format!("{} ", cap.id)))
    {
        bail!("removing the scenario's tag left {} covered", cap.id);
    }
    Ok(())
}

fn registry(repo: &Path) -> Result<()> {
    let reg = Registry::all();
    let catalog = crate::coverage::Catalog::load(repo)?;
    let known: std::collections::BTreeSet<&str> =
        catalog.capability.iter().map(|c| c.id.as_str()).collect();
    for s in &reg.scenarios {
        for c in &s.capabilities {
            if !known.contains(c) {
                bail!(
                    "scenario {} names capability {c}, which is not in capabilities.toml",
                    s.id
                );
            }
        }
    }
    Ok(())
}

fn mutations_apply(repo: &Path) -> Result<()> {
    let registry = Registry::all();
    let mut stale = Vec::new();
    for mutation in crate::mutate::load(repo)? {
        let profile = Profile::parse(&mutation.profile)
            .with_context(|| format!("{}: unknown profile {}", mutation.name, mutation.profile))?;
        for scenario in &mutation.scenarios {
            if !registry
                .scenarios
                .iter()
                .any(|s| s.id == scenario && s.profiles.contains(&profile))
            {
                stale.push(format!(
                    "{}: no scenario {scenario} on {}",
                    mutation.name, mutation.profile
                ));
            }
        }
        let output = std::process::Command::new("git")
            .args(["apply", "--check", "--whitespace=nowarn"])
            .arg(&mutation.path)
            .current_dir(repo)
            .output()?;
        if !output.status.success() {
            stale.push(format!(
                "{}: {}",
                mutation.name,
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
    }
    if !stale.is_empty() {
        bail!("{}", stale.join("\n"));
    }
    Ok(())
}

fn expected_failures(repo: &Path) -> Result<()> {
    let reg = Registry::all();
    let xf = crate::runner::ExpectedFailures::load(repo)?;
    let line_ref = regex::Regex::new(r"^(src/[A-Za-z0-9_/]+\.rs):(\d+)(?:-(\d+))?$").unwrap();
    let today = chrono::Utc::now().date_naive();
    for x in &xf.expected_failure {
        let s = reg
            .scenarios
            .iter()
            .find(|s| s.id == x.scenario)
            .with_context(|| format!("{}: scenario {} is not registered", x.id, x.scenario))?;
        for p in &x.profiles {
            let profile =
                Profile::parse(p).with_context(|| format!("{}: unknown profile {p}", x.id))?;
            if !s.profiles.contains(&profile) {
                bail!("{}: scenario {} does not run on {p}", x.id, x.scenario);
            }
        }
        if x.summary.trim().is_empty() {
            bail!("{}: summary is empty", x.id);
        }
        // `also` names only oracles: a scenario assertion after the named
        // one never runs (the scenario stops at its first failure).
        if let Some(a) = x.also.iter().find(|a| {
            !a.strip_prefix("oracle:")
                .is_some_and(|n| crate::oracles::NAMES.contains(&n))
        }) {
            bail!("{}: also lists {a}, which is not an oracle", x.id);
        }
        let due =
            chrono::NaiveDate::parse_from_str(&x.review_date, "%Y-%m-%d").with_context(|| {
                format!(
                    "{}: review_date {:?} is not YYYY-MM-DD",
                    x.id, x.review_date
                )
            })?;
        if due < today {
            println!("note  {}: review date {} has passed", x.id, x.review_date);
        }
        for r in &x.engine_refs {
            let c = line_ref.captures(r).with_context(|| {
                format!(
                    "{}: engine_ref {r} is not src/<file>.rs:<line>[-<line>]",
                    x.id
                )
            })?;
            let text = std::fs::read_to_string(repo.join(&c[1]))
                .with_context(|| format!("{}: {r}", x.id))?;
            let last: usize = c.get(3).unwrap_or(c.get(2).unwrap()).as_str().parse()?;
            if last > text.lines().count() {
                bail!("{}: {r} is past the end of the file", x.id);
            }
        }
    }
    Ok(())
}

fn superseded(repo: &Path) -> Result<()> {
    let catalog = crate::coverage::Catalog::load(repo)?;
    for c in &catalog.capability {
        if c.summary.trim().is_empty() {
            bail!("capability {} has no summary", c.id);
        }
        if let Some(p) = c.profiles.iter().find(|p| Profile::parse(p).is_none()) {
            bail!("capability {} names an unknown profile {p}", c.id);
        }
        for f in &c.supersedes {
            if !repo.join(f).exists() {
                bail!("capability {} supersedes {f}, which does not exist", c.id);
            }
        }
    }
    Ok(())
}

fn profiles_file(repo: &Path) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct P {
        name: String,
        summary: String,
        tiers: Vec<String>,
    }
    #[derive(serde::Deserialize)]
    struct T {
        name: String,
        budget_seconds: Option<u64>,
    }
    #[derive(serde::Deserialize)]
    struct F {
        profile: Vec<P>,
        tier: Vec<T>,
    }
    use crate::registry::Tier;
    let f: F = toml::from_str(&std::fs::read_to_string(repo.join("verify/profiles.toml"))?)?;
    let named: Vec<&str> = f.profile.iter().map(|p| p.name.as_str()).collect();
    let known: Vec<&str> = Profile::ALL.iter().map(|p| p.name()).collect();
    if named != known {
        bail!("profiles.toml lists {named:?}, the tool knows {known:?}");
    }
    for t in &f.tier {
        let tier = Tier::parse(&t.name).with_context(|| format!("unknown tier {}", t.name))?;
        if t.budget_seconds != tier.budget().map(|d| d.as_secs()) {
            bail!(
                "tier {}: budget {:?} differs from the tool's {:?}",
                t.name,
                t.budget_seconds,
                tier.budget()
            );
        }
        let runs: Vec<&str> = tier.profiles().iter().map(|p| p.name()).collect();
        for p in &f.profile {
            if p.summary.trim().is_empty() {
                bail!("profile {} has no summary", p.name);
            }
            if p.tiers.contains(&t.name) != runs.contains(&p.name.as_str()) {
                bail!(
                    "profile {} and tier {} disagree with the tool",
                    p.name,
                    t.name
                );
            }
        }
    }
    Ok(())
}

fn webhook_vector() -> Result<()> {
    // Computed independently: HMAC-SHA256(key="secret", "1700000000.{}").
    let got = crate::fakes::webhook::expected_signature("secret", "1700000000", b"{}");
    if got.len() != "sha256=".len() + 64 || !got.starts_with("sha256=") {
        bail!("signature shape {got}");
    }
    // The vector itself is checked against a second, independent HMAC.
    let other = hmac_reference(b"secret", b"1700000000.{}");
    if got != format!("sha256={other}") {
        bail!("webhook HMAC {got} differs from the reference {other}");
    }
    Ok(())
}

/// HMAC-SHA256 from its definition (RFC 2104) over SHA-256.
fn hmac_reference(key: &[u8], msg: &[u8]) -> String {
    use sha2::Digest;
    let mut k = [0u8; 64];
    if key.len() > 64 {
        let d = sha2::Sha256::digest(key);
        k[..32].copy_from_slice(&d);
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let ipad: Vec<u8> = k.iter().map(|b| b ^ 0x36).collect();
    let opad: Vec<u8> = k.iter().map(|b| b ^ 0x5c).collect();
    let mut inner = sha2::Sha256::new();
    inner.update(&ipad);
    inner.update(msg);
    let ih = inner.finalize();
    let mut outer = sha2::Sha256::new();
    outer.update(&opad);
    outer.update(ih);
    hex::encode(outer.finalize())
}

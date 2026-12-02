//! Scenario group: cli. Subcommands, flags, check, config refusals, retired
//! runtime settings, environment precedence, busy listen address, and shipped
//! source examples.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result};
use regex::Regex;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::fakes::{Reply, Req, Server, handler};
use crate::harness::{CmdOutput, Ctx, lab_folder_source};
use crate::registry::{Allow, Profile, Registry};
use crate::scn;
use crate::target::strip_ansi;

/// Resolves the `hie` binary for this profile (default or no-secrets).
fn profile_bin(cx: &Ctx) -> Result<std::path::PathBuf> {
    if cx.profile() == Profile::NoSecrets {
        cx.env()
            .target
            .no_secrets_bin
            .clone()
            .context("no-secrets binary is required for the no-secrets profile")
    } else {
        cx.env()
            .target
            .bin()
            .map(Path::to_path_buf)
            .context("binary target required")
    }
}

/// Runs the `hie` binary with exact `args` and a clean environment (plus any
/// extra `env` pairs, which may hold non-UTF-8 `OsStr` values).
async fn run_raw(cx: &Ctx, cwd: &Path, args: &[&str], env: &[(&str, &OsStr)]) -> Result<CmdOutput> {
    let bin = profile_bin(cx)?;
    let mut cmd = Command::new(&bin);
    cmd.args(args)
        .current_dir(cwd)
        .env_clear()
        .env(
            "PATH",
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        )
        .env("LANG", "C.UTF-8")
        .env("NO_COLOR", "1")
        .env("TMPDIR", cwd)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if let Some(b) = cx.env().target.bundle() {
        cmd.env("HIE_RUNTIME_DIR", b.join("hie_runtime"));
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd
        .output()
        .await
        .with_context(|| format!("running {} {:?}", bin.display(), args))?;
    Ok(CmdOutput {
        code: out.status.code(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: strip_ansi(&String::from_utf8_lossy(&out.stderr)),
    })
}

/// Copies the workspace's bundled `transforms/` into `dir/transforms`.
fn copy_bundled_transforms(cx: &Ctx, dir: &Path) -> Result<()> {
    let src = cx
        .env()
        .target
        .bundle()
        .map(|b| b.join("transforms"))
        .unwrap_or_else(|| cx.env().repo.join("transforms"));
    let dst = dir.join("transforms");
    std::fs::create_dir_all(&dst)?;
    for entry in std::fs::read_dir(&src)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            std::fs::copy(entry.path(), dst.join(entry.file_name()))?;
        }
    }
    Ok(())
}

/// Copies `hie_runtime/` recursively into `dst`.
fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else if entry.file_type()?.is_file() {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

pub fn register(r: &mut Registry) {
    r.add(
        scn!("cli.help_and_version")
            .caps(&["cli.run"])
            .about("--help, --version, subcommand help, and unknown subcommand refusal")
            .run(|cx| async move {
                let cwd = cx.root();
                let help = run_raw(&cx, cwd, &["--help"], &[]).await?;
                let run_help = run_raw(&cx, cwd, &["run", "--help"], &[]).await?;
                let check_help = run_raw(&cx, cwd, &["check", "--help"], &[]).await?;
                cx.check(
                    "cli.help.lists_subcommands",
                    help.code == Some(0)
                        && help.stdout.contains("run")
                        && help.stdout.contains("check")
                        && help.stdout.contains("--config")
                        && help.stdout.contains("HIE_CONFIG")
                        && run_help.code == Some(0)
                        && check_help.code == Some(0),
                    format!("help exit={:?} out={}", help.code, help.stdout),
                )?;

                let ver = run_raw(&cx, cwd, &["--version"], &[]).await?;
                let semver = Regex::new(r"^hie \d+\.\d+\.\d+").unwrap();
                cx.check(
                    "cli.version.matches_semver",
                    ver.code == Some(0) && semver.is_match(ver.stdout.trim()),
                    format!("version exit={:?} out={:?}", ver.code, ver.stdout),
                )?;

                let bad = run_raw(&cx, cwd, &["no-such-command"], &[]).await?;
                cx.check(
                    "cli.unknown_subcommand_refused",
                    bad.code.is_some_and(|c| c != 0) && !bad.stderr.is_empty(),
                    format!("unknown cmd exit={:?} err={}", bad.code, bad.stderr),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.run.implicit_and_explicit")
            .caps(&["cli.run"])
            .about("both explicit `hie run` and implicit `hie` (no subcommand) serve the API and deliver data")
            .run(|cx| async move {
                // Explicit `run`.
                let explicit = cx.hie("hie-explicit").args(&["run"]).start().await?;
                let h1 = explicit.get_json("/health").await?;
                cx.check_eq("cli.run.explicit_serves", h1["status"].as_str(), Some("ok"))?;
                explicit.stop().await?;

                // Implicit `run` (no subcommand) delivers a file to FakeHfs.
                let hfs = cx.fake_hfs().await?;
                let implicit = cx
                    .hie("hie-implicit")
                    .hfs(&hfs)
                    .args(&[])
                    .source(lab_folder_source("imp"))
                    .start()
                    .await?;
                let h2 = implicit.get_json("/health").await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&implicit, "imp", "inbox/imp/labs.csv", &csv)
                    .await?;
                implicit.check_now("imp").await?;
                let loads = cx
                    .wait_loads_settled(&implicit, "imp", 1, Duration::from_secs(20))
                    .await?;
                cx.check(
                    "cli.run.implicit_serves_and_delivers",
                    h2["status"] == "ok" && loads[0]["sent"] == 3 && hfs.ledger_len() == 3,
                    format!("health={h2} loads={loads:?} ledger={}", hfs.ledger_len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.check.valid_and_invalid")
            .caps(&["cli.check"])
            .profiles(&[Profile::Sqlite, Profile::NoSecrets])
            .about("`hie check` exit codes, output lines, contacts, skipped files on no-secrets, and missing/duplicate refusals")
            .run(|cx| async move {
                let out = cx
                    .hie("valid-check")
                    .args(&["check"])
                    .set("fhir_base_url", "http://127.0.0.1:8080/fhir")
                    .source_file(
                        "with-contact.yaml",
                        "id: with-contact\nname: With Contact\ncontact: \"On-call +1 555 0199\"\nsource:\n  type: folder\n  path: inbox/a\ntransform: transforms/lab_results.py\n",
                    )
                    .source_file(
                        "no-contact.yaml",
                        "id: no-contact\nname: No Contact\nsource:\n  type: folder\n  path: inbox/b\ntransform: transforms/lab_results.py\n",
                    )
                    .source_file(
                        "prov.yaml",
                        "id: prov\nname: Provider Bulk\nsource:\n  type: manifest\n",
                    )
                    .source_file(
                        "s3-cred.yaml",
                        "id: s3-cred\nname: S3 Cred\nsource:\n  type: s3\n  bucket: b\n  credential: lab-key\nformat: ndjson\ntransform: transforms/fhir_passthrough.py\n",
                    )
                    .run_to_end()
                    .await?;

                cx.check_eq("cli.check.valid_exit_0", out.code, Some(0))?;
                cx.check(
                    "cli.check.output_lists_sources_and_contacts",
                    out.stdout.contains("HFS at http://127.0.0.1:8080/fhir")
                        && out.stdout.contains("with-contact (With Contact)")
                        && out.stdout.contains("    contact: On-call +1 555 0199")
                        && out.stdout.contains("no-contact (No Contact)")
                        && out.stdout.contains("prov (Provider Bulk) <- manifest via $bulk-submit")
                        && out.stdout.matches("    contact: ").count() == 1,
                    format!("stdout:\n{}", out.stdout),
                )?;

                let skipped_ok = if cx.profile() == Profile::NoSecrets {
                    out.stdout.contains("config ok: 3 source(s)")
                        && out.stdout.contains("skipped ")
                        && out.stdout.contains("s3-cred.yaml")
                } else {
                    out.stdout.contains("config ok: 4 source(s)")
                        && !out.stdout.contains("skipped ")
                };
                cx.check(
                    "cli.check.skipped_behavior",
                    skipped_ok,
                    format!("profile={} stdout:\n{}", cx.profile(), out.stdout),
                )?;

                // Missing config file -> non-zero exit.
                let miss_cfg =
                    run_raw(&cx, cx.root(), &["--config", "does-not-exist.yaml", "check"], &[])
                        .await?;
                cx.check(
                    "cli.check.missing_config_nonzero",
                    miss_cfg.code.is_some_and(|c| c != 0)
                        && miss_cfg.stderr.contains("does-not-exist.yaml"),
                    format!("missing cfg: exit={:?} err={}", miss_cfg.code, miss_cfg.stderr),
                )?;

                // Missing transform file -> non-zero exit.
                let miss_tr = cx
                    .hie("missing-transform")
                    .args(&["check"])
                    .source_file(
                        "bad.yaml",
                        "id: bad\nname: Bad\nsource:\n  type: folder\n  path: inbox\ntransform: transforms/nope.py\n",
                    )
                    .run_to_end()
                    .await?;
                cx.check(
                    "cli.check.missing_transform_nonzero",
                    miss_tr.code.is_some_and(|c| c != 0) && miss_tr.stderr.contains("not found"),
                    format!("missing transform: exit={:?} err={}", miss_tr.code, miss_tr.stderr),
                )?;

                // Duplicate source id across two files -> non-zero exit.
                let dup = cx
                    .hie("dup-id")
                    .args(&["check"])
                    .source_file(
                        "one.yaml",
                        "id: same-id\nname: One\nsource:\n  type: folder\n  path: inbox/a\ntransform: transforms/lab_results.py\n",
                    )
                    .source_file(
                        "two.yaml",
                        "id: same-id\nname: Two\nsource:\n  type: folder\n  path: inbox/b\ntransform: transforms/lab_results.py\n",
                    )
                    .run_to_end()
                    .await?;
                cx.check(
                    "cli.check.duplicate_source_id_nonzero",
                    dup.code.is_some_and(|c| c != 0)
                        && dup.stderr.contains("duplicate source id same-id"),
                    format!("dup id: exit={:?} err={}", dup.code, dup.stderr),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.config.refusals_table")
            .caps(&["cli.config.refusals"])
            .profiles(&[Profile::Sqlite, Profile::NoSecrets])
            .about("table-driven config refusals from fixtures/api-cli/config_refusals.json without leaking alert URLs/secrets")
            .run(|cx| async move {
                let cases: Vec<Value> =
                    serde_json::from_str(&cx.fixture_str("api-cli/config_refusals.json")?)?;
                let base_yaml = "fhir_base_url: http://127.0.0.1:9/fhir\ndatabase: data/hie.db\nsources_dir: sources\ntransforms_dir: transforms\n";
                let mut failures = Vec::new();
                let mut leaks = Vec::new();

                for (i, case) in cases.iter().enumerate() {
                    let name = case["name"].as_str().unwrap_or("unnamed");
                    let dir = cx.root().join(format!("refusal-{i}-{name}"));
                    std::fs::create_dir_all(dir.join("sources"))?;
                    copy_bundled_transforms(&cx, &dir)?;

                    let mut yaml = String::from(base_yaml);
                    if let Some(extra) = case["hie_yaml"].as_str() {
                        yaml.push_str(extra);
                    }
                    std::fs::write(dir.join("hie.yaml"), &yaml)?;
                    if let Some(src_yaml) = case["source_yaml"].as_str() {
                        std::fs::write(dir.join("sources/case.yaml"), src_yaml)?;
                    }

                    let mut env_pairs: Vec<(String, String)> = Vec::new();
                    if let Some(obj) = case["env"].as_object() {
                        for (k, v) in obj {
                            if let Some(s) = v.as_str() {
                                env_pairs.push((k.clone(), s.to_string()));
                            }
                        }
                    }
                    let env_refs: Vec<(&str, &OsStr)> = env_pairs
                        .iter()
                        .map(|(k, v)| (k.as_str(), OsStr::new(v.as_str())))
                        .collect();
                    let out = run_raw(&cx, &dir, &["--config", "hie.yaml", "check"], &env_refs).await?;
                    let combined = out.all();
                    let expect = case["expect_stderr"].as_str().unwrap_or("");
                    if out.code == Some(0) || !out.stderr.contains(expect) {
                        failures.push(format!(
                            "{name}: exit={:?} expected {expect:?} in stderr: {}",
                            out.code, out.stderr
                        ));
                    }
                    if let Some(forbid) = case["forbid"].as_array() {
                        for f in forbid.iter().filter_map(Value::as_str) {
                            if combined.contains(f) {
                                leaks.push(format!("{name}: leaked {f:?} in output: {combined}"));
                            }
                        }
                    }
                }

                // Also test >500 char contact in a source file dynamically.
                let long_dir = cx.root().join("refusal-long-contact");
                std::fs::create_dir_all(long_dir.join("sources"))?;
                copy_bundled_transforms(&cx, &long_dir)?;
                std::fs::write(long_dir.join("hie.yaml"), base_yaml)?;
                let long_c = "x".repeat(501);
                std::fs::write(
                    long_dir.join("sources/long.yaml"),
                    format!("id: long\nname: Long\ncontact: {long_c}\nsource:\n  type: folder\n  path: inbox\ntransform: transforms/lab_results.py\n"),
                )?;
                let long_out = run_raw(&cx, &long_dir, &["--config", "hie.yaml", "check"], &[]).await?;
                if long_out.code == Some(0) || !long_out.stderr.contains("at most 500 characters") {
                    failures.push(format!("long_contact: exit={:?} err={}", long_out.code, long_out.stderr));
                }

                cx.check(
                    "cli.config.refusals_all_rejected",
                    failures.is_empty(),
                    failures.join("\n"),
                )?;
                cx.check(
                    "cli.config.alerts_no_canary_leak",
                    leaks.is_empty(),
                    leaks.join("\n"),
                )?;

                // Valid alert settings must pass check and never echo the URL or secret.
                let ok_dir = cx.root().join("alerts-valid");
                std::fs::create_dir_all(ok_dir.join("sources"))?;
                std::fs::write(
                    ok_dir.join("hie.yaml"),
                    format!("{base_yaml}alerts:\n  webhook_url: https://urlcanary.example.org/hook\n"),
                )?;
                let ok_out = run_raw(
                    &cx,
                    &ok_dir,
                    &["--config", "hie.yaml", "check"],
                    &[("HIE_ALERT_WEBHOOK_SECRET", OsStr::new("secretcanary"))],
                )
                .await?;
                let ok_all = ok_out.all();
                cx.check(
                    "cli.config.valid_alerts_not_printed",
                    ok_out.code == Some(0)
                        && !ok_all.contains("urlcanary")
                        && !ok_all.contains("secretcanary"),
                    format!("valid alerts check exit={:?} out={ok_all}", ok_out.code),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.retired_runtime")
            .caps(&["cli.retired_runtime"])
            .profiles(&[Profile::Sqlite])
            .about("retired `runtime:` YAML key and non-empty or non-UTF-8 HIE_RUNTIME_URL are refused; blank is accepted")
            .run(|cx| async move {
                let base = "fhir_base_url: http://127.0.0.1:9/fhir\n";

                // Every form of `runtime:` in YAML is refused.
                let mut yaml_ok = true;
                for (i, tail) in [
                    "runtime:\n  url: http://127.0.0.1:8790\n",
                    "runtime: null\n",
                    "runtime:\n",
                    "runtime: a\nruntime: b\n",
                ]
                .iter()
                .enumerate()
                {
                    let dir = cx.root().join(format!("retired-yaml-{i}"));
                    std::fs::create_dir_all(&dir)?;
                    std::fs::write(dir.join("prod-engine.yaml"), format!("{base}{tail}"))?;
                    let out =
                        run_raw(&cx, &dir, &["--config", "prod-engine.yaml", "check"], &[]).await?;
                    let ok = out.code.is_some_and(|c| c != 0)
                        && (out.stderr.contains("is no longer supported")
                            || out.stderr.contains("duplicate"));
                    if !ok {
                        yaml_ok = false;
                        cx.note(format!("yaml case {i} ({tail:?}): exit={:?} err={}", out.code, out.stderr));
                    }
                }
                cx.check("cli.retired.yaml_key_refused", yaml_ok, "a runtime: key form was not refused")?;

                // Non-empty HIE_RUNTIME_URL refused on both `check` and `run`.
                let dir = cx.root().join("retired-env");
                std::fs::create_dir_all(&dir)?;
                std::fs::write(dir.join("hie.yaml"), base)?;
                let mut env_ok = true;
                for sub in ["check", "run"] {
                    let out = run_raw(
                        &cx,
                        &dir,
                        &["--config", "hie.yaml", sub],
                        &[("HIE_RUNTIME_URL", OsStr::new("http://127.0.0.1:8790"))],
                    )
                    .await?;
                    if out.code == Some(0)
                        || !out.stderr.contains("HIE_RUNTIME_URL is no longer supported")
                    {
                        env_ok = false;
                        cx.note(format!("{sub} with HIE_RUNTIME_URL: exit={:?} err={}", out.code, out.stderr));
                    }
                }
                cx.check("cli.retired.env_url_refused", env_ok, "HIE_RUNTIME_URL was not refused")?;

                // Non-UTF-8 HIE_RUNTIME_URL is refused too.
                let non_utf8 = OsStr::from_bytes(b"http://127.0.0.1:8790/\xff");
                let out_bad_utf8 = run_raw(
                    &cx,
                    &dir,
                    &["--config", "hie.yaml", "check"],
                    &[("HIE_RUNTIME_URL", non_utf8)],
                )
                .await?;
                cx.check(
                    "cli.retired.env_non_utf8_refused",
                    out_bad_utf8.code.is_some_and(|c| c != 0)
                        && out_bad_utf8
                            .stderr
                            .contains("HIE_RUNTIME_URL is no longer supported"),
                    format!("non-utf8 exit={:?} err={}", out_bad_utf8.code, out_bad_utf8.stderr),
                )?;

                // Unset, empty, and whitespace-only HIE_RUNTIME_URL pass `check`.
                let mut blank_ok = true;
                for val in [None, Some(""), Some("   ")] {
                    let env: Vec<(&str, &OsStr)> = val
                        .map(|v| vec![("HIE_RUNTIME_URL", OsStr::new(v))])
                        .unwrap_or_default();
                    let out = run_raw(&cx, &dir, &["--config", "hie.yaml", "check"], &env).await?;
                    if out.code != Some(0) {
                        blank_ok = false;
                        cx.note(format!("blank {val:?} failed: {}", out.stderr));
                    }
                }
                cx.check(
                    "cli.retired.env_blank_accepted",
                    blank_ok,
                    "unset or blank HIE_RUNTIME_URL should pass check",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.env.precedence")
            .caps(&["cli.env_precedence"])
            .about("env precedence for HIE_CONFIG/--config, HIE_DATABASE_URL, HIE_RUNTIME_DIR, HIE_TERMINOLOGY_*, HIE_ALERT_WEBHOOK_*, HIE_INSTANCE_ID, HIE_LOG")
            .run(|cx| async move {
                // 1. HIE_CONFIG vs --config.
                let cfg_dir = cx.root().join("env-cfg");
                std::fs::create_dir_all(&cfg_dir)?;
                std::fs::write(
                    cfg_dir.join("env.yaml"),
                    "fhir_base_url: http://127.0.0.1:1111/from-env\n",
                )?;
                std::fs::write(
                    cfg_dir.join("cli.yaml"),
                    "fhir_base_url: http://127.0.0.1:2222/from-cli\n",
                )?;
                let from_env = run_raw(
                    &cx,
                    &cfg_dir,
                    &["check"],
                    &[("HIE_CONFIG", OsStr::new("env.yaml"))],
                )
                .await?;
                let from_flag = run_raw(
                    &cx,
                    &cfg_dir,
                    &["--config", "cli.yaml", "check"],
                    &[("HIE_CONFIG", OsStr::new("env.yaml"))],
                )
                .await?;
                cx.check(
                    "cli.env.config_vs_flag",
                    from_env.code == Some(0)
                        && from_env.stdout.contains("http://127.0.0.1:1111/from-env")
                        && from_flag.code == Some(0)
                        && from_flag.stdout.contains("http://127.0.0.1:2222/from-cli"),
                    format!("env={} flag={}", from_env.stdout, from_flag.stdout),
                )?;

                // 2. Mock terminology server to prove HIE_TERMINOLOGY_SERVER + HIE_TERMINOLOGY_TOKEN override hie.yaml.
                let term_token = cx.canary("term-token");
                let hts = Server::start(
                    "hts",
                    cx.fake_bind(),
                    cx.engine_host(),
                    handler(|req: Req| async move {
                        if req.path.contains("$lookup") {
                            Reply::fhir(
                                200,
                                &json!({
                                    "resourceType": "Parameters",
                                    "parameter": [
                                        {"name": "display", "valueString": "Env-Override-Glucose"}
                                    ]
                                }),
                            )
                        } else {
                            Reply::status(404)
                        }
                    }),
                )
                .await?;
                cx.observe(&hts);

                // 3. Custom copied HIE_RUNTIME_DIR outside the instance directory.
                let custom_runtime = cx.root().join("custom-runtime");
                let repo_runtime = cx
                    .env()
                    .target
                    .bundle()
                    .map(|b| b.join("hie_runtime"))
                    .unwrap_or_else(|| cx.env().repo.join("hie_runtime"));
                copy_dir_recursive(&repo_runtime, &custom_runtime)?;

                // 4. Webhook mock + secret canary to prove HIE_ALERT_WEBHOOK_* overrides hie.yaml.
                let webhook = cx.fake_webhook().await?;
                let webhook_secret = cx.canary("env-webhook-secret");

                let mut builder = cx
                    .hie("env-inst")
                    .set("database", "data/ignored.db")
                    .set("terminology_url", "http://127.0.0.1:9")
                    .set("alerts.webhook_url", "http://127.0.0.1:9")
                    // Place a broken `hie_runtime/worker.py` next to hie.yaml so the only
                    // way transforms can succeed is by honoring HIE_RUNTIME_DIR.
                    .file("hie_runtime/worker.py", "raise RuntimeError('wrong runtime dir')\n")
                    .env("HIE_RUNTIME_DIR", &custom_runtime.display().to_string())
                    .env("HIE_TERMINOLOGY_SERVER", &hts.engine_url())
                    .env("HIE_TERMINOLOGY_TOKEN", &term_token)
                    .env("HIE_ALERT_WEBHOOK_URL", &webhook.engine_url())
                    .env("HIE_ALERT_WEBHOOK_SECRET", &webhook_secret)
                    .env("HIE_INSTANCE_ID", "env-instance-99")
                    .log("info,hie=debug")
                    .source(lab_folder_source("env-src"));
                if !cx.is_postgres() {
                    builder = builder.env("HIE_DATABASE_URL", "data/override.db");
                }
                let hie = builder.start().await?;

                // Verify HIE_DATABASE_URL overrode `database: data/ignored.db`.
                let db_ok = if cx.is_postgres() {
                    !hie.exists("data/ignored.db").await
                } else {
                    hie.exists("data/override.db").await && !hie.exists("data/ignored.db").await
                };
                cx.check(
                    "cli.env.database_url_overrides_yaml",
                    db_ok,
                    format!(
                        "ignored={} override={}",
                        hie.exists("data/ignored.db").await,
                        hie.exists("data/override.db").await
                    ),
                )?;

                // Verify HIE_RUNTIME_DIR + HIE_TERMINOLOGY_SERVER + HIE_TERMINOLOGY_TOKEN via /try.
                let tried = hie
                    .post(
                        "/api/transforms/lab_results/try",
                        json!({"records": [{
                            "patient": "Patient/1",
                            "code": "2345-7",
                            "display": "Original",
                            "value": "95",
                            "unit": "mg/dL",
                            "date": "2026-10-15"
                        }]}),
                    )
                    .await?
                    .ok_json(200)?;
                let got_display = tried["results"][0]["resources"][0]["code"]["coding"][0]["display"]
                    .as_str()
                    .unwrap_or_default();
                let hts_reqs = hts.journal.all();
                let saw_bearer = hts_reqs
                    .iter()
                    .any(|r| r.bearer() == Some(term_token.as_str()));
                cx.check(
                    "cli.env.terminology_overrides_yaml",
                    got_display == "Env-Override-Glucose" && saw_bearer,
                    format!("display={got_display:?} saw_bearer={saw_bearer} reqs={}", hts_reqs.len()),
                )?;

                // HIE_RUNTIME_DIR beat the broken local `hie_runtime/worker.py` next to hie.yaml.
                cx.check(
                    "cli.env.runtime_dir_used",
                    got_display == "Env-Override-Glucose"
                        && hie.exists("hie_runtime/worker.py").await,
                    format!("got_display={got_display:?}"),
                )?;

                // Verify HIE_ALERT_WEBHOOK_URL + HIE_ALERT_WEBHOOK_SECRET overrode hie.yaml.
                let alerts = hie.get_json("/api/alerts").await?;
                cx.check(
                    "cli.env.webhook_overrides_yaml",
                    alerts["webhook"]["configured"] == true && alerts["webhook"]["signed"] == true,
                    format!("alerts.webhook={}", alerts["webhook"]),
                )?;

                // Verify HIE_INSTANCE_ID is reflected on /api/sources/{id}.
                let src = hie.get_json("/api/sources/env-src").await?;
                cx.check_eq(
                    "cli.env.instance_id_reflected",
                    src["instance"].as_str(),
                    Some("env-instance-99"),
                )?;

                // Verify HIE_LOG controls verbosity: info,hie=debug logged `API on http://`,
                // whereas HIE_LOG=error suppresses info lines.
                let verbose_logged_api = hie.log().contains("API on http://");
                let quiet = cx.hie("env-quiet").log("error").start().await?;
                let _ = quiet.get_json("/health").await?;
                let quiet_logged_api = quiet.log().contains("API on http://");
                quiet.stop().await?;
                cx.check(
                    "cli.env.log_filter_respected",
                    verbose_logged_api && !quiet_logged_api,
                    format!("verbose_api={verbose_logged_api} quiet_api={quiet_logged_api}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.busy_listen.refused")
            .caps(&["cli.busy_listen"])
            .about("engine refuses to start when its configured listen address is already bound")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
                let busy_port = occupied.local_addr()?.port();
                let addr = format!("127.0.0.1:{busy_port}");

                let hie = cx
                    .hie("busy")
                    .fixed_listen()
                    .set("listen", addr.clone())
                    .no_wait()
                    .start()
                    .await?;

                let h = hie.clone();
                let code = cx
                    .wait_until("busy listen exit", Duration::from_secs(15), move || {
                        let h = h.clone();
                        async move { Ok(h.exited().await) }
                    })
                    .await?;
                drop(occupied);

                cx.check(
                    "cli.busy_listen.exits_nonzero",
                    code.is_some_and(|c| c != 0),
                    format!("expected non-zero exit, got {code:?}"),
                )?;
                let logs = hie.log().snapshot().join("\n");
                cx.check(
                    "cli.busy_listen.reports_bind_error",
                    logs.contains(&addr)
                        && (logs.to_ascii_lowercase().contains("address already in use")
                            || logs.contains("binding")),
                    format!("logs:\n{logs}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("cli.check.shipped_examples")
            .caps(&["cli.shipped_examples"])
            .profiles(&[Profile::Sqlite, Profile::NoSecrets])
            .about("every shipped sources/*.yaml and sources/*.yaml.example passes `hie check`")
            .run(|cx| async move {
                let sources_dir = cx
                    .env()
                    .target
                    .bundle()
                    .map(|b| b.join("sources"))
                    .unwrap_or_else(|| cx.env().repo.join("sources"));

                let mut examples: Vec<(String, String)> = Vec::new();
                for entry in std::fs::read_dir(&sources_dir)? {
                    let entry = entry?;
                    let fname = entry.file_name().to_string_lossy().into_owned();
                    let target_name = if let Some(stripped) = fname.strip_suffix(".example") {
                        if stripped.ends_with(".yaml") || stripped.ends_with(".yml") {
                            Some(stripped.to_string())
                        } else {
                            None
                        }
                    } else if fname.ends_with(".yaml") || fname.ends_with(".yml") {
                        Some(fname.clone())
                    } else {
                        None
                    };
                    if let Some(dst_name) = target_name {
                        let body = std::fs::read_to_string(entry.path())?;
                        examples.push((dst_name, body));
                    }
                }
                examples.sort_by(|a, b| a.0.cmp(&b.0));

                cx.check(
                    "cli.examples.all_found",
                    examples.len() >= 8,
                    format!("expected >= 8 shipped examples, found {}", examples.len()),
                )?;

                let mut builder = cx.hie("shipped-examples").args(&["check"]);
                for (name, body) in &examples {
                    builder = builder.source_file(name, body);
                }
                let out = builder.run_to_end().await?;
                let ok = if cx.profile() == Profile::NoSecrets {
                    out.code == Some(0)
                        && out.stdout.contains("config ok:")
                        && out.stdout.contains("skipped ")
                } else {
                    out.code == Some(0)
                        && out
                            .stdout
                            .contains(&format!("config ok: {} source(s)", examples.len()))
                        && !out.stdout.contains("skipped ")
                };
                cx.check(
                    "cli.examples.check_exit_0",
                    ok,
                    format!(
                        "exit={:?}\nstdout:\n{}\nstderr:\n{}",
                        out.code, out.stdout, out.stderr
                    ),
                )?;
                Ok(())
            }),
    );

    // scaffold: new scenarios go above this line
}

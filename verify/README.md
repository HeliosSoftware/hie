# hie-verify

Black-box verification of the `hie` binary and its image. `hie-verify` starts
the engine the way an operator would (a binary, a release archive or a Docker
image), gives it source definitions, files, API calls, signals and stand-in
servers, and judges it only by what it answers, sends, logs and stores. It
does not depend on the `helios-hie` crate (`cargo verify self-check` enforces
that), so moving code inside `src/` does not break it; a change in behaviour
does.

```sh
cargo verify                                    # core tier on SQLite, then coverage
cargo verify run --tier full                    # SQLite, PostgreSQL and the no-secrets build
cargo verify run --tier container --image hie:local
cargo verify diff --baseline origin/main        # same scenarios against a base, transcripts compared
cargo verify upgrade --from v0.3.0              # a store written by an older binary, read by this one
cargo verify mutate                             # every curated mutation must be caught
cargo verify coverage --strict                  # every capability proven, every engine declaration catalogued
cargo verify self-check                         # the tool checks itself
```

`cargo verify` is an alias for `cargo run -p hie-verify --`. Exit code 0 is a
pass, 1 a regression (a failed assertion, an oracle violation, an unexpected
pass, an uncovered capability), 2 a setup problem (no Docker, no PostgreSQL,
no libfaketime, a binary that does not build).

## Requirements

- Linux or macOS with the Rust toolchain of the repository.
- `python3` 3.9 or newer (the engine's transform runtime).
- `libfaketime` (package `faketime` or `libfaketime`) for scenarios that move
  the engine's clock.
- A Docker daemon for the `postgres` profile (unless `HIE_VERIFY_POSTGRES_URL`
  names an admin URL), for `container`, and, with Compose v2, for
  `real-services`.

`verify/profiles.toml` lists what each profile needs; `self-check` keeps it in
step with the code.

## Tiers and profiles

| Tier | Budget | What runs |
|---|---|---|
| `smoke` | 15 s | the scenarios marked smoke, on SQLite |
| `core` (default) | 120 s | every scenario that is not slow or multi-instance, on SQLite |
| `full` | 600 s | every scenario on SQLite, PostgreSQL (with the multi-instance ones) and the no-secrets build |
| `container` | | the container scenarios against `--image` |
| `real-services` | | pinned real services (`verify/services/compose.yaml`, `images.lock`) instead of the stand-ins |
| `elapsed` | | scenarios that need real elapsed time (hourly retention) |

A profile is the way the engine is started: `sqlite`, `postgres` (one
database per scenario through `HIE_DATABASE_URL`), `no-secrets` (a
`--no-default-features` build), `container`, `real-services`, `elapsed`.
`--profile` and `--backend postgres` narrow a tier to some of its profiles;
with a profile that only `full` runs (`postgres`, `no-secrets`), any tier
selects that profile's whole `full` set, since there is no smaller one.
CI runs `full` on each of `sqlite` (so the slow scenarios too), `postgres`
and `no-secrets`, `coverage --strict` on those three runs' results and, on
pull requests, `diff --baseline <base SHA>`; the image job runs `container`;
`.github/workflows/verify-nightly.yml` runs `real-services`, `upgrade --from
v0.3.0` and `elapsed`. A run without `--no-coverage` (and without `-s` or
`--capability`) then checks coverage: `full`, `container`, `real-services`,
`elapsed` and `upgrade` against everything the catalog requires of the
profiles they ran; `smoke` and `core` against the capabilities they run whole
(every scenario naming one is selected). A bare `coverage --strict` judges
the whole catalog against every results file.

### Useful flags

| Flag | Meaning |
|---|---|
| `-s, --scenario <id or prefix*>` | select scenarios (repeatable): `-s 'sources.mllp.*'` |
| `--capability <id>` | every scenario that names a capability |
| `--binary <path>` / `HIE_VERIFY_BINARY` | a prebuilt `hie` instead of building this checkout |
| `--no-secrets-binary <path>` / `HIE_VERIFY_NO_SECRETS_BINARY` | the same for the no-secrets profile |
| `--archive <tar.gz>` | a release archive |
| `--image <tag>` | the image for the container profile |
| `--retries N` | retries after a failure (default 0). Every attempt stays in the report and a failed one still fails the run: a retry shows whether a failure reproduces, it never turns a run green |
| `--soak N` | run every selected scenario N times; all must pass |
| `--jobs N` | parallel scenarios (default `min(cpus, 8)`) |
| `--keep` | keep the work directories of passing scenarios too |
| `--format json\|ndjson`, `--junit <file>` | machine-readable reports |
| `--update-goldens <ids or all>` | rewrite goldens after the assertions pass |
| `--no-coverage` | skip the coverage check after a run |
| `--list` | print the selection and exit |

## Reading a failure

Every failed run prints the assertion, where it is, a command that repeats it,
and its artifacts:

```
FAIL  lifecycle.lease.clean_stop_releases                        postgres    10722 ms
      [assertion] lifecycle.lease.released_on_clean_stop: 10 s after a's clean stop, b sees the lease as {"mine":false,"owner":"hv-a",...} (verify/src/scenarios/known_bugs.rs:274)
      at verify/src/scenarios/known_bugs.rs:274
      repro: cargo verify run --binary /abs/path/hie --keep --scenario lifecycle.lease.clean_stop_releases --profile postgres
      artifacts: target/hie-verify/runs/<run>/lifecycle_lease_clean_stop_releases.postgres.0/artifacts
```

The kinds are `assertion` (a check in the scenario), `oracle_violation` (a
global oracle that runs after every scenario: input accounting, load
consistency, event integrity, metrics format and consistency, secret
canaries, credential origins, error-text hygiene, panics in the log, and
process hygiene: a clean stop, no orphaned workers), `golden_diff` (an
ordered transcript changed), `diff_regression` (a baseline comparison),
`timeout`, `xpass` (an expected failure passed) and `setup`. The artifacts directory holds:

- `result.json`: the outcome, every assertion executed and its message;
- `hie.log`: the engine's output, ANSI stripped;
- `hie.yaml` and `<instance>.hie.yaml`: the configuration as written;
- `api_trace.jsonl`: every API call the scenario made and its answer;
- `hfs_requests.jsonl`, `stand_in_requests.jsonl`, `webhooks.jsonl`: what each
  stand-in received, recorded before any fault was applied, so "refused",
  "never reached" and "committed but the answer was lost" stay apart.

`--keep` also keeps `work/` (the engine's directory, its store included).
A golden difference shows the normalised old and new transcript; rewrite it
with `--update-goldens <scenario>` only after reading it and deciding the new
one is right.

## Adding a scenario

```sh
cargo verify scaffold <scenario id> <capability id> [--group <file>]
```

writes a skeleton into the group's file (and a catalog entry when the
capability is new). A scenario is:

```rust
r.add(
    scn!("sources.folder.min_file_age")
        .caps(&["sources.folder.min_age"])
        .about("a file younger than min_file_age_ms waits for the next pass")
        .run(|cx| async move {
            let hfs = cx.fake_hfs().await?;
            let hie = cx.hie("hie").hfs(&hfs).source(/* ... */).start().await?;
            cx.drop_file(&hie, "lab", "inbox/lab/a.csv", b"...").await?;
            cx.wait_until("the load settles", T, || async { /* public condition */ }).await?;
            cx.check_eq("sources.folder.min_age.held", loads.len(), 0)?;
            Ok(())
        }),
);
```

- Ids start with the group; every assertion has a name, and a capability in
  `verify/capabilities.toml` lists the names a passing scenario must execute.
- Default profiles are `sqlite` and `postgres`; `.no_secrets_too()` adds the
  no-secrets build, `.profiles(&[..])` sets them, `.multi_instance()` runs two
  engines on one PostgreSQL store, `.slow()` keeps a scenario out of `core`,
  `.smoke()` puts it in `smoke`, `.budget(secs)` sets its timeout.
- Wait on public conditions (`cx.wait_until`, `cx.wait_loads_settled`), never
  on bare sleeps; move the engine's clock with `.faketime(..)` and
  `cx.clock(&hie)`.
- Ports come from `cx.port(..)`; stand-ins (`cx.fake_hfs()`, `fake_idp()`,
  `fake_source_fhir()`, S3, SQS, MLLP, webhooks, HTS) are started per
  scenario and closed when it ends.
- When a scenario legitimately leaves something an oracle flags, declare the
  narrowest `.allow(Allow::..)`.
- Goldens (`cx.golden(name, value)`) are for ordered transcripts only.

A scenario must pass `--soak 5`.

## Coverage

`verify/capabilities.toml` is the catalog: each capability has an id, a
summary, the profiles it must hold on, the assertions that prove it, and the
engine declarations it covers (`route:GET /api/sources`, `env:HIE_LOG`,
`cli:check`, `metric:...`, `event:...`, `scope:...`, `source_type:...`,
`format:...`, `delivery_method:...`, `bulk_from:...`, `fhir_auth:...`,
`alert_kind:...`, `alert_condition:...`). `coverage` reads the results of the
last runs and fails, with `--strict`, when a capability has no passing run
that executed all its assertions in a required profile, or when the engine
declares something that no capability covers (it scans `src/` for these, and
cross-checks them live against `hie --help` and `/metrics` of `--binary`, or
of this checkout's debug build). `--profiles` restricts the judgement to some
profiles and `--results <file>` (repeatable) to some runs. A capability with
`judged_by = "upgrade"` is judged only from the results of `cargo verify
upgrade` (the tiers cannot cover it); without them it is listed as not judged.

## Diff and upgrade

`diff --baseline <ref, binary or directory>` builds the baseline in a scratch
worktree (cached under `target/hie-verify-baselines/<sha>`), runs the same
scenarios on both, and compares their normalised transcripts (ids, times,
ports and tokens replaced by stable placeholders). A run that did not pass on
the baseline is not compared: the candidate's run is reported as new there
(and must still pass). `--allow-diff <file.yaml>` names intended differences:

```yaml
allow:   # for example
  - scenario: delivery.webhook.contract
    profile: sqlite            # optional
    field: golden.webhook_bodies[0].event   # transcript name, then the path
    old: load.finished         # optional: the exact baseline value
    new: load.completed        # optional: the exact candidate value
    reason: the event was renamed
```

An entry covers its field and what lies under it (`a` covers `a.b` and
`a[0]`, not `ab`). Differences fail the run by default; `--strict-diff=false`
reports them without failing.
`upgrade --from <ref, binary or directory>` lets an older binary write the
store and then hands it to the candidate (`ingest.upgrade`); a tier run does
the same steps with the candidate on both sides (`ingest.reopen`).

## Expected failures

`verify/expected_failures.toml` lists confirmed engine bugs. Each names a
scenario that asserts the documented behaviour, the assertion it must fail at
(its first failure), the profiles, a review date and the engine lines
involved. Such a run reports `XFAIL`. A pass (`XPASS`) or a failure at another
assertion fails the run, so a fix shows up at once: delete the entry in the
same change. Further failures after the named one fail the run too, unless the
entry lists them in `also` (the oracles the same bug trips, such as
`oracle:secret_canary` for an echoed secret). `self-check` validates the file.

| Id | Scenario | Issue |
|---|---|---|
| `mllp-listener-handover` | `sources.mllp.listener_handover` | — |
| `fhir-equal-timestamp-cut` | `sources.fhir_server.equal_timestamp_cut` | — |
| `bulk-credential-origin-policy` | `delivery.bulk.credential_origin` | — |
| `production-store-selection` | `ingest.store_selection.test_url_ignored` | — |
| `bulk-submission-id-by-name` | `delivery.bulk.same_name_new_content` | #53 |
| `clean-stop-lease` | `lifecycle.lease.clean_stop_releases` | #52 |
| `token-error-body-echo-start` | `auth.hfs_identity.echoed_secret_at_start` | #50 |
| `token-error-body-echo-running` | `auth.hfs_identity.echoed_secret` | #50 |
| `invalid-query-echo` | `events.walk.unknown_kind_not_echoed` | #51 |
| `empty-aws-routing-value` | `sources.s3.empty_routing_value_refused` | #54 |
| `sqs-failed-pass-receipts` | `sources.sqs.failed_receipts_not_reused` | #55 |
| `fhir-source-401-refresh` | `sources.fhir_server.refresh_on_401` | #58 |
| `fhir-source-error-body-echo` | `sources.fhir_server.echoed_secrets_withheld` | #56 |
| `mllp-test-own-port` | `sources.mllp.test_own_running_source` | #57 |

## Mutations

`verify/mutations/<group>-<name>.patch` are plain diffs against `src/`, each
modelling a real regression, with header lines `# mutation: <title>`,
`# scenario: <id>` (one or more) and `# profile: <profile>`. `mutate` applies
each to a scratch copy, builds it (no-secrets mutants with
`--no-default-features`) and requires its scenarios to fail: a mutant that
survives fails the command. `--only <name>` runs one.

## Self-check

`self-check` checks the tool: no dependency on the engine crate and no `hie::`
path in `verify/src`, an idempotent normaliser, a canary oracle that fires on
a leaking dummy target, coverage that fails when a tag is removed, unique ids
and known capabilities, valid expected failures and superseded files,
`profiles.toml` in step with the code, and the stand-ins' protocol vectors
(SigV4, MLLP framing, JWT/JWKS, webhook signatures).

## The existing tests

No test under `tests/` is removed by this tool. The end-to-end files below are
stood in for by scenario groups (the capabilities' `supersedes` fields) and
can be retired once their groups are green on both stores; unit, race and
cryptographic tests stay.

| Group | `tests/` files it supersedes |
|---|---|
| api-cli | `loads.rs`; `api.rs` and `check.rs` in part |
| alerts-events | `alerts.rs`, `alert_webhook.rs`, `rule_alerts.rs`, `events.rs`, `check_outcome.rs` |
| auth-secrets | `auth.rs`, `hfs_credentials.rs`, `secrets.rs`, `secret_refs.rs`, `secrets_canary.rs`, `no_backend_startup.rs` |
| runtime | `leases.rs` |
| delivery | `overlap.rs`, `pipeline.rs` |
| sources | `database_source.rs`, `fhir_server_source.rs`, `hl7v2.rs`, `object_source.rs`, `sqs_source.rs`, `zip_drop.rs` |
| real-services | `mssql_source.rs` |

## Historical replay

The full tier (SQLite and PostgreSQL, 486 runs) of this tool as of commit
`1168001` was replayed against the binaries of two earlier releases, built by
`diff`'s baseline cache (later oracles, such as `guard_reads`, would fail more
of the v0.2.0 runs, which has no `/api/events`):

| Release | Passed | Failed | Expected failures | Setup errors |
|---|---|---|---|---|
| v0.2.0 (`6b914ee`) | 75 | 355 | 12 | 44 |
| v0.3.0 (`3a58bfe`) | 395 | 31 | 16 | 44 |

- **v0.3.0.** Every failure is a later change of contract: `manifest` sources,
  the `fhir` format, transform code hashes, the `/manifests` routes and their
  scopes, and new definition checks. The setup errors are definitions using
  those features, refused at start. The nine expected failures recorded when
  the replay ran all failed at their named assertions on v0.3.0 too; v0.2.0
  shows seven of them (it has no FHIR-server source and no events API).
- **v0.2.0.** The release predates the check-now API, the events log and most
  of today's alerting and delivery contract, so most scenarios time out
  waiting on a route it does not have; the input-accounting oracle also flags
  inputs that never became loads. Its passes are the secret store, the
  bearer-token checks and the CLI basics.

So the scenarios pin the current contract rather than any older one: `diff`
against a recent base is the tool for refactors, and the replay shows that
the known bugs are long-standing, not regressions.

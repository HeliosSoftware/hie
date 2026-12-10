---
name: review-pr
description: Review an HIE pull request end to end and give a merge verdict. Use when the user says "review PR 123", "help me review <PR link>", "should we merge this PR", or passes a PR number or URL to review. Checks the PR out in new git worktrees, tests the behavior with and without the change, assesses security fixes for wider implications, measures performance when an impact is likely, files follow-up issues that are not already recorded, posts the review on the PR with those issues listed, and ends with a clear merge / do-not-merge verdict.
---

# Review a pull request

Input: a PR number or URL, plus anything the user adds ("focus on the bucket
source", "don't post the review", "don't file issues").

The deliverable is a **verdict backed by evidence you produced yourself**: the
behavior observed without the change, the behavior observed with it, and what
else the change affects. Reading the diff is not a review. The PR description
and its green CI are claims to check, not evidence.

## Hard rules

- Work only in new worktrees (step 2). Never switch branches, pull, or build in
  the main checkout: other sessions use it.
- Do not push to the PR branch, approve, request changes, merge, or close
  anything unless the user asked for that.
- Filing follow-up issues (step 6) and posting the review on the PR as a
  comment that lists them (step 7) *are* part of this skill, unless the user
  said not to. The posted review is always a `COMMENT`, never an approval or
  a change request.
- Never claim a result you did not observe. If a test could not be run, say
  which one and why.

## 1. Read the PR

Use the REST API (`gh api`); it behaves the same in every `gh` build.

```bash
R=HeliosSoftware/hie; N=<number>
gh api repos/$R/pulls/$N --jq '{title,user:.user.login,draft,base:.base.ref,head:.head.sha,mergeable_state,body}'
gh pr diff $N --name-only
gh pr diff $N
gh api repos/$R/issues/$N/comments --paginate --jq '.[]|{user:.user.login,body}'
gh api repos/$R/pulls/$N/comments  --paginate --jq '.[]|{user:.user.login,path,line,body}'
gh api repos/$R/pulls/$N/reviews   --paginate --jq '.[]|{user:.user.login,state,body}'
gh api "repos/$R/commits/<head sha>/check-runs?per_page=100" --jq '.check_runs[]|[.name,.status,.conclusion]|@tsv'
```

Read the linked issue too (`gh issue view <n>`). It states the bug the PR must
fix; the review tests against the issue, not against the PR's own description.

Establish before going further:

- **What "without" means.** Normally the merge base with `main`. For a stacked
  PR (its base is another PR's branch, or the body says "depends on #X") the
  "without" commit is the parent PR's head, and the verdict must give the
  merge order.
- **What kind of change it is**: bug fix, security fix, feature, performance
  work, refactor, dependency update, CI/docs only. That decides steps 4 and 5.
- **Which part of the engine it touches**: a source (folder, bucket, manifest,
  FHIR server, database, SQS, MLLP), a reader (CSV, NDJSON, Bundle, HL7 v2),
  the transform worker and `hie_runtime/`, delivery to HFS (`destination.rs`,
  `bulk.rs`), the stores (`db/`, SQLite and PostgreSQL), the secret store,
  the API and its auth, alerts, the image or the release chain. Read the page
  of `docs/` that covers it (`development.md`, `running.md`, `sources.md`,
  `transforms.md`, `api.md`, `decisions.md`).

## 2. Create the worktrees

Two worktrees beside the main checkout, each with its own `target/`:

```bash
git fetch origin pull/$N/head:pr-$N
git fetch origin main
BASE=$(git merge-base origin/main pr-$N)        # or the parent PR's head when stacked
git worktree add ../hie-$N pr-$N
git worktree add --detach ../hie-$N-base $BASE
```

- **Never point both at one `CARGO_TARGET_DIR`.** Cargo hashes the package by
  relative path, so the two builds overwrite each other and the "without" run
  silently links the "with" code (or the reverse).
- Stage explicit paths if you ever commit in a worktree; never `git add -A`.
- `hie_runtime/limits.py` and `limits.pin` are pinned by SHA-256
  (`.gitattributes` keeps their bytes): do not let an editor or a checkout
  setting rewrite their line endings.
- If the paths already exist, another session may own them. Do not reuse or
  remove them; pick `../hie-$N-review` and say so.

## 3. Test with and without the change

Prove two things: the problem exists without the PR, and it is gone with it.

1. **Write down the observable claim** in one sentence before building
   anything: "a 2 GB NDJSON object in a bucket source makes the engine hold
   2 GB; with the PR the peak stays under 100 MB."
2. **Run the PR's own new tests against the base.** Copy only the new or
   changed test files into the base worktree (`git -C ../hie-$N-base checkout
   pr-$N -- <test paths>`). They must fail there for the reason the PR gives.
   A new test that passes on the base proves nothing: report it as a finding.
   If the test cannot compile on the base because it uses new API, reproduce
   the behavior another way (next point) and say so.
3. **Reproduce it independently** when the behavior is reachable from outside:
   build the binary in each worktree, start both engines against the same
   sources and stand-in server, and compare what they answer, send, log and
   store. `cargo verify diff --baseline <base commit>` does exactly this for
   the catalogued scenarios (Linux only; see `verify/README.md`). Do not rely
   only on tests the author wrote; they share the author's blind spots. Add
   cases the PR does not cover: the other source kinds, the other readers,
   SQLite and PostgreSQL stores, the build without a secret backend, empty and
   oversized input, the neighbouring code path.
4. **Run the suites on the PR** to look for regressions, as CI runs them (the
   commands are in `.github/workflows/ci.yml` and `docs/development.md`):
   `cargo test`, the `--no-default-features` test list, and the Python
   transform tests. Set `HIE_TEST_PYTHON` to a Python 3.9+; without one the
   end-to-end tests are skipped, and a skipped test is not a passing one. Run
   with `HIE_TEST_DATABASE_URL=postgres://...` as well when the change touches
   a store.
5. **Lint what CI lints** when the PR is not yet green: `cargo fmt --all --
   --check` and both `cargo clippy` lines from `ci.yml`. Run `rustup update
   stable` first because the runners float on latest stable.
6. **Image and Dockerfile changes**: `docker build -t hie:pr-$N .`, then
   `.github/scripts/image-smoke.sh hie:pr-$N <name>`, and `cargo verify run
   --tier container --image hie:pr-$N` on Linux.
7. **Dependency updates** (Dependabot or by hand): read the changelog of each
   major or `0.x` minor bump for breaking changes in the API the engine uses,
   check `cargo tree -d` for a crate now built twice, and compare the `cargo
   audit` report of the base with the PR's. `helios-auth` pins `jsonwebtoken`
   9 (see `.github/dependabot.yml`).

Build and run rules that have cost time before:

- One heavy build at a time. Build the base, then the PR, not both at once;
  check free memory and disk first. Launch anything longer than a few minutes
  so it survives a session restart.
- Build without debug info to keep `target/` small:
  `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0`.
- For a throwaway engine: give each one its own data directory, sources
  directory and port; never the defaults another session may be using; stop
  only the PIDs you started.
- A failure that also happens on the base is not the PR's fault. Check the
  base before blaming the PR, and check whether `main` CI fails the same way.

Record the exact commands and the pass/fail counts for both sides. They go in
the report.

## 4. Security fixes: look past the patch

Do this whenever the PR fixes or touches a security property: API
authentication and scopes, connector credentials and the secret store,
secrets in logs, errors, events or alerts, the transform worker's limits
(`hie_runtime/limits.py`), paths a source or a ZIP entry may read or write,
outbound fetches (FHIR servers, buckets, bulk manifests, the alert webhook and
its signature), SQL sent to a database source, resource exhaustion (unbounded
input, memory, file counts), the image's user and mounts.

Answer each question with evidence, not by inspection alone:

- **Is the hole closed?** Run the exploit against the base (it must work) and
  against the PR (it must fail), then try to get around the fix: other
  encodings (BOM, UTF-16), casing, the same input through another reader or
  another source kind, a compressed or ZIP-wrapped file, a redirect, the same
  call through the API instead of a source file on disk.
- **Where else does the same pattern live?** The same code usually exists once
  per source kind (`src/source/*`), once per reader, and once per store
  (`src/db/*`, SQLite and PostgreSQL). Probe each hit; an unfixed sibling is a
  follow-up issue at minimum and may be a reason not to merge.
- **Does the fix break legitimate use?** A tightened check must still pass
  every valid source definition and file shape. Test the allowed cases next
  to the denied ones.
- **What does the fix itself add?** New error text that leaks a credential or
  a path, a new limit with no configuration or no documentation, a check that
  costs a request per row, a refusal that leaves no event.
- **Is data already affected?** If the bug let bad state be written (a wrong
  receipt, a load marked delivered that was not, a secret stored in clear),
  say whether existing deployments need a cleanup or a migration, and check
  the upgrade (`cargo verify upgrade --from <last release>`).

The repository is public. In issues and PR comments describe the weakness and
where it lives, but leave out working exploit payloads. If you find something
on `main` that is exploitable without credentials or that exposes a stored
secret, stop and ask the user how to report it before filing anything public.

## 5. Performance: measure when an impact is likely

Decide explicitly, and say which way you decided and why. An impact is likely
when the PR touches a hot path: a reader, anything that runs once per row or
per resource, the transform worker protocol, delivery batching, bucket or
manifest listing, store writes per row, retention on large tables, a new
unbounded loop or allocation.

When likely, measure base against PR:

- Release builds (`--release`), same data, same machine, one side at a time.
- A workload at a realistic size for that path. Small fixtures hide
  quadratic behavior; state the file sizes and the row counts.
- At least five runs per side; report the median and the spread, and the
  machine load at the time. A difference smaller than the run-to-run spread
  is "no measurable change".
- Measure memory (peak RSS) when the change buffers, batches or streams.

When not likely, write one sentence in the report: "Performance not measured:
the change is confined to <path>, which runs once per <event>."

## 6. Follow-up issues

Collect everything found that should not block or bloat this PR: unfixed
sibling code paths, missing tests, pre-existing bugs met on the way,
documentation gaps, flaky tests, performance work.

For each one, **search before filing**. Use several different keyword sets,
both states, and look at open PRs too:

```bash
gh issue list --search "<keywords> in:title,body" --state all --limit 30
gh pr list --search "<keywords>" --state open --limit 20
```

- Already recorded and open: do not file. Cite its number in the report; add a
  comment there only if you have new evidence.
- Recorded but closed as fixed, and you reproduced it on `main`: say so in the
  report and ask the user whether to reopen or file a new one.
- Not recorded: file it. One specific title line; a body with Summary, Current
  behavior, Expected behavior, Evidence (`path:line`, the reproduction) and,
  when you have one, a Suggested approach; only labels that exist (`gh label
  list`). Reference the PR ("Found while reviewing #N"). One issue per
  problem.

Do not assign issues to anyone unless the user asks. Things that *must* change
before merging are review findings, not follow-up issues.

## 7. Verdict and report

Start the report with the verdict, on its own line, as exactly one of:

- **MERGE** — verified, nothing blocking.
- **MERGE AFTER: <the specific changes>** — list each required change with
  file and line. Nits are not required changes.
- **DO NOT MERGE** — with the reason: does not fix the problem, breaks
  something, the approach is wrong, or it is superseded by #X.

No "looks good overall", no "probably fine". If the evidence is incomplete,
the verdict is "MERGE AFTER" or "DO NOT MERGE" plus what is missing, never a
hedge.

Then, in this order:

1. **Why**, in two or three sentences.
2. **With and without**: a table of each scenario, the result on the base, the
   result on the PR. Include the commands, or the path of the script that ran
   them.
3. **Security assessment** (when step 4 applied): closed or not, bypass
   attempts, sibling paths checked and what each showed.
4. **Performance** (measured numbers, or the one-sentence reason it was not
   measured).
5. **Findings in the PR**, split into blocking and non-blocking, each with
   `path:line`.
6. **Follow-up issues**: filed (with links) and already recorded (with links).
7. **Merge mechanics**: CI state on the head, behind or conflicting with
   `main`, stack order, anything to do after merging (migration, config,
   a release).
8. **What was not tested**, and why.

### Post the review on the PR

Post the report on the PR, unless the user said not to. Write it to a file
outside the worktrees and post it as a `COMMENT` review, never as an approval
or a change request unless the user asked for that:

```bash
gh api -X POST repos/$R/pulls/$N/reviews -f event=COMMENT -F body=@review.md \
  --jq .html_url
```

The posted text is for the PR author and for whoever reads the PR later:

- Same order as the report: verdict first, then the sections above. No
  session references, no local paths (worktrees, scratch files, script
  locations); paste the commands that matter instead.
- **Always include the "Follow-up issues" section**, as a list with one line
  per issue: `#123` and what it covers, in two groups, "Filed from this
  review" and "Already recorded". Write the bare `#number` so GitHub links the
  PR and the issue to each other. When there are none, say "No follow-up
  issues."
- The rule from step 4 holds: describe a weakness and where it lives, without
  working exploit payloads. Leave out anything you stopped to ask the user
  about.

Post once, after step 6, so that every issue number exists. On a re-review,
post a new review that says what changed since the last one; do not edit the
old one. If follow-up issues are filed after the review was posted, add them
in a PR comment (`gh api -X POST repos/$R/issues/$N/comments -f body=...`).

Give the URL of the posted review in the report to the user. If posting
failed, say so and say where the review text is.

## 8. Clean up

Target directories are large and the disk is shared.

- Stop every engine, stand-in server and container you started.
- Delete `target/` in both worktrees once the report is written.
- Remove the worktrees and the local `pr-$N` branch when the verdict is final.
  Keep them when the verdict is "MERGE AFTER" and a re-review is likely; say
  in the report that they remain and where.
- Remove only the worktrees you created, and check nothing is using them
  right before each removal.
- Probe scripts worth keeping for a re-review go outside the worktree; give
  their absolute path in the report.

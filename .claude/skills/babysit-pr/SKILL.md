---
name: babysit-pr
description: Monitor an HIE pull request through CI and review until it is ready to merge. Use when the user asks to babysit, watch, monitor, shepherd or "get green" a PR, or to "see PR 123 through the build". Waits without polling loops, diagnoses failed checks against the HIE workflows, separates real failures from infrastructure flakes, fixes what belongs to the PR, and reports when the PR is ready. Merges only when the user asked for a merge.
---

# Babysit a pull request

Input: a PR number or URL. Goal: every check on the current head is green,
review comments are answered, the branch merges cleanly, and the user knows
it. This skill does not review the change; use `/review-pr` for that.

## Hard rules

- **Merge only when the user asked for it** in this request ("babysit and
  merge"). Otherwise report "ready" and stop.
- One PR at a time. Never batch PRs onto an integration branch to save CI.
- Work in a worktree of the PR branch (`../hie-<N>`), never in the main
  checkout. If `/review-pr` left one, use it.
- Sign commits. Never override `user.email` or pass `--no-gpg-sign`.
- Stage explicit paths. Never `git add -A` or `git commit -a` in a worktree.
- Push to a contributor's fork branch only if the user asked and the PR allows
  maintainer edits (`maintainer_can_modify`). Otherwise post the fix as a
  suggestion or report it.
- Never force-push over commits you did not write. That includes Dependabot
  branches: a commit pushed there stops Dependabot from rebasing the PR. Ask
  for a rebase with a `@dependabot rebase` comment instead, and only when the
  user asked for it.

## Waiting

Never write a polling loop or a `sleep` loop. Use one watcher per PR.

**In T3 Code:** handle the checks and comments that already exist, call
`watch_pull_request`, and end the turn. A wake is news, not a merge decision:
re-check the merge gate below yourself. Call `unwatch_pull_request` before
handing back (ready, blocked, or asking a question). A delegated child task
never watches.

**Everywhere else:** `scripts/pr-wait` in this skill's directory (use its
absolute path).

```bash
pr-wait <pr|url> [--until green|any-change] [--interval 180] [--timeout 10800]
```

It prints one line per event and exits `0` when CI is green on the head or the
PR merged, `1` when it needs you (failed check, conflicts, new comment or
review, head moved, PR closed, cancelled checks nobody re-ran), `2` on bad
input or an unreadable API, `3` on timeout. In Claude Code run it under the
Monitor tool so each line wakes you; otherwise run it as one long background
command. Start it again after every push and after handling an exit `1`.

When an event needs no action, end the turn without a message. Never post or
say "still waiting".

## Reading PR state

Use REST (`gh api`); it behaves the same in every `gh` build.

```bash
R=HeliosSoftware/hie; N=<number>
gh api repos/$R/pulls/$N --jq '{head:.head.sha,mergeable_state,draft,fork:.head.repo.full_name,mcm:.maintainer_can_modify}'
SHA=$(gh api repos/$R/pulls/$N --jq .head.sha)
gh api "repos/$R/commits/$SHA/check-runs?per_page=100" --jq '.check_runs[]|[.name,.status,.conclusion,.html_url]|@tsv'
gh api repos/$R/issues/$N/comments --paginate   # conversation
gh api repos/$R/pulls/$N/comments  --paginate   # inline review comments
gh api repos/$R/pulls/$N/reviews   --paginate
```

"All complete" on one read is not green: a workflow that has not started yet
has no check runs. Confirm it on a second read (`pr-wait` does).

## What runs on a PR

Workflows come and go; list `.github/workflows/` and read the `on:` block
rather than trusting this table. As of writing:

| Check | Workflow / job | Reproduce locally |
|---|---|---|
| `Test (Linux)` | `ci.yml` `test` | in the job's order: `cargo fmt --all -- --check`; `cargo clippy --all-targets -- -D warnings`; the same with `--no-default-features`; the Python transform tests; `cargo test`; the `--no-default-features` test list. Set `HIE_TEST_PYTHON`. `rustup update stable` first |
| `Container image (Linux)` | `ci.yml` `image` | `docker build -t hie:local .` then `.github/scripts/image-smoke.sh hie:local <name>`. Skipped on pull requests from forks and from Dependabot (no secrets there) |
| `Dockerfile check (Trivy)` | `security.yml` `trivy-config` | fails on a HIGH or CRITICAL finding in the Dockerfile |
| `Hadolint` | `security.yml` `hadolint` | `hadolint --config .hadolint.yaml Dockerfile` |
| `Container image (smoke test, Trivy report only)` | `security.yml` `trivy-image` | the same build and smoke test on a GitHub-hosted runner; only the smoke test can fail it |
| `Rust dependencies (Trivy, report only)`, `Rust dependencies (cargo audit, report only)` | `security.yml` | report only: green does not mean "no advisories". Read the job summary |

`ci.yml` runs on the self-hosted runners, which are shared with the HFS
repository: a run can sit queued for a long time. `security.yml` runs on
GitHub-hosted runners. `cargo verify` is not run by CI; see `/review-pr`.

No check is marked "required" by a ruleset, so `mergeable_state` does not tell
you CI passed. The gate is the one below.

## When a check fails

1. **Read the log before doing anything.**
   ```bash
   gh api repos/$R/actions/jobs/<job id>/logs > "$TMP/job.log"   # job id is the check run id
   gh run view <run id> --log-failed                              # alternative
   ```
   Find the first error, not the last one. The `test` job stops at its first
   failing step, so later steps did not run: after fixing one failure expect
   that there may be another.

2. **Decide whose failure it is.** Check `main` first:
   ```bash
   gh api "repos/$R/actions/workflows/ci.yml/runs?branch=main&per_page=5" --jq '.workflow_runs[]|[.id,.conclusion,.head_sha[0:9],.created_at]|@tsv'
   ```
   - **Same job red on `main` for the same reason** → not this PR's. Typical
     causes: a new stable rustc/clippy release (runners float on latest
     stable), or a new finding against an unchanged Dockerfile or base image.
     The fix goes in its own PR against `main`; search for an existing issue
     or PR before opening one. Do not fold it into this PR.
   - **Infrastructure**: runner lost, the shared Docker server unreachable or
     out of space, registry or download timeout, a cancelled run. Re-run
     (step 4).
   - **Caused by the PR** → reproduce locally in the worktree, fix, push.
   - **Flaky test** (passes on re-run, unrelated to the diff) → re-run once,
     and make sure it is recorded: search issues for the test name, file one
     with the log excerpt if it is new.

   State which of these it is, and the evidence, in the report. "Probably a
   flake" without a log line or a `main` comparison is not a diagnosis.

3. **Fixing.** Reproduce the failure locally before changing code and confirm
   the fix locally before pushing; every push costs a full CI run on shared
   runners. Keep the fix the size the failure needs. A push touching
   `.github/workflows/` may be rejected over HTTPS when the token lacks the
   `workflow` scope; push over SSH instead.

4. **Re-running.**
   ```bash
   gh api -X POST repos/$R/actions/runs/<run id>/rerun-failed-jobs
   gh api -X POST repos/$R/actions/runs/<run id>/rerun     # if the first returns 403 (run cancelled before any job started)
   ```
   Re-run a given job at most once without new evidence. A second failure of
   the same test is a real failure until shown otherwise.

## Review comments

Act only on comments newer than the latest push. Verify every finding against
the source before changing code; a reviewer, human or bot, is useful and
sometimes wrong.

- Real bug in the PR's intended case → fix it.
- False positive, or out of scope → reply with the written reason. Do not
  silently ignore it. Out-of-scope items worth doing become follow-up issues
  (search first, then file).
- Keep the PR at the size its goal needs. Decline extra tests for cases that
  do not matter, speculative guards and drive-by refactors, with a reason.

Replies are posted in the user's name: write them for the PR author, state
facts, no session references.

```bash
gh api -X POST repos/$R/pulls/$N/comments/<comment id>/replies -f body="..."
gh api -X POST repos/$R/issues/$N/comments -f body="..."
```

## Base branch

- **Do not merge `main` into the PR just to bring it up to date.** No ruleset
  requires an up-to-date branch, and each update costs a CI run.
- Do update when: `mergeable_state` is `dirty` (conflicts); a fix the PR needs
  to go green has landed on `main`; or commits on `main` since the last green
  run touch the files this PR touches (`git diff --name-only <last green
  base>..origin/main` against the PR's file list). `Cargo.lock` counts: two
  dependency PRs that are each green can still conflict or break together.
- Prefer `git merge origin/main` over a rebase on a branch others have
  reviewed or that belongs to a contributor; it keeps review comments attached
  and needs no force-push.
- If another PR has made this one obsolete, stop, report it, and ask before
  closing anything.

## Merge gate

The PR is ready when all of these hold on the **current head**:

- Every check run is `completed` with `success`, `skipped` or `neutral`,
  confirmed on two reads, and the set includes `Test (Linux)`.
- No conflicts; no commits on `main` since the green run that touch this PR's
  files.
- No unanswered review comment newer than the last push; no review in
  `CHANGES_REQUESTED` state.
- Not a draft, and not stacked on an unmerged PR.

Then report: PR link, head SHA, checks summary, what you fixed or re-ran and
why, follow-up issues filed. If the user asked for a merge, `git fetch` and
re-check the gate immediately before merging, with a merge commit (history on
`main` is one `Merge pull request #N` per PR):

```bash
gh api -X PUT repos/$R/pulls/$N/merge -f merge_method=merge -f sha=$SHA
```

Passing `sha` makes the merge fail if the head moved after you checked.

A merge to `main` publishes nothing: a release is cut by hand from a version
tag (`RELEASING.md`). Do not tag or release as part of this skill.

## Rate limits

`gh pr view`, `gh pr checks` and `gh pr create` use GraphQL; REST has a
separate budget. If reads start failing:

```bash
gh api rate_limit --jq '.resources|{core,graphql}'
```

Wait for `reset` with one background command. Never restart a watcher in a
tight loop.

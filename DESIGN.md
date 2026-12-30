# Design

> Removed in hk 3596 (2026-11-13): the release, rollout, agent and promote
> commands, the `manifest` and `rollout` packages, and the Discord deploy post
> no longer exist. mergewake does not deploy. The sections on manifests, command
> and container installs, failure boundaries for installs, and the deploy part of
> the package table describe that removed code; they are kept as history.

mergewake moves routine coordination into a small deterministic pipeline. A
repository owns the policy describing harm that can happen before a revert; a
host owns what it may install and which local model CLIs it may invoke. Neither
PR text nor a release manifest authorizes a host command.

## From PR open to a healthy fleet

```mermaid
flowchart TD
    A[PR opens or head updates] --> B[Independent diff-only review]
    A --> C[Classify paths and change kinds]
    B --> D[Post one review for the exact head]
    C --> E{Blocking?}
    E -->|yes| F[Green CI and resolved findings]
    D --> F
    E -->|no| G[Green CI]
    F --> H[Shadow decision or GitHub squash merge]
    G --> H
    H --> I[Main CI]
    I -->|red| J[Locate regression and open one revert PR]
    J --> K[Task recovery and notification]
    I -->|green| L[Publish derived release manifest]
    L --> M[Host verifies and installs allowed files]
    M --> N{Smoke and digest checks pass?}
    N -->|yes| O[Receipt and report]
    N -->|no| P[Restore snapshots and reject release]
    O --> Q[Resident component monitors]
```

`daemon` runs one goroutine per enabled role: PR polling feeds review and land,
main CI feeds watch, and reap sweeps merged work. Each role polls every configured repo and reports errors independently.
Polling alone completes delivery; no public ingress is required. The daemon
package exposes `Trigger(role)` for optional trusted webhook adapters. Timers
remain active if no adapter is present.

Every role uses positive jitter and exponential backoff (capped at 30 minutes,
or its configured interval when longer). The shared GitHub transport serializes
requests, revalidates cached GET bodies with ETags, observes X-Poll-Interval,
X-RateLimit-Remaining/Reset and Retry-After, and delays subsequent requests.
Throttle waits never hold the serialiser: a polling GET inside its recorded
poll window replays its cached representation or is skipped until the
deadline, while requests for every other key proceed.
Mutations are never implicitly retried and invalidate cached representations.

OS advisory locks in the user's cache directory exclude duplicate host roles
even across different state/config directories, and release automatically at
process exit. Operators running multiple users must use a single service account.
Per-role status files are atomically written under state_dir/daemon. Cancellation
stops new polls and aborts API/model/install work. Local command process groups
are killed together; rollback uses a fresh bounded context before shutdown
returns. File and command journals preserve recovery after a hard kill.

Shadow is the daemon default. Acting requires host `daemon.act` and `--apply`;
landing and recovery also obey repository policy. Standalone review likewise
requires `--apply`.

## Package boundaries

| Package | Owns |
| --- | --- |
| `config` | Strict YAML, model-option validation, explicit host and repo selection. |
| `policy` | Slash-aware path globs, previous names on renames, change-kind matching. |
| `github` | Bounded HTTP requests and pagination, CI evidence, PR operations, inverse trees, release assets. |
| `daemon` | Independent role scheduling, advisory locks, status, backoff and optional triggers. |
| `pipeline` | Landing, one-pass review, CI diagnosis, the Discord feed's events, outbox and sender. |
| `integrations` | CLI runner, notifier and task-sink interfaces and adapters. |
| `discord` | Webhook message types and limits, one post attempt, rate-limit parsing; never exposes a webhook URL. |
| `reap` | herdr pane and git worktree inspection, ssh execution, remote-URL parsing, protect globs. |
| `archive` | Job-dir plan, credential exclusion, verified copy to a synced Drive folder, hk attachments and comment, guarded delete. |

The command layer handles flags, signals, and polling. Tests replace each external
boundary with a fake or a local HTTP test server. Mutating operations have no
implicit HTTP retries: a timeout can leave a remote action's outcome uncertain.

## Policy and landing

Policy is fetched at the current base-branch commit, never from the PR head or
an untrusted checkout. Globs use `*`, `?`, character classes, and `**` as a complete
path segment; `**` spans zero or more segments. A rule matches any listed path
and any listed kind; omitting kinds means all kinds. Blocking wins over routine.
Renames test both the old and new names. Unknown kinds and empty change lists
classify as blocking. A truncated file list stops landing.

The merge gate holds all of these for one head: every required named check
succeeded at the head (missing, queued, skipped, neutral, and ambiguous
check/status evidence cannot be green and waits silently), zero unresolved
review threads, the `mergewake/reviews/<pr>/<head>-done` marker for a reviewed
head together with the head-bound passes `review.login` posted (a bare ref is
forgeable; the receipts are the trust anchor), and a mergeable PR. A base that
moved on never blocks: the gate records it as `base_behind` for information, and
a conflict-free PR lands on its own head. A blocking PR still needs its two distinct
passes because the marker is only written once every required pass posts. Reviewing a subsequent head is another single
pass, not a review round.

Before acting, landing re-runs the whole gate on a fresh PR read, base head and
policy revision, then merges through GitHub's SHA-bound squash call. A head
that moved since the verdict is never merged. There is no global merge lock or
forced rebase. Review resolution and the merge call cannot be one GitHub
transaction; a new finding can still race the final check. Native branch
rules remain available to a repository that requires stronger enforcement.

## Independent review

The author family is supplied by a trusted caller or the PR's
`Mergewake-Author-Family` trailer. It describes the underlying model, not the CLI
brand. Pairings map that family to ordered profiles from different families;
optional scopefuel gates can deny a candidate. The caller remains responsible
for truthful author metadata and profile-family declarations.

A server-side ref named `mergewake/reviews/<PR>/<head>` claims the pass before
model invocation. It prevents two hosts from spending on the same head. The
reviewer runs in a reviewer pane on a checkout of the reviewed head (a local
`review.panewire.checkouts/<label>` worktree, or the node's own worktree when a
checkout spec is used; see [reviewer checkouts](docs/config.md#reviewer-checkouts)).
The pass reviews the PR diff. On round one the brief asks the reviewer to run
`git diff <base>...<head>` in its checkout. From round two the brief inlines the
delta patch (hunks changed since the last reviewed head) and asks for that delta
only; if the delta brief cannot be published, the round falls back to the
round-one instruction. mergewake imposes no tool sandbox on the reviewer pane:
the spawn passes no tool, MCP, permission or profile restriction, and the pane
runs as panewire launches it. The only restriction the code applies is the
checkout: with `review.checkout_exclude` set, the worktree is sparse and omits
the excluded paths, which is not access control because git can still read the
repository.

The response must be a bounded JSON findings array. Paths and new-side line
numbers must exist in the supplied diff. mergewake checks that the PR head is
still the same and submits the marker and all inline comments in one review.
There is no second tester, fix round, or automatic retry on invalid model output.
A failed or interrupted review leaves its claim for operator inspection.
Diffs larger than 2 MiB and unsupported output need manual review.

## Main CI recovery

The watcher stores the last observed green head locally. On red main it walks
first-parent history, bounded by `watch_limit`, and checks existing CI evidence.
On first use it discovers a green ancestor. Later green evidence inside an older
checkpoint interval supersedes that checkpoint, avoiding attribution to an older,
recovered failure. The remaining green-to-red interval is bisected using cached
check results. Incomplete evidence stops attribution. The boundary must map to
one merged PR whose squash SHA and base branch agree with GitHub.

Reverting uses GitHub tree and commit APIs. For every changed path, its current
blob and mode must still equal the culprit's postimage. The new tree restores
that path's preimage while preserving unrelated main changes. Later edits on a
changed path, non-regular files, ambiguous PR mappings, or non-linear history
require an operator. This is deliberately more conservative than applying fuzzy
reverse patches. The watcher opens a revert PR; it never auto-merges one.

The fixed `mergewake-recovery-latch` Git tag is created by an exclusive Git-ref
operation before creating the `mergewake/recovery` branch. It is a repository-wide
latch across watcher hosts and survives GitHub's automatic deletion of merged PR
branches. Clearing the tag and any remaining branch is the operator's explicit
authorization for another recovery. A leftover branch also stops recovery even
when its tag is absent. If branch or PR creation fails after the tag exists, the
latch remains. No distributed service or lease system is needed.

After opening a revert, the sink records recovery and attempts to reopen the
origin task, and the notifier posts an event with a deterministic ID. A
`Mergewake-Task` PR trailer selects the task, with a configured repo task as a
fallback. The handoffkeep adapter uses show, comment, then the explicit reopen
operation with a required reason, entering `reopened`. Unsupported older servers
and protected authority refusals return a clear failure after the comment; the
notification includes it and the recovery latch remains set.

## Merged-PR reaping

Agent panes and git worktrees accumulate on session hosts after their PRs
merge. Mergewake closes no pane; panewire's node closes the pane of an ended
job, and reap waits as `pane-in-use` while that pane still uses a worktree.
Once main's CI after the merge is green, reap removes the worktree and local
branch. `reap.worktree_after` (default `0`) adds an optional delay after the
merge.

Panes are matched by evidence, never by title or name alone: `herdr agent
list` runs on each configured `hosts[]` entry (`ssh <ssh>` for remote hosts),
and a pane's `cwd` must inspect as a linked git worktree whose current branch
equals the PR head branch, whose checked-out commit equals the PR head SHA,
and whose origin remote names the configured repository. URL and scp-style
`git@host:owner/name` remotes both parse; a canonical clone, subdirectory
checkout, detached head, foreign remote or reused branch tip never matches.

Panes whose worktrees are still in use are recorded as `pane-in-use`, so reap
leaves the panes and worktrees alone. Panewire's node owns pane closing; its
[pane sweep](https://github.com/mgh3326/panewire/blob/main/docs/pane-sweep.md)
closes an ended job's pane after the `Mergewake-Task` hk task is moved to
`merged`.

Worktree removal has further conditions. When `worktree_after` is positive, the
merge must be older than it. The PR must name a candidate worktree on some
host — a matching pane cwd, a prior receipt row or its task's job record —
before any per-PR row or GitHub call happens, so a busy repo's old merges stay silent. The list
endpoint omits `merge_commit_sha`, resolved through the single-PR endpoint
only for PRs with candidates. The watch role's recovery convention must show
neither an open recovery nor one merged within seven days, and the listing
itself is bounded to merges inside `reap.scan_after` (default 30 days). The
worktree must still be
registered, unlocked, clean and unattached, and every gitignored file it
holds (`git status --porcelain --ignored`) must match the `reap.regenerable`
allowlist — expendable build and cache output like `.venv`, `node_modules`
or `dist`. A slash-free pattern matches only the ignored entry's last
segment, so an ignored `bin/local.env` inside a tracked `bin/` cannot ride
the `bin` name past the refusal; anything else (`.env`, notes, unknown
output) refuses removal
rather than let `worktree remove` delete it silently, with the refusing
paths in the receipt's `files` field and a count-plus-hash
`ignored-files:N-xxxxxxxx` reason. No live pane, including a plain shell,
may use it. Local and ssh hosts re-read `herdr pane list` before each removal.
On a hub host, the pane list from `GET /v1/nodes/agents` must be less than
60 seconds old at the removal check. The node checks again at removal.
The branch must carry no unpushed commits — merged
into the base or fully pushed. Removal is `git
worktree remove` and `git branch -d`; the code has no force flags to reach
for. Candidates come from live panes, from prior `reap.jsonl` rows and, for a
PR with `Mergewake-Task`, from the record of the task's bound job, which names
the host and cwd, so a worktree remains discoverable after its pane is gone. Anything unknown or
ambiguous is skipped with a reason rather than deleted. A receipt-named PR stops being
refetched once every worktree its rows named reached `removed` or
`worktree-gone`; otherwise each refetch attempt stamps a `check-pr` row so
persistent skips poll GitHub at most once a day — the stamp is written even
under `--dry-run`, since the GitHub call really happened — and one PR's
fetch failure never aborts the pass.

An acting hub pass with `reap.handover_checkouts` enabled may remove a dirty
or unpushed worker checkout after a healthy, unreverted merge. A hand-over ref
or the merged PR must identify a snapshot whose sole parent is HEAD. A fresh
terminal hk job must match the host, the repository and branch of its recorded
worktree (hk records no directory) and the PR task. Missing evidence
keeps the original refusal, and active jobs, task mismatches and read failures
give `snapshot-job-active:<state>`, `snapshot-task-mismatch` and `snapshot-unread`.
Reap checks for an open PR and panes again, inspects the checkout and records
the commit and ref before asking the node to prove tracked equality and save
untracked files. Ignored files still keep the checkout unless regenerable.
Only a mismatch permits another snapshot, newest first, up to three attempts.
The receipt records the node's refusal or its confirmed removal and saved files.

With `reap.leftover_edits` enabled, an acting hub pass may also remove a merged
PR's checkout that still has uncommitted edits, after the ordinary removal
answered `dirty` and after the snapshot step, when that one is on and could not
stand for the edits. The PR's task must be known and its jobs ended, and open
PRs, panes and the checkout are read again. Reap records the PR, task and head,
then asks once; the node saves every edit on hk as one patch, proves that it
restores and removes the checkout. Only an answer that names the saved document
counts as a removal.
For a dirty checkout without a merged PR, reap follows up to five hk job records to prove another job finished the task on a merged, unreverted PR and requires patch evidence for any edits before counting the removal.

With `reap.keep_commits` also on, a checkout whose work another job finished and
merged no longer stays for good because it holds commits GitHub does not have
(operator decision 669). Reap proves the take-over and names the checkout's own
job — the one the node knows for it, the branch's job, or an earlier seat of the
finishing task — never the finishing job itself. The node pushes the commits to
`refs/panewire/kept/<job>/<HEAD>`, apart from every branch, saves the edits and
removes the checkout, and the owning lane is told once. A job that committed near
its own merge keeps its checkout.

With `reap.archive` enabled, an eligible job dir is archived after reap has
seen no live pane and a terminal job record for at least `min_age`, and
`archive-jobs` does the same for a host's backlog. The job dir — never the
worktree, which git already holds — is copied uncompressed into a synced
Google Drive folder, sha256-verified
file by file, described by a `manifest.json` beside it, its text files stored
as hk attachments, and the hk task commented with all of it. Credential-like
names are never copied or uploaded, only listed. Only after every step, and
a re-listing that shows the job dir unchanged, is it deleted; any failure
keeps it for the next pass.

## Manifests and verified installs

A release commit must have green required checks and be an ancestor of the
configured main branch. Sources come from regular Git blobs at that full SHA,
not the local working tree. The manifest is deterministic and contains schema
version, repo, commit, source path, target path, byte length, SHA256, and mode.
Only `0644` and `0755` are supported. Overlapping file targets are rejected.
The tag is `mergewake-<full-SHA>` and the asset is `mergewake-manifest.json`.

Publication reserves the commit tag, creates a draft release, uploads the
manifest, then publishes it. Interrupted drafts can be resumed with identical
content. Existing manifests and tags are never replaced. Manifests are derived
assets; nothing writes hash pins or generated inventories back into Git.

Hosts fetch the newest published mergewake release and confirm the asset's repo,
SHA, tag, current main ancestry, and green checks. A receipt prevents automatic
downgrades or divergent releases. The host's inventory must independently match
each permitted source, target, and mode. Deny patterns override the inventory;
denied files are never fetched, changed, or smoke-installed. No permitted targets
means refusal. Source deletion does not imply target deletion.

Installation has these steps:

1. Canonicalize the configured root and refuse symlinks beneath it.
2. Acquire a host-local per-repo directory lock and recover an unfinished journal.
3. Verify current receipts and real bytes; return quietly when already healthy.
4. Download and verify all permitted bytes before changing any target.
5. Snapshot previous bytes, permissions, existence, and the previous receipt.
6. Persist a rollback journal, then replace each file with a same-directory rename.
7. Run the configured smoke command with a timeout, then verify installed bytes and modes.
8. Persist the receipt, remove the journal, and report the result.

On write, smoke, or post-install verification failure, rollback restores prior
bytes and permissions and removes newly created files. It also restores the old
receipt, including after a crash between receipt creation and journal removal.
A rejection receipt prevents repeatedly trying a release that rolled back. If
rollback fails, evidence remains on disk and installation fails visibly. Dry
runs validate the manifest and permitted plan but do not download all payloads,
check live smoke behavior, lock, or write state.

File replacement is atomic per file, not across the entire inventory. Processes
can observe a mixed version during replacement. No service restarts, migration
rollbacks, or reversal of smoke-command side effects are attempted. Keep smoke
commands read-only and use dedicated roots without competing writers. The local
lock does not serialize two differently configured repos targeting the same root;
operators must give each inventory its own root.

## Failure boundaries and omissions

- Missing policy, incomplete API pagination, malformed data, and uncertain CI
  produce errors rather than permission to act. Resident loops log errors and
  poll again; once commands return a failing exit status.
- A crash leaves a local lock. Operators must inspect the process and journal
  before removing the stale lock. The next acting rollout restores the journal
  before starting another attempt; dry runs never perform recovery.
- Audit records, GitHub operations, task updates, and notifications cannot commit
  together. Reporting errors are returned, but there is no durable outbox or
  cross-host replay. Inspect the retained GitHub latch and local audit after
  partial failures. Unknown HTTP outcomes require inspection, not blind retries.
- The release asset is authenticated through GitHub and checked against Git
  contents and a tag. There is no signature, transparency log, or offline trust
  root; repository writers and host config owners are trusted.
- File manifests use schema 1; command/release manifests use schema 2. Mixed
  file and command inventories in one transaction are refused. Host recipes are
  trusted local code and can have side effects beyond the target label. Only the
  same pinned installer, verify and smoke can establish rollback success; this
  cannot reverse database changes or arbitrary external actions.
- Serial/canary gates trust operator-owned success receipts. The desk must share
  or replicate that directory across hosts; mergewake supplies no fleet transport.
- The v* workflow builds release binaries; no service activation or restart occurs.
  Service units are examples for the desk to install separately.
- Container deploys stop the previous container first, so each target is briefly
  unavailable. There is no blue-green swap, replica management, registry API call,
  or rollback of volume-contents or database changes.
- CI recovery uses recorded checks; any-ref workflow dispatch and flaky-test
  reruns are not implemented. Missing evidence deliberately requires an operator.
- All four builds disable CGO. Linux outputs are statically linked; Darwin outputs
  retain macOS system-library dependencies. Fully static Darwin executables are
  not provided.
- No git replacement, source-control server, global merge queue, lease framework,
  multi-round review manager, or integration-source imports are included.

These constraints keep the first release reviewable while providing real API
operations, durable local rollback, and an explicit path from shadow observation
to operator-approved activation.

## Command and release installs

A schema-2 manifest contains commit, repo and logical target/kind entries, plus a
digest for container targets. It never carries executable commands. The host
config independently supplies recipes, verify expectations and deny patterns. For
pure `release` inventories, rollout selects the newest compatible published v*
release and resolves its tag to a commit, then checks main ancestry and CI as
usual. The binary downloader resolves the requested SHA to a release tag and
checks SHA256SUMS and asset size before atomic replacement; it rechecks the tag
after download.

Before mutation every selected target needs an installed receipt or an explicit
initial_sha whose verify command proves the prior installation. The journal
records each previous SHA and recipe fingerprint before each command begins.
On install/verify/smoke failure, cancellation or interrupted-process recovery,
the exact same recipe reinstalls the previous SHA, verifies it and runs smoke.
Failed rollback retains the journal; every attempt writes a rollback receipt and
rejects the failed release. An operator must inspect before retry. Changed recipes
or newly denied rollback targets cause refusal rather than unauthorized execution.

Only after every target's verification and smoke pass are the installed receipt
and per-target gate receipts published. A serial host waits for earlier hosts;
a canary follower waits for the canary's success for this exact repo/commit/target.
Repeated healthy polls reverify commands and can repair missing shared receipts.

## Container installs

The container kind deliberately implements a small subset of cluster scheduling
for single-host services: an immutable image digest, host ports, one env file,
optional volumes, a restart policy and an HTTP health check. It does not model
replicas, services, ingress or storage classes. A schema-2 manifest entry names
the logical target, `kind: container`, and normally the digest; `rollout --digest`
supplies or overrides it for a single target. Tags are never resolved or deployed.

Both containers need the same host ports, so a rolling start is impossible without
a proxy or a second port set. The chosen swap is stop, rename to
`<name>.mergewake-prev`, start the new digest, then health-check. The rename keeps
the previous writable layer, so rollback does not need a pull or a writable-layer
copy. The cost is a short outage per target, reported as normal rollout state.
If the new container is unhealthy, it is removed, the preserved container is
renamed back and started, and its health is checked again before the prior receipt
is restored. Both the journal and the receipt are written before the operations
they authorize, and a crash is replayed from the journal.

After success, images of that repository are collected except the current digest,
the newest `keep` previous digests, and any image referenced by a container. The
receipt's digest history is the retention list, so collection does not depend on
image timestamps. Removal failures are warnings; they do not reverse a healthy
deploy. Adopt records an operator-started container as the first receipt, and
status compares the receipt with the runtime and the health URL. Drift always
refuses a deploy rather than silently replacing an unrecorded container.

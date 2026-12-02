# Per-change and nightly unit tests

Each PR head runs the union of:

1. **ALWAYS**: never-OK guards for session traces, client/principal data,
   credentials or money, when this fork changed the test after base
   `1b1861c29d13427bac196932c19cb683c930e205`, or the test covers source this
   fork changed after that base. Issue-linked recorded real-system faults also
   remain ALWAYS, regardless of ownership.
2. **DIRECT AFFECTED**: each changed file's own tests (same basename, colocated
   or under `__tests__`) and tests that import it directly. There is no
   transitive closure. A changed test selects itself.

If the unique direct set exceeds **150 files**, run ALWAYS only. The job summary
prints **affected set too large: covered by the nightly run**. The cap counts the
whole direct set before union with ALWAYS; it never removes an ALWAYS guard.
Everything else runs in the full nightly suite. No test is removed.

Local `pnpm verify` is unchanged: it still uses Paperclip's conservative graph.
This fork's PR policy is deliberately different.

## Auditable inputs

`scripts/ci/unit-gate-always.json` is the positive ALWAYS list. Each path carries
its never-OK class and reason, original audit evidence, and fork ownership proof.
Ownership uses `git log --name-only --no-renames BASE..HEAD`, not a net diff:
changes that were later reverted still count. Each owned test names a commit;
each source-owned test names its changed source files and commits. Source ties
use own-test basenames, a resolved direct import (including type imports and
literal mocks), or an explicit static read of a changed repository file. Source
reads establish ALWAYS ownership without expanding DIRECT selection.
Dependencies on fork-changed shared entry points remain guards;
we do not assume they are unrelated just to reduce the list.

The round-2 list has 631 paths: 73 fork-changed tests and 558 tests tied to
fork-changed sources. The remaining 439 upstream guards leave ALWAYS, but still
run when directly affected and in the full nightly run. The source audit has no
qualifying issue-linked recorded-fault entries. A `KEEP AS GATE` verdict alone
is not a reason. A test-case ordinal is not a recorded-fault issue.

Update the list when a new never-OK guard or issue-linked fault is added, or when
this fork changes code protected by an upstream guard. The recorded ownership
head is the audit snapshot, not a promise that later changes are classified.
The older `unit-gate-off.json` and `unit-gate-empty.json` remain historical inputs;
neither decides this policy.

## Direct selection and failure behavior

`direct-unit-tests.mjs` parses test source with the repository's pinned parser.
It resolves relative specifiers, NodeNext JS-to-TS spellings, index files, the
source aliases in the unit Vitest configs, and workspace package export maps.
Built `dist` exports map to their source files. It includes literal dynamic
imports, CommonJS requires, type imports and mock specifiers. A barrel counts
only as an import of that barrel, not as an import of every file it re-exports.
Deleted source paths remain resolution candidates, so their direct importers
still run. No filesystem-read, subprocess, unknown-loader or transitive graph
expansion is applied. The full nightly remains the backstop for these deliberate
gaps. A direct set can contain non-unit test paths; existing launchers retain
ownership of which files they can execute. Browser routing is unchanged.

`select-unit-gate.mjs` writes `.ci-unit-gate/selection.json`, including the exact
checked-out commit, direct candidate count, cap decision and final union.
For GitHub's PR merge checkout, changed paths are the diff between the first
parent (current target) and the merge, not just the previous PR commit.
An unavailable or unparseable selection runs ALWAYS only and reports the
reason; it never restores the unrelated full suite.

The same positive selection controls root/workspace, Runner, Runner-support,
sandbox-provider, standalone Vitest configs, and Node launchers. Vitest checks
its discovered files against the list. Zero is valid when that config has no
allowed file. Standalone configs and otherwise unowned Node tests have a
supplemental lane. Rust typechecking stays on PRs; full Rust tests run nightly.

The selected artifact is required, commit-bound, and must contain every ALWAYS
file. Missing, stale, malformed, incomplete, or failed publication stops the
per-change jobs and required aggregate. It does not fail open to the full suite.
The artifact name stays stable within a run so failed-job retries can download
the original same-head artifact. Rerunning the selector overwrites that name.

Documentation heads still run ALWAYS. The legacy `CI_VITEST_SELECTION` variable
does not opt PRs out. Non-unit builds, typechecks, release checks and browser E2E
routing are unchanged. Unit matrix widths adapt to the selected file count.

## Nightly deployment and results

`.github/workflows/unit-nightly.yml` is unchanged from round 1. It schedules the
full suite at 03:00 UTC, sets `PAPERCLIP_CI_UNIT_GATE=off`, disables automatic
Vitest retries, and retains logs and the tested revision for 14 days. It covers
root workspaces, Runner Vitest and Rust, Runner-support, sandbox providers,
standalone configs, loose units and explicit Node units. Local commands remain
unfiltered unless CI is enabled.

**Deployment prerequisite:** the fork's default branch is `master`, not
`smarty/main`. GitHub schedules workflows only from the default branch. Install
the supplied `nightly-on-master.patch` there before enabling this PR cut. It adds
the same workflow and explicitly checks out `smarty/main`. Both changes must be
present before the first scheduled run. This branch alone does not activate the
schedule. No live default-branch change or successful nightly run is claimed.

## Local checks and timing

```sh
node scripts/ci/check-unit-gate.mjs
node --test scripts/ci/test-selection-workflow.test.mjs \
  scripts/__tests__/run-vitest-stable-shard.test.mjs
UNIT_GATE_BASE=<target-sha> node scripts/ci/select-unit-gate.mjs
CI=true node scripts/ci/run-unit-supplement.mjs --dry-run
PAPERCLIP_CI_UNIT_GATE=off node scripts/ci/run-unit-supplement.mjs --dry-run
```

The guard script checks ownership, direct resolution, no transitive expansion,
deleted inputs, and both sides of the 150-file cap. It adds no product test cases.
Do not call a file-count estimate a measured CI saving. Round 1's workload model
still predicts more than 60 test-step minutes for the retained guards alone.
Keep these guards: reduce their actual setup/execution cost or approve a more
precise evidence-based ownership classification. Do not remove guards of fork
code to claim the target.

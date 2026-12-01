# Per-change and nightly unit tests

Each PR head runs the union of:

1. **ALWAYS**: guards for session traces, client/principal data, credentials or
   money, and issue-linked regressions from faults that reached a real system.
2. **Affected**: Paperclip's conservative dependency selection for the changed
   paths, using the same `planVerification` policy as `pnpm verify`.

Everything else runs in the nightly full unit suite. No test is removed.
A previous audit verdict of `KEEP AS GATE` is not, by itself, an ALWAYS reason.
An issue-looking test-case ordinal is not an issue-linked real-system fault.

## Auditable inputs

`scripts/ci/unit-gate-always.json` is the positive ALWAYS list. Each path carries
its reason, classes, audit owner/verdict/ref, and source evidence. It also records
the source table's SHA-256. This list must change when a new never-OK guard or a
new issue-linked real-system fault is added. Ordinary new tests are not silently
promoted to ALWAYS.

The older `unit-gate-off.json` and `unit-gate-empty.json` are retained as historical
inputs, not used to decide the new policy. In particular, an unaudited test file
is not automatically a per-change gate merely because the old OFF list omitted
it. Conversely, an affected test can run even if the old list retired it.

## Selection and failure behavior

`select-unit-gate.mjs` selects the union and writes
`.ci-unit-gate/selection.json`. The manifest names the exact checked-out commit.
For GitHub's PR merge checkout, changed paths are the diff between the first
parent (current target) and the merge, not the previous commit on a multi-commit
PR. Unsupported broad/unknown plans run ALWAYS only; they never restore the
unrelated full suite. Opaque dependencies within an eligible affected graph
retain `pnpm verify`'s conservative policy.

The same selected-file list controls root/workspace, Runner, Runner-support,
sandbox-provider, standalone Vitest configs, and Node test launchers. Vitest also
checks discovered files against the positive selection. Zero is valid only when
that config has no allowed file, not through the historical static empty list.
Standalone configs and otherwise unowned Node tests have a supplemental lane.
Rust unit tests have no ALWAYS audit entries; the PR Rust lane keeps typechecking,
while the full Rust suite runs nightly.

The selected artifact is required, commit-bound, and must contain every ALWAYS
file. Missing, stale, malformed, incomplete, or failed publication stops the
per-change jobs and required aggregate. It does not fail open to the full suite.
The artifact name is stable within a run so retrying failed jobs can download the
original successful selector's artifact. Rerunning the selector overwrites that
same name; the checked-out commit must still match.

ALWAYS runs on documentation and other broad changes too. The legacy
`CI_VITEST_SELECTION` variable no longer opts the PR out of the unit policy. The
non-unit routing plan is retained for builds, typechecks, release checks, and
browser E2E. Matrix widths shrink for the guard-only case and grow for larger
conservative affected selections. The Runner command runs directly rather than
using a stale Turbo task command that would expand the old package lanes again.

## Nightly deployment and results

`.github/workflows/unit-nightly.yml` schedules the full suite at 03:00 UTC,
sets `PAPERCLIP_CI_UNIT_GATE=off`, disables automatic Vitest retries, and always
uploads logs and the tested revision for 14 days. It covers root workspaces,
Runner Vitest and Rust, Runner-support, sandbox providers, standalone configs,
loose units and explicit Node units. Node tests in Runner's normal preparation
command are covered by the single nightly Node inventory instead of duplicated.
Local commands remain unfiltered unless run with CI enabled.

**Deployment prerequisite:** the fork's default branch is `master`, not
`smarty/main`. GitHub only schedules workflow files on the default branch.
Before enabling this PR cut, install this same nightly workflow on `master` as
well; it explicitly checks out `smarty/main`. Merely merging it to `smarty/main`
does not activate a scheduled run. Its full command uses the policy/scripts on
`smarty/main`, so both changes must be present before the first scheduled run.
No repository setting or default-branch workflow is changed by this patch.

## Local checks

```sh
node scripts/ci/check-unit-gate.mjs
node --test scripts/ci/test-selection-workflow.test.mjs \
  scripts/__tests__/run-vitest-stable-shard.test.mjs
UNIT_GATE_BASE=<target-sha> node scripts/ci/select-unit-gate.mjs
CI=true node scripts/ci/run-unit-supplement.mjs --dry-run
PAPERCLIP_CI_UNIT_GATE=off node scripts/ci/run-unit-supplement.mjs --dry-run
```

Do not describe a file-count estimate as a measured CI time saving. In particular,
a conservative affected graph can keep many tests even for one changed source
file. The sub-60-unit-job-minute target requires a new CI run to prove; selection
must not be weakened or guards removed merely to claim that target.

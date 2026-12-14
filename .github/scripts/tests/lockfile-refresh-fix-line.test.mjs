import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { LOCKFILES, REFRESH_BRANCH } from "../lockfile-trust.mjs";
import {
  INPUT_FILES, REVIEWED_BLOBS, UPSTREAM_CUTOFF, UPSTREAM_MERGE_BASE, extractInputs, gitBlob,
  mergeNestedManifest, mergeRootManifest, mergeWorkspace,
} from "../fix-line-upstream-inputs.mjs";

const workflowPath = ".github/workflows/refresh-lockfile-fix-line.yml";
const scriptPath = ".github/scripts/fix-line-upstream-inputs.mjs";
const workflow = readFileSync(new URL("../../workflows/refresh-lockfile-fix-line.yml", import.meta.url), "utf8");
const script = readFileSync(new URL("../fix-line-upstream-inputs.mjs", import.meta.url), "utf8");
const stepNames = [...workflow.matchAll(/^      - name: (.+)$/gm)].map((match) => match[1]);
const step = (name) => {
  const body = workflow.split(`      - name: ${name}\n`)[1]?.split("      - name:")[0];
  assert.ok(body, `the fix-line refresh must have a "${name}" step`);
  return body;
};
const runBody = (name) => {
  const lines = step(name).split("\n");
  const start = lines.findIndex((line) => line === "        run: |") + 1;
  assert.ok(start > 0, `"${name}" must have a run block`);
  // The block scalar ends at the first non-blank line indented less than its body.
  const end = lines.findIndex((line, index) => index >= start && line.trim() && !line.startsWith(" ".repeat(10)));
  return `${lines.slice(start, end === -1 ? undefined : end).map((line) => line.slice(10)).join("\n").trimEnd()}\n`;
};
const workflowEnv = Object.fromEntries(
  [...workflow.split("\njobs:")[0].split("\nenv:\n")[1].matchAll(/^  ([A-Z_]+): (.+)$/gm)]
    .map(([, key, value]) => [key, value.trim().replace(/^"(.*)"$/, "$1")]),
);
const order = (name) => {
  const index = stepNames.indexOf(name);
  assert.notEqual(index, -1, `missing step "${name}"`);
  return index;
};

test("runs only on the reviewed fix-line landing, first attempt, before it expires", () => {
  const on = workflow.split("\non:\n")[1].split("\nconcurrency:")[0];
  assert.equal(on, "  push:\n    branches:\n      - fix-line\n    paths:\n      - .github/workflows/refresh-lockfile-fix-line.yml\n");
  for (const trigger of ["schedule", "workflow_dispatch", "workflow_run", "repository_dispatch", "pull_request", "merge_group"]) {
    assert.doesNotMatch(workflow, new RegExp(`^\\s*${trigger}:`, "m"), `${trigger} must not start this writer`);
  }
  const condition = workflow.split("    if: >-\n")[1].split("    runs-on:")[0].replace(/\s+/g, " ").trim();
  assert.equal(condition, "github.event_name == 'push' && github.ref == 'refs/heads/fix-line' && "
    + `github.run_attempt == 1 && github.event.before == '${workflowEnv.TRANSITION_BEFORE}' && !github.event.forced`);
  assert.match(workflowEnv.TRANSITION_BEFORE, /^[a-f0-9]{40}$/);
  assert.equal(workflowEnv.NOT_BEFORE, "2026-12-14T16:45:00Z");
  assert.equal(workflowEnv.EXPIRES_AT, "2026-12-15T05:30:00Z");
  assert.ok(Date.parse(workflowEnv.NOT_BEFORE) < Date.parse(workflowEnv.EXPIRES_AT));
  // master's own refresh also writes the shared branch from 06:23Z; the window must end before it.
  assert.ok(Date.parse(workflowEnv.EXPIRES_AT) < Date.parse("2026-12-15T06:23:00Z"));
  assert.equal(workflowEnv.MASTER_PIN, undefined, "master's tip at run time is unknown, so it is recorded at run time, not pinned");
  assert.deepEqual(workflowEnv.TRANSITION_PATHS.split(" ").sort(),
    [scriptPath, ".github/scripts/tests/lockfile-refresh-fix-line.test.mjs", workflowPath].sort());
  const transition = runBody("Require the one reviewed transition");
  for (const guard of [/fail "too early: not before/, /fail "expired at/, /\[ "\$RUN_ATTEMPT" = 1 \]/, /\[ "\$BEFORE" = "\$TRANSITION_BEFORE" \]/,
    /git diff --name-only "\$TRANSITION_BEFORE" "\$GITHUB_SHA"/, /git ls-remote origin refs\/heads\/fix-line/,
    /gh run list --repo "\$GITHUB_REPOSITORY" --workflow refresh-lockfile-fix-line\.yml/]) {
    assert.match(transition, guard);
  }
  assert.ok(order("Require the one reviewed transition") < order("Write the reviewed upstream inputs"));
});

test("holds no bot key, never merges and never overwrites the shared branch", () => {
  for (const forbidden of [/secrets\./, /^\s*environment:/m, /create-github-app-token/, /gh pr merge/, /--admin/,
    /git push (?:.* )?(?:--force|-f)(?: |$)/m, /gh pr edit/, /gh pr list .*--head .*\| head/]) {
    assert.doesNotMatch(workflow, forbidden);
  }
  assert.equal(workflowEnv.REFRESH_BRANCH, REFRESH_BRANCH);
  const publish = runBody("Open the one candidate pull request");
  assert.match(publish, /git push --porcelain --force-with-lease="refs\/heads\/\$REFRESH_BRANCH:" origin "\$HEAD_SHA:refs\/heads\/\$REFRESH_BRANCH"/,
    "the push must create the branch and fail if it exists");
  assert.match(publish, /trap '\[ \$\? = 0 \] \|\| git push --porcelain --force-with-lease="refs\/heads\/\$REFRESH_BRANCH:\$HEAD_SHA" origin ":refs\/heads\/\$REFRESH_BRANCH"/,
    "a failed publish withdraws only its own branch");
  assert.match(publish, /gh pr create --repo "\$GITHUB_REPOSITORY" --base fix-line --head "\$REFRESH_BRANCH"/);
  assert.match(publish, /github-actions\[bot\]/);
  // Exclusive use is checked before any work and again just before publishing.
  assert.equal(runBody("Require exclusive use of the refresh branch"), runBody("Recheck exclusive use before publishing"));
  const exclusive = runBody("Require exclusive use of the refresh branch");
  for (const guard of [/fail "too early: not before/, /fail "expired at/, /fail "master moved from /,
    /git ls-remote origin "refs\/heads\/\$REFRESH_BRANCH"/,
    /gh pr list --repo "\$GITHUB_REPOSITORY" --state open --head "\$REFRESH_BRANCH"/, /--workflow refresh-lockfile\.yml --status/]) {
    assert.match(exclusive, guard);
  }
  assert.equal(order("Recheck exclusive use before publishing"), order("Open the one candidate pull request") - 1);
});

// Runs a guard step with a fixed clock, a local bare origin and a stub gh that reports nothing active.
function guardRun(name, { now, master = "recorded", seen, env = {}, before } = {}) {
  const root = mkdtempSync(path.join(tmpdir(), "fix-line-guard-"));
  try {
    const git = (cwd, ...args) => execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
    const origin = path.join(root, "origin.git"), work = path.join(root, "work"), bin = path.join(root, "bin");
    git(root, "init", "-q", "--bare", origin);
    mkdirSync(work);
    mkdirSync(bin);
    git(work, "init", "-q", "-b", "master");
    git(work, "-c", "user.name=F", "-c", "user.email=f@example.invalid", "commit", "-q", "--allow-empty", "-m", "master");
    git(work, "remote", "add", "origin", origin);
    git(work, "push", "-q", "origin", "master");
    const tip = git(work, "rev-parse", "HEAD");
    if (seen === "other") writeFileSync(path.join(root, "master-tip"), `${"0".repeat(40)}\n`);
    if (seen === "same") writeFileSync(path.join(root, "master-tip"), `${tip}\n`);
    // Fixed clock for date -u +%s; date -u -d is real.
    const realDate = execFileSync("which", ["date"], { encoding: "utf8" }).trim();
    writeFileSync(path.join(bin, "date"), `#!/bin/bash\nif [ "$*" = "-u +%s" ]; then echo ${Date.parse(now) / 1000}; else exec ${realDate} "$@"; fi\n`);
    writeFileSync(path.join(bin, "gh"), "#!/bin/bash\necho 0\n");
    chmodSync(path.join(bin, "date"), 0o755);
    chmodSync(path.join(bin, "gh"), 0o755);
    const result = spawnSync("bash", ["-e", "-c", runBody(name)], { cwd: work, encoding: "utf8",
      env: { ...process.env, ...workflowEnv, PATH: `${bin}:${process.env.PATH}`, RUNNER_TEMP: root, GITHUB_REPOSITORY: "o/r",
        GITHUB_EVENT_NAME: "none", BEFORE: before ?? workflowEnv.TRANSITION_BEFORE, RUN_ATTEMPT: "1", RUN_ID: "1", ...env } });
    const recorded = (() => { try { return readFileSync(path.join(root, "master-tip"), "utf8").trim(); } catch { return ""; } })();
    return { status: result.status, output: result.stdout + result.stderr, tip, recorded };
  } finally { rmSync(root, { recursive: true, force: true }); }
}

test("refuses before NOT_BEFORE and at or after EXPIRES_AT, in every guard step", () => {
  const steps = ["Require the one reviewed transition", "Require exclusive use of the refresh branch", "Recheck exclusive use before publishing"];
  for (const name of steps) {
    const early = guardRun(name, { now: "2026-12-14T16:44:59Z" });
    assert.equal(early.status, 1, `${name}: ${early.output}`);
    assert.match(early.output, /too early: not before 2026-12-14T16:45:00Z/);
    const late = guardRun(name, { now: "2026-12-15T05:30:00Z" });
    assert.equal(late.status, 1, `${name}: ${late.output}`);
    assert.match(late.output, /expired at 2026-12-15T05:30:00Z/);
    // Inside the window the time guards pass; any refusal now comes from a later guard.
    for (const now of ["2026-12-14T16:45:00Z", "2026-12-15T05:29:59Z"]) {
      const inside = guardRun(name, { now });
      assert.doesNotMatch(inside.output, /too early|expired at/, `${name} at ${now}: ${inside.output}`);
    }
  }
});

test("master's tip is recorded at run time and only a change during the run refuses", () => {
  const exclusive = "Require exclusive use of the refresh branch";
  const inside = "2026-12-14T16:45:00Z";
  // Whatever master is when the run starts is accepted, so a master that moved after review does not refuse.
  const first = guardRun(exclusive, { now: inside });
  assert.equal(first.status, 0, first.output);
  assert.equal(first.recorded, first.tip);
  const same = guardRun("Recheck exclusive use before publishing", { now: inside, seen: "same" });
  assert.equal(same.status, 0, same.output);
  // A master push after the first check, i.e. a refresh that may write the shared branch, refuses.
  const moved = guardRun("Recheck exclusive use before publishing", { now: inside, seen: "other" });
  assert.equal(moved.status, 1, moved.output);
  assert.match(moved.output, /master moved from 0{40} to [a-f0-9]{40} during this run/);
});

test("publishes only after the age gate, proof, SDK pins and frozen install pass", () => {
  assert.match(runBody("Check release age of added package versions"), /--min-age-days 3 --require-eligible/);
  assert.match(runBody("Verify reporting-lock proof and SDK pins"), /check-refresh-report-proof\.mjs[\s\S]*verified=true/);
  assert.match(runBody("Frozen install of the candidate tree"), /pnpm install --frozen-lockfile --ignore-scripts/);
  for (const name of ["Allow only the reviewed inputs, locks and proof", "Commit candidate and resync SDK lock pins",
    "Check release age of added package versions", "Verify reporting-lock proof and SDK pins", "Frozen install of the candidate tree"]) {
    assert.ok(order(name) < order("Open the one candidate pull request"), `${name} must run before publishing`);
  }
  assert.ok(order("Refresh reviewed eval report dependency proof") < order("Commit candidate and resync SDK lock pins"),
    "the proof refreshes while HEAD is still the reviewed base");
  for (const line of workflow.split("\n").filter((l) => l.includes("pnpm") && l.includes("--no-frozen-lockfile"))) {
    assert.match(line, /--resolution-only/);
    assert.match(line, /--ignore-scripts/);
  }
});

test("pins the same file sets as the trust policy and the reviewed table", () => {
  assert.deepEqual(workflowEnv.LOCKFILES.split(" "), LOCKFILES);
  assert.deepEqual(workflowEnv.INPUT_FILES.split(" "), INPUT_FILES);
  assert.equal(workflowEnv.UPSTREAM_CUTOFF, UPSTREAM_CUTOFF);
  assert.equal(workflowEnv.UPSTREAM_MERGE_BASE, UPSTREAM_MERGE_BASE);
  assert.equal(INPUT_FILES.length, 9);
  for (const blob of Object.values(REVIEWED_BLOBS)) assert.match(blob, /^[a-f0-9]{40}$/);
  assert.match(workflowEnv.UPSTREAM_LOCK_BLOB, /^[a-f0-9]{40}$/);
});

test("seeds the root resolution with upstream's lockfile, by its reviewed blob, before pnpm resolves", () => {
  assert.ok(order("Write the reviewed upstream inputs") < order("Seed resolution with upstream's lockfile"),
    "the seed is read after the inputs step fetched the upstream objects");
  assert.equal(order("Seed resolution with upstream's lockfile"), order("Refresh pnpm lockfile") - 1);
  const seed = runBody("Seed resolution with upstream's lockfile");
  assert.match(seed, /git rev-parse --verify --quiet "\$UPSTREAM_CUTOFF:pnpm-lock\.yaml"/);
  assert.match(seed, /\[ "\$seed" = "\$UPSTREAM_LOCK_BLOB" \] \|\| fail/);
  // Only the root lock is seeded; nothing else is taken from upstream's tree.
  assert.deepEqual([...seed.matchAll(/> (\S+)/g)].map((m) => m[1]), ["pnpm-lock.yaml"]);
  assert.match(runBody("Allow only the reviewed inputs, locks and proof"),
    /\[ "\$\(git hash-object pnpm-lock\.yaml\)" != "\$UPSTREAM_LOCK_BLOB" \] \|\| fail "pnpm-lock\.yaml is still upstream's seed"/);
});

test("the seed pin is upstream's pnpm-lock.yaml at the cutoff", (t) => {
  const blob = spawnSync("git", ["rev-parse", "--verify", "--quiet", `${UPSTREAM_CUTOFF}:pnpm-lock.yaml`], { encoding: "utf8" });
  if (blob.status !== 0) {
    t.skip("upstream objects are not fetched in this checkout");
    return;
  }
  assert.equal(blob.stdout.trim(), workflowEnv.UPSTREAM_LOCK_BLOB);
});

// Runs the seed step against a fixture upstream commit whose lock is or is not the pinned blob.
function seedRun({ pinMatches }) {
  const root = mkdtempSync(path.join(tmpdir(), "fix-line-seed-"));
  try {
    const git = (...args) => execFileSync("git", args, { cwd: root, encoding: "utf8" }).trim();
    git("init", "-q");
    writeFileSync(path.join(root, "pnpm-lock.yaml"), "upstream lock\n");
    git("add", ".");
    git("-c", "user.name=U", "-c", "user.email=u@example.invalid", "commit", "-qm", "upstream");
    const upstream = git("rev-parse", "HEAD");
    writeFileSync(path.join(root, "pnpm-lock.yaml"), "fix-line lock\n");
    const pin = pinMatches ? gitBlob(Buffer.from("upstream lock\n")) : gitBlob(Buffer.from("other lock\n"));
    const result = spawnSync("bash", ["-e", "-c", runBody("Seed resolution with upstream's lockfile")], { cwd: root, encoding: "utf8",
      env: { ...process.env, ...workflowEnv, UPSTREAM_CUTOFF: upstream, UPSTREAM_LOCK_BLOB: pin } });
    return { status: result.status, output: result.stdout + result.stderr, lock: readFileSync(path.join(root, "pnpm-lock.yaml"), "utf8") };
  } finally { rmSync(root, { recursive: true, force: true }); }
}

test("the seed step writes only the reviewed upstream lock and refuses any other", () => {
  const good = seedRun({ pinMatches: true });
  assert.equal(good.status, 0, good.output);
  assert.equal(good.lock, "upstream lock\n");
  const bad = seedRun({ pinMatches: false });
  assert.equal(bad.status, 1, bad.output);
  assert.match(bad.output, /expected the reviewed blob/);
  assert.equal(bad.lock, "fix-line lock\n", "a refused seed leaves fix-line's lock untouched");
});

test("extraction takes only the reviewed fields from upstream", () => {
  const text = (value) => `${JSON.stringify(value, null, 2)}\n`;
  const base = { name: "a", version: "1.0.0", scripts: { build: "x" }, dependencies: { b: "^1.0.0" } };
  const upstream = { ...base, dependencies: { b: "^1.1.0" } };
  assert.equal(mergeNestedManifest({ file: "a/package.json", base: text(base), fixLine: text(base), upstream: text(upstream) }), text(upstream));
  assert.throws(() => mergeNestedManifest({ file: "a/package.json", base: text(base), fixLine: text(base),
    upstream: text({ ...upstream, scripts: { build: "y" } }) }), /upstream changed a\/package\.json#scripts/);
  assert.throws(() => mergeNestedManifest({ file: "a/package.json", base: text(base), fixLine: text({ ...base, version: "1.0.1" }),
    upstream: text(upstream) }), /changed on fix-line/);

  const fixRoot = { scripts: { a: "fix" }, pnpm: { patchedDependencies: { p: "patches/p.patch", q: "patches/q.patch" }, overrides: { o: "1" } } };
  const upRoot = { scripts: { a: "up" }, pnpm: { patchedDependencies: { p: "patches/p.patch" }, overrides: { o: "1", n: "2" } } };
  assert.deepEqual(JSON.parse(mergeRootManifest({ fixLine: text(fixRoot), upstream: text(upRoot) })),
    { scripts: { a: "fix" }, pnpm: { patchedDependencies: fixRoot.pnpm.patchedDependencies, overrides: { o: "1", n: "2" } } });
  assert.throws(() => mergeRootManifest({ fixLine: text(fixRoot), upstream: text({ ...upRoot, pnpm: { ...upRoot.pnpm, overrides: { n: "2" } } }) }),
    /changes or drops override o/);
  assert.equal(mergeWorkspace({ base: "a\nb\n", fixLine: "a\nb\nc\n", upstream: "z\na\nb\n" }), "z\na\nb\nc\n");
  assert.throws(() => mergeWorkspace({ base: "a\n", fixLine: "b\n", upstream: "c\n" }), /does not merge cleanly/);
});

test("extraction from the real cutoff reproduces every reviewed blob", (t) => {
  const has = (sha) => spawnSync("git", ["cat-file", "-e", `${sha}^{commit}`]).status === 0;
  const base = workflowEnv.TRANSITION_BEFORE;
  if (![UPSTREAM_CUTOFF, UPSTREAM_MERGE_BASE, base].every(has)) {
    t.skip("upstream objects are not fetched in this checkout");
    return;
  }
  const read = (revision, file) => execFileSync("git", ["show", `${revision}:${file}`], { encoding: "utf8" });
  const inputs = extractInputs({ read, base, upstream: UPSTREAM_CUTOFF, mergeBase: UPSTREAM_MERGE_BASE });
  for (const file of INPUT_FILES) assert.equal(gitBlob(Buffer.from(inputs[file])), REVIEWED_BLOBS[file], file);
});

// A fixture repository with fix-line's file layout. The real extraction script runs in it with the
// reviewed blobs replaced by the fixture's own, so the staging guard runs exactly as in CI.
function fixture({ sdkWriter = "" } = {}) {
  const root = mkdtempSync(path.join(tmpdir(), "fix-line-refresh-"));
  const git = (...args) => execFileSync("git", args, { cwd: root, encoding: "utf8" });
  const write = (file, contents) => {
    mkdirSync(path.join(root, path.dirname(file)), { recursive: true });
    writeFileSync(path.join(root, file), contents);
  };
  const reviewed = Object.fromEntries(INPUT_FILES.map((file) => [file, `${JSON.stringify({ file, dependencies: { x: "^2.0.0" } }, null, 2)}\n`]));
  for (const file of INPUT_FILES) write(file, `${JSON.stringify({ file, dependencies: { x: "^1.0.0" } }, null, 2)}\n`);
  for (const file of [...LOCKFILES, "tests/runner-e2e/report-lock.json", "tests/runner-e2e/report-lock.patch",
    "tests/runner-e2e/source-sdk-public-inputs.json"]) write(file, "base\n");
  const pins = Object.fromEntries(INPUT_FILES.map((file) => [file, gitBlob(Buffer.from(reviewed[file]))]));
  write(scriptPath, script.replace(/export const REVIEWED_BLOBS = Object\.freeze\(\{[\s\S]*?\}\);/,
    `export const REVIEWED_BLOBS = Object.freeze(${JSON.stringify(pins)});`));
  // Stands in for the SDK pin writer: --write updates the registry (and, in a fault case, more).
  write("tests/runner-e2e/source-sdk-public-inputs.mjs",
    `import { writeFileSync } from "node:fs";\nimport { execFileSync } from "node:child_process";\n`
    + `if (process.argv[3] === "--write") { writeFileSync("tests/runner-e2e/source-sdk-public-inputs.json", "synced\\n"); ${sdkWriter} }\n`);
  git("init", "-q");
  git("add", ".");
  git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "base");
  const base = git("rev-parse", "HEAD").trim();
  // What the resolution steps leave behind: reviewed inputs, a new lock and its proof.
  for (const file of INPUT_FILES) write(file, reviewed[file]);
  write("pnpm-lock.yaml", "resolved\n");
  write("tests/runner-e2e/report-lock.json", "proof\n");
  write("tests/runner-e2e/report-lock.patch", "patch\n");
  const run = (name, env = {}) => spawnSync("bash", ["-e", "-c", runBody(name)], { cwd: root, encoding: "utf8",
    env: { ...process.env, ...workflowEnv, GITHUB_SHA: base, GITHUB_OUTPUT: path.join(root, ".output"), ...env } });
  return { root, write, run, git, cleanup: () => rmSync(root, { recursive: true, force: true }) };
}

test("the staging guard admits exactly the reviewed inputs, locks and proof", async (t) => {
  const stage = "Allow only the reviewed inputs, locks and proof";
  const cases = [
    ["reviewed inputs, lock and proof", () => {}, 0, ""],
    ["an extra file", (f) => f.write("server/src/index.ts", "x\n"), 1, "unexpected change: server/src/index.ts"],
    ["an extra key in an allowed input", (f) => f.write("ui/package.json",
      `${JSON.stringify({ file: "ui/package.json", dependencies: { x: "^2.0.0" }, scripts: { postinstall: "x" } }, null, 2)}\n`),
    1, "ui/package.json differs from the reviewed blob"],
    ["an unchanged input", (f) => f.git("checkout", "--", "server/package.json"), 1, "expected change missing: server/package.json"],
    ["an executable input", (f) => chmodSync(path.join(f.root, "package.json"), 0o755), 1, "non-regular file mode"],
    ["the seed left as the lock", (f) => f.write("pnpm-lock.yaml", "seed\n"), 1, "pnpm-lock.yaml is still upstream's seed"],
  ];
  for (const [name, mutate, status, message] of cases) {
    await t.test(name, () => {
      const f = fixture();
      try {
        mutate(f);
        const result = f.run(stage, { UPSTREAM_LOCK_BLOB: gitBlob(Buffer.from("seed\n")) });
        assert.equal(result.status, status, result.stdout + result.stderr);
        if (message) assert.match(result.stdout + result.stderr, new RegExp(message.replace(/[.[\]]/g, "\\$&")));
      } finally { f.cleanup(); }
    });
  }
});

test("the post-amend check rejects anything the SDK pin resync adds", async (t) => {
  const cases = [
    ["SDK pins only", "", 0],
    ["an extra file added during the amend",
      'writeFileSync("scripts/extra.mjs", "x\\n"); execFileSync("git", ["add", "scripts/extra.mjs"]);', 1],
  ];
  for (const [name, sdkWriter, status] of cases) {
    await t.test(name, () => {
      const f = fixture({ sdkWriter });
      try {
        mkdirSync(path.join(f.root, "scripts"), { recursive: true });
        assert.equal(f.run("Allow only the reviewed inputs, locks and proof").status, 0);
        const result = f.run("Commit candidate and resync SDK lock pins");
        assert.equal(result.status, status, result.stdout + result.stderr);
        if (status) assert.match(result.stdout + result.stderr, /unexpected file in candidate: scripts\/extra\.mjs/);
        else assert.match(readFileSync(path.join(f.root, ".output"), "utf8"), /^head_sha=[a-f0-9]{40}$/m);
      } finally { f.cleanup(); }
    });
  }
});

// Publish against a local bare origin with a stub gh: create-only push, exact PR check, withdrawal.
test("publishing creates the branch once, verifies the PR and withdraws on failure", async (t) => {
  const publish = (setup, ghScript) => {
    const root = mkdtempSync(path.join(tmpdir(), "fix-line-publish-"));
    try {
      const git = (cwd, ...args) => execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
      const origin = path.join(root, "origin.git"), work = path.join(root, "work"), bin = path.join(root, "bin");
      git(root, "init", "-q", "--bare", origin);
      mkdirSync(work);
      mkdirSync(bin);
      git(work, "init", "-q", "-b", "fix-line");
      git(work, "-c", "user.name=F", "-c", "user.email=f@example.invalid", "commit", "-q", "--allow-empty", "-m", "base");
      git(work, "remote", "add", "origin", origin);
      git(work, "push", "-q", "origin", "fix-line");
      git(work, "push", "-q", "origin", "fix-line:refs/heads/master");
      writeFileSync(path.join(root, "master-tip"), `${git(work, "rev-parse", "HEAD")}\n`);
      const base = git(work, "rev-parse", "HEAD");
      git(work, "-c", "user.name=F", "-c", "user.email=f@example.invalid", "commit", "-q", "--allow-empty", "-m", "candidate");
      const head = git(work, "rev-parse", "HEAD");
      setup({ git, work, origin, base, head });
      writeFileSync(path.join(bin, "gh"), `#!/bin/bash\nHEAD_SHA=${head}\n${ghScript}\n`);
      chmodSync(path.join(bin, "gh"), 0o755);
      const result = spawnSync("bash", ["-e", "-c", runBody("Open the one candidate pull request")], { cwd: work, encoding: "utf8",
        env: { ...process.env, ...workflowEnv, PATH: `${bin}:${process.env.PATH}`, GITHUB_SHA: base, HEAD_SHA: head,
          GITHUB_REPOSITORY: "Smarty-Pants-Inc/paperclip", RUNNER_TEMP: root, GITHUB_STEP_SUMMARY: path.join(root, "summary") } });
      const branch = spawnSync("git", ["rev-parse", "--verify", "--quiet", `refs/heads/${REFRESH_BRANCH}`], { cwd: origin, encoding: "utf8" }).stdout.trim();
      return { status: result.status, output: result.stdout + result.stderr, branch, head };
    } finally { rmSync(root, { recursive: true, force: true }); }
  };
  const goodGh = `case "$1 $2" in
  "pr create") echo https://github.com/Smarty-Pants-Inc/paperclip/pull/9 ;;
  "api repos/Smarty-Pants-Inc/paperclip/pulls/9") printf 'fix-line\\tchore/refresh-lockfile\\t%s\\tgithub-actions[bot]\\tSmarty-Pants-Inc/paperclip\\n' "$HEAD_SHA" ;;
  *) exit 2 ;;
esac`;
  await t.test("a free branch is created and the exact PR verified", () => {
    const r = publish(() => {}, goodGh);
    assert.equal(r.status, 0, r.output);
    assert.equal(r.branch, r.head);
  });
  await t.test("an existing branch is never overwritten", () => {
    const r = publish(({ git, work, base }) => git(work, "push", "-q", "origin", `${base}:refs/heads/${REFRESH_BRANCH}`), goodGh);
    assert.notEqual(r.status, 0);
    assert.notEqual(r.branch, r.head, "the other writer's branch must survive");
  });
  await t.test("a PR that fails to open withdraws the branch", () => {
    const r = publish(() => {}, "exit 1");
    assert.notEqual(r.status, 0);
    assert.equal(r.branch, "", r.output);
  });
  await t.test("a master push after the last recheck withdraws the branch", () => {
    const r = publish(() => {}, `${goodGh.replace("pr create\") echo", "pr create\") git -C ../origin.git update-ref refs/heads/master $HEAD_SHA; echo")}`);
    assert.notEqual(r.status, 0);
    assert.match(r.output, /master moved while publishing/);
    assert.equal(r.branch, "", r.output);
  });
  await t.test("a PR on another head or author withdraws the branch", () => {
    const r = publish(() => {}, goodGh.replace("github-actions[bot]", "someone"));
    assert.notEqual(r.status, 0);
    assert.match(r.output, /does not hold the exact candidate/);
    assert.equal(r.branch, "");
  });
});

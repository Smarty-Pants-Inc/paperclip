import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

// Exercise the dispatch worker with real checkouts, installs and Vitest reports.
const file = "ui/src/one.integration.test.ts";

function fixture(t) {
  const tmp = mkdtempSync(path.join(tmpdir(), "selected-vitest-"));
  t.after(() => rmSync(tmp, { recursive: true, force: true }));
  const repo = path.join(tmp, "fixture.git");
  execFileSync("git", ["clone", "--bare", "--quiet", ".", repo]);
  const git = (...args) => execFileSync("git", args, { cwd: repo, encoding: "utf8" }).trim();
  function add(name, source, parent) {
    const ref = "refs/heads/selection-fixture";
    const input = [
      "commit " + ref, "committer Fixture <fixture@example.invalid> 1700000000 +0000",
      "data 4", "test", "from " + parent, "M 100644 inline " + name,
      "data " + Buffer.byteLength(source), source, "", "done", "",
    ].join("\n");
    execFileSync("git", ["fast-import", "--quiet"], { cwd: repo, input });
    return git("rev-parse", ref);
  }
  function select(side, commits, env = {}) {
    const cwd = path.join(tmp, side);
    mkdirSync(cwd);
    const output = path.join(cwd, "output");
    execFileSync("python3", ["-I", path.resolve(".github/scripts/selected-vitest.py")], {
      cwd, stdio: ["ignore", "ignore", "inherit"], timeout: 600_000,
      env: { ...process.env, ...env, SIDE: side, REQUEST: JSON.stringify({ ...commits, files: [file] }),
        GITHUB_SERVER_URL: pathToFileURL(tmp).href, GITHUB_REPOSITORY: "fixture", GITHUB_OUTPUT: output,
        START: String(Math.floor(Date.now() / 1000)), GITHUB_RUN_ATTEMPT: "1" },
    });
    return JSON.parse(readFileSync(output, "utf8").slice(side.length + 1));
  }
  return { add, select, tmp, parent: git("rev-parse", "HEAD") };
}

test("selecting a .ts file never runs its .tsx sibling on either commit", (t) => {
  const { add, select, parent } = fixture(t);
  const base = add(file + "x", 'throw new Error("Unrequested sibling ran");', parent);
  const sha = add(file, 'import { it, expect } from "vitest"; it("selected file ran", () => expect(1).toBe(1));', base);

  for (const side of ["head", "base"]) {
    const result = select(side, { sha, base });
    assert.doesNotMatch(result.tail, /Unrequested sibling ran/, `${side} ran the unrequested .tsx sibling`);
    assert.match(result.status, /^Passed in /, `${side}: ${result.status}\n${result.tail.slice(-1500)}`);
    assert.match(result.tail, /selected file ran/);
  }
});

test("a commit that adds a package runs without a lockfile of its own", (t) => {
  const { add, select, parent } = fixture(t);
  const manifest = JSON.parse(readFileSync("ui/package.json", "utf8"));
  assert.equal(manifest.dependencies.picocolors, undefined);
  manifest.dependencies.picocolors = "1.1.1";
  const added = add("ui/package.json", JSON.stringify(manifest, null, 2) + "\n", parent);
  const sha = add(file, 'import { it, expect } from "vitest"; import colors from "picocolors"; it("has the package", () => expect(colors.red).toBeTypeOf("function"));', added);

  const result = select("head", { sha });
  assert.match(result.status, /^Passed in \d+s; pnpm-lock\.yaml was stale and was resolved in place$/, `${result.status}\n${result.tail.slice(-1500)}`);
  assert.match(result.tail, /has the package/);
});

test("an install that fails once for another reason stays a failure", (t) => {
  const { add, select, tmp, parent } = fixture(t);
  const sha = add(file, 'import { it, expect } from "vitest"; it("selected file ran", () => expect(1).toBe(1));', parent);
  // A network error on the first call only. Every later call reaches the real pnpm.
  const bin = path.join(tmp, "bin");
  mkdirSync(bin);
  writeFileSync(path.join(bin, "pnpm"), `#!/bin/sh
if [ ! -e "${bin}/failed" ]; then
  touch "${bin}/failed"
  echo " ERR_PNPM_META_FETCH_FAIL  GET https://registry.npmjs.org/example: socket hang up"
  exit 1
fi
PATH="\${PATH#*:}"
exec pnpm "$@"
`, { mode: 0o755 });

  const result = select("head", { sha }, { PATH: bin + path.delimiter + process.env.PATH });
  assert.match(result.tail, /ERR_PNPM_META_FETCH_FAIL/);
  assert.match(result.status, /^Failed: pnpm install --frozen-lockfile in \d+s$/);
});

test("a stale lockfile of an install inside a postinstall is not taken for the repository's own", (t) => {
  const { add, select, tmp, parent } = fixture(t);
  const runs = path.join(tmp, "postinstall-runs");
  const manifest = JSON.parse(readFileSync("package.json", "utf8"));
  manifest.scripts.postinstall = `echo ran >> "${runs}" && cd nested && pnpm install --frozen-lockfile --ignore-workspace`;
  let sha = add("package.json", JSON.stringify(manifest, null, 2) + "\n", parent);
  sha = add("nested/package.json", '{ "name": "nested", "private": true, "dependencies": { "picocolors": "1.1.1" } }\n', sha);
  sha = add("nested/pnpm-lock.yaml", "lockfileVersion: '9.0'\n\nimporters:\n\n  .: {}\n", sha);
  sha = add(file, 'import { it, expect } from "vitest"; it("selected file ran", () => expect(1).toBe(1));', sha);

  const result = select("head", { sha });
  assert.match(result.tail, /ERR_PNPM_OUTDATED_LOCKFILE/);
  assert.match(result.status, /^Failed: pnpm install --frozen-lockfile in \d+s$/);
  assert.equal(readFileSync(runs, "utf8"), "ran\n");
});

test("a case for hosted machines runs, and the result counts the skipped ones", (t) => {
  const { add, select, tmp, parent } = fixture(t);
  const sha = add(file, `import { it, expect } from "vitest";
it("runs anywhere", () => expect(1).toBe(1));
it.skipIf(process.env.GITHUB_ACTIONS !== "true" || !process.env.RUNNER_TEMP)("runs on a hosted machine", () => expect(process.env.GITHUB_TOKEN).toBeUndefined());
it.skip("is left out", () => {});
it.todo("is only planned");`, parent);

  const result = select("head", { sha }, { GITHUB_ACTIONS: "true", RUNNER_TEMP: tmp, GITHUB_TOKEN: "made-up" });
  assert.match(result.status, /^Passed in \d+s; 1 of 4 tests skipped$/, `${result.status}\n${result.tail.slice(-1500)}`);
  assert.match(result.tail, /✓ .*runs on a hosted machine/);
});

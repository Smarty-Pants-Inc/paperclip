import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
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
  function select(side, commits) {
    const cwd = path.join(tmp, side);
    mkdirSync(cwd);
    const output = path.join(cwd, "output");
    execFileSync("python3", ["-I", path.resolve(".github/scripts/selected-vitest.py")], {
      cwd, stdio: ["ignore", "ignore", "inherit"], timeout: 600_000,
      env: { ...process.env, SIDE: side, REQUEST: JSON.stringify({ ...commits, files: [file] }),
        GITHUB_SERVER_URL: pathToFileURL(tmp).href, GITHUB_REPOSITORY: "fixture", GITHUB_OUTPUT: output,
        START: String(Math.floor(Date.now() / 1000)), GITHUB_RUN_ATTEMPT: "1" },
    });
    return JSON.parse(readFileSync(output, "utf8").slice(side.length + 1));
  }
  return { add, select, parent: git("rev-parse", "HEAD") };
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

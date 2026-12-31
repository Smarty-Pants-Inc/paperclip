import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

// Exercise the dispatch worker with real checkouts, installs and Vitest reports.
test("selecting a .ts file never runs its .tsx sibling on either commit", (t) => {
  const tmp = mkdtempSync(path.join(tmpdir(), "selected-vitest-"));
  t.after(() => rmSync(tmp, { recursive: true, force: true }));
  const repo = path.join(tmp, "fixture.git");
  execFileSync("git", ["clone", "--bare", "--quiet", ".", repo]);
  const git = (...args) => execFileSync("git", args, { cwd: repo, encoding: "utf8" }).trim();
  const file = "ui/src/one.integration.test.ts";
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
  const base = add(file + "x", 'throw new Error("Unrequested sibling ran");', git("rev-parse", "HEAD"));
  const sha = add(file, 'import { it, expect } from "vitest"; it("selected file ran", () => expect(1).toBe(1));', base);

  for (const side of ["head", "base"]) {
    const cwd = path.join(tmp, side);
    mkdirSync(cwd);
    const output = path.join(cwd, "output");
    execFileSync("python3", ["-I", path.resolve(".github/scripts/selected-vitest.py")], {
      cwd, stdio: ["ignore", "ignore", "inherit"], timeout: 600_000,
      env: { ...process.env, SIDE: side, REQUEST: JSON.stringify({ sha, base, files: [file] }),
        GITHUB_SERVER_URL: pathToFileURL(tmp).href, GITHUB_REPOSITORY: "fixture", GITHUB_OUTPUT: output,
        START: String(Math.floor(Date.now() / 1000)), GITHUB_RUN_ATTEMPT: "1" },
    });
    const result = JSON.parse(readFileSync(output, "utf8").slice(side.length + 1));
    assert.doesNotMatch(result.tail, /Unrequested sibling ran/, `${side} ran the unrequested .tsx sibling`);
    assert.match(result.status, /^Passed in /, `${side}: ${result.status}\n${result.tail.slice(-1500)}`);
    assert.match(result.tail, /selected file ran/);
  }
});

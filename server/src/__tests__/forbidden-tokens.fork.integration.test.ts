import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, expect, it } from "vitest";

// The real check that runs before a package is published, in a Git repository of its own.
const check = fileURLToPath(new URL("../../../scripts/check-forbidden-tokens.mjs", import.meta.url));
const person = "made-up-person";
let root: string;
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), "forbidden-tokens-"));
  execFileSync("git", ["init", "--quiet"], { cwd: root });
  writeFileSync(join(root, ".git/hooks/forbidden-tokens.txt"), "# kept on this computer only\nsecret-project\n");
});
afterEach(() => rmSync(root, { recursive: true, force: true }));

function run(text: string) {
  writeFileSync(join(root, "page.md"), `${text}\n`);
  execFileSync("git", ["add", "page.md"], { cwd: root });
  return spawnSync(process.execPath, [check], { cwd: root, encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: root, USER: person, LOGNAME: person, USERNAME: "made-up-pc" } });
}

it.each([`/home/${person}/notes`, "C:\\Users\\Made-Up-PC", "the secret-project plan"])("stops a package with a name of this computer or its list in it: %s", (text) => {
  const { status, stderr } = run(text);
  expect(status).toBe(1);
  expect(stderr).toContain("page.md:1:");
  expect(stderr).toContain("Build blocked.");
  // The list itself stays here: nothing says what else is on it.
  expect(stderr.includes("kept on this computer only")).toBe(false);
  for (const other of [person, "made-up-pc", "secret-project"])
    if (!text.toLowerCase().includes(other)) expect(stderr.includes(other), other).toBe(false);
});

it("lets any other package through", () => {
  expect(run("Nothing to see here.")).toMatchObject({ status: 0, stderr: "" });
});

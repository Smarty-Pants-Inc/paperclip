// The rule for added integration tests, on a real git repository. .github/workflows/fork-journeys.yml runs this file before it uses the rule.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const rule = fileURLToPath(new URL("./fork-integration-tests.mjs", import.meta.url));
const LIST = "scripts/run-vitest-stable-fork-native-suites.json", DAY_BEFORE = "2027-01-02T11:59:00Z", DAY_OF = "2027-01-02T12:00:00Z";
const files = {
  "server/src/good.integration.test.ts": 'import { store } from "./store.js";\n',
  "server/src/keeps.integration.test.ts": 'vi.mock("./store.js", async importOriginal => {\n  const real = await importOriginal<typeof import("./store.js")>();\n  return { ...real, slow: () => real.slow(3) };\n});\n',
  "server/src/keeps-too.integration.test.ts": 'vi.mock("@paperclipai/db", async () => ({ ...await vi.importActual("@paperclipai/db"), now: () => 0 }));\n',
  "server/src/edge.integration.test.ts": 'vi.mock("node:http", () => ({ request: vi.fn() }));\n',
  "server/src/replaces.integration.test.ts": 'vi.mock("./store.js", () => ({ store: vi.fn() }));\nvi.mock("./clock.js", async original => ({ ...await original(), now: () => 0 }));\n',
  "ui/src/page.integration.test.tsx": 'vi.mock("@/lib/router", () => ({ useLocation: () => ({}) }));\n',
  "server/src/listed.integration.test.ts": "realProcessIt(\"runs\", async () => {});\n",
  "server/src/unlisted.integration.test.ts": "const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;\n",
  "server/src/unit.test.ts": 'vi.mock("./store.js", () => ({}));\n',
};

function repository() {
  const directory = mkdtempSync(path.join(tmpdir(), "fork-integration-tests-"));
  const git = (...args) => execFileSync("git", args, { cwd: directory, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  const write = (file, text) => { mkdirSync(path.dirname(path.join(directory, file)), { recursive: true }); writeFileSync(path.join(directory, file), text); };
  const commit = (message) => { git("add", "-A"); git("-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-qm", message); return git("rev-parse", "HEAD"); };
  git("init", "-q");
  write(LIST, "[]\n");
  write("server/src/old.integration.test.ts", 'vi.mock("./store.js", () => ({}));\nconst long = "enough to be known again after a move";\n');
  return { directory, git, write, commit, base: commit("base") };
}
const judge = (directory, base, head, now) => {
  const { status, stdout } = spawnSync(process.execPath, [rule, "--base", base, "--head", head, "--now", now], { cwd: directory, encoding: "utf8", env: { ...process.env, GITHUB_ACTIONS: "" } });
  return { status, lines: stdout.split("\n").filter((line) => line.includes("\t")).map((line) => line.split("\t")) };
};

test("only added files that replace our module or never run are named; they are refused from the day on", () => {
  const { directory, git, write, commit, base } = repository();
  try {
    for (const [file, text] of Object.entries(files)) write(file, text);
    write(LIST, JSON.stringify(["server/src/listed.integration.test.ts"]));
    git("mv", "server/src/old.integration.test.ts", "server/src/moved.integration.test.ts");
    const head = commit("change");
    const before = judge(directory, base, head, DAY_BEFORE), after = judge(directory, base, head, DAY_OF);
    const named = ({ lines }) => Object.fromEntries(lines.filter(([verdict]) => verdict !== "ok").map(([verdict, file, why]) => [file, `${verdict} ${why}`]));
    assert.deepEqual(named(before), {
      "server/src/replaces.integration.test.ts": "REPORTED replaces-own-module (./store.js)",
      "server/src/unlisted.integration.test.ts": "REPORTED needs-runner-but-unlisted",
      "ui/src/page.integration.test.tsx": "REPORTED replaces-own-module (@/lib/router)",
    });
    assert.deepEqual(before.lines.filter(([verdict]) => verdict === "ok").map(([, file]) => file).sort(), ["edge", "good", "keeps", "keeps-too", "listed"]
      .map((name) => `server/src/${name}.integration.test.ts`).sort());
    assert.equal(before.status, 0);
    assert.equal(after.status, 1);
    assert.deepEqual(Object.values(named(after)).map((line) => line.split(" ")[0]), ["REFUSED", "REFUSED", "REFUSED"]);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("a change without a fault passes on the day, too", () => {
  const { directory, write, commit, base } = repository();
  try {
    write("server/src/good.integration.test.ts", files["server/src/good.integration.test.ts"]);
    assert.equal(judge(directory, base, commit("change"), DAY_OF).status, 0);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

// Exercise the CLI against committed trees, not the working copy.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join, dirname } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const rule = fileURLToPath(new URL("./fork-integration-tests.mjs", import.meta.url));
const before = "2027-01-08T11:59:59Z",
  cutoff = "2027-01-08T12:00:00Z";
const nativeList = "scripts/run-vitest-stable-fork-native-suites.json";
const stableList = "scripts/run-vitest-stable.mjs";
const replace = 'vi.mock("./store.js", () => ({}));\n';
const real = 'await fetch("https://example.test");\n';
const marked = "MARKED_LINE_OF_THE_TEST";

function repository() {
  const cwd = mkdtempSync(join(tmpdir(), "fork-integration-tests-"));
  const git = (...args) =>
    execFileSync("git", args, {
      cwd,
      encoding: "utf8",
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "Fixture",
        GIT_COMMITTER_NAME: "Fixture",
        GIT_AUTHOR_EMAIL: "fixture@example.invalid",
        GIT_COMMITTER_EMAIL: "fixture@example.invalid",
      },
    }).trim();
  function commit(message, files) {
    for (const [path, source] of Object.entries(files)) {
      mkdirSync(dirname(join(cwd, path)), { recursive: true });
      writeFileSync(join(cwd, path), source);
    }
    git("add", "-A");
    git("commit", "-qm", message);
    return git("rev-parse", "HEAD");
  }
  git("init", "-q", "-b", "local");
  const base = commit("base", {
    "old.integration.test.ts": replace,
    "edit.integration.test.ts": real,
    "existing.integration.test.ts": replace + real,
    [nativeList]: "[]",
    [stableList]: "const nativeRunnerSuites = [];",
  });
  function start(head, line, now, options, env = {}) {
    return spawnSync(process.execPath, [rule, "--base", base, "--head", head, "--now", now, ...options], {
      cwd,
      encoding: "utf8",
      maxBuffer: 256 * 1024 * 1024,
      env: { ...process.env, GITHUB_BASE_REF: line, ...env },
    });
  }
  function check(head, line, now, ...options) {
    const run = start(head, line, now, options);
    assert.equal(run.stderr, "");
    const lines = run.stdout.trimEnd().split("\n");
    const files = {};
    for (const row of lines.filter((s) => s.includes("\t"))) {
      const [verdict, path, why] = row.split("\t");
      files[JSON.parse(path)] = verdict + " " + why;
    }
    return { status: run.status, files, summary: lines.at(-1), output: run.stdout };
  }
  // A check that can't finish says so in its last line, and shows nothing of the test it was reading.
  function stops(head, why, options = [], env = {}) {
    const run = start(head, "fix-line", before, options, env);
    const output = run.stdout + run.stderr;
    assert.ok(!output.includes(marked), why + ": the output shows a line of the test");
    assert.ok(!output.includes("RESULT"), why + ": the output has a result");
    assert.equal(run.stdout.trimEnd().split("\n").at(-1), "Stopped: " + why);
    assert.equal(run.stderr, "");
    assert.equal(run.status, 2);
  }
  return { cwd, git, commit, check, stops };
}

test("only additions count; fix-line reports until the cutoff, other lines refuse immediately", () => {
  const { git, commit, check } = repository();
  git("mv", "old.integration.test.ts", "moved.integration.test.ts");
  const head = commit("change", {
    "edit.integration.test.ts": replace,
    // Keep this distinct from the moved file: Git pairs only one destination with each source.
    "different.test.ts": 'vi.mock("./other.js");',
    "whole.integration.test.ts": real + 'vi.mock(/* store */ "../store.js", () => ({}));',
    "page.integration.test.tsx": real + 'vi.doMock(import("@/lib/page"), () => ({}));',
    "both.integration.test.mts": replace + 'vi.mock("@paperclipai/db", async original => ({ ...await original() }));',
    "comments.integration.test.ts": '// vi.mock("./store");\n/* vi.doMock("@/store"); boxSupported */\n' + real,
    "string.integration.test.js":
      'const example = \'vi.mock("./store")\'; const template = `vi.mock("@/store")`;\n' + real,
    "edge.integration.test.ts": 'vi.mock("node:http");\n' + real,
    "unlisted.integration.test.ts": "const run = boxSupported ? realProcessIt : realProcessIt.skip;",
    "listed.integration.test.ts": "realProcessIt('works', run);",
    "stable.integration.test.ts": "if (binariesAvailable) spawn(binary);",
    [nativeList]: JSON.stringify(["listed.integration.test.ts"]),
    [stableList]:
      'const nativeRunnerSuites = [\n  // "unlisted.integration.test.ts"\n  "stable.integration.test.ts",\n];',
    "quiet.integration.test.ts": "/* fetch() */\nassert.equal(sum(1, 2), 3);",
  });
  for (const line of ["future-line", "fix-line", "other"]) {
    for (const now of [before, cutoff]) {
      const report = line === "fix-line" && now === before;
      const bad = report ? "REPORTED " : "REFUSED ";
      const result = check(head, line, now);
      assert.equal(result.status, report ? 0 : 1);
      assert.deepEqual(result.files, {
        "whole.integration.test.ts": bad + "replaces-own-module",
        "page.integration.test.tsx": bad + "replaces-own-module",
        "both.integration.test.mts": bad + "replaces-own-module,nothing-real",
        "comments.integration.test.ts": "PASS ok",
        "string.integration.test.js": "PASS ok",
        "edge.integration.test.ts": "PASS ok",
        "unlisted.integration.test.ts": bad + "needs-runner-but-unlisted",
        "listed.integration.test.ts": "PASS ok",
        "stable.integration.test.ts": "PASS ok",
        "quiet.integration.test.ts": "NAMED nothing-real",
      });
      assert.equal(
        result.summary,
        "RESULT added=10 upstream=0 ok=5 replaces-own-module=3 partial=0 needs-runner-but-unlisted=1 runner-list-unread=0 nothing-real=2 link=0 named=1 " +
          (report ? "reported=4 refused=0" : "reported=0 refused=4"),
      );
    }
  }
});

test("a part counts only when the factory starts from the module it replaces", () => {
  const { commit, check } = repository();
  const file = (name) => "server/src/__tests__/" + name + ".integration.test.ts";
  const mock = (name, body, param = "") => real + `vi.mock("${name}", async (${param}) => { ${body} });`;
  const issues = "../services/issues.js";
  const spread = (name) => `const actual = await vi.importActual("${name}"); return { ...actual, list: () => [] };`;
  const refused = {
    "other-own-module": mock(issues, spread("../services/other.js")),
    "outside-module": mock(issues, spread("node:path")),
    "other-with-type": mock(issues, spread("../services/other.js").replace("Actual(", 'Actual<typeof import("./x")>(')),
    "alias-other": mock("@/lib/router", spread("react-router-dom")),
    "package-other": mock("@paperclipai/db", spread(issues)),
    "package-entry": mock("@paperclipai/db", spread("@paperclipai/db/client")),
    // The original is loaded and thrown away.
    "bare-original": mock(issues, "await orig(); return { list: () => [] };", "orig"),
    "bare-original-line": mock(issues, "\n await orig()\n return { list: () => [] }\n", "orig"),
    "bare-actual": mock(issues, `await vi.importActual("${issues}"); return {};`),
    "unread-original": mock(issues, "const actual = await orig(); return { list: () => [] };", "orig"),
    "other-beside-bare": mock(issues, `await orig(); ${spread("node:path")}`, "orig"),
  };
  const named = {
    same: mock(issues, spread(issues)),
    "same-with-type": mock(issues, spread(issues).replace("Actual(", `Actual<typeof import("${issues}")>(`)),
    "same-beside-other": mock(issues, `await vi.importActual("node:path"); ${spread(issues)}`),
    "no-extension": mock(issues, spread("../services/issues")),
    "other-way-there": mock(issues, spread("../../src/services/issues.ts")),
    "folder-index": mock("../services", spread("../services/index.js")),
    "alias-for-path": mock("@/services/issues", spread(issues)),
    "path-for-alias": mock(issues, spread("@/services/issues.js")),
    "package-for-path": mock("@paperclipai/db", spread("../../../packages/database/src/index.js")),
    "package-for-copy": mock("@paperclipai/runner", spread("../vendor/runner/index.js")),
    "name-in-variable": mock(issues, spread(issues).replace(`"${issues}"`, "name")),
    "original-returned": mock(issues, "return await orig();", "orig"),
    "original-then": mock(issues, "await orig().then((m) => { kept = m; }); return kept;", "orig"),
    "original-assigned": mock(issues, "let m; m = await orig(); return { ...m };", "orig"),
    "original-twice": mock(issues, "await orig(); const m = await orig(); return { ...m };", "orig"),
    "original-short": real + `vi.mock("${issues}", (orig) => orig());`,
    "original-in-template": mock(issues, "return { text: `${await orig()}` };", "orig"),
  };
  const files = Object.entries({ ...refused, ...named }).map(([name, source]) => [file(name), source]);
  const head = commit("mocks", {
    "package.json": '{ "name": "root" }',
    "server/package.json": '{ "name": "@paperclipai/server" }',
    "packages/database/package.json": '{ "name": "@paperclipai/db" }',
    ...Object.fromEntries(files),
  });
  const expected = {};
  for (const name of Object.keys(refused)) expected[file(name)] = "REFUSED replaces-own-module";
  for (const name of Object.keys(named)) expected[file(name)] = "NAMED partial";
  assert.deepEqual(check(head, "future-line", before).files, expected);
});

test("JSX closing tags leave calls visible, but regular expressions still hide their contents", () => {
  const { commit, check } = repository();
  const fetch = 'await fetch("http://127.0.0.1");';
  const tabs = (child) => `${fetch}
vi.mock("@/lib/router", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/router")>();
  const Tabs = ({ items }: { items: string[] }) => <div>${child}{items.map((i) => <button key={i}>{i}</button>)}</div>;
  return { ...actual, Tabs };
});`;
  const head = commit("pages", {
    "nested.integration.test.tsx": tabs("<span>Tabs</span>"),
    "icon.integration.test.tsx": tabs("<Icon size={12} />"),
    "whole.integration.test.tsx": `${fetch} const A = <p>x</p>; vi.mock("@/lib/router", () => ({})); const B = <p>y</p>;`,
    "pattern.integration.test.tsx":
      real + `const badge = <span>{/boxSupported["'()/*]/.test(label)}</span>; vi.mock("@/lib/router", { spy: true });`,
  });
  const result = check(head, "future-line", before);
  assert.deepEqual(result.files, {
    "nested.integration.test.tsx": "NAMED partial",
    "icon.integration.test.tsx": "NAMED partial",
    "whole.integration.test.tsx": "REFUSED replaces-own-module",
    "pattern.integration.test.tsx": "NAMED partial",
  });
  assert.equal(result.status, 1);
});

test("local test links are named without judging their targets; upstream links pass", () => {
  const { cwd, commit, check } = repository();
  symlinkSync("./helper-whole.ts", join(cwd, "upstream.integration.test.ts"));
  const upstream = commit("upstream link", { "helper-whole.ts": replace, "createServer-whole.ts": replace });
  symlinkSync("./helper-whole.ts", join(cwd, "helper.integration.test.ts"));
  symlinkSync("./createServer-whole.ts", join(cwd, "server.integration.test.ts"));
  const head = commit("local links", {});
  const result = check(head, "future-line", before, "--upstream-ref", upstream);
  assert.deepEqual(result.files, {
    "upstream.integration.test.ts": "PASS upstream",
    "helper.integration.test.ts": "NAMED link",
    "server.integration.test.ts": "NAMED link",
  });
  assert.equal(result.status, 0);
  assert.ok(result.output.includes("\nA test that is a link isn't read. Look at the file it points to.\n"));
  assert.match(result.summary, / link=2 /);
});

test("only the two Runner lists count, and a list that can't be read is said", () => {
  const { commit, check } = repository();
  const path = "needs.integration.test.ts";
  const other = 'const additionalSerializedServerTests = new Set(["needs.integration.test.ts"]);\n';
  const judge = (stable, native = "[]") =>
    check(
      commit("lists", { [path]: "if (boxSupported) spawn(binary);", [stableList]: stable, [nativeList]: native }),
      "other",
      before,
    );
  const verdict = (...lists) => judge(...lists).files[path];
  const listed = `const nativeRunnerSuites = ["${path}"];`;

  assert.equal(verdict(other + "const nativeRunnerSuites = [];"), "REFUSED needs-runner-but-unlisted");
  assert.equal(verdict("const nativeRunnerSuites = [];\n" + other), "REFUSED needs-runner-but-unlisted");
  assert.equal(verdict(other + listed), "PASS ok");
  assert.equal(verdict(other, JSON.stringify([path])), "PASS ok");

  const spread = 'const nativeRunnerSuites = ["a.test.ts", ...more];';
  for (const stable of [other, listed.replace("native", "renamed"), "", spread]) {
    const result = judge(stable);
    assert.equal(result.files[path], "NAMED runner-list-unread");
    assert.equal(result.status, 0);
    assert.match(result.output, /Could not read .* nativeRunnerSuites in scripts\/run-vitest-stable\.mjs\./);
    assert.match(result.summary, / needs-runner-but-unlisted=0 runner-list-unread=1 .* named=1 /);
  }
  assert.equal(verdict("const nativeRunnerSuites = [];", "{}"), "NAMED runner-list-unread");
});

test("partial replacements can be named for review or refused", () => {
  const { commit, check } = repository();
  const head = commit("partial", {
    "original.integration.test.ts":
      real +
      'vi.mock("./x", async importOriginal => ({ ...await importOriginal<typeof import("./x")>(), now: () => 0 }));',
    "actual.integration.test.ts":
      real + 'vi.doMock("@paperclipai/db", async () => ({ ...await vi.importActual("@paperclipai/db") }));',
    // Vitest keeps the real module here and only records its calls.
    "spy.integration.test.ts": real + 'vi.mock("./x", { spy: true });',
  });
  for (const mode of ["name", "refuse"]) {
    const result = check(head, "future-line", before, "--partial", mode);
    assert.equal(result.status, mode === "name" ? 0 : 1);
    const verdict = mode === "name" ? "NAMED partial" : "REFUSED partial";
    assert.deepEqual(result.files, {
      "original.integration.test.ts": verdict,
      "actual.integration.test.ts": verdict,
      "spy.integration.test.ts": verdict,
    });
    assert.match(result.summary, / partial=3 /);
  }
  assert.equal(check(head, "fix-line", before, "--partial", "refuse").status, 0);
});

test("a test that is too large to read stops the check, and none of it is shown", () => {
  const { commit, stops } = repository();
  const line = `const secret = "${marked}";\n`;
  const head = commit("large", {
    "large.integration.test.ts": real + line.repeat(Math.ceil((64 * 1024 * 1024) / line.length)),
  });
  stops(head, "git show failed (ENOBUFS)");
});

test("a git that fails after it has printed stops the check, whatever it was asked", () => {
  const { git, commit, stops } = repository();
  git("branch", "upstream");
  const path = "src/needs.integration.test.ts";
  const head = commit("change", {
    "package.json": '{ "name": "root" }',
    // Reads a package's name and both Runner lists.
    [path]:
      `if (boxSupported) spawn("${marked}");\n` +
      'vi.mock("@paperclipai/db", async () => ({ ...await vi.importActual("./store.js") }));',
  });
  // The real git answers first. Then the stand-in adds a marked line on both outputs and fails.
  const bin = mkdtempSync(join(tmpdir(), "fork-integration-tests-git-"));
  writeFileSync(
    join(bin, "git"),
    `#!/bin/sh
PATH=$REAL_PATH
case "$*" in
*"$FAIL_AT"*)
  git "$@"
  echo ${marked}
  echo ${marked} >&2
  if [ "$FAIL_WITH" = SIGKILL ]; then kill -9 $$; fi
  exit 3
  ;;
esac
exec git "$@"
`,
  );
  chmodSync(join(bin, "git"), 0o755);
  const questions = {
    diff: ["diff --diff-filter=A"],
    log: ["log --diff-filter=A", "log -1"],
    "merge-base": ["merge-base --is-ancestor"],
    "rev-parse": ["rev-parse " + head],
    "ls-tree": [path, nativeList, stableList, "package.json"].map((file) => `ls-tree ${head} -- ${file}`),
    show: [path, nativeList, stableList, "package.json"].map((file) => `show ${head}:${file}`),
  };
  for (const [command, places] of Object.entries(questions))
    for (const FAIL_AT of places)
      for (const FAIL_WITH of ["exit 3", "SIGKILL"])
        stops(head, `git ${command} failed (${FAIL_WITH})`, ["--upstream-ref", "upstream"], {
          PATH: bin + delimiter + process.env.PATH,
          REAL_PATH: process.env.PATH,
          FAIL_AT,
          FAIL_WITH,
        });
});

test("an error that quotes the test is not shown either", () => {
  const { commit, stops } = repository();
  // Node quotes an argument with a null byte, and a pattern that is too large.
  const nul = `vi.mock("@paperclipai/db", async () => ({ ...await vi.importActual("./${marked}\0") }));`;
  stops(commit("null byte", { "a.integration.test.ts": nul }), "the check failed (ERR_INVALID_ARG_VALUE)");
  const long = `vi.mock("./x", (${marked}${"x".repeat(2_000_000)}) => ({}));`;
  stops(commit("long name", { "a.integration.test.ts": long }), "the check failed (SyntaxError)");
});

test("upstream additions and exact copies at the same path pass, including historical versions", () => {
  const { git, commit, check } = repository();
  const path = "dir/copy.integration.test.ts";
  git("switch", "-qc", "upstream");
  const original = commit("upstream addition", { [path]: replace });
  const latest = commit("upstream edit", { [path]: replace + real });
  const opts = ["--upstream-ref", "upstream"];
  const judge = (head) => check(head, "future-line", before, ...opts);
  assert.deepEqual(judge(original).files, { [path]: "PASS upstream" });
  git("switch", "-q", "local");
  const copy = commit("local copy", { [path]: replace, "other.integration.test.ts": replace });
  assert.deepEqual(judge(copy).files, {
    [path]: "PASS upstream",
    "other.integration.test.ts": "REFUSED replaces-own-module,nothing-real",
  });
  const changed = commit("one different line", { [path]: replace + "// different\n" });
  assert.equal(judge(changed).files[path], "REFUSED replaces-own-module,nothing-real");
  const current = commit("copy current bytes", { [path]: replace + real });
  assert.equal(judge(current).files[path], "PASS upstream");
  assert.equal(judge(latest).status, 0);
});

// Exercise the CLI against committed trees, not the working copy.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join, dirname } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const rule = fileURLToPath(new URL("./fork-integration-tests.mjs", import.meta.url));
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
  function start(head, options, env = {}) {
    return spawnSync(process.execPath, [rule, "--base", base, "--head", head, ...options], {
      cwd,
      encoding: "utf8",
      maxBuffer: 256 * 1024 * 1024,
      env: { ...process.env, ...env },
    });
  }
  function check(head, ...options) {
    const run = start(head, options);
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
    const run = start(head, options, env);
    const output = run.stdout + run.stderr;
    assert.ok(!output.includes(marked), why + ": the output shows a line of the test");
    assert.ok(!output.includes("RESULT"), why + ": the output has a result");
    assert.equal(run.stdout.trimEnd().split("\n").at(-1), "Stopped: " + why);
    assert.equal(run.stderr, "");
    assert.equal(run.status, 2);
  }
  return { cwd, git, commit, check, stops };
}

test("only additions count, and a mock in a comment or a string is none", () => {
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
  const result = check(head);
  assert.equal(result.status, 1);
  assert.deepEqual(result.files, {
    "whole.integration.test.ts": "REFUSED replaces-own-module",
    "page.integration.test.tsx": "REFUSED replaces-own-module",
    "both.integration.test.mts": "REFUSED replaces-own-module,partial,nothing-real",
    "comments.integration.test.ts": "PASS ok",
    "string.integration.test.js": "PASS ok",
    "edge.integration.test.ts": "PASS ok",
    "unlisted.integration.test.ts": "REFUSED needs-runner-but-unlisted",
    "listed.integration.test.ts": "PASS ok",
    "stable.integration.test.ts": "PASS ok",
    "quiet.integration.test.ts": "NAMED nothing-real",
  });
  assert.equal(result.summary, "RESULT added=10 passed=5 named=1 refused=4");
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
    // A helper from a sibling file of the same package keeps nothing of the module, however it is spelled.
    "package-sibling": mock("@paperclipai/db/client", spread("@paperclipai/db/hints")),
    "package-sibling-path": mock("@paperclipai/db/client", spread("../../../packages/database/src/hints.js")),
    "package-root-sibling": mock("@paperclipai/db", spread("../../../packages/database/src/client.js")),
    "path-sibling-package": mock("../../../packages/database/src/client.js", spread("@paperclipai/db/hints")),
    "package-copy-sibling": mock("@paperclipai/runner", spread("../vendor/runner/hints.js")),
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
    "package-built": mock("@paperclipai/db", spread("../../../packages/database/dist/index.js")),
    "package-client-path": mock("@paperclipai/db/client", spread("../../../packages/database/src/client.js")),
    "path-client-package": mock("../../../packages/database/src/client.js", spread("@paperclipai/db/client")),
    "package-export-path": mock("@paperclipai/db/testing", spread("../../../packages/database/src/fixtures/start.js")),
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
    "packages/database/package.json": JSON.stringify({
      name: "@paperclipai/db",
      exports: { ".": "./src/index.ts", "./testing": { import: "./src/fixtures/start.ts" }, "./*": "./src/*.ts" },
    }),
    ...Object.fromEntries(files),
  });
  const expected = {};
  for (const name of Object.keys(refused)) expected[file(name)] = "REFUSED replaces-own-module";
  for (const name of Object.keys(named)) expected[file(name)] = "NAMED partial";
  assert.deepEqual(check(head).files, expected);
});

test("text on a page is no code: brackets, quotes and tags in it change no verdict", () => {
  const { commit, check } = repository();
  const partial = (child) => `${real}
vi.mock("@/lib/router", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/router")>();
  const Tabs = ({ items }: { items: string[] }) => <div>${child}{items.map((i) => (
    <button key={i}>{i}</button>
  ))}</div>;
  return { ...actual, Tabs };
});`;
  const whole = (child) => `${real} const A = ${child}; vi.mock("@/lib/router", () => ({})); const B = <p>y</p>;`;
  const children = {
    tag: "<span>Tabs</span>",
    icon: "<Icon size={12} />",
    number: "<p>1) Select a project</p>",
    apostrophe: "<p>Don't</p>",
    backtick: "<p>a ` b</p>",
    link: "<p>https://example.test /* all */</p>",
    pattern: `<p>{/["'()/*]/.test(label)}</p>`,
  };
  const files = {
    "example.integration.test.tsx": real + 'const example = <code>vi.mock("./store")</code>;',
    "real-part.integration.test.tsx": real + 'vi.mock("./x", async (load) => { const Real = await load(); return { Page: () => <Real.Page /> }; });',
  };
  const expected = { "example.integration.test.tsx": "PASS ok", "real-part.integration.test.tsx": "NAMED partial" };
  for (const [name, child] of Object.entries(children)) {
    files[`partial-${name}.integration.test.tsx`] = partial(child);
    expected[`partial-${name}.integration.test.tsx`] = "NAMED partial";
    files[`whole-${name}.integration.test.tsx`] = whole(child);
    expected[`whole-${name}.integration.test.tsx`] = "REFUSED replaces-own-module";
  }
  assert.deepEqual(check(commit("pages", files)).files, expected);
});

test("a mock is read however it is written, and named when it can't be read", () => {
  const { commit, check } = repository();
  const cases = {
    // The whole module goes.
    automock: ["REFUSED replaces-own-module", 'vi.mock("./store");'],
    "no-spy": ["REFUSED replaces-own-module", 'vi.mock("./store", { spy: false });'],
    "own-folder": ["REFUSED replaces-own-module", 'vi.mock(".", () => ({}));'],
    renamed: ["REFUSED replaces-own-module", 'import { vi as v } from "vitest";\nv.mock("./store", () => ({}));'],
    brackets: ["REFUSED replaces-own-module", 'vi["mock"]("./store", () => ({}));'],
    chained: ["REFUSED replaces-own-module", 'vi.mock("node:os").mock("./store", () => ({}));'],
    "typed-name": ["REFUSED replaces-own-module", 'vi.mock("./store" as const, async () => ({ ...(await vi.importActual("node:path" as const)) }));'],
    "typed-and-unread": ["REFUSED replaces-own-module", 'vi.mock("./store", async (load) => { const actual: typeof import("./store") = await load(); return {}; });'],
    "named-factory": ["REFUSED replaces-own-module", 'function fake() { return {}; }\nvi.mock("./store", fake);'],
    // The real module stays.
    spy: ["NAMED partial", 'vi.mock("./store", { spy: true });'],
    "spy-quoted": ["NAMED partial", 'vi.mock("./store", { "spy": true });'],
    "spy-typed": ["NAMED partial", 'vi.mock("./store", { spy: true as const });'],
    "named-partial": ["NAMED partial", 'const keep = async (load) => ({ ...(await load()), a: 1 });\nvi.mock("./store", keep);'],
    renamed_actual: ["NAMED partial", 'vi.doMock("./store", async () => { const { importActual: real } = vi; return { ...(await real<typeof import("./store")>("./store")), now: () => 0 }; });'],
    renamed_actual_other: ["REFUSED replaces-own-module", 'vi.doMock("./store", async () => { const { importActual: real } = vi; return { ...(await real("./other")), now: () => 0 }; });'],
    taken_actual: ["NAMED partial", 'const real = vi.importActual.bind(vi);\nvi.mock("./store", async () => ({ ...(await real("./store")), now: () => 0 }));'],
    taken_mock: ["REFUSED replaces-own-module", 'const { doMock: swap } = vi;\nswap("./store", () => ({}));'],
    destructured: ["NAMED partial", 'const { importActual } = vi;\nvi.mock("./store", async () => ({ ...(await importActual("./store")), a: 1 }));'],
    bracketed: ["NAMED partial", 'vi.mock("./store", (async (load) => ({ ...(await load()), a: 1 })) as any);'],
    "passed-on": ["NAMED partial", 'vi.mock("./store", (load) => withClock(load));'],
    // Only a run would tell.
    "imported-factory": ["NAMED unread-mock", 'import { fake } from "./fakes";\nvi.mock("./store", fake);'],
    "made-factory": ["NAMED unread-mock", 'vi.mock("./store", makeFake());'],
    "computed-name": ["NAMED unread-mock", "vi.mock(`./${name}`, () => ({}));"],
    broken: ["NAMED syntax-error", 'vi.mock("./store", () => ({);'],
    // Another API with the same word.
    other: ["PASS ok", 'server.mock("./store", () => ({}));'],
  };
  const file = (name) => `src/${name}.integration.test.ts`;
  const head = commit("spellings", Object.fromEntries(Object.entries(cases).map(([name, [, source]]) => [file(name), source + "\n" + real])));
  assert.deepEqual(check(head).files, Object.fromEntries(Object.entries(cases).map(([name, [verdict]]) => [file(name), verdict])));
});

test("local test links are named without judging their targets; upstream links pass", () => {
  const { cwd, commit, check } = repository();
  symlinkSync("./helper-whole.ts", join(cwd, "upstream.integration.test.ts"));
  const upstream = commit("upstream link", { "helper-whole.ts": replace, "createServer-whole.ts": replace });
  symlinkSync("./helper-whole.ts", join(cwd, "helper.integration.test.ts"));
  symlinkSync("./createServer-whole.ts", join(cwd, "server.integration.test.ts"));
  const head = commit("local links", {});
  const result = check(head, "--upstream-ref", upstream);
  assert.deepEqual(result.files, {
    "upstream.integration.test.ts": "PASS upstream",
    "helper.integration.test.ts": "NAMED link",
    "server.integration.test.ts": "NAMED link",
  });
  assert.equal(result.status, 0);
  assert.ok(result.output.includes("\nlink: A test that is a link isn't read. Look at the file it points to.\n"));
  assert.equal(result.summary, "RESULT added=3 passed=1 named=2 refused=0");
});

test("only the two Runner lists count, and a list that can't be read is said", () => {
  const { commit, check } = repository();
  const path = "needs.integration.test.ts";
  const other = 'const additionalSerializedServerTests = new Set(["needs.integration.test.ts"]);\n';
  const judge = (stable, native = "[]") =>
    check(commit("lists", { [path]: "if (boxSupported) spawn(binary);", [stableList]: stable, [nativeList]: native }));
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
    assert.equal(result.summary, "RESULT added=1 passed=0 named=1 refused=0");
  }
  assert.equal(verdict("const nativeRunnerSuites = [];", "{}"), "NAMED runner-list-unread");
  assert.equal(verdict("const nativeRunnerSuites = [];", `[{ "path": "${path}" }]`), "NAMED runner-list-unread");
  assert.equal(verdict(`const nativeRunnerSuites = [...more.filter((x) => x !== "${path}")];`), "NAMED runner-list-unread");
  assert.equal(verdict(`const nativeRunnerSuites = [].concat(["${path}"]);`), "NAMED runner-list-unread");
  assert.equal(verdict(listed.replace("needs", String.raw`n\x65eds`)), "PASS ok");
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
  // Node quotes an argument with a null byte.
  const nul = `vi.mock("@paperclipai/db", async () => ({ ...await vi.importActual("./${marked}\\0") }));`;
  stops(commit("null byte", { "a.integration.test.ts": nul }), "the check failed (ERR_INVALID_ARG_VALUE)");
});

test("upstream additions and exact copies at the same path pass, including historical versions", () => {
  const { git, commit, check } = repository();
  const path = "dir/copy.integration.test.ts";
  git("switch", "-qc", "upstream");
  const original = commit("upstream addition", { [path]: replace });
  const latest = commit("upstream edit", { [path]: replace + real });
  const opts = ["--upstream-ref", "upstream"];
  const judge = (head) => check(head, ...opts);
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

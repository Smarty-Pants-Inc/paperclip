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

test("a module of ours may be changed in one written form only, which keeps the original", () => {
  const { commit, check } = repository();
  const mock = (factory, name = "./store.js") => `vi.mock("${name}", ${factory});`;
  const named = {
    "original-first": "async (importOriginal) => { const original = await importOriginal(); return { ...original, now: () => 0 }; }",
    "original-last": "async (load) => { const real = await load(); const now = () => 0; return { now, ...real }; }",
    "at-once": "async (importOriginal) => ({ ...(await importOriginal()), now: () => 0 })",
    "at-once-in-a-body": "async (importOriginal) => { return { ...(await importOriginal()), now: () => 0 }; }",
    "with-a-type": 'async (load: any) => { const real = await load<typeof import("./store.js")>(); return { ...(real as any) } as any; }',
    "as-a-function": "async function (load) { const real = await load(); return { ...real }; }",
    "by-its-name": 'async () => ({ ...(await vi.importActual("./store.js")), now: () => 0 })',
    "by-its-name-with-a-type": 'async () => { const real = await vi.importActual<typeof import("./store.js")>("./store.js"); return { ...real }; }',
    "a-return-inside": "async (load) => { const real = await load(); return { ...real, now() { return 0; } }; }",
    "two-originals": 'async (load) => { const real = await load(); const other = await vi.importActual("./other.js"); return { ...real, ...other }; }',
    spy: "{ spy: true }",
    "spy-quoted": '{ "spy": true as const }',
  };
  const refused = {
    nothing: "undefined",
    "no-spy": "{ spy: false }",
    "spy-and-more": "{ spy: true, now: 0 }",
    object: "{ now: () => 0 }",
    fake: "() => ({ now: () => 0 })",
    // It loads another module. Under another name it may be the same one, but this form has no need of that.
    "other-module": 'async () => ({ ...(await vi.importActual("./other.js")) })',
    "outside-module": 'async () => ({ ...(await vi.importActual("node:path")) })',
    "other-name": 'async () => ({ ...(await vi.importActual("./store")) })',
    "computed-name": "async () => ({ ...(await vi.importActual(name)) })",
    // It loads the original and keeps nothing of it, or only looks as if.
    thrown: "async (load) => { await load(); return { now: () => 0 }; }",
    unread: "async (load) => { const real = await load(); return { now: () => 0 }; }",
    logged: "async (load) => { const real = await load(); console.log({ ...real }); return { now: () => 0 }; }",
    "one-name": "async (load) => { const real = await load(); return { now: real.now }; }",
    promise: "(load) => ({ ...load(), now: () => 0 })",
    "sometimes": "async (load) => { const real = await load(); if (fake) return {}; return { ...real }; }",
    "another-of-that-name": "async (load) => { const real = await load(); return (() => { const real = {}; return { ...real }; })(); }",
    "name-taken-over": "async (load) => { load = () => ({}); return { ...(await load()) }; }",
    "variable": "async (load) => { let real = await load(); real = {}; return { ...real }; }",
    // Good or bad, it isn't the written form.
    renamed: 'async () => { const { importActual: load } = vi; return { ...(await load("./store.js")) }; }',
    assigned: "async (load) => Object.assign({}, await load(), { now: () => 0 })",
    whole: "(load) => load()",
    "from-elsewhere": "keepTheOriginal",
    made: "makeMock()",
  };
  const file = (name) => `src/${name}.integration.test.ts`;
  const files = Object.entries({ ...named, ...refused }).map(([name, factory]) => [file(name), mock(factory) + "\n" + real]);
  // What another test does with a name changes nothing here.
  files.push([
    file("same-name-elsewhere"),
    `${real}it("a", async () => { const { importActual: load } = vi; await load("./store.js"); });
it("b", () => { const load = () => JSON.parse("{}"); vi.doMock("./store.js", () => ({ save: () => load().result })); });`,
  ]);
  const result = check(commit("mocks", Object.fromEntries(files)));
  const expected = { [file("same-name-elsewhere")]: "REFUSED replaces-own-module,unread-mock" };
  for (const name of Object.keys(named)) expected[file(name)] = "NAMED partial";
  for (const name of Object.keys(refused)) expected[file(name)] = "REFUSED replaces-own-module";
  expected[file("renamed")] += ",unread-mock";
  assert.deepEqual(result.files, expected);
  // The form that the message shows is one that passes.
  const shown = /in this form: (.+)$/m.exec(result.output)[1];
  assert.deepEqual(check(commit("as shown", { [file("shown")]: shown + "\n" + real })).files[file("shown")], "NAMED partial");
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
    "real-part.integration.test.tsx": real + 'vi.mock("./x", async (load) => { const Real = await load(); return { ...Real, Page: () => <Real.Page /> }; });',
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

test("a mock is seen however it is called, and named when only a run would tell", () => {
  const { commit, check } = repository();
  const cases = {
    automock: ["REFUSED replaces-own-module", 'vi.mock("./store");'],
    "own-folder": ["REFUSED replaces-own-module", 'vi.mock(".", () => ({}));'],
    "own-package": ["REFUSED replaces-own-module", 'vi.mock("@paperclipai/db", () => ({}));'],
    renamed: ["REFUSED replaces-own-module", 'import { vi as v } from "vitest";\nv.mock("./store", () => ({}));'],
    "whole-vitest": ["REFUSED replaces-own-module", 'import * as v from "vitest";\nv.vi.mock("./store", () => ({}));'],
    brackets: ["REFUSED replaces-own-module", 'vi["mock"]("./store", () => ({}));'],
    optional: ["REFUSED replaces-own-module", 'vi?.mock?.("./store", () => ({}));'],
    "kept-to-undo": ["REFUSED replaces-own-module", 'using undo = vi.doMock("./store", () => ({}));'],
    chained: ["REFUSED replaces-own-module", 'vi.resetModules().doMock("./store", () => ({}));'],
    global: ["REFUSED replaces-own-module", 'globalThis.vi.mock("./store", () => ({}));'],
    typed: ["REFUSED replaces-own-module", '(vi as any).mock("./store" as const, () => ({}));'],
    assigned: ["NAMED unread-mock", 'const other = vi;\nother.mock("./store", () => ({}));'],
    // What a name means in another function changes nothing here.
    "name-of-a-parameter-elsewhere": ["REFUSED replaces-own-module", 'const stub = (vi) => vi.fn();\nvi.mock("./store", () => ({}));'],
    "name-in-a-block-elsewhere": ["REFUSED replaces-own-module", 'import { vi as v } from "vitest";\n{ const v = server; v.close(); }\nv.mock("./store", () => ({}));'],
    // Only a run would tell.
    "computed-name": ["NAMED unread-mock", "vi.mock(`./${name}`, () => ({}));"],
    "computed-method": ["NAMED unread-mock", 'vi["do" + "Mock"]("./store", () => ({}));'],
    "taken-apart": ["NAMED unread-mock", 'const { doMock: swap } = vi;\nswap("./store", () => ({}));'],
    "taken-out": ["NAMED unread-mock", 'const swap = vi.doMock;\nswap("./store", () => ({}));'],
    bound: ["NAMED unread-mock", 'const swap = vi.doMock.bind(vi);\nswap("./store", () => ({}));'],
    "handed-on": ["NAMED unread-mock", 'import { vi as v } from "vitest";\nfakeStore(v);'],
    "handed-on-in-an-object": ["NAMED unread-mock", "fakeStore({ vi });"],
    "given-back-and-kept": ["NAMED unread-mock", 'const fresh = vi.resetModules();\nfresh.doMock("./store", () => ({}));'],
    "given-back-and-taken-apart": ["NAMED unread-mock", 'const { doMock: swap } = vi.resetModules();\nswap("./store", () => ({}));'],
    "given-back-and-taken-out": ["NAMED unread-mock", 'const swap = vi.useRealTimers().resetModules().doMock;\nswap("./store", () => ({}));'],
    "given-back-later": ["NAMED unread-mock", 'const fresh = await vi.runAllTimersAsync();\nfresh.doMock("./store", () => ({}));'],
    "given-back-and-handed-on": ["NAMED unread-mock", "fakeStore(vi.resetModules());"],
    "given-back-in-a-circle": ["NAMED unread-mock", "const a = () => vi.resetModules();\n{ const a = () => b(); const b = () => a(); }"],
    "given-back-by-a-function": ["NAMED unread-mock", 'const fresh = () => vi.resetModules();\nfresh().doMock("./store", () => ({}));'],
    "imported-while-it-runs": ["NAMED unread-mock", 'const { vi: swap } = await import("vitest");\nswap.doMock("./store", () => ({}));'],
    "global-taken-out": ["NAMED unread-mock", 'const swap = globalThis.vi.doMock;\nswap("./store", () => ({}));'],
    // One name for two things: the check doesn't guess which one the call means.
    "one-name-for-two": ["NAMED unread-mock", 'import { vi as v } from "vitest";\nv.useFakeTimers();\nfor (const { v } of servers) v.mock("./store", () => ({}));'],
    "one-name-in-a-block": ["NAMED unread-mock", 'import { vi as v } from "vitest";\nif (server) { const v = server; it("a", () => v.mock("./store", () => ({}))); }'],
    "one-name-by-var": ["NAMED unread-mock", 'it("a", () => { if (server) { var vi = server; } vi.mock("./store", () => ({})); });'],
    "one-name-from-elsewhere": ["NAMED unread-mock", 'import { vi } from "./http";\nvi.mock("./store", () => ({}));'],
    "a-member-called-vi": ["NAMED unread-mock", 'this.vi.mock("./store", () => ({}));'],
    "what-vi-gives": ["NAMED unread-mock", 'vi.mocked(server).mock("./store", () => ({}));'],
    "one-name-as-a-parameter": ["NAMED unread-mock", 'const fake = (vi = other) => vi.mock("./store", () => ({}));'],
    "chained-name": ["NAMED unread-mock", 'vi.mock("node:os").mock(name, () => ({}));'],
    broken: ["NAMED syntax-error", 'vi.mock("./store", () => ({);'],
    // No mock of a module of ours.
    outside: ["PASS ok", 'vi.mock("node:http", () => ({}));\nvi.useFakeTimers();\nconst f = vi.fn();\nf.mock.calls.at(0);'],
    "given-back-by-a-helper": ["PASS ok", 'const setEnv = (value) => vi.stubEnv("NAME", value);\nsetEnv("a");\nit("b", async () => { await setEnv("b"); });'],
    "given-back-and-left": ["PASS ok", 'vi.resetModules();\nvi.useFakeTimers().setSystemTime(0);\nawait vi.runAllTimersAsync();\nvoid vi.clearAllMocks();\nbeforeEach(() => vi.resetModules());\nafterEach(async () => await vi.advanceTimersByTimeAsync(1));'],
    "another-api": ["PASS ok", 'server.mock("./store", () => ({}));'],
    "another-api-by-name": ["PASS ok", 'const route = "./store";\nserver.mock(route, () => ({}));'],
    "another-api-chained": ["PASS ok", 'createHttp().get("/").doMock("@/store", () => ({}));\nthis.http.mock("./store");'],
    "another-api-beside-vi": ["PASS ok", 'import { vi } from "vitest";\nvi.useFakeTimers();\nserver.mock("./store", vi.fn());\nvi.mocked(server).mock("/store", () => ({}));'],
    "another-api-beside-a-mock": ["REFUSED replaces-own-module", 'server.mock("./route", () => ({}));\nvi.mock("./store", () => ({}));'],
    "another-vitest": ["PASS ok", 'const vitest = "node_modules/vitest/vitest.mjs";\nrun(vitest);'],
    "a-type": ["PASS ok", 'let kept: typeof vi;\nimport type { vi as V } from "vitest";'],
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
    // Reads both Runner lists.
    [path]: `if (boxSupported) spawn("${marked}");\n`,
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
    "ls-tree": [path, nativeList, stableList].map((file) => `ls-tree ${head} -- ${file}`),
    show: [path, nativeList, stableList].map((file) => `show ${head}:${file}`),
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

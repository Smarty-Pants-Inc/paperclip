#!/usr/bin/env node
// Two rules for the integration tests that a pull request into the fork's lines ADDS (*.integration.test.*):
//
//   replaces-own-module        It puts a stand-in in place of a whole module of ours. Then it shows nothing about the real one.
//                              A stand-in belongs at an outside edge: HTTP, a process, a provider. A mock that takes the real module
//                              and changes one thing in it (importOriginal, vi.importActual) is fine.
//   needs-runner-but-unlisted  It skips itself where the Runner's program isn't built, and it isn't on the list of the lane that
//                              builds it. Then it is skipped in every run, and nobody sees that.
//
// It judges only added files. Moved, edited and existing files are not judged. Both rules only report until STRICT_FROM.
//
//   node scripts/ci/fork-integration-tests.mjs --base <commit> --head <commit> [--now <time>]
//
// Exit 1 when a file is refused. .github/workflows/fork-journeys.yml runs the copy that lies on the base branch, so a pull
// request can't change the rule it is judged by.
import { execFileSync } from "node:child_process";

const STRICT_FROM = "2027-01-08T12:00:00Z";
const LISTS = ["scripts/run-vitest-stable-fork-native-suites.json", "scripts/run-vitest-stable.mjs"];
const INTEGRATION_FILE = /\.integration\.test\.[cm]?[jt]sx?$/;
// A relative path, the page's "@/", or one of our packages: vi.mock("../x.js"), vi.doMock(import("@paperclipai/db")).
const MOCKS_OWN_MODULE = /\bvi\s*\.\s*(?:do)?[mM]ock\(\s*(?:import\(\s*)?["'`]((?:\.{1,2}\/|@\/|@paperclipai\/)[^"'`]+)["'`]/g;
// What follows the module's name when the mock starts from the real module: async original => ... await original(), or vi.importActual.
function keepsTheRealOne(rest) {
  const [, name] = /^\s*\)?\s*,\s*async\s*\(?\s*(\w+)/.exec(rest) ?? [];
  const start = rest.slice(0, 400);
  return (name && new RegExp(`await\\s+${name}\\b`).test(start)) || /\bimportActual\b/.test(start.split(/\n\s*vi\s*\./)[0]);
}
// The helpers that skip a test, without a word, where the Runner's program isn't built.
const SKIPS_WITHOUT_RUNNER = /\b(?:realProcessIt|boxSupported|binariesAvailable)\b/;

const option = (name) => {
  const at = process.argv.indexOf(name);
  return at >= 0 ? process.argv[at + 1] : undefined;
};
const base = option("--base"), head = option("--head");
if (!base || !head) {
  console.error("usage: fork-integration-tests.mjs --base <commit> --head <commit> [--now <time>]");
  process.exit(2);
}
const strict = (option("--now") ? Date.parse(option("--now")) : Date.now()) >= Date.parse(STRICT_FROM);
const git = (...args) => execFileSync("git", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
const show = (path) => {
  try {
    return execFileSync("git", ["show", `${head}:${path}`], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return "";
  }
};

const added = git("diff", "--diff-filter=A", "-M", "--name-only", "-z", base, head).split("\0").filter((path) => INTEGRATION_FILE.test(path));
const listed = LISTS.map(show);
let found = 0;
for (const path of added) {
  const text = show(path), faults = [];
  const replaced = [...new Set([...text.matchAll(MOCKS_OWN_MODULE)].filter((match) => !keepsTheRealOne(text.slice(match.index + match[0].length))).map((match) => match[1]))];
  if (replaced.length) faults.push(`replaces-own-module (${replaced.join(", ")})`);
  if (SKIPS_WITHOUT_RUNNER.test(text) && !listed.some((list) => list.includes(`"${path}"`))) faults.push("needs-runner-but-unlisted");
  found += faults.length ? 1 : 0;
  console.log(`${faults.length ? (strict ? "REFUSED" : "REPORTED") : "ok"}\t${path}${faults.length ? `\t${faults.join("; ")}` : ""}`);
}
console.log(`added integration tests: ${added.length}, with a fault: ${found}${strict ? "" : ` (only reported until ${STRICT_FROM})`}`);
if (found) {
  console.log(`replaces-own-module: run the real module, and put the stand-in at an outside edge.\nneeds-runner-but-unlisted: add the file to ${LISTS[0]}.`);
  if (process.env.GITHUB_ACTIONS) console.log(`::${strict ? "error" : "warning"} title=Integration tests::${found} of ${added.length} added files have a fault; see the lines above`);
}
process.exit(found && strict ? 1 : 0);

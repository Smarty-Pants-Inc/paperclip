// @ts-check
/**
 * Unit tests are off in CI. A test file counts as one when neither it nor its helpers start anything real: no database,
 * process or port. Pages rendered without a browser count as well. It's a rule and not a list, so a new file is off, too.
 * What still runs: integration and e2e tests, tests with something real in them, and the files named in
 * unit-gate-keep.json: guards, pending reviews and tests whose real start the rule can't see.
 *
 * To bring them all back: PAPERCLIP_CI_UNIT_TESTS=on. The two older lists (unit-tests-off.json) follow it as well. Outside CI nothing is left out.
 */
import { execFileSync } from "node:child_process";
import { globSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const REAL = /[pP]ostgres|[dD]escribeDatabase|createTestDb|sandboxConversation|nativeRestartFixture|piCrashFixture|realDatabase|DATABASE_URL|realProcessIt|child_process|spawn\(|fork\(|execFile|supertest|createServer|listen\(0/;
const supportTree = /^(?:scripts|\.github|tests)\//;
// Support suites also start browsers, bundlers and fixture executables through
// helpers. A type-only Playwright import is not enough.
const SUPPORT_START = /(?:chromium|webkit|firefox)\.launch(?:PersistentContext)?\(|new OpenCodeServerDriver\(|from\s+["']esbuild["']|runChildProcess\(|node:worker_threads/;
const SUPPORT = /(?:__tests__|[tT]est|[fF]ixture|[hH]elper|[hH]arness|[sS]upport)/;
const IMPORT = /(?:from\s+|import\s+|(?:import|require)\s*\(\s*)['"](\.[^'"]+)['"]/g;

export const unitTestsOff = () => process.env.PAPERCLIP_CI_UNIT_TESTS !== "on"
  && (process.env.GITHUB_ACTIONS === "true" || process.env.CI === "true" || process.env.CI === "1");

/** @type {string[] | undefined} */
let off;
/** The unit test files of the packages, as paths in the repository. */
export function unitTestFiles() {
  if (off) return off;
  off = excludedFiles().sort();
  return off;
}

// The Node launcher has an explicit inventory. Do not read the whole test
// tree on every policy step just to decide one file.
/** @param {string[]} [candidates] @param {string[]} [requests] */
function excludedFiles(candidates, requests) {
  const files = new Set(execFileSync("git", ["-C", root, "ls-files", "-z"], { encoding: "utf8", maxBuffer: 1 << 28 }).split("\0"));
  const { guards, realStarts, pendingReview } = JSON.parse(readFileSync(new URL("./unit-gate-keep.json", import.meta.url), "utf8"));
  const keep = new Set([...guards, ...realStarts, ...pendingReview]);
  if (requests && candidates) {
    // Globs only return surviving files. Also check the committed list and
    // the merge's first parent so dropping a keep entry cannot approve zero.
    const required = new Set(guards);
    const git = (/** @type {string[]} */ args) =>
      execFileSync("git", ["-C", root, ...args], { encoding: "utf8" });
    const revisions = git(["rev-list", "--first-parent", "--max-count=2", "HEAD"]).trim().split("\n");
    for (const revision of revisions) {
      const list = JSON.parse(git(["show", revision + ":scripts/ci/unit-gate-keep.json"]));
      for (const guard of list.guards) required.add(guard);
    }
    const found = new Set(candidates);
    const lost = [...required].filter(file => found.has(file)
      ? !files.has(file) || !keep.has(file)
      : requests.some(pattern => path.matchesGlob(path.join(root, file), pattern)));
    if (lost.length) throw new Error("Missing required Node guards: " + lost.join(", "));
  }
  /** @type {Map<string, string>} */
  const texts = new Map();
  const text = (/** @type {string} */ file) => {
    if (!texts.has(file)) texts.set(file, readFileSync(path.join(root, file), "utf8"));
    return /** @type {string} */ (texts.get(file));
  };
  const startsSomething = (/** @type {string} */ test) => {
    const seen = new Set([test]);
    for (const file of seen) {
      if (REAL.test(text(file)) || (supportTree.test(test) && SUPPORT_START.test(text(file)))) return true;
      for (const [, target] of text(file).matchAll(IMPORT)) {
        const wanted = path.posix.join(path.posix.dirname(file), target);
        const stem = wanted.replace(/\.[cm]?jsx?$/, "");
        const found = [wanted, `${stem}.ts`, `${stem}.tsx`, `${stem}.mts`, `${stem}.mjs`, `${stem}/index.ts`].find((each) => files.has(each));
        if (found && SUPPORT.test(found)) seen.add(found);
      }
    }
    return false;
  };
  return (candidates ?? [...files]).filter((file) => files.has(file)
    && /^(?:server|ui|cli|packages|scripts|\.github|tests)\/.*\.(?:test|node-test)\.[cm]?[jt]sx?$/.test(file)
    && !file.startsWith("tests/e2e/") && !/\.(?:integration|e2e)\./.test(file)
    && !keep.has(file) && !startsSomething(file));
}

/** Select explicit Node test paths, including quoted globs and package-relative paths.
 * An empty result is allowed only for a nonempty inventory entirely on the off list.
 * @param {string[]} args
 */
export function nodeTestArgs(args) {
  if (!unitTestsOff()) return args;
  /** @type {Map<string, string>} */
  const files = new Map();
  /** @type {string[]} */
  const requests = [];
  let unmatched;
  const takesValue = /^--(?:test-name-pattern|test-skip-pattern|test-reporter|test-reporter-destination|test-concurrency|test-timeout|test-shard|import|require)$/;
  const expanded = args.flatMap((arg, index) => {
    if (arg.startsWith("-") || takesValue.test(args[index - 1])) return [arg];
    // Delegate glob syntax (including brace alternatives) to Node before
    // checking the concrete filenames, not the literal pattern.
    requests.push(path.resolve(arg));
    const matches = globSync(arg);
    if (!matches.length) unmatched ??= arg;
    for (const file of matches) {
      if (!/\.(?:test|spec|node-test)\.[cm]?[jt]sx?$/.test(file)) throw new Error("Expected explicit Node test paths or globs");
      if (!statSync(file).isFile()) throw new Error("Not a Node test file: " + file);
      files.set(file, path.relative(root, path.resolve(file)).split(path.sep).join("/"));
    }
    return matches;
  });
  if (!requests.length) throw new Error("No Node test files requested");
  const excluded = new Set(excludedFiles([...files.values()], requests));
  if (unmatched !== undefined) throw new Error("No Node tests match " + unmatched);
  const kept = expanded.filter(arg => !excluded.has(files.get(arg) ?? ""));
  const empty = !kept.some(arg => files.has(arg));
  console.error("[unit-gate] Node excluded " + excluded.size + " of " + files.size + "; intentionally-empty=" + empty);
  if (empty) console.error("[unit-gate] All requested files are unit tests: " + [...excluded].join(", "));
  return empty ? [] : kept;
}

/**
 * What was asked for on the command line, apart from options and their values. The plan of run-vitest-stable.mjs has no
 * unit tests in it, so a unit test named here is meant: a workflow or a script runs that very file.
 * @param {string[]} args
 */
export const named = (args) => args.filter((arg, index) => !arg.startsWith("-") && !["run", "list", "watch"].includes(arg)
  && !(index && /^--[\w-]+$/.test(args[index - 1]) && !/^--(?:no-|isolate|fileParallelism|passWithNoTests|json|filesOnly)/.test(args[index - 1])));

/** Is this file asked for by name? @param {string} file @param {string[]} args */
export const isNamed = (file, args) => named(args).some((arg) => /\.test\.[cm]?[jt]sx?$/.test(arg)
  && (`/${file}`.endsWith(`/${arg.replace(/^(?:\.\.?\/)+/, "")}`) || path.resolve(arg) === path.join(root, file)));

/**
 * True when a whole package was asked for and the rule has switched off all of its test files.
 * @param {string} directory @param {string[]} args
 */
export function packageIsAllUnitTests(directory, args) {
  const home = path.relative(root, directory).split(path.sep).join("/");
  if (home === "" || named(args).length) return false;
  const gone = new Set(unitTestFiles());
  const tests = execFileSync("git", ["-C", root, "ls-files", "--", home], { encoding: "utf8", maxBuffer: 1 << 28 }).split("\n")
    .filter((file) => /\.test\.[cm]?[jt]sx?$/.test(file));
  return tests.length > 0 && tests.every((file) => gone.has(file));
}

/** The two lists from before the rule. They follow the same switch. @param {string[] | undefined} files */
export const offByList = (files) => (process.env.PAPERCLIP_CI_UNIT_TESTS === "on" ? [] : files ?? []);

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) console.log(unitTestFiles().join("\n"));

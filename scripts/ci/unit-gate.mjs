// @ts-check
/**
 * Unit tests are off in CI. A test file counts as one when neither it nor its helpers start anything real: no database,
 * process or port. Pages rendered without a browser count as well. It's a rule and not a list, so a new file is off, too.
 * What still runs: integration and e2e tests, tests with something real in them, and the files named in
 * unit-gate-keep.json: guards that no integration test covers, and tests whose real start the rule can't see.
 *
 * To bring them all back: PAPERCLIP_CI_UNIT_TESTS=on. The two older lists (unit-tests-off.json) follow it as well. Outside CI nothing is left out.
 */
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const REAL = /[pP]ostgres|[dD]escribeDatabase|createTestDb|sandboxConversation|nativeRestartFixture|piCrashFixture|realDatabase|DATABASE_URL|realProcessIt|child_process|spawn\(|fork\(|execFile|supertest|createServer|listen\(0/;
const SUPPORT = /(?:__tests__|[tT]est|[fF]ixture|[hH]elper|[hH]arness|[sS]upport)/;
const IMPORT = /(?:from\s+|import\s+|(?:import|require)\s*\(\s*)['"](\.[^'"]+)['"]/g;

export const unitTestsOff = () => process.env.PAPERCLIP_CI_UNIT_TESTS !== "on"
  && (process.env.GITHUB_ACTIONS === "true" || process.env.CI === "true" || process.env.CI === "1");

/** @type {string[] | undefined} */
let off;
/** The unit test files of the packages, as paths in the repository. */
export function unitTestFiles() {
  if (off) return off;
  const files = new Set(execFileSync("git", ["-C", root, "ls-files"], { encoding: "utf8", maxBuffer: 1 << 28 }).split("\n"));
  const { guards, realStarts } = JSON.parse(readFileSync(new URL("./unit-gate-keep.json", import.meta.url), "utf8"));
  const keep = new Set([...guards, ...realStarts]);
  /** @type {Map<string, string>} */
  const texts = new Map();
  const text = (/** @type {string} */ file) => {
    if (!texts.has(file)) texts.set(file, readFileSync(path.join(root, file), "utf8"));
    return /** @type {string} */ (texts.get(file));
  };
  const startsSomething = (/** @type {string} */ test) => {
    const seen = new Set([test]);
    for (const file of seen) {
      if (REAL.test(text(file))) return true;
      for (const [, target] of text(file).matchAll(IMPORT)) {
        const wanted = path.posix.join(path.posix.dirname(file), target);
        const stem = wanted.replace(/\.[cm]?jsx?$/, "");
        const found = [wanted, `${stem}.ts`, `${stem}.tsx`, `${stem}.mts`, `${stem}.mjs`, `${stem}/index.ts`].find((each) => files.has(each));
        if (found && SUPPORT.test(found)) seen.add(found);
      }
    }
    return false;
  };
  off = [...files].filter((file) => /^(?:server|ui|cli|packages)\/.*\.test\.[cm]?[jt]sx?$/.test(file)
    && !/\.(?:integration|e2e)\./.test(file) && !keep.has(file) && !startsSomething(file)).sort();
  return off;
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

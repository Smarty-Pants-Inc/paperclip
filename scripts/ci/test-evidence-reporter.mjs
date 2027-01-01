import { createHash, randomBytes } from "node:crypto";
import { appendFileSync, existsSync, realpathSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { stripVTControlCharacters } from "node:util";

// For each test file with a failed or unfinished case, one record that a program can read: every case with its result,
// and for each error every place in this repository. Green files print nothing. Format: doc/ci-workflows.md.
// Vitest's JSON reporter does not replace it: it writes once at the end of the run, loses the errors of hooks, and
// calls a file "passed" whose process was killed.
export const evidencePrefix = "PAPERCLIP_TEST_EVIDENCE ";
// With this set to a path, the records of all files, green ones too, are appended there and nothing is printed.
export const evidenceFileEnv = "PAPERCLIP_TEST_EVIDENCE_FILE";
// With this one, only the records that would be printed go to a file. run-task.mjs sets it and prints the file, because
// Turbo cuts a line of one stream at its buffer's end (8 KB) when the other stream has something to say.
export const evidenceSpoolEnv = "PAPERCLIP_TEST_EVIDENCE_SPOOL";

// The checkout under test, which need not be the one this reporter was loaded from. Packages have a pnpm-workspace.yaml too.
function checkoutOf(start) {
  for (let dir = start; ; dir = path.dirname(dir)) {
    if (existsSync(path.join(dir, ".git"))) return realpathSync(dir);
    if (dir === path.dirname(dir)) return fileURLToPath(new URL("../..", import.meta.url)).replace(/\/$/, "");
  }
}

// What Vitest's own log leaves out when it prints an error's remaining properties. None of it may enter the hash.
const unprinted = new Set(["cause", "stacks", "stack", "type", "showDiff", "ok", "operator", "diff", "codeFrame", "actual", "expected",
  "diffOptions", "runnerError", "sourceURL", "column", "line", "fileName", "lineNumber", "columnNumber", "message", "name", "constructor",
  "toString", "VITEST_TEST_NAME", "VITEST_TEST_PATH", "__vitest_rollup_error__", "__vitest_error_context__", "__vitest_test_syntax_error__"]);
// The log names no property of an AssertionError. These say nothing that its message and diff don't.
const assertionOwn = new Set(["generatedMessage", "code"]);

// Node keeps ten lines of a stack. Below the last place of ours a whole one goes on into Vitest's runner, or it ends
// where a timer, a socket or a child process called. Vitest's mocks and matchers stand in other files of its own.
const stackLimit = 10;
const runnerLine = /\/vitest\/dist\/(?:chunks\/run\.[^/]+\.js|module-evaluator\.js):/;
const eventLine = /\bnode:internal\/(?:timers|stream_base_commons|child_process):/;

export class EvidenceWriter {
  constructor(root) {
    this.root = root;
    const escaped = root.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    this.rootPattern = new RegExp(`${escaped}(?![\\w.-])`, "g");
  }

  /** The text as the log shows it, without colours, and with <root> for the folder of the checkout. */
  text(value) {
    return stripVTControlCharacters(String(value)).replace(this.rootPattern, "<root>");
  }

  /** The path below the checkout, or null for what is not ours. */
  own(file) {
    const relative = path.relative(this.root, file).split(path.sep).join("/");
    return !relative || relative.startsWith("../") || /(?:^|\/)node_modules\//.test(relative) ? null : relative;
  }

  ownSites(frames) {
    return frames.flatMap(({ file, line, column }) => {
      const own = this.own(file);
      return own ? [{ file: own, line, column }] : [];
    });
  }

  rawSites(stack, reasons) {
    if (typeof stack !== "string") return [];
    const lines = stack.split("\n").filter((entry) => /^\s*at /.test(entry));
    const sites = lines.map((entry) => {
      const hit = /^\s*at (?:.*\()?(?:async )?(?:file:\/\/)?(\/.+?):(\d+):(\d+)\)?$/.exec(entry);
      return hit ? this.ownSites([{ file: hit[1], line: Number(hit[2]), column: Number(hit[3]) }])[0] : undefined;
    });
    const last = sites.findLastIndex(Boolean);
    const whole = lines.length < stackLimit || eventLine.test(lines.at(-1))
      || (last >= 0 && lines.slice(last + 1).some((entry) => runnerLine.test(entry)));
    if (!whole) reasons.add("cut-stack");
    return sites.filter(Boolean);
  }

  /** A value for the hash: sorted keys, and nothing that JSON would drop or turn into something else. */
  exact(value, parents = []) {
    if (typeof value === "string") return this.text(value);
    if (value === null || typeof value === "boolean" || (Number.isFinite(value) && !Object.is(value, -0))) return value;
    if (typeof value !== "object") return { [`$${typeof value}`]: Object.is(value, -0) ? "-0" : String(value) };
    const list = Array.isArray(value);
    if (parents.includes(value) || (!list && ![Object.prototype, null].includes(Object.getPrototypeOf(value)))) throw new TypeError("Not plain data");
    if (list) return Array.from(value, (entry) => this.exact(entry, [...parents, value]));
    return Object.fromEntries(Object.keys(value).sort().map((key) => {
      if (key.startsWith("$")) throw new TypeError("A key that looks like a mark");
      return [key, this.exact(value[key], [...parents, value])];
    }));
  }

  /** What the log prints beside the message: the diff, further properties and the cause. What is absent has no key. */
  detail(error, reasons, isCause = false) {
    let properties = Object.entries(error).filter(([key]) => !unprinted.has(key));
    // Vitest prints them for a cause, but not for the error itself. The log can't tell two such errors apart then.
    if (error.name === "AssertionError" && !isCause) {
      if (properties.some(([key]) => !assertionOwn.has(key))) reasons.add("unprinted-property");
      properties = [];
    }
    if (error.type !== undefined) reasons.add("unprinted-property");
    const { cause } = error;
    return {
      ...(error.diff === undefined ? {} : { diff: error.diff }),
      ...(properties.length ? { properties: Object.fromEntries(properties) } : {}),
      ...(cause == null ? {} : { cause: typeof cause !== "object" ? { value: cause }
        : { name: cause.name, message: cause.message, sites: this.rawSites(cause.stack, reasons), ...this.detail(cause, reasons, true) } }),
    };
  }

  /** One error. Why it can't be told whole stands on it, so that a reader can still use the other cases of the file. */
  error(error, fileReasons) {
    const reasons = new Set();
    if (error === null || typeof error !== "object") error = { message: String(error) };
    let sites = this.ownSites(error.stacks ?? []);
    // Vitest drops frames by patterns such as /packages/<name>/dist/, which can be ours. Show the unmapped ones then.
    const raw = this.rawSites(error.stack, reasons);
    if (raw.length !== sites.length) {
      sites = raw.length > sites.length ? raw : sites;
      reasons.add("unmapped-sites");
    }
    const entry = { name: error.name || "Unknown Error", message: this.text(error.message ?? ""), sites };
    try {
      const detail = this.detail(error, reasons);
      if (Object.keys(detail).length) entry.detailSha256 = createHash("sha256").update(JSON.stringify(this.exact(detail))).digest("hex");
    } catch {
      reasons.add("unreadable-detail");
    }
    for (const reason of reasons) fileReasons.add(reason);
    if (reasons.size) entry.incomplete = [...reasons];
    return entry;
  }

  /** All lines of one file's record. */
  record(module, { cancelled = false } = {}) {
    const file = this.own(module.moduleId);
    if (!file) throw new Error("The file is outside the checkout");
    const reasons = new Set(cancelled ? ["cancelled"] : []);
    const head = { version: 1, id: randomBytes(6).toString("hex") };
    const titles = (entity) => (entity.type === "module" ? [] : [...titles(entity.parent), entity.name]);
    const hookFailed = (entity) => entity.errors().length > 0 || (entity.type !== "module" && hookFailed(entity.parent));

    const cases = [...module.children.allTests()].map((testCase, index) => {
      const { state, note, errors } = testCase.result();
      const mode = testCase.options.mode;
      let status = state;
      if (mode === "todo") status = "todo";
      // After a failed beforeAll Vitest calls the cases that never ran "skipped".
      else if (state === "pending" || (state === "skipped" && mode === "run" && note === undefined && hookFailed(testCase.parent))) status = "incomplete";
      if (status === "incomplete") reasons.add("case-without-result");
      const { retryCount = 0, repeatCount = 0 } = testCase.diagnostic() ?? {};
      const repeated = retryCount || repeatCount ? { incomplete: ["repeated-case"] } : {};
      if (repeated.incomplete) reasons.add("repeated-case");
      // The log does not print what failed before a retry passed.
      return { ...head, kind: "case", index, title: titles(testCase), status, ...repeated,
        errors: status === "failed" ? errors.map((error) => this.error(error, reasons)) : [] };
    });

    const errors = [module, ...module.children.allSuites()].flatMap((suite) =>
      suite.errors().map((error) => ({ suite: titles(suite), ...this.error(error, reasons) })));
    if (module.state() === "pending" || module.state() === "queued") reasons.add("file-not-finished");
    else if (!cases.length) reasons.add("not-collected");
    return [
      { ...head, kind: "file", file, project: module.project.name ?? "", collected: cases.length },
      ...cases,
      { ...head, kind: "end", count: cases.length, complete: reasons.size === 0, incomplete: [...reasons], errors },
    ];
  }
}

// JSON in one line for every reader of a log: some split at U+0085 or U+2028, and GitHub acts on "##[" inside a line.
const line = (row) => evidencePrefix + JSON.stringify(row)
  .replace(/[\u007f-\u009f\u2028\u2029]/g, (found) => `\\u${found.charCodeAt(0).toString(16).padStart(4, "0")}`)
  .replaceAll("##[", "##\\u005b") + "\n";

const unfinished = (module) => !module.ok() || !["passed", "skipped"].includes(module.state())
  || [...module.children.allTests()].some((testCase) => ["failed", "pending"].includes(testCase.result().state));

// Vitest reporter. Wired for GitHub Actions only; it never throws and never touches the exit code.
export default class TestEvidenceReporter {
  constructor({ environment = process.env, write = (text) => process.stderr.write(text) } = {}) {
    this.all = Boolean(environment[evidenceFileEnv]?.trim());
    const output = environment[evidenceFileEnv]?.trim() || environment[evidenceSpoolEnv]?.trim();
    // The same stream as Vitest's own list of failures, so that no line of this one can land inside that list.
    this.write = output ? (text) => appendFileSync(output, text) : write;
    this.open = new Map();
    this.cancelled = false;
    this.flush = () => { for (const module of [...this.open.values()]) this.onTestModuleEnd(module); };
  }

  onInit(vitest) {
    try {
      this.writer = new EvidenceWriter(checkoutOf(vitest.config.root));
      vitest.onCancel(() => { this.cancelled = true; });
      // The reporter of stuck files ends the process without an end of the run.
      process.once("exit", this.flush);
    } catch (error) {
      this.failed(error);
    }
  }

  onTestRunStart() {
    this.open.clear();
    this.cancelled = false;
  }

  remember(module) {
    this.open.set(`${module.project.name}\0${module.moduleId}`, module);
  }

  // Vitest makes a new object for the module once it is collected.
  onTestModuleQueued(module) { this.remember(module); }
  onTestModuleCollected(module) { this.remember(module); }
  onTestModuleStart(module) { this.remember(module); }

  onTestModuleEnd(module) {
    this.open.delete(`${module.project.name}\0${module.moduleId}`);
    try {
      if (!this.all && !this.cancelled && !unfinished(module)) return;
      this.write(this.writer.record(module, { cancelled: this.cancelled }).map(line).join(""));
    } catch (error) {
      this.failed(error);
    }
  }

  // A file whose process died has no end of its own.
  onTestRunEnd() {
    this.flush();
    process.removeListener("exit", this.flush);
  }

  failed(error) {
    try {
      process.stderr.write(`test evidence reporter: no record (${error?.code ?? error?.name ?? "unknown"})\n`);
    } catch {
      // A diagnostic reporter must not change a test result.
    }
  }
}

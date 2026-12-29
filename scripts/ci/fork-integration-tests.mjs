#!/usr/bin/env node
// Inspect only newly added JS/TS integration tests. Run from a checkout with full history.
// node fork-integration-tests.mjs --base <merge-base> --head <sha> [--upstream-ref <ref>]
// The workflow uses the base tip's copy, including these settings. --now and --partial exercise them locally.
import { spawnSync } from "node:child_process";
import { posix } from "node:path";
import { parseArgs } from "node:util";

// The log is public, and an error can quote the file it came from: git's output, an argument, a pattern.
// So print an error's code or kind, never the error. On standard output, because the step summary takes only that.
function stop(what, why) {
  console.log("Stopped: " + what + " failed (" + why + ")");
  process.exit(2);
}
process.on("uncaughtException", (error) => stop("the check", error?.code ?? error?.name));

const FIX_STRICT_FROM = "2027-01-08T12:00:00Z";
const PARTIAL = "name"; // "refuse" to treat partial replacements like whole ones.
// Only these two lists give a test the Runner. The .mjs file holds other lists too, which don't.
const FORK_LIST = "scripts/run-vitest-stable-fork-native-suites.json";
const STABLE_LIST = { file: "scripts/run-vitest-stable.mjs", name: "nativeRunnerSuites" };
const SKIPS_WITHOUT_RUNNER = /\b(?:realProcessIt|boxSupported|binariesAvailable)\b/;
// Helpers can hide the real work. This is a prompt for review, not a reason to refuse.
const SHOWS_SOMETHING_REAL =
  /postgres|createDb|supertest|\bfetch\(|createServer|\.listen\(|\b(?:spawn|spawnSync|fork|exec|execFile|execFileSync|execSync)\(|https?:\/\/|WebSocket|new Worker\(|S3Client|realProcess|mkdtemp|writeFile/i;

// Two views of a JS/TS file, both as long as the file itself, so that a place in one is the same place in the other:
//   code: comments and the insides of strings and regular expressions are blank;  text: only comments are blank.
function views(src) {
  const code = src.split(""),
    text = src.split("");
  const blank = (arr, i) => {
    if (arr[i] !== "\n") arr[i] = " ";
  };
  const n = src.length;
  const stack = [];
  let i = 0,
    last = "",
    word = "";
  const quote = (q) => {
    i++;
    while (i < n && src[i] !== q && src[i] !== "\n") {
      if (src[i] === "\\") {
        blank(code, i);
        i++;
      }
      if (i < n) {
        blank(code, i);
        i++;
      }
    }
    if (src[i] === q) i++;
    last = q;
    word = "";
  };
  const template = () => {
    while (i < n) {
      if (src[i] === "\\") {
        blank(code, i);
        if (i + 1 < n) blank(code, i + 1);
        i += 2;
        continue;
      }
      if (src[i] === "`") {
        i++;
        last = "`";
        word = "";
        return;
      }
      if (src[i] === "$" && src[i + 1] === "{") {
        stack.push("${");
        i += 2;
        last = "{";
        word = "";
        return;
      }
      blank(code, i);
      i++;
    }
  };
  while (i < n) {
    const c = src[i],
      d = src[i + 1];
    if (c === "/" && d === "/") {
      while (i < n && src[i] !== "\n") {
        blank(code, i);
        blank(text, i);
        i++;
      }
      continue;
    }
    if (c === "/" && d === "*") {
      const e = src.indexOf("*/", i + 2),
        end = e < 0 ? n : e + 2;
      while (i < end) {
        blank(code, i);
        blank(text, i);
        i++;
      }
      continue;
    }
    if (c === "'" || c === '"') {
      quote(c);
      continue;
    }
    if (c === "`") {
      i++;
      template();
      continue;
    }
    if (
      c === "/" &&
      // A JSX closing tag (including </>) or a self-close after a prop, as in <Icon size={12} />.
      !(src[i - 1] === "<" && /^\/[\w$.:-]*\s*>/.test(src.slice(i))) &&
      !(last === "}" && d === ">") &&
      (last === "" ||
        "(,=:[!&|?{};+-*%<>~^".includes(last) ||
        /^(?:return|typeof|case|in|of|do|else|await|void|delete|throw|new|yield)$/.test(word))
    ) {
      let j = i + 1,
        cls = false,
        ok = false;
      for (; j < n && src[j] !== "\n"; j++) {
        if (src[j] === "\\") {
          j++;
          continue;
        }
        if (src[j] === "[") cls = true;
        else if (src[j] === "]") cls = false;
        else if (src[j] === "/" && !cls) {
          ok = true;
          break;
        }
      }
      if (ok) {
        for (let k = i + 1; k < j; k++) blank(code, k);
        i = j + 1;
        last = ")";
        word = "";
        continue;
      }
    }
    if (c === "{") stack.push("{");
    if (c === "}") {
      const top = stack.pop();
      if (top === "${") {
        i++;
        template();
        continue;
      }
    }
    if (/\s/.test(c)) {
      i++;
      continue;
    }
    if (/[\w$]/.test(c)) {
      let j = i;
      while (j < n && /[\w$]/.test(src[j])) j++;
      word = src.slice(i, j);
      last = "a";
      i = j;
      continue;
    }
    last = c;
    word = "";
    i++;
  }
  return { code: code.join(""), text: text.join("") };
}

const MOCK = /\bvi\s*\.\s*(?:mock|doMock)\s*(?:<[^()]*>)?\(\s*(?:import\s*\(\s*)?(["'\x60])/g;

// The place after the bracket that closes the one at `open`, counted on the code view. -1 if it never closes.
function afterBracket(code, open) {
  const close = { "(": ")", "[": "]", "<": ">" }[code[open]];
  for (let i = open, depth = 0; i < code.length; i++) {
    if (code[i] === code[open]) depth++;
    else if (code[i] === close && !(close === ">" && code[i - 1] === "=") && --depth === 0) return i + 1;
  }
  return -1;
}

// The arguments of a call whose name ends at `at`: name<Type>(...). Undefined if this is no call.
function callArguments(code, at) {
  const next = (i) => i + /^\s*/.exec(code.slice(i))[0].length;
  let open = next(at);
  if (code[open] === "<") {
    open = afterBracket(code, open);
    if (open < 0) return undefined;
    open = next(open);
  }
  if (code[open] !== "(") return undefined;
  const end = afterBracket(code, open);
  return end < 0 ? undefined : { open, end };
}

// The module a call names, if its first argument is one plain string.
function moduleName({ code, text }, { open }) {
  const m = /^\(\s*(?:import\s*\(\s*)?((["'\x60])[^"'\x60]*\2)\s*[,)]/.exec(code.slice(open));
  if (!m) return undefined;
  const at = open + m[0].indexOf(m[2]) + 1;
  const name = text.slice(at, at + m[1].length - 2);
  return name.includes("${") ? undefined : name;
}

const packages = new Map();
function packageOf(dir) {
  if (!packages.has(dir)) {
    const file = posix.join(dir, "package.json");
    // A path can lead out of the repository. Git has no answer there, only an error.
    const source = file.startsWith("../") ? "" : show(file);
    const name = /"name"\s*:\s*"([^"]+)"/.exec(source)?.[1];
    const up = posix.dirname(dir);
    packages.set(dir, name ?? (up === dir ? undefined : packageOf(up)));
  }
  return packages.get(dir);
}

// Can two names in this test stand for one module? In doubt yes: the review then looks at a named file,
// but a good test is never refused for its spelling.
function maybeSame(test, one, other) {
  const read = (name) => {
    const stem = (path) =>
      path
        .replace(/\/+$/, "")
        .replace(/\.[cm]?[jt]sx?$/, "")
        .replace(/(?:^|\/)index$/, "");
    const plain = name.replace(/\?.*$/, "");
    if (/^\.{1,2}(?:\/|$)/.test(plain)) return { kind: "path", at: stem(posix.join(posix.dirname(test), plain)) };
    if (/^(?:@|file:\/)?\//.test(plain)) return { kind: "alias", at: stem(plain.replace(/^[^/]*\/+/, "")) };
    return { kind: "package", at: stem(plain) };
  };
  const [a, b] = [read(one), read(other)].sort((x, y) => x.kind.localeCompare(y.kind)); // alias, package, path
  if (a.at === b.at) return true;
  // What "@/" stands for is configured elsewhere, so compare the part after it.
  if (a.kind === "alias") return !a.at || ("/" + b.at).endsWith("/" + a.at) || ("/" + a.at).endsWith("/" + b.at);
  if (a.kind === b.kind) return false;
  // A package against a path: the same only if the path lies in that package, or in a copy with its name.
  const name = /^(?:@[^/]+\/)?[^/]+/.exec(a.at)?.[0];
  const copy = name?.startsWith("@paperclipai/") && b.at.split("/").includes(name.slice("@paperclipai/".length));
  return copy || packageOf(b.at) === name;
}

// Is the result of the call from `start` to `end` thrown away? Only two plain forms count, the bare statement
// and a constant that nothing reads. Everything else may use it.
function thrownAway(body, start, end) {
  if (!/^\s*(?:[;}]|$)|^[^\S\n]*\n\s*[\w$]/.test(body.slice(end))) return false;
  const before = body.slice(0, start).replace(/\b(?:await|void)\s*$/, "");
  if (/(?:^|[^$])\{\s*$|[;})]\s*$/.test(before)) return true;
  const constant = /\b(?:const|let|var)\s+(\w+)\s*=\s*$/.exec(before)?.[1];
  return Boolean(constant) && body.match(new RegExp("\\b" + constant + "\\b", "g")).length === 1;
}

function mocks({ code, text }, test) {
  const found = [];
  for (const m of code.matchAll(MOCK)) {
    const at = m.index + m[0].length;
    const end = code.indexOf(m[1], at);
    if (end < 0) continue;
    const name = text.slice(at, end);
    if (!/^(?:\.{1,2}\/|@\/|@paperclipai\/)/.test(name) || name.includes("${")) continue;

    // Look only inside this call, not at a neighbouring mock's factory.
    const close = afterBracket(code, code.indexOf("(", m.index));
    const from = end + 1,
      rest = code.slice(from, close < 0 ? code.length : close - 1);
    // A bare parameter must be followed by =>. In async () => ..., "async" isn't a parameter.
    const factory = /^\s*\)?\s*,\s*(?:async\s*)?(?:function\s*\w*\s*)?(?:<[^>]*>)?\s*(?:\(\s*(\w+)|(\w+)\s*=>)/.exec(
      rest,
    );
    const parameter = factory && (factory[1] ?? factory[2]);
    // A part is changed only if the factory loads the module it replaces, and does something with it.
    const uses = (pattern, skip, isSame) =>
      [...rest.slice(skip).matchAll(pattern)].some((load) => {
        const start = skip + load.index;
        const call = callArguments(rest, start + load[0].length);
        return call && isSame(call) && !thrownAway(rest, start, call.end);
      });
    const usesOriginal = parameter && uses(new RegExp("\\b" + parameter + "\\b", "g"), factory[0].length, () => true);
    const view = { code: rest, text: text.slice(from, from + rest.length) };
    const usesActual = uses(/\bvi\s*\.\s*importActual\b/g, 0, (call) => {
      const actual = moduleName(view, call);
      return actual === undefined || maybeSame(test, name, actual);
    });
    // With { spy: true } Vitest keeps the real module and only records its calls.
    const spies = /^\s*\)?\s*,\s*\{\s*spy\s*:\s*true\s*,?\s*\}/.test(rest);
    const keeps = Boolean(usesOriginal || usesActual || spies);
    found.push({ name, keeps });
  }
  return found;
}

const {
  values: { base, head, "upstream-ref": upstream, now, partial },
} = parseArgs({
  options: {
    base: { type: "string" },
    head: { type: "string" },
    "upstream-ref": { type: "string" },
    now: { type: "string" },
    partial: { type: "string", default: PARTIAL },
  },
});
const time = now === undefined ? Date.now() : Date.parse(now);
if (!base || !head || !Number.isFinite(time) || !["name", "refuse"].includes(partial)) {
  console.error(
    "usage: fork-integration-tests.mjs --base <merge-base> --head <sha> [--upstream-ref <ref>] [--now <time>] [--partial name|refuse]",
  );
  process.exit(2);
}
const reportOnly = process.env.GITHUB_BASE_REF === "fix-line" && time < Date.parse(FIX_STRICT_FROM);
// `answers` are the exit codes that answer the question. Anything else ends the check, and git's own words stay unsaid.
function runGit(args, answers = [0]) {
  const run = spawnSync("git", ["--literal-pathspecs", ...args], {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", "pipe", "ignore"],
  });
  if (run.error || !answers.includes(run.status))
    stop("git " + args[0], run.error?.code ?? run.signal ?? "exit " + run.status);
  return run;
}
const git = (...args) => runGit(args).stdout;

function fromUpstream(path) {
  if (!upstream) return false;
  // As in fork-test-layout, check the first commit that added this path.
  const first = git("log", "--diff-filter=A", "--format=%H", base + ".." + head, "--", path)
    .trim()
    .split("\n")
    .at(-1);
  if (first && runGit(["merge-base", "--is-ancestor", first, upstream], [0, 1]).status === 0) return true;
  // A local commit may copy an earlier upstream version. Require identical bytes at this exact path.
  const blob = git("rev-parse", head + ":" + path).trim();
  return Boolean(
    git(
      "log",
      "-1",
      "--full-history",
      "-m",
      "--no-renames",
      "--format=%H",
      "--find-object=" + blob,
      upstream,
      "--",
      path,
    ).trim(),
  );
}

const show = (file) => (git("ls-tree", head, "--", file) ? git("show", head + ":" + file) : "");

function forkList() {
  const source = show(FORK_LIST);
  try {
    const paths = JSON.parse(source);
    if (Array.isArray(paths)) return { paths, whole: true };
  } catch {
    // Missing or broken: said below, like a list that was renamed.
  }
  return { paths: [], whole: false };
}

// The strings in the one array that gives a test the Runner. `whole` is false if the array isn't there,
// or holds something besides strings.
function stableList() {
  const { code, text } = views(show(STABLE_LIST.file));
  const start = new RegExp("\\b(?:const|let|var)\\s+" + STABLE_LIST.name + "\\s*=\\s*(?=\\[)").exec(code);
  const open = start ? start.index + start[0].length : -1;
  const end = start ? afterBracket(code, open) : -1;
  if (end < 0) return { paths: [], whole: false };
  const paths = [];
  const others = code.slice(open + 1, end - 1).replace(/(["'\x60]) *\1/g, (quoted, _, at) => {
    paths.push(text.slice(open + 2 + at, open + at + quoted.length));
    return "";
  });
  return { paths, whole: !/[^\s,]/.test(others) };
}

let lists;
function runnerList(path) {
  lists ??= [forkList(), stableList()];
  if (lists.some((list) => list.paths.includes(path))) return "listed";
  return lists.every((list) => list.whole) ? "unlisted" : "unread";
}

// Diff the whole tree so that renames from outside the test pattern still count as moves.
const added = git("diff", "--diff-filter=A", "-M", "--name-only", "-z", base, head)
  .split("\0")
  .filter((path) => /\.integration\.test\.[cm]?[jt]sx?$/.test(path));
const counts = {
  added: added.length,
  upstream: 0,
  ok: 0,
  "replaces-own-module": 0,
  partial: 0,
  "needs-runner-but-unlisted": 0,
  "runner-list-unread": 0,
  "nothing-real": 0,
  link: 0,
  named: 0,
  reported: 0,
  refused: 0,
};
for (const path of added) {
  const reasons = [];
  let fault = false;
  if (fromUpstream(path)) {
    reasons.push("upstream");
  } else if (git("ls-tree", head, "--", path).startsWith("120000 ")) {
    reasons.push("link");
  } else {
    const source = views(git("show", head + ":" + path));
    const calls = mocks(source, path);
    if (calls.some((call) => !call.keeps)) {
      reasons.push("replaces-own-module");
      fault = true;
    } else if (calls.length) {
      reasons.push("partial");
      fault = partial === "refuse";
    }
    // A fixture that only quotes the helper's name does not need the Runner.
    const list = SKIPS_WITHOUT_RUNNER.test(source.code) ? runnerList(path) : "not needed";
    if (list === "unlisted") {
      reasons.push("needs-runner-but-unlisted");
      fault = true;
    }
    if (list === "unread") reasons.push("runner-list-unread");
    if (!SHOWS_SOMETHING_REAL.test(source.text)) reasons.push("nothing-real");
    if (!reasons.length) reasons.push("ok");
  }
  for (const reason of reasons) counts[reason]++;
  const verdict = fault
    ? reportOnly
      ? "reported"
      : "refused"
    : ["upstream", "ok"].includes(reasons[0])
      ? "pass"
      : "named";
  if (verdict !== "pass") counts[verdict]++;
  console.log([verdict.toUpperCase(), JSON.stringify(path), reasons.join(",")].join("\t"));
}
if (counts["replaces-own-module"]) console.log("Run the real module; use stand-ins only at an outside edge.");
if (counts["needs-runner-but-unlisted"]) console.log("Add the test to the Runner suite: " + FORK_LIST);
if (counts["runner-list-unread"])
  console.log(
    "Could not read a Runner list in full: " +
      [FORK_LIST, STABLE_LIST.name + " in " + STABLE_LIST.file].filter((_, i) => !lists[i].whole).join(", ") +
      ". Check by hand that these tests get the Runner.",
  );
if (counts.link) console.log("A test that is a link isn't read. Look at the file it points to.");
if (reportOnly) console.log("Report only on fix-line until " + FIX_STRICT_FROM);
console.log(
  "RESULT " +
    Object.entries(counts)
      .map(([k, v]) => k + "=" + v)
      .join(" "),
);
if (counts.refused) process.exitCode = 1;

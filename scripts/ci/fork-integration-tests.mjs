#!/usr/bin/env node
// Inspect only newly added JS/TS integration tests. Run from a checkout with full history.
// node fork-integration-tests.mjs --base <merge-base> --head <sha> [--upstream-ref <ref>]
// The workflow uses the base tip's copy, including these settings. --now and --partial exercise them locally.
import { execFileSync, spawnSync } from "node:child_process";
import { parseArgs } from "node:util";

const FIX_STRICT_FROM = "2027-01-04T12:00:00Z";
const PARTIAL = "name"; // "refuse" to treat partial replacements like whole ones.
const LISTS = ["scripts/run-vitest-stable-fork-native-suites.json", "scripts/run-vitest-stable.mjs"];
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

function mocks({ code, text }) {
  const found = [];
  for (const m of code.matchAll(MOCK)) {
    const at = m.index + m[0].length;
    const end = code.indexOf(m[1], at);
    if (end < 0) continue;
    const name = text.slice(at, end);
    if (!/^(?:\.{1,2}\/|@\/|@paperclipai\/)/.test(name) || name.includes("${")) continue;

    // Look only inside this call, not at a neighbouring mock's factory.
    let j = code.indexOf("(", m.index),
      depth = 0;
    for (; j < code.length; j++) {
      if (code[j] === "(") depth++;
      else if (code[j] === ")" && --depth === 0) break;
    }
    const rest = code.slice(end + 1, j);
    // A bare parameter must be followed by =>. In async () => ..., "async" isn't a parameter.
    const factory =
      /^\s*\)?\s*,\s*(?:async\s*)?(?:function\s*\w*\s*)?(?:<[^>]*>)?\s*(?:\(\s*(\w+)|(\w+)\s*=>)/.exec(rest);
    const parameter = factory && (factory[1] ?? factory[2]);
    const usesOriginal =
      parameter && new RegExp("\\b" + parameter + "\\s*(?:<|\\()").test(rest.slice(factory[0].length));
    // With { spy: true } Vitest keeps the real module and only records its calls.
    const spies = /^\s*\)?\s*,\s*\{\s*spy\s*:\s*true\s*,?\s*\}/.test(rest);
    const keeps = Boolean(usesOriginal || spies || /\bvi\s*\.\s*importActual\s*(?:<|\()/.test(rest));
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
const git = (...args) =>
  execFileSync("git", ["--literal-pathspecs", ...args], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });

function fromUpstream(path) {
  if (!upstream) return false;
  // As in fork-test-layout, check the first commit that added this path.
  const first = git("log", "--diff-filter=A", "--format=%H", base + ".." + head, "--", path)
    .trim()
    .split("\n")
    .at(-1);
  if (first) {
    const result = spawnSync("git", ["merge-base", "--is-ancestor", first, upstream]);
    if (result.status === 0) return true;
    if (result.status !== 1) throw new Error("Could not check upstream ancestry: " + result.stderr);
  }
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

let lists;
function listed(path) {
  lists ??= LISTS.map((file) => {
    if (!git("ls-tree", head, "--", file)) return "";
    const src = git("show", head + ":" + file);
    return file.endsWith(".mjs") ? views(src).text : src;
  });
  return lists.some((list) => list.includes(JSON.stringify(path)) || list.includes("'" + path + "'"));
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
  "nothing-real": 0,
  named: 0,
  reported: 0,
  refused: 0,
};
for (const path of added) {
  const reasons = [];
  let fault = false;
  if (fromUpstream(path)) {
    reasons.push("upstream");
  } else {
    const source = views(git("show", head + ":" + path));
    const calls = mocks(source);
    if (calls.some((call) => !call.keeps)) {
      reasons.push("replaces-own-module");
      fault = true;
    } else if (calls.length) {
      reasons.push("partial");
      fault = partial === "refuse";
    }
    // A fixture that only quotes the helper's name does not need the Runner.
    if (SKIPS_WITHOUT_RUNNER.test(source.code) && !listed(path)) {
      reasons.push("needs-runner-but-unlisted");
      fault = true;
    }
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
if (counts["needs-runner-but-unlisted"]) console.log("Add the test to the Runner suite: " + LISTS[0]);
if (reportOnly) console.log("Report only on fix-line until " + FIX_STRICT_FROM);
console.log(
  "RESULT " +
    Object.entries(counts)
      .map(([k, v]) => k + "=" + v)
      .join(" "),
);
if (counts.refused) process.exitCode = 1;

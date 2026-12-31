#!/usr/bin/env node
// A new integration test runs the fork's real parts. This check reads only the JS/TS integration tests that a pull
// request adds, and refuses two kinds: one that puts a stand-in in place of a module of ours, and one that needs the
// native Runner but is on neither list that gives it one, because it would be skipped without a word.
//
// node scripts/ci/fork-integration-tests.mjs --base <merge base> --head <sha> [--upstream-ref <ref>]
// Needs a checkout with full history and the package oxc-parser. Prints one line for each added test, and exits
// with 1 when one is refused. The workflow runs the copy on the base's tip.
import { spawnSync } from "node:child_process";
import { posix } from "node:path";
import { parseArgs } from "node:util";
import { parseSync } from "oxc-parser";

// The log is public, and an error can quote the file it came from: git's output, an argument, a pattern.
// So print an error's code or kind, never the error. On standard output, because the step summary takes only that.
function stop(what, why) {
  console.log("Stopped: " + what + " failed (" + why + ")");
  process.exit(2);
}
process.on("uncaughtException", (error) => stop("the check", error?.code ?? error?.name));

// Only these two lists give a test the Runner. The .mjs file holds other lists too, which don't.
const FORK_LIST = "scripts/run-vitest-stable-fork-native-suites.json";
const STABLE_LIST = { file: "scripts/run-vitest-stable.mjs", name: "nativeRunnerSuites" };
const SKIPS_WITHOUT_RUNNER = new Set(["realProcessIt", "boxSupported", "binariesAvailable"]);
// Helpers can hide the real work. This is a prompt for review, not a reason to refuse.
const SHOWS_SOMETHING_REAL =
  /postgres|createDb|supertest|\bfetch\(|createServer|\.listen\(|\b(?:spawn|spawnSync|fork|exec|execFile|execFileSync|execSync)\(|https?:\/\/|WebSocket|new Worker\(|S3Client|realProcess|mkdtemp|writeFile/i;
const OUR_MODULE = /^(?:\.{1,2}(?:\/|$)|@\/|@paperclipai\/)/;

// ---- Reading a file: its syntax tree, never its text ----

function read(path, source) {
  const { program, comments, errors } = parseSync(path, source, { preserveParens: false });
  const parents = new Map();
  const nodes = [];
  const open = [[program, undefined]];
  while (open.length) {
    const [node, parent] = open.pop();
    if (Array.isArray(node)) for (const child of node) open.push([child, parent]);
    else if (node && typeof node.type === "string") {
      parents.set(node, parent);
      nodes.push(node);
      for (const child of Object.values(node)) if (child && typeof child === "object") open.push([child, node]);
    }
  }
  let withoutComments = "";
  let at = 0;
  for (const { start, end } of comments) {
    withoutComments += source.slice(at, start);
    at = end;
  }
  return { nodes, parents, withoutComments: withoutComments + source.slice(at), broken: errors.length > 0 };
}

const TYPE_ONLY = new Set(["TSAsExpression", "TSSatisfiesExpression", "TSNonNullExpression", "TSTypeAssertion", "ChainExpression"]);
const bare = (node) => {
  while (TYPE_ONLY.has(node?.type)) node = node.expression;
  return node;
};
// What a plain string says. Undefined for anything that is only known when the test runs.
function string(node) {
  node = bare(node);
  if (node?.type === "Literal" && typeof node.value === "string") return node.value;
  if (node?.type === "TemplateLiteral" && node.quasis.length === 1) return node.quasis[0].value.cooked;
  if (node?.type === "ImportExpression") return string(node.source); // vi.mock(import("./store"))
}
const property = (node) =>
  node?.type === "MemberExpression" && (node.computed ? string(node.property) : node.property.name);
// The name a call hangs on: vi in vi.mock(...), and in vi.mock(...).mock(...).
function calledOn(node) {
  node = bare(node.object);
  while (node?.type === "CallExpression") node = bare(bare(node.callee).object);
  return node?.name;
}
const isFunction = (node) => node?.type === "ArrowFunctionExpression" || /^Function/.test(node?.type);

// The places that read the name, not those where it only labels a property or a type.
function readers({ nodes, parents }, name, inside) {
  return nodes.filter((node) => {
    if (!["Identifier", "JSXIdentifier"].includes(node.type)) return false;
    if (!(name instanceof Set ? name.has(node.name) : node.name === name)) return false;
    if (inside && (node.start < inside.start || node.end > inside.end)) return false;
    const parent = parents.get(node);
    if (/^(?:TS|Import|Export|Labeled|Break|Continue|JSXAttribute)/.test(parent.type) && !TYPE_ONLY.has(parent.type)) return false;
    return !(["property", "key"].some((role) => parent[role] === node) && !parent.computed && parent.value !== node);
  });
}

// ---- Stand-ins for our own modules ----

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
  const place = (name) => {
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
  const [a, b] = [place(one), place(other)].sort((x, y) => x.kind.localeCompare(y.kind)); // alias, package, path
  if (a.at === b.at) return true;
  // What "@/" stands for is configured elsewhere, so compare the part after it.
  if (a.kind === "alias") return !a.at || ("/" + b.at).endsWith("/" + a.at) || ("/" + a.at).endsWith("/" + b.at);
  if (a.kind === b.kind) return false;
  // A package against a path: the same only if the path lies in that package, or in a copy with its name.
  const name = /^(?:@[^/]+\/)?[^/]+/.exec(a.at)?.[0];
  const copy = name?.startsWith("@paperclipai/") && b.at.split("/").includes(name.slice("@paperclipai/".length));
  return copy || packageOf(b.at) === name;
}

// Is the value thrown away? Only two plain forms count, the bare statement and a constant that nothing reads.
function thrownAway(file, node, factory) {
  let parent = file.parents.get(node);
  while (TYPE_ONLY.has(parent.type) || parent.type === "AwaitExpression" || parent.operator === "void") {
    node = parent;
    parent = file.parents.get(node);
  }
  if (parent.type === "ExpressionStatement") return true;
  return parent.type === "VariableDeclarator" && parent.id.type === "Identifier" &&
    readers(file, parent.id.name, factory).length === 1;
}

// What a mock puts in the module's place: "whole" when nothing of the real one is left, "partial" when the factory
// loads the module it replaces and does something with it, "unread" when that can't be told from this file.
function standIn(file, test, vi, name, factory) {
  factory = bare(factory);
  if (factory?.type === "Identifier") {
    const made = file.nodes.find((node) => node.id?.name === factory.name && (isFunction(node) || node.type === "VariableDeclarator"));
    factory = made?.type === "VariableDeclarator" ? bare(made.init) : made;
    if (!factory) return "unread";
  }
  if (!factory) return "whole";
  if (factory.type === "ObjectExpression")
    // With { spy: true } Vitest keeps the real module and only records its calls.
    return factory.properties.some((p) => (p.key?.name ?? string(p.key)) === "spy" && bare(p.value)?.value === true) ? "partial" : "whole";
  if (!isFunction(factory)) return "unread";

  const loads = file.nodes.filter((node) => {
    if (node.type !== "CallExpression" || node.start < factory.start || node.end > factory.end) return false;
    const callee = bare(node.callee);
    // Also after const { importActual } = vi.
    if (callee.name !== "importActual" && !(property(callee) === "importActual" && vi.has(calledOn(callee)))) return false;
    const actual = string(node.arguments[0]);
    return actual === undefined || maybeSame(test, name, actual);
  });
  const [parameter] = factory.params;
  if (parameter?.type === "Identifier")
    for (const node of readers(file, parameter.name, factory)) {
      if (node === parameter) continue;
      let used = node;
      while (TYPE_ONLY.has(file.parents.get(used).type)) used = file.parents.get(used);
      const parent = file.parents.get(used);
      loads.push(parent.type === "CallExpression" && parent.callee === used ? parent : used);
    }
  return loads.some((load) => !thrownAway(file, load, factory)) ? "partial" : "whole";
}

function standIns(file, test) {
  const vi = new Set(["vi", "vitest"]);
  for (const node of file.nodes)
    if (node.type === "ImportSpecifier" && vi.has(node.imported.name) && file.parents.get(node).source.value === "vitest") vi.add(node.local.name);
  const found = new Set();
  for (const node of file.nodes) {
    if (node.type !== "CallExpression") continue;
    const callee = bare(node.callee);
    if (!["mock", "doMock"].includes(property(callee)) || !vi.has(calledOn(callee))) continue;
    const name = string(node.arguments[0]);
    if (name === undefined) found.add("unread");
    else if (OUR_MODULE.test(name)) found.add(standIn(file, test, vi, name, node.arguments[1]));
  }
  return found;
}

// ---- Git ----

const {
  values: { base, head, "upstream-ref": upstream },
} = parseArgs({ options: { base: { type: "string" }, head: { type: "string" }, "upstream-ref": { type: "string" } } });
if (!base || !head) {
  console.error("usage: fork-integration-tests.mjs --base <merge base> --head <sha> [--upstream-ref <ref>]");
  process.exit(2);
}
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
const show = (file) => (git("ls-tree", head, "--", file) ? git("show", head + ":" + file) : "");

function fromUpstream(path) {
  if (!upstream) return false;
  // Upstream's own commit added this path,
  const first = git("log", "--diff-filter=A", "--format=%H", base + ".." + head, "--", path).trim().split("\n").at(-1);
  if (first && runGit(["merge-base", "--is-ancestor", first, upstream], [0, 1]).status === 0) return true;
  // or a commit of the fork's copied a version that upstream has had there, byte for byte.
  const blob = git("rev-parse", head + ":" + path).trim();
  const copied = ["log", "-1", "--full-history", "-m", "--no-renames", "--format=%H", "--find-object=" + blob];
  return Boolean(git(...copied, upstream, "--", path).trim());
}

// ---- The two lists of tests that get the Runner. `whole` is false when a list can't be read in full. ----

function forkList() {
  try {
    const list = JSON.parse(show(FORK_LIST));
    if (Array.isArray(list)) return { paths: list, whole: list.every((path) => typeof path === "string") };
  } catch {
    // Missing or broken: said below, like a list that was renamed.
  }
  return { paths: [], whole: false };
}
function stableList() {
  const { nodes } = read(STABLE_LIST.file, show(STABLE_LIST.file));
  const made = nodes.find((node) => node.type === "VariableDeclarator" && node.id.name === STABLE_LIST.name);
  const list = bare(made?.init);
  if (list?.type !== "ArrayExpression") return { paths: [], whole: false };
  const paths = list.elements.map(string);
  return { paths, whole: !paths.includes(undefined) };
}
let lists;
function runnerList(path) {
  lists ??= [forkList(), stableList()];
  if (lists.some((list) => list.paths.includes(path))) return "listed";
  return lists.every((list) => list.whole) ? "unlisted" : "unread";
}

// ---- The verdicts ----

const REFUSED = {
  "replaces-own-module": "Run the real module. A stand-in is for an outside service or the clock.",
  "needs-runner-but-unlisted": "Without the Runner this test is skipped. Add it to " + FORK_LIST + ".",
};
const NAMED = {
  partial: "This test changes part of a module of ours. The reviewer decides: only the way to an outside service or the clock may change.",
  "unread-mock": "The check can't tell what this mock replaces. Look at it.",
  "runner-list-unread": () =>
    "Could not read a Runner list in full: " +
    [FORK_LIST, STABLE_LIST.name + " in " + STABLE_LIST.file].filter((_, i) => !lists[i].whole).join(", ") +
    ". Check by hand that these tests get the Runner.",
  "nothing-real": "No database, server, process, request or file of its own in sight. Look whether the test uses something real.",
  link: "A test that is a link isn't read. Look at the file it points to.",
  "syntax-error": "The file can't be parsed. Look at it.",
};
const PASSED = { upstream: "", ok: "" };
const counts = Object.fromEntries(Object.keys({ ...PASSED, ...REFUSED, ...NAMED }).map((reason) => [reason, 0]));

function reasonsFor(path) {
  if (fromUpstream(path)) return ["upstream"];
  if (git("ls-tree", head, "--", path).startsWith("120000 ")) return ["link"];
  const file = read(path, git("show", head + ":" + path));
  if (file.broken) return ["syntax-error"];
  const mocks = standIns(file, path);
  const list = readers(file, SKIPS_WITHOUT_RUNNER).length ? runnerList(path) : "not needed";
  const reasons = [
    mocks.has("whole") && "replaces-own-module",
    list === "unlisted" && "needs-runner-but-unlisted",
    mocks.has("partial") && "partial",
    mocks.has("unread") && "unread-mock",
    list === "unread" && "runner-list-unread",
    !SHOWS_SOMETHING_REAL.test(file.withoutComments) && "nothing-real",
  ].filter(Boolean);
  return reasons.length ? reasons : ["ok"];
}

// Diff the whole tree so that renames from outside the test pattern still count as moves.
const added = git("diff", "--diff-filter=A", "-M", "--name-only", "-z", base, head)
  .split("\0")
  .filter((path) => /\.integration\.test\.[cm]?[jt]sx?$/.test(path));
const verdicts = { PASS: 0, NAMED: 0, REFUSED: 0 };
for (const path of added) {
  const reasons = reasonsFor(path);
  const verdict = reasons.some((r) => r in REFUSED) ? "REFUSED" : reasons[0] in PASSED ? "PASS" : "NAMED";
  verdicts[verdict]++;
  for (const reason of reasons) counts[reason]++;
  console.log([verdict, JSON.stringify(path), reasons.join(",")].join("\t"));
}
for (const [reason, words] of Object.entries({ ...REFUSED, ...NAMED }))
  if (counts[reason]) console.log(reason + ": " + (typeof words === "function" ? words() : words));
console.log(`RESULT added=${added.length} passed=${verdicts.PASS} named=${verdicts.NAMED} refused=${verdicts.REFUSED}`);
if (verdicts.REFUSED) process.exitCode = 1;

#!/usr/bin/env node
// A new integration test runs the fork's real parts. This check reads only the JS/TS integration tests that a pull
// request adds, and refuses two kinds: one that mocks a module of ours without keeping the original, and one that needs
// the native Runner but is on neither list that gives it one, because it would be skipped without a word.
//
// node scripts/ci/fork-integration-tests.mjs --base <merge base> --head <sha> [--upstream-ref <ref>]
// Needs a checkout with full history and the package oxc-parser. Prints one line for each added test, and exits
// with 1 when one is refused. The workflow runs the copy on the base's tip.
import { spawnSync } from "node:child_process";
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
// What holds the node, past the same things.
function holder(file, node) {
  node = file.parents.get(node);
  return TYPE_ONLY.has(node.type) ? holder(file, node) : node;
}
// What a plain string says. Undefined for anything that is only known when the test runs.
function string(node) {
  node = bare(node);
  if (node?.type === "Literal" && typeof node.value === "string") return node.value;
  if (node?.type === "TemplateLiteral" && node.quasis.length === 1) return node.quasis[0].value.cooked;
  if (node?.type === "ImportExpression") return string(node.source); // vi.mock(import("./store"))
}
const property = (node) =>
  node?.type === "MemberExpression" && (node.computed ? string(node.property) : node.property.name);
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

// Does nothing take this call's value? It's a statement of its own, or a short function gives it back: one handed to
// another call, as in beforeEach(() => vi.useFakeTimers()), or a named one whose own calls are all left like this.
function isLeft(file, call, seen = new Set()) {
  const up = holder(file, call);
  if (up.type === "ExpressionStatement") return true;
  if (up.type === "AwaitExpression" || up.operator === "void") return isLeft(file, up, seen);
  if (up.type !== "ArrowFunctionExpression" || seen.has(up)) return false; // seen: functions that call each other
  seen.add(up);
  const taker = holder(file, up);
  if (taker.type === "VariableDeclarator" && taker.id.type === "Identifier")
    return readers(file, taker.id.name).every((node) => node === taker.id || (bare(holder(file, node).callee) === node && isLeft(file, holder(file, node), seen)));
  return taker.type === "CallExpression" && taker.arguments.some((given) => bare(given) === up);
}

// ---- Mocks of our own modules ----

// The one way to change a part of a module of ours and keep the rest, as in Vitest's documentation. Code can say it in
// endless other ways, and some only look like it. So the check knows this one, and refuses the others with this example.
const KEEP_THE_ORIGINAL =
  "vi.mock(\"./x\", async (importOriginal) => { const original = await importOriginal(); return { ...original, now: () => 0 }; })";

// Does the factory, written in the call itself, spread the original module into the one object that it returns?
function keepsOriginal(file, name, factory) {
  if (!isFunction(factory)) return false;
  const [parameter] = factory.params;
  // await importOriginal(), where nothing else in the factory has or reads that name,
  // or await vi.importActual("./x") with the very name that is mocked.
  const isOriginal = (node) => {
    node = bare(node);
    const call = node?.type === "AwaitExpression" ? bare(node.argument) : undefined;
    if (call?.type !== "CallExpression") return false;
    const callee = bare(call.callee);
    if (callee.type === "Identifier")
      return parameter?.type === "Identifier" && callee.name === parameter.name && readers(file, callee.name, factory).length === 2;
    return property(callee) === "importActual" && bare(callee.object).name === "vi" && string(call.arguments[0]) === name;
  };
  let result = bare(factory.body);
  const kept = new Set();
  if (result.type === "BlockStatement") {
    for (const statement of result.body)
      if (statement.kind === "const")
        for (const { id, init } of statement.declarations) if (id.type === "Identifier" && isOriginal(init)) kept.add(id.name);
    // A constant of the factory and a return at its end, on the same level, mean the same thing by that name.
    const within = (node) => node !== undefined && (node === factory || (!isFunction(node) && within(file.parents.get(node))));
    const returns = file.nodes.filter((node) => node.type === "ReturnStatement" && within(node));
    if (returns.length !== 1 || returns[0] !== result.body.at(-1)) return false;
    result = bare(returns[0].argument);
  }
  return result?.type === "ObjectExpression" && result.properties.some(
    ({ type, argument }) => type === "SpreadElement" && (isOriginal(argument) || kept.has(bare(argument).name)),
  );
}

// With { spy: true } Vitest keeps the real module and only records its calls.
const spies = (options) => options?.type === "ObjectExpression" && options.properties.length === 1 &&
  (options.properties[0].key?.name ?? string(options.properties[0].key)) === "spy" && bare(options.properties[0].value)?.value === true;

// Which names the file's own code gives, and where each holds: variables, parameters, functions, classes, and imports
// that aren't Vitest's. isMadeHere says whether such a name hides Vitest's at this place, isMaking whether this is where
// the name is given.
function nameIndex({ nodes, parents }) {
  const names = new Map(); // the place where names hold -> those names
  const makings = new Set();
  const isPlace = (node) => isFunction(node) || /^(?:Program|BlockStatement|StaticBlock|For\w*Statement|SwitchStatement|CatchClause)$/.test(node.type);
  const around = (node, fits = isPlace) => {
    for (node = parents.get(node); !fits(node); ) node = parents.get(node);
    return node;
  };
  const take = (place, pattern) => {
    if (pattern?.type === "Identifier") {
      names.set(place, (names.get(place) ?? new Set()).add(pattern.name));
      makings.add(pattern);
    }
    for (const part of pattern?.properties ?? pattern?.elements ?? []) take(place, part?.value ?? part);
    for (const part of [pattern?.left, pattern?.argument, pattern?.parameter]) if (part) take(place, part);
  };
  for (const node of nodes) {
    if (node.type === "VariableDeclarator")
      take(around(node, parents.get(node).kind === "var" ? (up) => isFunction(up) || up.type === "Program" : isPlace), node.id);
    if (/^(?:Function|Class)Declaration$/.test(node.type)) take(around(node), node.id);
    if (/^(?:Function|Class)Expression$/.test(node.type)) take(node, node.id);
    if (isFunction(node)) for (const parameter of node.params) take(node, parameter);
    if (node.type === "CatchClause") take(node, node.param);
    if (node.type === "ImportDeclaration" && node.source.value !== "vitest") for (const { local } of node.specifiers) take(parents.get(node), local);
  }
  const isMadeHere = (node) => {
    for (let place = parents.get(node); place; place = parents.get(place)) if (names.get(place)?.has(node.name)) return true;
    return false;
  };
  return { isMadeHere, isMaking: (node) => makings.has(node) };
}

// The calls of vi that give vi back, by Vitest's types. The others give something else: vi.mocked(server) is the server.
const GIVES_VI_BACK = /^(?:use(?:Fake|Real)Timers|(?:run|advance|clear|reset|restore|stub|unstub)[A-Z]\w*|setSystemTime|setTimerTickMode)$/;

// "whole" when a mock of ours doesn't keep the original, "partial" when it does, "unread" when only a run would tell.
function mocks(file) {
  const found = new Set();
  const isMock = (name) => name === "mock" || name === "doMock";
  const names = new Set(["vi"]);
  const wholeVitest = new Set(["globalThis"]);
  for (const node of file.nodes)
    if (node.type === "ImportDeclaration" && node.source.value === "vitest")
      for (const { type, imported, local } of node.specifiers)
        if (type !== "ImportSpecifier") wholeVitest.add(local.name);
        else if (["vi", "vitest"].includes(imported.name ?? imported.value)) names.add(local.name);
  const { isMadeHere, isMaking } = nameIndex(file);
  // Is this Vitest's vi? "sure" for its name and for vitest.vi, "unsure" when that name or member can be something else
  // here, and nothing for any other object: server.mock("./store") is a route, not a module.
  const isMember = (node) => ["vi", "vitest"].includes(property(node));
  const isVi = (node) => {
    if (node?.type === "Identifier") return names.has(node.name) && (isMadeHere(node) ? "unsure" : "sure");
    if (isMember(node)) return wholeVitest.has(bare(node.object).name) && !isMadeHere(bare(node.object)) ? "sure" : "unsure";
    if (node?.type === "AwaitExpression") return isVi(bare(node.argument)) && "unsure";
    const callee = node?.type === "CallExpression" && bare(node.callee);
    const given = callee?.type === "MemberExpression" && isVi(bare(callee.object));
    return given && (GIVES_VI_BACK.test(property(callee)) ? given : "unsure");
  };
  for (const node of file.nodes) {
    const callee = node.type === "CallExpression" && bare(node.callee);
    const vitest = callee && isMock(property(callee)) && isVi(bare(callee.object));
    if (!vitest) continue;
    const name = string(node.arguments[0]);
    const second = bare(node.arguments[1]);
    if (name === undefined || (vitest === "unsure" && OUR_MODULE.test(name))) found.add("unread");
    else if (OUR_MODULE.test(name)) found.add(spies(second) || keepsOriginal(file, name, second) ? "partial" : "whole");
  }
  // Every use of vi has to be a plain vi.something(...), also of the vi that one of its calls gives back. Handed on, taken
  // apart or asked for a computed name, it can mock unseen.
  wholeVitest.delete("globalThis");
  const givesViBack = (node) => {
    const callee = node.type === "CallExpression" && bare(node.callee);
    return callee?.type === "MemberExpression" && GIVES_VI_BACK.test(property(callee)) && isVi(bare(callee.object));
  };
  for (const node of [...readers(file, new Set([...names, ...wholeVitest])), ...file.nodes.filter(isMember), ...file.nodes.filter(givesViBack)]) {
    if (isMaking(node) || (givesViBack(node) && isLeft(file, node))) continue;
    const member = holder(file, node);
    const name = bare(member.object) === node ? property(member) : undefined;
    if (!name || (isMock(name) && bare(holder(file, member).callee) !== member)) found.add("unread");
  }
  if (file.nodes.some((node) => node.type === "ImportExpression" && string(node.source) === "vitest")) found.add("unread");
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
  "replaces-own-module":
    "Run the real module. If only the way to an outside service or the clock changes, keep the rest, in this form: " + KEEP_THE_ORIGINAL,
  "needs-runner-but-unlisted": "Without the Runner this test is skipped. Add it to " + FORK_LIST + ".",
};
const NAMED = {
  partial: "This test changes part of a module of ours. The reviewer decides: only the way to an outside service or the clock may change.",
  "unread-mock": "The check can't tell what this test mocks: a computed name, or vi handed on or taken apart. Look at it.",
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
  const mocked = mocks(file);
  const list = readers(file, SKIPS_WITHOUT_RUNNER).length ? runnerList(path) : "not needed";
  const reasons = [
    mocked.has("whole") && "replaces-own-module",
    list === "unlisted" && "needs-runner-but-unlisted",
    mocked.has("partial") && "partial",
    mocked.has("unread") && "unread-mock",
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

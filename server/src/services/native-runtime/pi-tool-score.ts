import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { gunzipSync } from "node:zlib";
import { parse } from "acorn";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";

/**
 * Fork: do the tools of this Pi pack raise their own memory-killer score? The pack doesn't say so itself, so the server
 * reads the program of the pack that starts Pi, its driver, as code. It never runs it. Three facts have to hold:
 *
 * 1. the start file for the tools' shells raises their score to 1000;
 * 2. the driver writes that file;
 * 3. the driver hands it to Pi as BASH_ENV.
 *
 * The code is parsed and the values are followed from BASH_ENV back to the raise, so names, arguments, comments, other
 * lines and the bundler's numbering don't matter. Whatever can't be followed counts as no.
 */
export type PiDriver = { path: string; sha256: string; packDigest: string };

const DRIVER_MAX_BYTES = 16 * 1024 * 1024;
const verdicts = new Map<string, Promise<boolean>>();

/**
 * Asked before each start in a sandbox. Only the first start on a pack reads its driver, and starts at the same time share
 * that. A reading that failed isn't kept, so the next start tries again. The log names every pack that isn't recognised.
 */
export function piToolsRaiseTheirScore(runner: CommandManagedRuntimeRunner, driver: PiDriver): Promise<boolean> {
  const { packDigest } = driver;
  let verdict = verdicts.get(packDigest);
  if (!verdict) {
    verdict = readDriver(runner, driver).then(driverRaisesToolScore);
    verdicts.set(packDigest, verdict);
    verdict.then(raises => {
      if (!raises) logger.warn({ packDigest }, "this Pi pack's tools don't visibly raise their own memory-killer score; its Runner keeps its scores");
    }, error => {
      verdicts.delete(packDigest);
      logger.warn({ packDigest, reason: error instanceof Error ? error.message.slice(0, 200) : undefined }, "could not read this Pi pack's driver; its Runner keeps its scores");
    });
  }
  return verdict.catch(() => false);
}

async function readDriver(runner: CommandManagedRuntimeRunner, driver: PiDriver): Promise<string> {
  const { stdout, timedOut } = await runner.execute({
    command: "sh",
    args: ["-c", `head -c ${DRIVER_MAX_BYTES} < "$1" | gzip -c | base64`, "paperclip-pi-driver", driver.path],
    bypassSession: true,
    timeoutMs: 5_000,
  });
  if (timedOut) throw new Error("reading it took too long");
  const bytes = gunzipSync(Buffer.from(stdout, "base64"), { maxOutputLength: DRIVER_MAX_BYTES });
  // An agent can write in its sandbox. Only the admitted pack's own bytes are parsed here, and all of them.
  if (`sha256:${createHash("sha256").update(bytes).digest("hex")}` !== driver.sha256) throw new Error("not the driver the pack names");
  return bytes.toString("utf8");
}

/** Stands in a text for whatever is only known when the driver runs. */
const UNKNOWN = "\0";

// Fact 1, in the shell's terms: one line writes 1000 to this shell's own score, and nothing keeps bash from that line.
// The shell has to write it itself: an outside program, the background, a pipe or a subshell would raise only themselves.
const RAISE = /^\s*(\{\s+)?((builtin|command)\s+)*(echo|printf)\s+(["']?)1000(\\n)?\5\s*>\s*(["']?)\/proc\/(self|\$\$|\$BASHPID)\/oom_score_adj\7(?=[\s;&|}]|$)/;
const isRaise = (line: string) => RAISE.test(line) && !/[&|]/.test(line.replace(/&&|\|\||>&|&>/g, "")) && line.split("oom_score_adj").length === 2;
const isCode = (line: string) => !/^\s*(#|$)/.test(line);

function startFileRaises(file: string): boolean {
  const lines = file.split("\n"), at = lines.findIndex(isRaise), before = lines.slice(0, at);
  if (at < 0 || lines.some(line => isCode(line) && line.includes("oom_score_adj") && !isRaise(line))) return false;
  if (!before.some(line => isCode(line) && line !== UNKNOWN)) return true;
  return isComplete(before) && !before.some((line, index) => isCode(line) && /^[^{]*\b(return|exit|exec)\b/.test(line) && isComplete(before.slice(0, index)));
}

/** Bash itself says whether these lines end what they begin, or leave an if, a function or a text open. It runs none of them. */
function isComplete(lines: string[]): boolean {
  const { stderr } = spawnSync("bash", ["-n"], { input: `${lines.join("\n").replaceAll(UNKNOWN, "x")}\n`, encoding: "utf8", timeout: 5_000, env: { PATH: process.env.PATH } });
  return stderr === "" && !lines.at(-1)?.endsWith("\\");
}

type Node = { type: string; start?: number; end?: number; [field: string]: any };
type Variable = { values: Node[]; reads: Node[] };

/** Keeps every answer. A question that leads back to itself gets the answer of `open`. */
function memo<Question, Answer>(work: (question: Question) => Answer, open: (question: Question) => Answer): (question: Question) => Answer {
  const known = new Map<Question, Answer>();
  return question => {
    if (!known.has(question)) {
      known.set(question, open(question));
      known.set(question, work(question));
    }
    return known.get(question)!;
  };
}

const isFunction = (node: Node | undefined) => /Function/.test(node?.type ?? "");
const isScope = (node: Node) => isFunction(node) || /^(Program|BlockStatement|StaticBlock|SwitchStatement|For.*|Class.*)$/.test(node.type);
const isIn = (node: Node, outer: Node) => node.start! >= outer.start! && node.end! <= outer.end!;

/** The program as a tree: its nodes by type, the parent of each, and what each name stands for where it stands. */
function readProgram(source: string) {
  let program: Node;
  try { program = parse(source, { ecmaVersion: "latest" }); } catch { program = parse(source, { ecmaVersion: "latest", sourceType: "module" }); }
  const types = new Map<string, Node[]>(), names = new Map<string, Node[]>(), parents = new Map<Node, Node>();
  const add = (map: Map<string, Node[]>, key: string, node: Node) => {
    const nodes = map.get(key);
    if (nodes) nodes.push(node); else map.set(key, [node]);
  };
  const visit = (node: Node, parent?: Node) => {
    if (parent) parents.set(node, parent);
    add(types, node.type, node);
    if (node.type === "Identifier") add(names, node.name, node);
    for (const child of Object.values(node)) {
      if (typeof child !== "object" || !child) continue;
      if (!Array.isArray(child)) { if (child.type) visit(child, node); } else for (const part of child) if (part) visit(part, node);
    }
  };
  visit(program);
  const parentOf = (node: Node) => parents.get(node);
  const above = (node: Node, test: (outer: Node) => boolean) => {
    let outer = parents.get(node);
    while (outer && !test(outer)) outer = parents.get(outer);
    return outer;
  };

  // One name's variables, by the scope that declares them: every value they get, and every place that reads them.
  const variablesOf = memo<string, Map<Node | undefined, Variable>>(name => {
    const variables = new Map<Node | undefined, Variable>(), uses: Array<[Node, Node | undefined]> = [];
    for (const node of names.get(name) ?? []) {
      let child = node, parent = parents.get(node)!, part = (whole: Node | undefined) => whole;
      if (!parent.computed && (parent.key === node || parent.property === node)) continue;
      // Out of a pattern such as { path: name = "x" }, to the whole that it takes apart.
      for (; /Pattern$|^RestElement$|^Property$/.test(parent.type) && parent.right !== child && parent.key !== child; child = parent, parent = parents.get(parent)!) {
        const { type, key, computed } = parent, outer = part;
        if (type !== "ObjectPattern" && type !== "AssignmentPattern") part = whole => outer(whole && type === "Property" ? { type: "MemberExpression", object: whole, property: key, computed } : node);
      }
      let scope: Node | undefined, value: Node | undefined;
      if (parent.type === "VariableDeclarator" && parent.id === child) {
        scope = above(parent, parents.get(parent)!.kind === "var" ? outer => outer === program || isFunction(outer) : isScope);
        value = parent.init ?? undefined;
      } else if (parent.params?.includes(child)) {
        scope = parent;
        value = { type: "Parameter", of: parent, index: parent.params.indexOf(child) };
      } else if (parent.id === child) {
        scope = above(parent, isScope);
        value = parent;
      } else if (parent.local === child) {
        scope = program;
        value = parent.imported ? { type: "MemberExpression", object: parent, property: parent.imported } : parent;
      } else {
        uses.push([node, parent.type === "AssignmentExpression" && parent.left === child ? part(parent.right) : undefined]);
        continue;
      }
      if (!variables.has(scope)) variables.set(scope, { values: [], reads: [] });
      if (value) variables.get(scope)!.values.push(part(value)!);
    }
    for (const [node, value] of uses) {
      const variable = variables.get(above(node, outer => variables.has(outer)));
      if (value) variable?.values.push(value); else variable?.reads.push(node);
    }
    return variables;
  }, () => new Map());
  const variableOf = (name: Node, from = name) => variablesOf(name.name).get(above(from, outer => variablesOf(name.name).has(outer)));
  return { all: (type: string) => types.get(type) ?? [], parentOf, above, variableOf };
}

export function driverRaisesToolScore(source: string): boolean {
  if (!source.includes("/oom_score_adj") || !source.includes("BASH_ENV")) return false;
  try { return handsOverRaisingStartFile(source); } catch { return false; }
}

function handsOverRaisingStartFile(source: string): boolean {
  const { all, parentOf, above, variableOf } = readProgram(source);
  const calls = all("CallExpression");

  // What an expression stands for: the one value it can have, or itself.
  const nameOf = (node: Node): string => {
    const key = node.property ?? node.key;
    return node.computed ? text(key) : key.name ?? String(key.value);
  };
  const returned = memo((node: Node): Node[] => node.expression ? [node.body]
    : all("ReturnStatement").filter(end => end.argument && isIn(end, node) && above(end, isFunction) === node).map(end => end.argument), () => []);
  const readsOf = (node: Node) => {
    if (node.type === "FunctionDeclaration") return variableOf(node.id, node)?.reads;
    const { id } = parentOf(node)!;
    return id?.type === "Identifier" ? variableOf(id)?.reads : undefined;
  };
  // Every call of a function, or none when it is also handed on as a value.
  const callsOf = (node: Node): Node[] => {
    const callers = readsOf(node)?.map(read => parentOf(read)!.callee === read ? parentOf(read)! : undefined) ?? [];
    return callers.every(call => call) ? callers as Node[] : [];
  };
  const valuesOf = (node: Node): Node[] => {
    switch (node.type) {
      case "SequenceExpression": return node.expressions.slice(-1);
      case "AwaitExpression": return [node.argument];
      case "Identifier": return variableOf(node)?.values ?? [];
      case "Parameter": return callsOf(node.of).map(call => call.arguments[node.index] ?? node);
      case "CallExpression": return isFunction(follow(node.callee)) ? returned(follow(node.callee)) : [];
      case "MemberExpression": return (follow(node.object).properties ?? []).filter((part: Node) => part.key && nameOf(part) === nameOf(node)).map((part: Node) => part.value);
      default: return [];
    }
  };
  const follow: (node: Node) => Node = memo(node => {
    const values = valuesOf(node);
    return values.length === 1 && values[0] !== node ? follow(values[0]!) : node;
  }, node => node);
  const isNothing = (node: Node) => node.type === "UnaryExpression" || node.name === "undefined" || node.type === "Literal" && !node.value;
  // Everything it can be, without nothing at all: a driver writes no file then, and hands none over.
  const outcomes: (node: Node) => Node[] = memo(question => {
    const node = follow(question);
    if (isNothing(node)) return [];
    const values = node.type === "ConditionalExpression" ? [node.consequent, node.alternate]
      : node.type === "LogicalExpression" ? node.operator === "&&" ? [node.right] : [node.left, node.right] : valuesOf(node);
    return values.length ? values.flatMap(value => value === node ? [node] : outcomes(value)) : [node];
  }, node => [node]);
  // filter(Boolean), or a function that asks for nothing but whether there is a line.
  const dropsNothing = (test: Node) => {
    const [answer, more] = isFunction(test) ? returned(test) : [];
    return test.name === "Boolean" || answer !== undefined && !more && isAbout(answer, [place(test.params[0])]);
  };
  const listOf = (question: Node): string[] | undefined => {
    const node = follow(question);
    if (node.type === "ArrayExpression") return node.elements.flatMap((part: Node | null) => part?.type === "SpreadElement" ? listOf(part.argument) ?? UNKNOWN : part ? text(part) : "");
    if (node.callee?.type === "MemberExpression" && nameOf(node.callee) === "filter" && dropsNothing(node.arguments[0])) return listOf(node.callee.object);
  };
  const text: (node: Node) => string = memo(question => {
    const node = follow(question);
    if (node.type === "Literal") return String(node.value);
    if (node.type === "TemplateLiteral") return node.quasis.map((part: Node, index: number) => part.value.cooked + (node.expressions[index] ? text(node.expressions[index]) : "")).join("");
    if (node.type === "BinaryExpression" && node.operator === "+") return text(node.left) + text(node.right);
    if (node.type !== "CallExpression") return UNKNOWN;
    const values = valuesOf(node).filter(value => !isNothing(value));
    if (values.length === 1) return text(values[0]!);
    const lines = node.callee.type === "MemberExpression" && nameOf(node.callee) === "join" ? listOf(node.callee.object) : undefined;
    return lines?.join(node.arguments[0] ? text(node.arguments[0]) : ",") ?? UNKNOWN;
  }, () => UNKNOWN);
  // Two expressions name the same file when they are the same variable, or the same words.
  const place = (question: Node): unknown => {
    const node = follow(question);
    return node.type === "Identifier" && variableOf(node) || (node.end ? source.slice(node.start, node.end) : node);
  };

  // Fact 2: the file and a text that raises go to writeFile, or to a function of the driver's own that uses it.
  const isStartFile = (node: Node) => outcomes(node).length > 0 && outcomes(node).every(file => startFileRaises(text(file)));
  const isWriter: (callee: Node) => boolean = memo(callee => isFunction(callee)
    ? calls.some(call => isIn(call, callee) && isWriter(follow(call.callee)))
    : /^writeFile(Sync)?$/.test(callee.name ?? callee.property?.name), () => false);
  const writesTo = (file: Node) => {
    const isFile = (part: Node) => place(part) === place(file);
    const writes = calls.flatMap(call => {
      const given: Node[] = call.arguments.flatMap((part: Node) => part.type === "ObjectExpression" ? part.properties.flatMap((inner: Node) => inner.value ?? []) : part);
      if (given.length < 2 || !given.some(isFile)) return [];
      const callee = follow(call.callee);
      if (!isWriter(callee) || !isFunction(callee) && !isFile(given[0]!)) return [];
      return [{ call, callee, texts: given.filter(part => !isFile(part) && isStartFile(part)) }];
    });
    // A function of its own that gets the file for something else is no writer of it.
    return writes.filter(({ callee, texts }) => texts.length || !isFunction(callee) || writes.some(other => other.callee === callee && other.texts.length));
  };

  // Code counts when something calls it. The writing and the handing over may hang on what holds for both, and on
  // whether there is a file, but on no switch of their own.
  const isLive: (node: Node) => boolean = memo(node => {
    const inside = above(node, isFunction);
    return !inside || (readsOf(inside)?.some(read => !isIn(read, inside) && isLive(read)) ?? isLive(inside));
  }, () => false);
  const wayOut = (node: Node) => {
    const way: Node[] = [];
    for (let at: Node | undefined = node; at && !way.includes(at); at = isFunction(at) && callsOf(at).length === 1 ? callsOf(at)[0] : parentOf(at)) way.push(at);
    return way;
  };
  const pieces = (node: Node): Node[] => node.type === "TemplateLiteral" ? node.expressions.flatMap(pieces) : node.type === "BinaryExpression" ? [node.left, node.right].flatMap(pieces) : [node];
  const isAbout = (test: Node, places: unknown[]): boolean => test.type === "Literal" || test.name === "undefined" || places.includes(place(test)) ||
    [test.argument ?? test.object ?? [test.left, test.right]].flat().every(part => part && isAbout(part, places));
  const hangsOnlyOn = (places: unknown[], way: Node[]) => way.slice(1).every((parent, index) => {
    const test = parent.type === "LogicalExpression" ? parent.left : parent.test;
    return !/^(SwitchCase|CatchClause)$/.test(parent.type) && (!test || test === way[index] || isAbout(test, places));
  });

  // Fact 3: BASH_ENV is set to that file, in an object that something reads.
  const isBashEnv = (node: Node) => nameOf(node) === "BASH_ENV";
  const isRead = (node: Node) => {
    const holder = above(node, outer => !/^(Property|ObjectExpression|SpreadElement|ConditionalExpression|LogicalExpression|AwaitExpression)$/.test(outer.type))!;
    return holder.type !== "VariableDeclarator" || holder.id.type !== "Identifier" || variableOf(holder.id)!.reads.length > 0;
  };
  const isTakenBack = all("UnaryExpression").some(({ operator, argument }) => operator === "delete" && argument.type === "MemberExpression" && isBashEnv(argument))
    || all("Literal").some(node => node.value === "BASH_ENV" && /^((Array|Call|Binary)Expression|SwitchCase)$/.test(parentOf(node)!.type));
  const handedOver = [
    ...all("Property").filter(node => parentOf(node)!.type === "ObjectExpression" && isBashEnv(node)).map(node => ({ node, value: node.value as Node })),
    ...all("AssignmentExpression").filter(({ left }) => left.type === "MemberExpression" && isBashEnv(left)).map(node => ({ node, value: node.right as Node })),
  ].filter(({ node }) => isLive(node) && isRead(node));
  return !isTakenBack && handedOver.length > 0 && handedOver.every(({ node, value }) => outcomes(value).length > 0 && outcomes(value).every(file => {
    const writes = writesTo(file);
    return writes.every(({ texts }) => texts.length > 0) && writes.some(({ call, texts }) => {
      const ways = [wayOut(call), wayOut(node)] as const, shared = ways[0].find(outer => ways[1].includes(outer))!;
      const places = [file, ...texts.flatMap(pieces)].map(place);
      return isLive(call) && ways.every(way => hangsOnlyOn(places, way.slice(0, way.indexOf(shared) + 1)));
    });
  }));
}

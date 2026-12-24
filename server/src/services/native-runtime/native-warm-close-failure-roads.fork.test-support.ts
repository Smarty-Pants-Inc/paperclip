import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseSync } from "oxc-parser";

/**
 * Walks the source from where the close of a warm session begins, through every function it calls or hands on, and reads the
 * message of every error made on the way. No list of errors is kept by hand: a new one is found when it is written.
 */
type Node = { type: string; start: number; end: number; [key: string]: any };
type Source = { file: string; text: string; functions: Map<string, Node[]>; imports: Map<string, { from: string; name: string }>; texts: Map<string, string>;
  passedOn: { from: string; all: boolean; names: [string, string][] }[]; line: (at: number) => number };
export type RoadError = { at: string; message: string };

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
const NATIVE = "server/src/services/native-runtime";
/** The Runner's own close, and what the server hands it: save, state read, stop and release, and the credentials' own closes. */
const STARTS = [
  ["packages/paperclip-runner/src/live/runnerd-codex-transport.ts", "this.close"],
  [`${NATIVE}/native-session-executor.ts`, "createRunCheckpointRemoteRunner"],
  [`${NATIVE}/native-session-executor.ts`, "readRemoteRunnerState"],
  [`${NATIVE}/plugin-runner-task.ts`, "registration"],
  [`${NATIVE}/plugin-runner-task.ts`, "readRunnerState"],
  [`${NATIVE}/plugin-runner-task.ts`, "stopAndConfirm"],
  [`${NATIVE}/antigravity-runner-credentials.ts`, "retire"],
  [`${NATIVE}/antigravity-runner-credentials.ts`, "retryRetirement"],
] as const;
/** Our own modules on that road. An error from beyond them (settings, plugins, the database) is unforeseen here. */
const ON_THE_ROAD = /^(packages\/paperclip-runner\/src|server\/src\/(services\/native-runtime|storage)|server\/src\/services\/heartbeat-run-events\.ts)/;
/** The event pump keeps its errors to itself: they end the turn, and never leave the close. */
const KEEPS_ITS_ERRORS = new Set(["this.pumpEvents", "this.pumpEventsSafely", "this.deliverCommittedEvents"]);
const MAKES_HTTP_ERROR = new Set(["badRequest", "conflict", "forbidden", "notFound", "unprocessable"]);

const children = (node: Node) => Object.values(node).flat().filter((value): value is Node => !!value && typeof value.type === "string");
const isFunction = (node: Node | null | undefined) => !!node && /^(FunctionDeclaration|FunctionExpression|ArrowFunctionExpression)$/.test(node.type);
const sources = new Map<string, Source>();
/** What a class hands on as its message. */
function superMessage(node: Node): Node | undefined {
  if (node.type === "CallExpression" && node.callee.type === "Super") return node.arguments[0];
  for (const child of children(node)) {
    const found = superMessage(child);
    if (found) return found;
  }
}

function read(file: string): Source {
  const known = sources.get(file);
  if (known) return known;
  const text = readFileSync(resolve(ROOT, file), "utf8");
  const source: Source = { file, text, functions: new Map(), imports: new Map(), texts: new Map(), passedOn: [], line: at => text.slice(0, at).split("\n").length };
  const add = (name: string, node: Node) => { source.functions.set(name, [...source.functions.get(name) ?? [], node]); };
  const visit = (node: Node) => {
    if (node.type === "ImportDeclaration") for (const item of node.specifiers) {
      source.imports.set(item.local.name, { from: node.source.value, name: item.imported?.name ?? "default" });
    }
    if (/^Export(Named|All)Declaration$/.test(node.type) && node.source) source.passedOn.push({ from: node.source.value,
      all: node.type === "ExportAllDeclaration", names: (node.specifiers ?? []).map((item: Node) => [item.exported.name, item.local.name]) });
    if (node.type === "FunctionDeclaration" && node.id) add(node.id.name, node);
    if (node.type === "VariableDeclarator" && node.id.name && node.init) {
      if (typeof node.init.value === "string") source.texts.set(node.id.name, node.init.value);
      for (const made of [node.init, node.init.consequent, node.init.alternate, ...node.init.arguments ?? []]) if (isFunction(made)) add(node.id.name, made);
    }
    if (node.type === "MethodDefinition" || (node.type === "PropertyDefinition" && isFunction(node.value))) add(`this.${node.key.name}`, node.value);
    if (node.type === "ClassDeclaration" && node.id) {
      const made = node.body.body.find((member: Node) => member.kind === "constructor");
      if (made) add(node.id.name, made.value);
    }
    children(node).forEach(visit);
  };
  visit(parseSync(file, text).program as unknown as Node);
  sources.set(file, source);
  return source;
}

function fileOf(from: string, specifier: string): string | null {
  if (!specifier.startsWith(".")) return null;
  const path = resolve(ROOT, dirname(from), specifier).replace(/\.js$/, ".ts");
  return existsSync(path) && statSync(path).isFile() ? relative(ROOT, path) : null;
}

function exported(file: string | null, name: string, depth = 0): { file: string; name: string } | null {
  if (!file || depth > 5) return null;
  const source = read(file);
  if (source.functions.has(name)) return { file, name };
  for (const passed of source.passedOn) {
    const inner = passed.all ? name : passed.names.find(([outside]) => outside === name)?.[1];
    const found = inner ? exported(fileOf(file, passed.from), inner, depth + 1) : null;
    if (found) return found;
  }
  return null;
}

/** Every error made on the roads to a failed close; `unread` are the places whose message the source does not show. */
export function errorsOnTheRoadsToAFailedClose(): { errors: RoadError[]; unread: string[] } {
  const queue: { file: string; name: string }[] = STARTS.map(([file, name]) => ({ file, name }));
  const walked = new Map<string, { source: Source; name: string; nodes: Node[] }>();
  const givenArguments = new Map<string, Node[][]>();
  const target = (source: Source, node: Node): { file: string; name: string } | null => {
    if (node.type === "Identifier") {
      if (source.functions.has(node.name)) return { file: source.file, name: node.name };
      const imported = source.imports.get(node.name);
      return imported ? exported(fileOf(source.file, imported.from), imported.name) : null;
    }
    const own = node.type === "MemberExpression" && node.object.type === "ThisExpression" ? `this.${node.property.name}` : "";
    return source.functions.has(own) ? { file: source.file, name: own } : null;
  };
  for (let next = queue.shift(); next; next = queue.shift()) {
    const key = `${next.file}#${next.name}`;
    if (walked.has(key) || !ON_THE_ROAD.test(next.file) || KEEPS_ITS_ERRORS.has(next.name)) continue;
    const source = read(next.file);
    const nodes = source.functions.get(next.name);
    if (!nodes) throw new Error(`The close's road begins elsewhere now: ${key} is gone`);
    walked.set(key, { source, name: next.name, nodes });
    const visit = (node: Node) => {
      const called = /^(Call|New)Expression$/.test(node.type);
      for (const [index, handed] of (called ? [node.callee, ...node.arguments] : node.type === "Property" ? [node.value] : []).entries()) {
        const to = target(source, handed);
        if (!to) continue;
        queue.push(to);
        if (called && index === 0) givenArguments.set(`${to.file}#${to.name}`, [...givenArguments.get(`${to.file}#${to.name}`) ?? [], node.arguments]);
      }
      children(node).forEach(visit);
    };
    nodes.forEach(visit);
  }
  const errors = new Map<string, RoadError>();
  const unread = new Set<string>();
  for (const [key, { source, name, nodes }] of walked) for (const fn of nodes) {
    /** What a message can be, as far as the source shows it. A value filled in at run time stands as `…`. */
    const messages = (node: Node | undefined, parameters: Node[], depth = 0): string[] | null => {
      if (!node) return [];
      if (node.type === "Literal") return typeof node.value === "string" ? [node.value] : null;
      if (node.type === "ConditionalExpression") {
        const both = [messages(node.consequent, parameters, depth), messages(node.alternate, parameters, depth)];
        return both.every(Boolean) ? both.flat() as string[] : null;
      }
      if (node.type === "BinaryExpression" && node.operator === "+") return messages(node.left, parameters, depth)?.map(text => `${text}…`) ?? null;
      if (node.type === "TemplateLiteral") {
        return node.quasis.reduce((texts: string[], part: Node, index: number) => {
          const filled = index < node.expressions.length ? messages(node.expressions[index], parameters, depth + 1) ?? ["…"] : [""];
          return texts.flatMap(text => filled.map(value => text + part.value.cooked + value));
        }, [""]);
      }
      if (node.type === "Identifier" && source.texts.has(node.name)) return [source.texts.get(node.name)!];
      const place = node.type === "Identifier" ? parameters.findIndex(parameter => (parameter.pattern ?? parameter.left ?? parameter).name === node.name) : -1;
      if (place < 0 || depth > 2) return null;
      const given = (givenArguments.get(key) ?? []).map(list => messages(list[place], [], depth + 1));
      return given.length && given.some(Boolean) ? given.flatMap(texts => texts ?? []) : null;
    };
    const visit = (node: Node, parameters: Node[]) => {
      const inner = isFunction(node) && node !== fn ? [...node.params, ...parameters] : parameters;
      const callee = node.callee?.name ?? "";
      const made = node.type === "NewExpression" && /Error$/.test(callee) ? node.arguments[callee === "AggregateError" ? 1 : 0]
        : node.type === "CallExpression" && (MAKES_HTTP_ERROR.has(callee) || node.callee.type === "Super") ? node.arguments[0] : null;
      if (made) {
        const at = `${source.file}#${name}`;
        // A class of ours that takes no message says it in its own constructor, which is on the road too.
        const ownClass = node.type === "NewExpression" ? target(source, node.callee) : null;
        const saysIt = ownClass && read(ownClass.file).functions.get(ownClass.name)!.some(constructor => superMessage(constructor)?.type !== "Identifier"
          || read(ownClass.file).texts.has(superMessage(constructor)!.name));
        if (saysIt) return children(node).forEach(child => visit(child, inner));
        const texts = messages(made, inner);
        if (texts) for (const message of texts) errors.set(`${at} ${message}`, { at: `${at}:${source.line(node.start)}`, message });
        else unread.add(`${at}: ${source.text.slice(made.start, made.end)}`);
      }
      children(node).forEach(child => visit(child, inner));
    };
    visit(fn, fn.params?.items ?? fn.params ?? []);
  }
  return { errors: [...errors.values()], unread: [...unread].sort() };
}

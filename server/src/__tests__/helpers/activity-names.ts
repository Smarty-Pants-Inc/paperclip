import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

/** The parts of a syntax tree that are read here. */
type Node = { type: string; start: number; end: number; name?: string; value?: any; [key: string]: any };
type Source = { file: string; text: string; program: Node };

/** What an entry can stand on that a waiting card or approval depends on. */
const SUBJECTS = new Set(["issue", "approval", "decision", "attention_source", "decision_queue", "agent", "heartbeat_run", "project"]);
const FAMILY = /^(issue|approval|attention|inbox|decision|decision_queue_item|decision_retention|decision_triage|heartbeat|agent|project)\./;
/** A verb that ends or holds back work. Such an entry is asked about wherever it stands: it can act on a run that it does not name. */
const ENDS_WORK = /stop|cancel|paus|interrupt|terminat|abort|kill/;
/** A key or a value that holds an id of one of these, or details that are put together elsewhere. */
const NAMES_ONE = /(?:issue|task|agent|run|project|approval|interaction|scope|subject|target|source|resource|entity|parent|root|item)\w*\.?Ids?\b|itemKey|\.\.\./i;

/**
 * Every action that the server's source gives to an entry of the activity log, where the entry can name a task, an agent, a run, a
 * project or an approval, as its subject or in its details. An action is read where it is written: as a string or a template, in a
 * condition, from a constant, from what a function returns, and, when a helper writes the entry, from the calls of that helper.
 * An entry that gets its subject or its details from elsewhere can name one. Of the others only two kinds are found: the families
 * above, and a verb that ends work. An entry that acts on a task or a run in any other way and names neither is not asked about.
 * `unread` are the places where none of this gives a name, one line for each place.
 */
export async function activityNames(root: string): Promise<{ names: Set<string>; unread: string[] }> {
  const { parseSync, Visitor } = await import("oxc-parser");
  const sources: Source[] = readdirSync(root, { recursive: true, encoding: "utf8" })
    .filter(file => file.endsWith(".ts") && !file.endsWith(".test.ts") && !file.includes("__tests__"))
    .map(file => ({ file, text: readFileSync(path.join(root, file), "utf8") }))
    .map(source => ({ ...source, program: parseSync(source.file, source.text).program as unknown as Node }));
  const textOf = (source: Source, node: Node) => source.text.slice(node.start, node.end);
  const lastName = (source: Source, callee: Node) => textOf(source, callee).split(".").pop()!;

  /** Visits a file with the names of the functions around each node, the innermost last. */
  const walk = (source: Source, visit: Partial<Record<"VariableDeclarator" | "ObjectExpression" | "CallExpression" | "ReturnStatement", (node: Node, around: string[]) => void>>) => {
    const around: string[] = [];
    const into = (name: string | null | undefined) => { around.push(name ?? ""); };
    const out = () => { around.pop(); };
    const holdsFunction = (node: Node | null | undefined) => /Function/.test(node?.type ?? "");
    const at = (kind: keyof typeof visit) => (node: unknown) => visit[kind]?.(node as Node, around.filter(Boolean));
    new Visitor({
      FunctionDeclaration: node => into(node.id?.name), "FunctionDeclaration:exit": out,
      MethodDefinition: node => into((node.key as Node).name), "MethodDefinition:exit": out,
      Property: node => into(holdsFunction(node.value as Node) ? (node.key as Node).name : null), "Property:exit": out,
      VariableDeclarator: node => { into(holdsFunction(node.init as Node) ? (node.id as Node).name : null); at("VariableDeclarator")(node); }, "VariableDeclarator:exit": out,
      ObjectExpression: at("ObjectExpression"), CallExpression: at("CallExpression"), ReturnStatement: at("ReturnStatement"),
    }).visit(source.program as never);
  };

  const constants = new Map<string, string[]>();
  const calls = new Map<string, Array<{ source: Source; node: Node; around: string[] }>>();
  const returned = new Map<string, Array<{ source: Source; node: Node }>>();
  const put = <T>(map: Map<string, T[]>, key: string, value: T) => {
    const held = map.get(key);
    if (held) held.push(value); else map.set(key, [value]);
  };
  for (const source of sources) {
    walk(source, {
      VariableDeclarator(node) {
        const held = node.init?.type === "TSAsExpression" ? node.init.expression : node.init;
        if (held?.type === "Literal" && typeof held.value === "string" && node.id.name) put(constants, node.id.name, held.value);
      },
      CallExpression(node, around) { put(calls, lastName(source, node.callee), { source, node, around }); },
      ReturnStatement(node, around) { if (node.argument && around.length > 0) put(returned, around.at(-1)!, { source, node: node.argument }); },
    });
  }

  const field = (node: Node, key: string): Node | undefined => node.properties
    .find((entry: Node) => entry.type === "Property" && (entry.key.name === key || entry.key.value === key))?.value;
  const isConstant = (node: Node) => node.type === "Identifier" && /^[A-Z][A-Z0-9_]+$/.test(node.name!) && constants.has(node.name!);
  const read = (source: Source, node: Node, around: string[], seen: Set<string>): string[] => {
    switch (node.type) {
      case "Literal": return typeof node.value === "string" ? [node.value] : [];
      case "TemplateLiteral": return [source.text.slice(node.start + 1, node.end - 1)];
      case "ConditionalExpression": return [node.consequent, node.alternate].flatMap(part => read(source, part, around, seen));
      case "LogicalExpression": return [node.left, node.right].flatMap(part => read(source, part, around, seen));
      case "TSAsExpression": return read(source, node.expression, around, seen);
      case "CallExpression": {
        const name = lastName(source, node.callee);
        return seen.has(name) ? [] : (returned.get(name) ?? []).flatMap(value => read(value.source, value.node, [name], new Set([...seen, name])));
      }
    }
    if (isConstant(node)) return constants.get(node.name!)!;
    // Handed in to the function around it: read what that one is called with.
    const helper = around.at(-1);
    if (!helper || seen.has(helper)) return [];
    return (calls.get(helper) ?? []).flatMap(call => call.node.arguments.flatMap((argument: Node) => {
      // An argument that is a whole entry itself is judged where it stands.
      if (argument.type === "ObjectExpression" && field(argument, "entityType")) return [];
      const given = argument.type === "ObjectExpression" ? field(argument, "action") : argument;
      if (!given || (given === argument && !["Literal", "TemplateLiteral", "ConditionalExpression"].includes(given.type) && !isConstant(given) && given.name !== "action")) return [];
      return read(call.source, given, call.around, new Set([...seen, helper]));
    })).filter(name => /^[a-z]\w*\.[^\s/]+$/.test(name));
  };

  const names = new Set<string>(), unread: string[] = [];
  for (const source of sources) {
    walk(source, {
      ObjectExpression(node, around) {
        const action = field(node, "action"), subject = field(node, "entityType"), details = field(node, "details");
        if (!action) return;
        // Its subject comes from elsewhere: `{ ...entry, action: "…", details }`. Without an id or details it is no entry of the log.
        const spread = !subject && (details || field(node, "entityId")) && node.properties.some((entry: Node) => entry.type === "SpreadElement");
        const canName = spread || (subject && (subject.type !== "Literal" || SUBJECTS.has(subject.value)
          || (details && (details.type !== "ObjectExpression" || NAMES_ONE.test(textOf(source, details))))));
        const found = canName ? read(source, action, around, new Set())
          : read(source, action, [], new Set()).filter(name => FAMILY.test(name) || (subject && ENDS_WORK.test(name)));
        if (canName && found.length === 0) unread.push(`${source.file}: ${textOf(source, action)}`);
        for (const name of found) names.add(name);
      },
    });
  }
  return { names, unread };
}

import * as schemas from "./generated/schema-bundle.js";

/**
 * For each property name in the PRP protocol schemas, the strings its `enum` or `const` allows: the
 * protocol's fixed vocabulary at its typed fields (states, scopes, owner classes, schema ids). A
 * redactor that masks private text keeps such a value where the schema declares it, so a protocol
 * value cannot be rewritten before it is validated, while the same word elsewhere is ordinary text.
 * Local `$ref`s (`#/$defs/...`, `#/definitions/...`) are resolved, and `items`, `anyOf`, `oneOf` and
 * `allOf` keep the property name they sit under.
 */
export const protocolEnumValuesByProperty: ReadonlyMap<string, ReadonlySet<string>> =
  collectEnumValuesByProperty(Object.values(schemas));

function collectEnumValuesByProperty(roots: readonly unknown[]): ReadonlyMap<string, ReadonlySet<string>> {
  const byProperty = new Map<string, Set<string>>();
  for (const root of roots) {
    if (!root || typeof root !== "object") continue;
    const visited = new Map<object, Set<string>>();
    const resolve = (ref: string): unknown => {
      if (!ref.startsWith("#/")) return undefined;
      let node: unknown = root;
      for (const part of ref.slice(2).split("/")) {
        node = node && typeof node === "object" ? (node as Record<string, unknown>)[part.replace(/~1/g, "/").replace(/~0/g, "~")] : undefined;
      }
      return node;
    };
    const walk = (node: unknown, property: string | null) => {
      if (!node || typeof node !== "object") return;
      const seen = visited.get(node) ?? new Set<string>();
      const mark = property ?? "";
      if (seen.has(mark)) return;
      seen.add(mark);
      visited.set(node, seen);
      if (Array.isArray(node)) { for (const entry of node) walk(entry, property); return; }
      const record = node as Record<string, unknown>;
      if (property) {
        const strings = [...(Array.isArray(record.enum) ? record.enum : []), record.const].filter((value): value is string => typeof value === "string");
        if (strings.length) {
          const set = byProperty.get(property) ?? new Set<string>();
          for (const value of strings) set.add(value);
          byProperty.set(property, set);
        }
      }
      if (typeof record.$ref === "string") walk(resolve(record.$ref), property);
      for (const [key, child] of Object.entries(record)) {
        if ((key === "properties" || key === "patternProperties") && child && typeof child === "object") {
          for (const [name, schema] of Object.entries(child as Record<string, unknown>)) walk(schema, key === "properties" ? name : property);
        } else if (key === "$defs" || key === "definitions") {
          // Reached through $ref under the referring property; walked bare for nested property names.
          for (const schema of Object.values((child ?? {}) as Record<string, unknown>)) walk(schema, null);
        } else if (key !== "enum" && key !== "const" && key !== "$ref") {
          walk(child, property);
        }
      }
    };
    walk(root, null);
  }
  return byProperty;
}

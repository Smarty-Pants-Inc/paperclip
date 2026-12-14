import * as schemas from "./generated/schema-bundle.js";

/**
 * Every string that an `enum` or `const` in a PRP protocol schema allows: the protocol's fixed
 * vocabulary (states, scopes, kinds, schema ids). A redactor that masks private text never masks
 * one of these, so a protocol value cannot be rewritten before it is validated.
 */
export const protocolEnumValues: ReadonlySet<string> = collectEnumValues(Object.values(schemas));

function collectEnumValues(roots: readonly unknown[]): ReadonlySet<string> {
  const values = new Set<string>();
  const seen = new Set<object>();
  const walk = (node: unknown) => {
    if (!node || typeof node !== "object" || seen.has(node)) return;
    seen.add(node);
    const record = node as Record<string, unknown>;
    if (Array.isArray(record.enum)) for (const value of record.enum) if (typeof value === "string") values.add(value);
    if (typeof record.const === "string") values.add(record.const);
    for (const child of Object.values(record)) walk(child);
  };
  for (const root of roots) walk(root);
  return values;
}

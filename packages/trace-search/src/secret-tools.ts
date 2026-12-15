import { createHash } from "node:crypto";
import type { Passage } from "./passage.js";

/**
 * Never-OK defense in depth: a passage about a secret-store tool (an item, a secret, or even a list of vault or item
 * names) is never indexed. The tools are READ from the product's own catalog, never listed here:
 * - the tool names of the product's 1Password provider (ONEPASSWORD_TOOLS in
 *   server/src/services/connectors/onepassword/catalog.ts, the actions the product offers agents);
 * - the app's slug and name (packages/shared/src/app-definitions/1password.json);
 * - the secret-reference schemes those tools accept (the "^scheme://" patterns in their input schemas, op:// today).
 * A passage is refused when its tool names a catalog tool or the app, when its text (any role) names a catalog tool or
 * holds a secret reference, or when its "secret_tool" field is anything but false (the input marks every passage false).
 * Loading fails closed: a catalog that cannot be read, or that yields no tool names, throws.
 * Not covered by name: a secret-store tool the product's catalog does not list (another vendor's server, a CLI). The
 * values such tools hand a run are registered for the run's redaction by the product and refused separately.
 */
export type SecretToolCatalog = {
  toolNames: readonly string[];
  appTerms: readonly string[];
  referencePrefixes: readonly string[];
  /** sha256 of the terms (tool names, app terms, reference prefixes; each sorted, joined by newlines), for reports. */
  sha256: string;
};

const CATALOG_MODULE = "../../../server/src/services/connectors/onepassword/catalog.ts";
const APP_DEFINITION = "../../shared/src/app-definitions/1password.json";

/** Build a catalog from the product's tool list and app definition (exported for tests of the rules). */
export function secretToolCatalogFrom(tools: unknown, app: unknown): SecretToolCatalog {
  if (!Array.isArray(tools)) throw new Error("trace_search_secret_tool_catalog_invalid");
  const toolNames = [...new Set(tools.map(tool => (tool as { name?: unknown })?.name)
    .filter((name): name is string => typeof name === "string" && name.length >= 3).map(name => name.toLowerCase()))].sort();
  if (!toolNames.length) throw new Error("trace_search_secret_tool_catalog_invalid");
  const record = app && typeof app === "object" ? app as { slug?: unknown; name?: unknown } : {};
  const appTerms = [...new Set([record.slug, record.name].filter((term): term is string => typeof term === "string" && term.length >= 3)
    .map(term => term.toLowerCase()))].sort();
  if (!appTerms.length) throw new Error("trace_search_secret_tool_catalog_invalid");
  const prefixes = new Set<string>();
  const walk = (value: unknown) => {
    if (Array.isArray(value)) { value.forEach(walk); return; }
    if (!value || typeof value !== "object") return;
    for (const [key, inner] of Object.entries(value)) {
      if (key === "pattern" && typeof inner === "string") {
        const scheme = /^\^([a-z][a-z0-9+.-]*):(?:\\?\/){2}/i.exec(inner)?.[1];
        if (scheme) prefixes.add(`${scheme.toLowerCase()}://`);
      } else walk(inner);
    }
  };
  walk(tools.map(tool => (tool as { inputSchema?: unknown })?.inputSchema));
  const referencePrefixes = [...prefixes].sort();
  const sha256 = createHash("sha256").update([...toolNames, ...appTerms, ...referencePrefixes].join("\n")).digest("hex");
  return { toolNames, appTerms, referencePrefixes, sha256 };
}

let loaded: Promise<SecretToolCatalog> | undefined;
/** The product's catalog, read once from the product's own sources in this tree (fails closed). */
export function loadProductSecretToolCatalog(): Promise<SecretToolCatalog> {
  loaded ??= (async () => {
    try {
      const catalog = await import(new URL(CATALOG_MODULE, import.meta.url).href) as { ONEPASSWORD_TOOLS?: unknown };
      const app = await import(new URL(APP_DEFINITION, import.meta.url).href, { with: { type: "json" } }) as { default?: unknown };
      return secretToolCatalogFrom(catalog.ONEPASSWORD_TOOLS, app.default);
    } catch {
      throw new Error("trace_search_secret_tool_catalog_unavailable");
    }
  })();
  loaded.catch(() => { loaded = undefined; });
  return loaded;
}

/** Names of the secret-tool rules the passage trips (never a value). */
export function secretToolMatches(passage: Pick<Passage, "tool" | "text" | "secret_tool">, catalog: SecretToolCatalog): string[] {
  const names: string[] = [];
  const tool = typeof passage.tool === "string" ? passage.tool.toLowerCase() : "";
  const text = typeof passage.text === "string" ? passage.text.toLowerCase() : "";
  if (passage.secret_tool !== false) names.push("secret_tool_field");
  if (tool && [...catalog.toolNames, ...catalog.appTerms].some(term => tool.includes(term))) names.push("secret_tool_name");
  if (catalog.toolNames.some(term => text.includes(term))) names.push("secret_tool_in_text");
  if (catalog.referencePrefixes.some(prefix => text.includes(prefix))) names.push("secret_reference_in_text");
  return names;
}

import { createHash } from "node:crypto";
import { z } from "zod";
import { badRequest } from "../../../errors.js";
import { descriptorHash, stableHash } from "../../tool-catalog-hash.js";

export const ONEPASSWORD_METHOD = "service-account";
export const ONEPASSWORD_URL = "https://my.1password.com/";
export function isOnePasswordConnection(connection: { transport: string; config?: Record<string, unknown> }) {
  return connection.transport === "rest_api" && connection.config?.sourceTemplateKey === "1password"
    && connection.config.connectionMethodKey === ONEPASSWORD_METHOD && connection.config.url === ONEPASSWORD_URL;
}

const id = z.string().regex(/^[a-z0-9]{26}$/i);
const text = z.string().max(32_768);
const field = z.object({
  id: z.string().min(1).max(128), title: z.string().max(256), value: text,
  fieldType: z.enum(["Text", "Concealed", "Totp", "Url", "Email"]),
}).strict();
const itemChanges = {
  title: z.string().min(1).max(1024).optional(), notes: text.optional(),
  fields: z.array(field).max(100).optional(), tags: z.array(z.string().max(128)).max(50).optional(),
};
const target = { vaultId: id, itemId: id };
const listItems = z.object({ vaultId: id, title: z.string().max(1024).optional() }).strict();
const operations = [
  { name: "onepassword_list_vaults", description: "Only when you do not know the vault's name: list the vaults this service account can access.", risk: "read", schema: z.object({}).strict() },
  { name: "onepassword_list_items", description: "Only when you do not know an item's exact title: find an item's id by its title. Pass the vaultId and the title: returns at most one item summary (id, title, category; no secret values), the one whose title is exactly that title, ignoring case and surrounding spaces; no match returns an empty list. If several items have that title, it says so: list the vault and use the item id. Without a title it lists every item summary in the vault; do not list a whole vault to find one item.", risk: "read", schema: listItems },
  { name: "onepassword_get_item", description: "After onepassword_list_items with a title, read one item, including its secret fields, by vaultId and itemId. The result holds secret values: use a value only inside the call that needs it, and never print, log or echo it, or put it in a reply, comment or file.", risk: "read", schema: z.object(target).strict() },
  { name: "onepassword_resolve_secret", description: "Fastest way to read one field: when you know the vault name and the item title, call this once with op://<vault name>/<item title>/<field> (for example op://Engineering/Example API key/credential); a field inside a section is op://<vault name>/<item title>/<section>/<field>. The vault name is usually in the connection's name. Do not list vaults or items first. Names may use letters, digits, spaces, '-', '_' and '.'; for any other character use the IDs from onepassword_list_items. Returns that one value: use it only inside the call that needs it, and never print, log or echo it, or put it in a reply, comment or file.", risk: "read", schema: z.object({ reference: z.string().min(8).max(2048).regex(/^op:\/\/[^\r\n\t]+$/) }).strict() },
  { name: "onepassword_create_item", description: "Create a Login, Password, API Credentials, or Secure Note item in an accessible vault.", risk: "write", schema: z.object({ ...itemChanges, vaultId: id, title: z.string().min(1).max(1024), category: z.enum(["Login", "Password", "ApiCredentials", "SecureNote"]) }).strict() },
  { name: "onepassword_update_item", description: "Update specified item properties. Supplied fields and tags replace their existing arrays; omitted properties are preserved.", risk: "write", schema: z.object({ ...target, ...itemChanges }).strict() },
  { name: "onepassword_archive_item", description: "Archive an item in an accessible vault.", risk: "destructive", schema: z.object(target).strict() },
  { name: "onepassword_delete_item", description: "Delete an item from an accessible vault.", risk: "destructive", schema: z.object(target).strict() },
] as const;

export const ONEPASSWORD_TOOLS = operations.map(({ name, description, risk, schema }) => ({
  name, title: name, description, inputSchema: z.toJSONSchema(schema),
  annotations: { readOnlyHint: risk === "read", destructiveHint: risk === "destructive", idempotentHint: risk === "read", openWorldHint: true },
}));

export function onePasswordRisk(name: string): "read" | "write" | "destructive" {
  return operations.find(operation => operation.name === name)?.risk ?? "destructive";
}

const contracts = new Map<string, { versionHash: string; schemaHash: string; riskLevel: "read" | "write" | "destructive" }>(ONEPASSWORD_TOOLS.map(tool => [tool.name, {
  versionHash: descriptorHash(tool, onePasswordRisk(tool.name)), schemaHash: stableHash(tool.inputSchema), riskLevel: onePasswordRisk(tool.name),
}]));
export const isOnePasswordToolName = (name: string) => contracts.has(name);
export function isCurrentOnePasswordEntry(entry: { toolName: string; versionHash: string; schemaHash: string | null; riskLevel: string }) {
  const current = contracts.get(entry.toolName);
  return Boolean(current && current.versionHash === entry.versionHash && current.schemaHash === entry.schemaHash && current.riskLevel === entry.riskLevel);
}

const SECRET_FIELD_TYPES = new Set(["Concealed", "Totp", "CreditCardNumber", "SshKey"]);

/**
 * What an approval card for a 1Password write names: its operation and its target (vault id, item id, the title it
 * sets), never a field value, the notes or the tags. `preview` shortens a long title and adds its length and a hash,
 * so two titles never read the same; `detail` keeps the whole title. `maskText` (the run's and credential redaction)
 * runs over the whole title first. Null for a read. Arguments the action would refuse throw its own error, so no card
 * is made for them.
 */
export function onePasswordApprovalTarget(tool: string, parameters: unknown, maskText: (text: string) => string = text => text):
  { preview: string; detail: string } | null {
  if (onePasswordRisk(tool) === "read") return null;
  const args = onePasswordArguments(tool, parameters) as {
    vaultId: string; itemId?: string; title?: string; category?: string; fields?: unknown[]; notes?: string; tags?: string[];
  };
  const text = (full: boolean) => {
    const title = (raw: string) => {
      const value = maskText(raw);
      return full || value.length <= 80 ? JSON.stringify(value)
        : `${JSON.stringify(`${value.slice(0, 77)}...`)} (title of ${value.length} characters, sha256 ${createHash("sha256").update(value).digest("hex").slice(0, 12)})`;
    };
    const item = `1Password item ${args.itemId} in vault ${args.vaultId}`;
    switch (tool) {
      case "onepassword_create_item":
        return `Creates a ${args.category} item ${title(args.title ?? "")} in 1Password vault ${args.vaultId}, with ${args.fields?.length ?? 0} fields${args.notes !== undefined ? " and notes" : ""}${args.tags ? ` and ${args.tags.length} tags` : ""}`;
      case "onepassword_update_item":
        return `Updates ${item}: ${[
          ...(args.fields ? [`replaces all of its fields with ${args.fields.length} fields`] : []),
          ...(args.title !== undefined ? [`renames it to ${title(args.title)}`] : []),
          ...(args.notes !== undefined ? ["replaces its notes"] : []),
          ...(args.tags !== undefined ? [`replaces its tags with ${args.tags.length} tags`] : []),
        ].join(", ")}`;
      case "onepassword_archive_item": return `Archives ${item}`;
      case "onepassword_delete_item": return `Deletes ${item}`;
      default: throw badRequest("This 1Password action has no reviewable target", { code: "onepassword_arguments_invalid" });
    }
  };
  return { preview: text(false), detail: text(true) };
}

/** The secret values a call hands over: the secret-typed fields and the notes of any item (get, create, update; a
 * result or the arguments), or a resolved reference. */
export function onePasswordSecretValues(tool: string, result: unknown): string[] {
  const record = result && typeof result === "object" ? result as Record<string, unknown> : {};
  if (tool === "onepassword_resolve_secret") return typeof record.value === "string" ? [record.value] : [];
  // An item's notes are secret too: a Secure Note keeps its secret there.
  const notes = typeof record.notes === "string" && record.notes.trim() ? [record.notes] : [];
  if (!Array.isArray(record.fields)) return notes;
  return [...notes, ...record.fields.flatMap((field: { fieldType?: unknown; value?: unknown }) =>
    SECRET_FIELD_TYPES.has(String(field?.fieldType)) && typeof field.value === "string" ? [field.value] : [])];
}

/** The text a result reaches the agent as. A resolved reference is the bare field value (the structured result stays `{ value }`), so a
 * script that only needs the value, or its length, takes it from one read of `content` without parsing JSON. Others keep the JSON text. */
export function onePasswordResultText(tool: string, result: unknown): string | undefined {
  const record = result && typeof result === "object" ? result as Record<string, unknown> : {};
  return tool === "onepassword_resolve_secret" && typeof record.value === "string" ? record.value : undefined;
}

export function onePasswordArguments(tool: string, parameters: unknown): Record<string, unknown> {
  const operation = operations.find(entry => entry.name === tool);
  const parsed = operation?.schema.safeParse(parameters);
  if (!parsed?.success || JSON.stringify(parameters).length > 64 * 1024) {
    throw badRequest("Invalid 1Password action arguments", { code: "onepassword_arguments_invalid" });
  }
  const title = (parsed.data as { title?: unknown }).title;
  if (tool === "onepassword_list_items" && typeof title === "string" && !title.trim()) {
    throw badRequest("The title is blank. Pass the item's title, or leave the title out to list the vault.", { code: "onepassword_arguments_invalid" });
  }
  if (tool === "onepassword_update_item" && !Object.keys(itemChanges).some(key => key in parsed.data)) {
    throw badRequest("Specify at least one item property to update", { code: "onepassword_arguments_invalid" });
  }
  return parsed.data;
}

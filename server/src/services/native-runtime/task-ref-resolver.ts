import { createHash } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { normalizeIssueIdentifier } from "@paperclipai/shared";
import { z } from "zod";

/** Matches a task UUID or a short task number such as SMA-123 (RE2-compatible). */
export const TASK_REF_RE =
  /^(?:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|[A-Za-z][A-Za-z0-9]*-[0-9]+)$/;

export const taskRefSchema = z.string().trim().regex(TASK_REF_RE);

type LeafFieldSpec =
  | { kind: "string"; key: string }
  | { kind: "stringArray"; key: string };

type FieldSpec =
  | LeafFieldSpec
  | { kind: "objectArray"; key: string; fields: readonly LeafFieldSpec[] };

const TASK_REF_FIELDS: Readonly<Record<string, readonly FieldSpec[]>> = {
  get_task: [{ kind: "string", key: "taskId" }],
  comment_on_task: [{ kind: "string", key: "taskId" }],
  list_task_documents: [{ kind: "string", key: "taskId" }],
  read_task_document: [{ kind: "string", key: "taskId" }],
  write_task_document: [{ kind: "string", key: "taskId" }],
  reassign_task: [{ kind: "string", key: "taskId" }],
  set_task_monitor: [{ kind: "string", key: "taskId" }],
  create_task: [
    { kind: "string", key: "parentTaskId" },
    { kind: "stringArray", key: "blockedByTaskIds" },
  ],
  set_dependencies: [{ kind: "stringArray", key: "blockedByTaskIds" }],
  create_coordinated_tasks: [
    {
      kind: "objectArray",
      key: "tasks",
      fields: [
        { kind: "string", key: "parentId" },
        { kind: "stringArray", key: "blockedByIssueIds" },
      ],
    },
  ],
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/**
 * Deterministic RFC 4122 v4 UUID for a short task number that names no task in
 * this company. With a valid UUID, each task tool follows the path it already
 * has for an unknown UUID.
 */
function missingTaskUuid(companyId: string, identifier: string): string {
  const hex = createHash("sha256")
    .update(`paperclip-missing-task-ref:${companyId}:${identifier}`)
    .digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

/** These tools hand their references to PostgreSQL, which also reads a UUID without hyphens or in braces. */
const POSTGRES_UUID_TOOLS: ReadonlySet<string> = new Set(["create_task", "set_dependencies"]);
const POSTGRES_UUID_RE = /^(?:([0-9a-f]{8})-?([0-9a-f]{4})-?([0-9a-f]{4})-?([0-9a-f]{4})-?([0-9a-f]{12}))$/i;

function withHyphens(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(withHyphens);
  if (typeof value !== "string") return value;
  const bare = value.startsWith("{") && value.endsWith("}") ? value.slice(1, -1) : value;
  return POSTGRES_UUID_RE.exec(bare)?.slice(1).join("-") ?? value;
}

function collectLeafIdentifiers(
  target: Record<string, unknown>,
  fields: readonly LeafFieldSpec[],
  out: Set<string>,
): void {
  for (const field of fields) {
    const value = target[field.key];
    if (field.kind === "string") {
      if (typeof value === "string") {
        const identifier = normalizeIssueIdentifier(value);
        if (identifier) out.add(identifier);
      }
    } else if (Array.isArray(value)) {
      for (const item of value) {
        if (typeof item === "string") {
          const identifier = normalizeIssueIdentifier(item);
          if (identifier) out.add(identifier);
        }
      }
    }
  }
}

function rewriteLeafFields(
  target: Record<string, unknown>,
  fields: readonly LeafFieldSpec[],
  resolve: (identifier: string) => string,
): Record<string, unknown> {
  let copy: Record<string, unknown> | null = null;
  for (const field of fields) {
    const value = target[field.key];
    if (field.kind === "string") {
      if (typeof value === "string") {
        const identifier = normalizeIssueIdentifier(value);
        if (identifier) {
          copy ??= { ...target };
          copy[field.key] = resolve(identifier);
        }
      }
    } else if (Array.isArray(value)) {
      let changed = false;
      const mapped = value.map((item) => {
        if (typeof item !== "string") return item;
        const identifier = normalizeIssueIdentifier(item);
        if (!identifier) return item;
        changed = true;
        return resolve(identifier);
      });
      if (changed) {
        copy ??= { ...target };
        copy[field.key] = mapped;
      }
    }
  }
  return copy ?? target;
}

/**
 * Resolves short task numbers (such as `SMA-123`) in a task tool's arguments to
 * canonical issue UUIDs within `companyId` in a single batched lookup.
 *
 * Returns the arguments without querying the database when no argument
 * contains a short task number (so UUIDs and malformed inputs pay zero cost).
 */
export async function resolveTaskToolArguments(
  db: Db,
  companyId: string,
  tool: string,
  givenArgs: unknown,
): Promise<unknown> {
  const fields = Object.hasOwn(TASK_REF_FIELDS, tool) ? TASK_REF_FIELDS[tool] : undefined;
  if (!fields || !isRecord(givenArgs)) return givenArgs;
  const rawArgs = { ...givenArgs };
  if (POSTGRES_UUID_TOOLS.has(tool)) {
    for (const { key } of fields) if (Object.hasOwn(rawArgs, key)) rawArgs[key] = withHyphens(rawArgs[key]);
  }

  const identifiers = new Set<string>();
  for (const field of fields) {
    if (field.kind === "objectArray") {
      const items = rawArgs[field.key];
      if (!Array.isArray(items)) continue;
      for (const item of items) {
        if (isRecord(item)) collectLeafIdentifiers(item, field.fields, identifiers);
      }
    } else {
      collectLeafIdentifiers(rawArgs, [field], identifiers);
    }
  }

  if (identifiers.size === 0) return rawArgs;

  const rows = await db
    .select({ id: issues.id, identifier: issues.identifier })
    .from(issues)
    .where(and(eq(issues.companyId, companyId), inArray(issues.identifier, [...identifiers])));

  const byIdentifier = new Map<string, string>();
  for (const row of rows) {
    if (row.identifier) byIdentifier.set(row.identifier.toUpperCase(), row.id);
  }
  const resolve = (identifier: string) =>
    byIdentifier.get(identifier) ?? missingTaskUuid(companyId, identifier);

  let copy: Record<string, unknown> | null = null;
  for (const field of fields) {
    if (field.kind === "objectArray") {
      const items = rawArgs[field.key];
      if (!Array.isArray(items)) continue;
      let changed = false;
      const mapped = items.map((item) => {
        if (!isRecord(item)) return item;
        const next = rewriteLeafFields(item, field.fields, resolve);
        if (next !== item) changed = true;
        return next;
      });
      if (changed) {
        copy ??= { ...rawArgs };
        copy[field.key] = mapped;
      }
    } else {
      const next = rewriteLeafFields(copy ?? rawArgs, [field], resolve);
      if (next !== (copy ?? rawArgs)) copy = next;
    }
  }

  return copy ?? rawArgs;
}

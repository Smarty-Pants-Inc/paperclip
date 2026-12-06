import { createHash } from "node:crypto";
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import type { StoredSecretVersionMaterial } from "../secrets/types.js";
import { credentialAccessConnectionNameSql } from "./credential-access-visibility.js";
import { readRunFailureCause, withoutSqlStatementText } from "@paperclipai/shared";
import { preparedStatements } from "./prepared-statements.js";

/**
 * A run row's `error` without SQL statement text. Rows saved before run errors
 * were cleaned at settlement can still carry a Drizzle `Failed query:` statement
 * and its parameters; every run read that passes through here drops them.
 */
function withoutSqlRunError<T>(value: T): T {
  if (!value || typeof value !== "object" || Array.isArray(value)) return value;
  const record = value as Record<string, unknown>;
  if (typeof record.error !== "string") return value;
  const error = withoutSqlStatementText(record.error, readRunFailureCause(record.resultJson));
  return error === record.error ? value : { ...record, error } as T;
}

const REGISTRY_KEY = "paperclipSecretRedactions";
const OUTPUT_SECRET_KEY = "paperclipOutputSecretRedactions";
// Project only the registry: run contexts can contain megabytes of prompt data.
const registrySnapshot = sql`jsonb_build_object('paperclipSecretRedactions', ${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions')`;
// Only runs with registered values belong to issue redaction history. Ordinary
// chat turns must not consume the bounded notification lookup's run budget.
const hasRegisteredSecrets = sql`jsonb_typeof(${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions') = 'array'
  and ${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions' <> '[]'::jsonb`;

const NOTIFICATION_MAX_RUNS = 128;
const notificationRegistryStatements = preparedStatements((db: Db, shape: "issue" | "paperclipIssue") => {
  const boundedSnapshot = sql`case when octet_length(coalesce((${heartbeatRuns.contextSnapshot}->'paperclipSecretRedactions')::text, '')) <= 16384
    then ${registrySnapshot} else null end`;
  const binding = shape === "issue"
    ? sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${sql.placeholder("issueId")}`
    : sql`${heartbeatRuns.contextSnapshot}->'paperclipIssue'->>'id' = ${sql.placeholder("issueId")}`;
  const order = shape === "issue" ? desc(heartbeatRuns.createdAt) : sql`${heartbeatRuns.createdAt} desc nulls last`;
  return db.select({ id: heartbeatRuns.id, contextSnapshot: boundedSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, sql.placeholder("companyId")), binding, hasRegisteredSecrets))
    .orderBy(order).limit(NOTIFICATION_MAX_RUNS + 1)
    .prepare(`notification_redaction_${shape}`);
});

// Keep the same per-shape cap as the single-issue notification lookup, rather
// than allowing a busy conversation to consume another conversation's budget.
const notificationRegistryBatchStatements = preparedStatements((db: Db, shape: "issue" | "paperclipIssue") => {
  const issueId = shape === "issue"
    ? sql<string>`${heartbeatRuns.contextSnapshot}->>'issueId'`
    : sql<string>`${heartbeatRuns.contextSnapshot}->'paperclipIssue'->>'id'`;
  const order = shape === "issue" ? desc(heartbeatRuns.createdAt) : sql`${heartbeatRuns.createdAt} desc nulls last`;
  const ranked = db.select({
    id: heartbeatRuns.id,
    issueId: issueId.as("issue_id"),
    contextSnapshot: sql`case when octet_length(coalesce((${heartbeatRuns.contextSnapshot}->'paperclipSecretRedactions')::text, '')) <= 16384
      then ${registrySnapshot} else null end`.as("registry_snapshot"),
    position: sql<number>`row_number() over (partition by ${issueId} order by ${order})`.as("position"),
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, sql.placeholder("companyId")),
    sql`${issueId} = any(${sql.placeholder("issueIds")}::text[])`,
    hasRegisteredSecrets,
  )).as("notification_registry");
  return db.select({ id: ranked.id, issueId: ranked.issueId, contextSnapshot: ranked.contextSnapshot })
    .from(ranked).where(sql`${ranked.position} <= ${NOTIFICATION_MAX_RUNS + 1}`)
    .orderBy(ranked.issueId, ranked.position)
    .prepare(`notification_redaction_batch_${shape}`);
});

export function runSecretRedactionVersionSql() {
  return sql<string>`md5(coalesce((${heartbeatRuns.contextSnapshot}->${REGISTRY_KEY})::text, ''))`;
}

type RegistryEntry = {
  fingerprintSha256: string;
  material: StoredSecretVersionMaterial;
};

function asRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function registryEntries(contextSnapshot: unknown, key = REGISTRY_KEY): RegistryEntry[] {
  const context = asRecord(contextSnapshot);
  const raw = context?.[key];
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((value) => {
    const entry = asRecord(value);
    const material = asRecord(entry?.material);
    return typeof entry?.fingerprintSha256 === "string" && material
      ? [{ fingerprintSha256: entry.fingerprintSha256, material }]
      : [];
  });
}

function redactText(input: string, values: string[]) {
  return values.reduce(
    (result, value) => value.length > 0 ? result.split(value).join(REDACTED_EVENT_VALUE) : result,
    input,
  );
}

export function redactRegisteredSecretValues<T>(input: T, values: string[], credentialConnectionName: string | null = null): T {
  if (typeof input === "string") return redactText(input, values) as T;
  if (Array.isArray(input)) return input.map((value) => redactRegisteredSecretValues(value, values, credentialConnectionName)) as T;
  // Dates carry no redactable text; rebuilding them via Object.entries would
  // collapse them to `{}` and break every timestamp in redacted responses.
  if (input instanceof Date) return input;
  const record = asRecord(input);
  if (!record) return input;
  return Object.fromEntries(
    Object.entries(record)
      .filter(([key]) => key !== REGISTRY_KEY && key !== OUTPUT_SECRET_KEY && key !== "nativeControllerRecovery" && key !== "nativeTaskSessionPublication" && key !== "legacyProcessSettlement")
      .map(([key, value]) => [key, key === "credentialAccess"
        ? (credentialConnectionName ? { connectionName: redactText(credentialConnectionName, values) } : {})
        : redactRegisteredSecretValues(value, values, credentialConnectionName)]),
  ) as T;
}

async function registerEncryptedValues(db: Db, key: string, companyId: string, runId: string, values: readonly string[]) {
  const provider = getSecretProvider("local_encrypted");
  const fingerprints = new Map(values.filter(Boolean).map((value) =>
    [createHash("sha256").update(value).digest("hex"), value] as const));
  if (fingerprints.size === 0) return;
  await db.transaction(async (tx) => {
    const row = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))
      .for("update")
      .then((rows) => rows[0] ?? null);
    if (!row) throw new Error("Heartbeat run redaction registration failed");
    const registered = new Set(registryEntries(row.contextSnapshot, key).map((entry) => entry.fingerprintSha256));
    const added: RegistryEntry[] = [];
    for (const [fingerprintSha256, value] of fingerprints) {
      if (registered.has(fingerprintSha256)) continue;
      const prepared = await provider.createSecret({ value });
      added.push({ fingerprintSha256, material: prepared.material });
    }
    if (added.length === 0) return;
    const contextSnapshot = asRecord(row.contextSnapshot) ?? {};
    const currentEntries = Array.isArray(contextSnapshot[key])
      ? contextSnapshot[key]
      : [];
    await tx.update(heartbeatRuns)
      .set({
        contextSnapshot: { ...contextSnapshot, [key]: [...currentEntries, ...added] },
        updatedAt: new Date(),
      })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  });
}

export function withRunRedactionHistory<T extends Record<string, unknown>>(next: T, current: unknown): T {
  const locked = asRecord(current) ?? {};
  const preserved = [REGISTRY_KEY, OUTPUT_SECRET_KEY].filter((key) => Array.isArray(locked[key]));
  return preserved.length === 0 ? next : { ...next, ...Object.fromEntries(preserved.map((key) => [key, locked[key]])) };
}

export function createRunOutputSecretStore(db: Db) {
  const provider = getSecretProvider("local_encrypted");
  const snapshot = sql`jsonb_build_object('paperclipOutputSecretRedactions', ${heartbeatRuns.contextSnapshot} -> 'paperclipOutputSecretRedactions')`;
  return {
    registerAll: (companyId: string, runId: string, values: readonly string[]) =>
      registerEncryptedValues(db, OUTPUT_SECRET_KEY, companyId, runId, values),
    valuesForRun: async (companyId: string, runId: string) => {
      const rows = await db.select({ contextSnapshot: snapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      return Promise.all(rows.flatMap((row) => registryEntries(row.contextSnapshot, OUTPUT_SECRET_KEY))
        .map((entry) => provider.resolveVersion({ material: entry.material, externalRef: null })));
    },
  };
}

export function createRunSecretRedactionRegistry(db: Db) {
  const provider = getSecretProvider("local_encrypted");

  async function valuesForRuns(rows: Array<{ contextSnapshot: unknown }>) {
    const entries = rows.flatMap((row) => registryEntries(row.contextSnapshot));
    const unique = new Map(entries.map((entry) => [entry.fingerprintSha256, entry]));
    const values = await Promise.all(
      [...unique.values()].map((entry) => provider.resolveVersion({
        material: entry.material,
        externalRef: null,
      })),
    );
    return values.sort((left, right) => right.length - left.length);
  }

  async function valuesForRun(companyId: string, runId: string, viewerUserId: string | null) {
    const rows = await db.select({ contextSnapshot: registrySnapshot, credentialConnectionName: credentialAccessConnectionNameSql(viewerUserId) })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    return { values: await valuesForRuns(rows), credentialConnectionName: rows[0]?.credentialConnectionName ?? null };
  }

  async function valuesForIssue(companyId: string, issueId: string) {
    const rows = await db.select({ contextSnapshot: registrySnapshot })
      .from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.companyId, companyId),
        hasRegisteredSecrets,
        or(
          sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
          sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`,
        ),
      ));
    return valuesForRuns(rows);
  }

  async function notificationValuesForIssue(companyId: string, issueId: string) {
    const maxRuns = NOTIFICATION_MAX_RUNS;
    const maxValues = 64;
    const maxMaterialBytes = 64 * 1024;
    const rowsById = new Map<string, { contextSnapshot: unknown }>();
    for (const shape of ["issue", "paperclipIssue"] as const) {
      const rows = await notificationRegistryStatements(db, shape).execute({ companyId, issueId });
      if (rows.length > maxRuns || rows.some(row => row.contextSnapshot === null)) throw new Error("Task notification redaction budget exceeded");
      for (const row of rows) rowsById.set(row.id, row);
      if (rowsById.size > maxRuns) throw new Error("Task notification redaction budget exceeded");
    }
    const rows = [...rowsById.values()];
    const entries = new Map(rows.flatMap(row => registryEntries(row.contextSnapshot)).map(entry => [entry.fingerprintSha256, entry]));
    if (entries.size > maxValues || [...entries.values()].reduce((bytes, entry) => bytes + Buffer.byteLength(JSON.stringify(entry.material)), 0) > maxMaterialBytes) {
      throw new Error("Task notification redaction budget exceeded");
    }
    return valuesForRuns(rows);
  }

  async function notificationValuesForIssues(companyId: string, issueIds: string[]): Promise<Map<string, string[] | null>> {
    const histories = new Map([...new Set(issueIds)].map(issueId =>
      [issueId, new Map<string, { contextSnapshot: unknown }>()] as const));
    if (histories.size === 0) return new Map();
    const failed = new Set<string>();
    for (const shape of ["issue", "paperclipIssue"] as const) {
      const rows = await notificationRegistryBatchStatements(db, shape).execute({ companyId, issueIds: [...histories.keys()] });
      for (const row of rows) {
        const history = histories.get(row.issueId)!;
        if (failed.has(row.issueId)) continue;
        history.set(row.id, row);
        if (row.contextSnapshot === null || history.size > NOTIFICATION_MAX_RUNS) {
          failed.add(row.issueId);
          history.clear();
        }
      }
    }
    // Request-local only: shared fingerprints resolve once, but each issue is
    // checked independently before resolution and sees only its own values.
    const resolved = new Map<string, Promise<string>>();
    return new Map(await Promise.all([...histories].map(async ([issueId, history]) => {
      if (failed.has(issueId)) return [issueId, null] as const;
      const entries = new Map([...history.values()].flatMap(row => registryEntries(row.contextSnapshot))
        .map(entry => [entry.fingerprintSha256, entry]));
      if (entries.size > 64 || [...entries.values()].reduce((bytes, entry) =>
        bytes + Buffer.byteLength(JSON.stringify(entry.material)), 0) > 64 * 1024) return [issueId, null] as const;
      try {
        const values = await Promise.all([...entries.values()].map(entry => {
          let value = resolved.get(entry.fingerprintSha256);
          if (!value) {
            value = provider.resolveVersion({ material: entry.material, externalRef: null });
            resolved.set(entry.fingerprintSha256, value);
          }
          return value;
        }));
        return [issueId, values.sort((left, right) => right.length - left.length)] as const;
      } catch {
        return [issueId, null] as const;
      }
    })));
  }

  return {
    notificationValuesForIssues,
    redactionValuesForRun: async (companyId: string, runId: string) => valuesForRuns(await db
      .select({ contextSnapshot: registrySnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))),
    register: (companyId: string, runId: string, value: string) =>
      registerEncryptedValues(db, REGISTRY_KEY, companyId, runId, [value]),
    redactForRuns: async <T extends { id: string }>(companyId: string, runs: T[], viewerUserId: string | null = null): Promise<T[]> => {
      if (runs.length === 0) return [];
      const rows = await db.select({ id: heartbeatRuns.id, contextSnapshot: registrySnapshot, credentialConnectionName: credentialAccessConnectionNameSql(viewerUserId) })
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, runs.map((run) => run.id))));
      // Resolve each encrypted value once per request, but apply only each run's
      // own registry. Do not retain plaintext secrets across requests.
      const resolved = new Map<string, Promise<string>>();
      const valuesByRun = new Map(await Promise.all(rows.map(async (row) => {
        const values = await Promise.all(registryEntries(row.contextSnapshot).map((entry) => {
          let value = resolved.get(entry.fingerprintSha256);
          if (!value) {
            value = provider.resolveVersion({ material: entry.material, externalRef: null });
            resolved.set(entry.fingerprintSha256, value);
          }
          return value;
        }));
        return [row.id, { values: values.sort((a, b) => b.length - a.length), credentialConnectionName: row.credentialConnectionName ?? null }] as const;
      })));
      return runs.map((run) => {
        const disclosure = valuesByRun.get(run.id);
        return redactRegisteredSecretValues(withoutSqlRunError(run), disclosure?.values ?? [], disclosure?.credentialConnectionName ?? null);
      });
    },
    redactorForRun: async (companyId: string, runId: string, viewerUserId: string | null = null) => {
      const disclosure = await valuesForRun(companyId, runId, viewerUserId);
      return <T>(value: T): T => redactRegisteredSecretValues(withoutSqlRunError(value), disclosure.values, disclosure.credentialConnectionName);
    },
    redactForRun: async <T>(companyId: string, runId: string, value: T, viewerUserId: string | null = null): Promise<T> => {
      const disclosure = await valuesForRun(companyId, runId, viewerUserId);
      return redactRegisteredSecretValues(withoutSqlRunError(value), disclosure.values, disclosure.credentialConnectionName);
    },
    redactForIssueNotification: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await notificationValuesForIssue(companyId, issueId)),
    redactForIssue: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await valuesForIssue(companyId, issueId)),
  };
}

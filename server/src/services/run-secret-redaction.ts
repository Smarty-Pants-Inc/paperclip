import { createHash } from "node:crypto";
import { and, desc, eq, inArray, or, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns, issues } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE, redactNativeResultText } from "../redaction.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import type { StoredSecretVersionMaterial } from "../secrets/types.js";
import { credentialAccessConnectionNameSql } from "./credential-access-visibility.js";
import { secretOutputForms } from "./agent-identity-redaction.js";
import { sanitizeCredentialText } from "./chat-publication-projection.js";
import { readRunFailureCause, withoutSqlStatementText } from "@paperclipai/shared";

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
// chat turns must not consume the chat-list preview's bounded run budget.
const hasRegisteredSecrets = sql`jsonb_typeof(${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions') = 'array'
  and ${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions' <> '[]'::jsonb`;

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

// A value is stored JSON-string-escaped in NDJSON logs and events, up to three times (a tool result's JSON text inside
// a native event inside an NDJSON record), and a multi-line value (an SSH key) can be read line by line: redact those
// forms too (secretOutputForms: escaped, and lines of 8+ characters), each escaped up to twice more, longest first.
const valueForms = new WeakMap<string[], string[]>();
const escaped = (form: string) => JSON.stringify(form).slice(1, -1);
/** Every form of the values that redaction masks: each value, secretOutputForms (trimmed, each line of 8+ characters,
 * escaped), each escaped up to twice more; longest first. */
export function redactionForms(values: string[]) {
  let forms = valueForms.get(values);
  if (!forms) valueForms.set(values, forms = [...new Set([...values, ...secretOutputForms(values)]
    .flatMap(form => [form, escaped(form), escaped(escaped(form))]))].sort((a, b) => b.length - a.length));
  return forms;
}

/** A string cut out of a longer text (a run-log byte range, a streamed delta) can begin or end inside a value, or lie
 * inside one: mask an edge, or the whole string, that is 8+ characters of a form (the floor for a registered value).
 * Edges are found on the text as read, before whole forms are replaced. */
function redactText(input: string, values: string[]) {
  const forms = redactionForms(values);
  if (!input || forms.length === 0) return input; // Nothing to mask: an empty or unregistered string stays as it is.
  if (input.length >= 8 && forms.some(form => form.length > input.length && form.includes(input))) return REDACTED_EVENT_VALUE;
  let head = 0, tail = input.length;
  for (const form of forms) {
    if (form.length <= 8) continue;
    const end = input.slice(-(form.length - 1)), lead = form.slice(0, 8);
    for (let at = end.indexOf(lead); at >= 0; at = end.indexOf(lead, at + 1))
      if (form.startsWith(end.slice(at))) { tail = Math.min(tail, input.length - end.length + at); break; }
    const start = input.slice(0, form.length - 1), last = form.slice(-8);
    for (let at = start.lastIndexOf(last); at >= 0; at = at > 0 ? start.lastIndexOf(last, at - 1) : -1)
      if (form.endsWith(start.slice(0, at + 8))) { head = Math.max(head, at + 8); break; }
  }
  if (head >= tail) return REDACTED_EVENT_VALUE;
  const middle = forms.reduce((result, value) => value.length > 0 ? result.split(value).join(REDACTED_EVENT_VALUE) : result,
    input.slice(head, tail));
  return (head ? REDACTED_EVENT_VALUE : "") + middle + (tail < input.length ? REDACTED_EVENT_VALUE : "");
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

/**
 * Task titles never hold registered secrets. Titles are checked when written
 * (see task-title-secrets.ts); a secret registered later is removed here from
 * the titles of the tasks this run works on, so readers such as live alerts can
 * show stored titles without re-reading run history.
 */
async function scrubRunTaskTitles(
  db: Db,
  companyId: string,
  run: { contextSnapshot: unknown; issueId: string | null },
  values: string[],
) {
  const context = asRecord(run.contextSnapshot);
  const paperclipIssue = asRecord(context?.paperclipIssue);
  const issueIds = [...new Set([run.issueId, context?.issueId, paperclipIssue?.id]
    .filter((id): id is string => typeof id === "string" && UUID_RE.test(id)))];
  if (issueIds.length === 0) return;
  // Longest first, so a value containing another is replaced whole. Each
  // update is atomic on the row and takes no run lock, so it cannot deadlock
  // with title writers that lock the task before its run.
  for (const value of [...values].filter(Boolean).sort((left, right) => right.length - left.length)) {
    await db.update(issues)
      .set({ title: sql`replace(${issues.title}, ${value}, ${REDACTED_EVENT_VALUE})`, updatedAt: new Date() })
      .where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds), sql`strpos(${issues.title}, ${value}) > 0`));
  }
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

async function registerEncryptedValues(db: Db, key: string, companyId: string, runId: string, values: readonly string[], scrubTitles = true) {
  const provider = getSecretProvider("local_encrypted");
  const fingerprints = new Map(values.filter(Boolean).map((value) =>
    [createHash("sha256").update(value).digest("hex"), value] as const));
  if (fingerprints.size === 0) return;
  let scrubTarget: { contextSnapshot: unknown; issueId: string | null } | null = null;
  await db.transaction(async (tx) => {
    const row = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot, issueId: heartbeatRuns.issueId })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))
      .for("update")
      .then((rows) => rows[0] ?? null);
    if (!row) throw new Error("Heartbeat run redaction registration failed");
    scrubTarget = row;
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
  // Also on a repeat registration, so a retry after a failed scrub still cleans.
  const target = scrubTarget as { contextSnapshot: unknown; issueId: string | null } | null;
  if (key === REGISTRY_KEY && target && scrubTitles) await scrubRunTaskTitles(db, companyId, target, [...fingerprints.values()]);
}

export function withRunRedactionHistory<T extends Record<string, unknown>>(next: T, current: unknown): T {
  const locked = asRecord(current) ?? {};
  const preserved = [REGISTRY_KEY, OUTPUT_SECRET_KEY].filter((key) => Array.isArray(locked[key]));
  return preserved.length === 0 ? next : { ...next, ...Object.fromEntries(preserved.map((key) => [key, locked[key]])) };
}

/**
 * `next` as the run's whole context, for a write that replaces it from an earlier read. Both encrypted arrays come from
 * the row as the update finds it (the update waits for a registration that holds the row), so a value registered since
 * the read is kept.
 */
export function runContextWithRedactionHistory(next: Record<string, unknown>): SQL<Record<string, unknown>> {
  const keep = (key: string) => sql`case when jsonb_typeof(${heartbeatRuns.contextSnapshot} -> ${sql.raw(`'${key}'`)}) = 'array'
    then jsonb_build_object(${sql.raw(`'${key}'`)}, ${heartbeatRuns.contextSnapshot} -> ${sql.raw(`'${key}'`)}) else '{}'::jsonb end`;
  return sql<Record<string, unknown>>`(${JSON.stringify(next)}::jsonb || ${keep(REGISTRY_KEY)} || ${keep(OUTPUT_SECRET_KEY)})`;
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

/**
 * Both registries of runs, exactly as stored, with whether each key is PRESENT on the run's context. A key that is
 * present must be an array of entries the product can read (a fingerprint with material). Anything else, including
 * a non-array or a null, fails the read with run_secret_registry_unreadable. A caller that withholds on a failed read
 * therefore never treats a malformed registry as empty. The product's other readers skip such an entry silently.
 * runIds null reads every run of the company that carries either key.
 */
async function readBothRegistries(db: Db, companyId: string, runIds: readonly string[] | null) {
  const context = heartbeatRuns.contextSnapshot;
  const carries = sql`(jsonb_exists(${context}, 'paperclipSecretRedactions') or jsonb_exists(${context}, 'paperclipOutputSecretRedactions'))`;
  const rows = await db.select({
    id: heartbeatRuns.id,
    registries: sql<Record<string, unknown>>`jsonb_build_object(
      'paperclipSecretRedactions', ${context} -> 'paperclipSecretRedactions',
      'paperclipOutputSecretRedactions', ${context} -> 'paperclipOutputSecretRedactions',
      'present', jsonb_build_array(jsonb_exists(${context}, 'paperclipSecretRedactions'),
        jsonb_exists(${context}, 'paperclipOutputSecretRedactions')))`,
  }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), carries, runIds ? inArray(heartbeatRuns.id, [...runIds]) : undefined));
  return rows.map((row) => {
    const registries = asRecord(row.registries) ?? {};
    const present = Array.isArray(registries.present) ? registries.present : [];
    const entries: RegistryEntry[] = [];
    [REGISTRY_KEY, OUTPUT_SECRET_KEY].forEach((key, index) => {
      if (present[index] !== true) return;
      const raw = registries[key];
      const parsed = registryEntries(registries, key);
      if (!Array.isArray(raw) || parsed.length !== raw.length) throw new Error("run_secret_registry_unreadable");
      entries.push(...parsed);
    });
    return { id: row.id, entries };
  });
}

/** Decrypts each distinct entry once for this call; nothing is kept after it. */
function resolveEntries() {
  const provider = getSecretProvider("local_encrypted");
  const resolved = new Map<string, Promise<string>>();
  return (entry: RegistryEntry) => {
    let value = resolved.get(entry.fingerprintSha256);
    if (!value) resolved.set(entry.fingerprintSha256, value = provider.resolveVersion({ material: entry.material, externalRef: null }));
    return value;
  };
}

/**
 * Every secret value registered for ANY run of the company, under both registries: the values registered for a run
 * (paperclipSecretRedactions) and the values its environment's secrets resolved to (paperclipOutputSecretRedactions).
 * It is for a reader whose text can quote a value that another run registered. A raw trace passage of one run can
 * carry a secret registered on a different run.
 *
 * The values are decrypted on each call and not kept. A malformed registry fails the whole read (readBothRegistries).
 */
export async function companyRegisteredSecretValues(db: Db, companyId: string): Promise<string[]> {
  const resolve = resolveEntries();
  const entries = new Map((await readBothRegistries(db, companyId, null)).flatMap((row) => row.entries)
    .map((entry) => [entry.fingerprintSha256, entry] as const));
  const values = await Promise.all([...entries.values()].map(resolve));
  return values.sort((left, right) => right.length - left.length);
}

/**
 * The values registered for each of these runs under BOTH registries, of any length, for masking a run's own text
 * in one pass. The run-events read masks only paperclipSecretRedactions at read time, because the product masked
 * the output registry's values when it wrote that output. A raw trace was never written that way. A malformed
 * registry fails the read. A run with neither key maps to [].
 */
export async function registeredSecretValuesForRuns(db: Db, companyId: string, runIds: readonly string[]): Promise<Map<string, string[]>> {
  const ids = [...new Set(runIds)];
  const out = new Map<string, string[]>(ids.map((id) => [id, []] as const));
  if (!ids.length) return out;
  const resolve = resolveEntries();
  for (const row of await readBothRegistries(db, companyId, ids)) {
    const values = await Promise.all(row.entries.map(resolve));
    out.set(row.id, [...new Set(values)].sort((left, right) => right.length - left.length));
  }
  return out;
}

export type PreloadedRunRedactionRow = {
  contextSnapshot: unknown;
  credentialConnectionName?: string | null;
};

/**
 * A run row's runner profile keeps the native session checkpoint as the runner sent it: it is the runner's recovery
 * record, compared exactly on restart. Its result, terminal-turn fingerprints and wait result can repeat a command
 * line, so every read that serves a run masks that checkpoint's text as the run's result_json copy is masked, after
 * the registered values are redacted, so a pattern mask never splits a registered value first.
 */
export function withServedSessionCheckpoint<T>(value: T): T {
  if (!value || typeof value !== "object" || Array.isArray(value)) return value;
  const profile = (value as { runnerProfileJson?: unknown }).runnerProfileJson;
  if (!profile || typeof profile !== "object" || Array.isArray(profile)) return value;
  const checkpoint = (profile as { sessionCheckpoint?: unknown }).sessionCheckpoint;
  if (checkpoint === undefined || checkpoint === null) return value;
  const masked = redactNativeResultText(checkpoint);
  return masked === checkpoint ? value : { ...value, runnerProfileJson: { ...profile, sessionCheckpoint: masked } };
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

  async function registeredRunValues(companyId: string, runId: string) {
    const rows = await db.select({ contextSnapshot: registrySnapshot })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const [toolValues, outputValues] = await Promise.all([valuesForRuns(rows), createRunOutputSecretStore(db).valuesForRun(companyId, runId)]);
    return [...new Set([...toolValues, ...outputValues])].sort((left, right) => right.length - left.length);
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

  // A task notification counts every run of the task against its budget, as
  // upstream does. Only our chat-list preview (`registeredOnly`) leaves out runs
  // without registered values, so a busy chat keeps its preview.
  async function notificationValuesForIssue(companyId: string, issueId: string, registeredOnly = false) {
    const maxRuns = 128;
    const maxValues = 64;
    const maxMaterialBytes = 64 * 1024;
    const boundedSnapshot = sql`case when octet_length(coalesce((${heartbeatRuns.contextSnapshot}->'paperclipSecretRedactions')::text, '')) <= 16384
      then ${registrySnapshot} else null end`;
    const rowsById = new Map<string, { contextSnapshot: unknown }>();
    for (const [binding, order] of [
      [sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, desc(heartbeatRuns.createdAt)],
      [sql`${heartbeatRuns.contextSnapshot}->'paperclipIssue'->>'id' = ${issueId}`, sql`${heartbeatRuns.createdAt} desc nulls last`],
    ]) {
      const rows = await db.select({ id: heartbeatRuns.id, contextSnapshot: boundedSnapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), binding, registeredOnly ? hasRegisteredSecrets : undefined))
        .orderBy(order).limit(maxRuns + 1);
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

  async function prepareRedactorForRuns(
    companyId: string,
    runIds: readonly string[],
    viewerUserId: string | null = null,
    options?: {
      preloadedRegistries?: ReadonlyMap<string, PreloadedRunRedactionRow>;
    },
  ) {
    const uniqueIds = [...new Set(runIds)];
    if (uniqueIds.length === 0) {
      return <T extends { id: string }>(runs: T[]): T[] => runs.map((run) => withoutSqlRunError(run));
    }
    const preloaded = options?.preloadedRegistries;
    const usePreloaded = Boolean(preloaded && uniqueIds.every((id) => preloaded.has(id)));
    const rows = usePreloaded
      ? uniqueIds.map((id) => {
          const entry = preloaded!.get(id)!;
          return {
            id,
            contextSnapshot: entry.contextSnapshot,
            credentialConnectionName: entry.credentialConnectionName ?? null,
          };
        })
      : await db.select({ id: heartbeatRuns.id, contextSnapshot: registrySnapshot, credentialConnectionName: credentialAccessConnectionNameSql(viewerUserId) })
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, uniqueIds)));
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
    return <T extends { id: string }>(runs: T[]): T[] => runs.map((run) => {
      const disclosure = valuesByRun.get(run.id);
      return withServedSessionCheckpoint(redactRegisteredSecretValues(withoutSqlRunError(run), disclosure?.values ?? [], disclosure?.credentialConnectionName ?? null));
    });
  }

  return {
    redactionValuesForRun: async (companyId: string, runId: string) => valuesForRuns(await db
      .select({ contextSnapshot: registrySnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))),
    redactionValuesForIssue: (companyId: string, issueId: string) => valuesForIssue(companyId, issueId),
    register: (companyId: string, runId: string, value: string) =>
      registerEncryptedValues(db, REGISTRY_KEY, companyId, runId, [value]),
    /** A value a tool returned to the run: stored encrypted on the run only, never written into a task row. */
    registerToolValues: (companyId: string, runId: string, values: readonly string[]) =>
      registerEncryptedValues(db, REGISTRY_KEY, companyId, runId, values, false),
    prepareRedactorForRuns,
    redactForRuns: async <T extends { id: string }>(
      companyId: string,
      runs: T[],
      viewerUserId: string | null = null,
      options?: {
        preloadedRegistries?: ReadonlyMap<string, PreloadedRunRedactionRow>;
      },
    ): Promise<T[]> => {
      if (runs.length === 0) return [];
      const redact = await prepareRedactorForRuns(companyId, runs.map((run) => run.id), viewerUserId, options);
      return redact(runs);
    },
    /** Masks the run's registered values only. It reads nothing of the run but its registry (no result or connection
     * data), so it fits a write path that only needs the values (tool argument summaries). */
    /** Masks the values registered for the run in both registries: tool values and output secrets (its environment
     * secrets among them). */
    registeredValuesRedactorForRun: async (companyId: string, runId: string) => {
      const values = await registeredRunValues(companyId, runId);
      return <T>(value: T): T => redactRegisteredSecretValues(value, values);
    },
    /** The values registered for the run in both registries, longest first. */
    registeredRunValues: (companyId: string, runId: string) => registeredRunValues(companyId, runId),
    redactorForRun: async (companyId: string, runId: string, viewerUserId: string | null = null) => {
      const disclosure = await valuesForRun(companyId, runId, viewerUserId);
      return <T>(value: T): T => withServedSessionCheckpoint(redactRegisteredSecretValues(withoutSqlRunError(value), disclosure.values, disclosure.credentialConnectionName));
    },
    redactForRun: async <T>(companyId: string, runId: string, value: T, viewerUserId: string | null = null): Promise<T> => {
      const disclosure = await valuesForRun(companyId, runId, viewerUserId);
      return withServedSessionCheckpoint(redactRegisteredSecretValues(withoutSqlRunError(value), disclosure.values, disclosure.credentialConnectionName));
    },
    redactForIssueNotification: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await notificationValuesForIssue(companyId, issueId)),
    redactForChatPreview: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await notificationValuesForIssue(companyId, issueId, true)),
    redactForIssue: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await valuesForIssue(companyId, issueId)),
  };
}

/** Published in place of a run's outbound text when the values it must not hold could not be read. */
export const OUTBOUND_TEXT_WITHHELD = "[withheld: this run's secrets could not be read]";
/**
 * Shown in place of an interaction's field that both credential detectors found something in, and as the whole chat
 * card of such an interaction: it is answered in Paperclip, never from chat. Plain words with no label or value shape,
 * so a later scan leaves it as it is.
 */
export const OUTBOUND_FIELD_WITHHELD = "Part of this request is not shown in chat. Review it in Paperclip.";
/** The error code of an outbound send refused, with nothing queued, because its run's secrets could not be read. */
export const OUTBOUND_SECRETS_UNREADABLE = "outbound_secrets_unreadable";

/**
 * The values text that leaves the company from a task's run must not hold: the run's, in both registries (tool values,
 * and output secrets with its environment secrets), and every value registered for the task's runs, so a value read in
 * one turn and repeated in a later one is masked too. Fails closed: a failed read gives null (withhold the text). The
 * read runs in its own transaction or savepoint, so a failure never aborts the caller's transaction.
 */
export async function outboundSecretValues(
  db: Db,
  companyId: string,
  scope: { runId?: string | null; issueId?: string | null },
): Promise<string[] | null> {
  const runId = scope.runId && UUID_RE.test(scope.runId) ? scope.runId : null;
  const issueId = scope.issueId && UUID_RE.test(scope.issueId) ? scope.issueId : null;
  if (!runId && !issueId) return [];
  try {
    return await db.transaction(async (tx) => {
      const registry = createRunSecretRedactionRegistry(tx as unknown as Db);
      const run = runId ? await registry.registeredRunValues(companyId, runId) : [];
      const task = issueId ? await registry.redactionValuesForIssue(companyId, issueId) : [];
      return [...new Set([...run, ...task])].sort((left, right) => right.length - left.length);
    });
  } catch {
    return null;
  }
}

/** The fields of a publication payload that people read; ids, urls and protocol fields are never in this list. */
const OUTBOUND_DISPLAY_KEYS = new Set(["text", "title", "body", "label", "submitLabel", "description", "prompt", "helpText", "placeholder",
  "acceptLabel", "rejectLabel", "rejectReasonLabel", "declineReasonPlaceholder", "detailsMarkdown"]);

/**
 * A publication payload with those values masked in its display text only (text, titles, labels, descriptions), or
 * that text withheld when they could not be read (null). Ids, urls and protocol fields are kept, so buttons, actions
 * and lookups still match their records.
 */
export function maskOutboundDisplayText<T>(value: T, values: string[] | null, key?: string): T {
  if (typeof value === "string") return (key && OUTBOUND_DISPLAY_KEYS.has(key) ? maskOutboundText(value, values) : value) as T;
  if (Array.isArray(value)) return value.map((item) => maskOutboundDisplayText(item, values, key)) as T;
  if (!value || typeof value !== "object" || value instanceof Date) return value;
  return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) =>
    [entryKey, maskOutboundDisplayText(entry, values, entryKey)])) as T;
}

/**
 * An interaction with those values masked in its own display text (its title, and the prompts, labels and descriptions
 * of its payload), so a card built from it, which cuts long titles and labels, never cuts a value in two. Ids and its
 * result are kept. Unchanged when the values could not be read: the card built from it is withheld.
 */
export function maskInteractionDisplayText<T extends { title?: string | null; payload: unknown }>(interaction: T,
  values: string[] | null): T {
  return maskInteractionDisplay(interaction, values).interaction;
}

/**
 * As `maskInteractionDisplayText`, and whether a field was withheld whole. A card with a withheld field is not answered
 * from chat: its decision could be made without its question.
 */
export function maskInteractionDisplay<T extends { title?: string | null; payload: unknown }>(interaction: T,
  values: string[] | null): { interaction: T; withheld: boolean } {
  if (!values) return { interaction, withheld: false };
  let withheld = false;
  // Both detectors read the text as written: the projection's credential scan (labels such as "token: value", token
  // shapes) and the registered values. Run one after the other, each can hide what the other finds: a registered
  // label word ("token") hides the credential after it, and a credential masked to its first word leaves the rest of a
  // registered passphrase. A field both detectors find something in is withheld whole; otherwise the one that found
  // something masks it.
  const mask = (text: string) => {
    const registered = redactRegisteredSecretValues(text, values);
    const scanned = sanitizeCredentialText(text);
    if (registered !== text && scanned !== text) {
      withheld = true;
      return OUTBOUND_FIELD_WITHHELD;
    }
    return registered !== text ? registered : scanned;
  };
  const visit = (value: unknown, key?: string): unknown => {
    if (typeof value === "string") return key && OUTBOUND_DISPLAY_KEYS.has(key) ? mask(value) : value;
    if (Array.isArray(value)) return value.map((item) => visit(item, key));
    if (!value || typeof value !== "object" || value instanceof Date) return value;
    return Object.fromEntries(Object.entries(value).map(([entryKey, entry]) => [entryKey, visit(entry, entryKey)]));
  };
  const masked = { ...interaction, ...(typeof interaction.title === "string" ? { title: mask(interaction.title) } : {}),
    payload: visit(interaction.payload) };
  return { interaction: masked, withheld };
}

/** Outbound text with those values masked, or withheld whole when they could not be read. */
export function maskOutboundText(text: string, values: string[] | null): string {
  return values ? redactRegisteredSecretValues(text, values) : OUTBOUND_TEXT_WITHHELD;
}

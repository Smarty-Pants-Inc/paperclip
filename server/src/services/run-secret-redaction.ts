import { createHash } from "node:crypto";
import { and, desc, eq, inArray, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns, issues } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE, redactNativeResultText } from "../redaction.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import type { StoredSecretVersionMaterial } from "../secrets/types.js";
import { credentialAccessConnectionNameSql } from "./credential-access-visibility.js";
import { secretOutputForms } from "./agent-identity-redaction.js";
import { readRunFailureCause, withoutSqlStatementText } from "@paperclipai/shared";
import { recordTaskContentWithdrawn } from "./managed-ai-session-personal-use.js";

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
const hasRegisteredSecretRedactions = sql<boolean>`case
  when jsonb_typeof(${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions') = 'array'
  then jsonb_array_length(${heartbeatRuns.contextSnapshot} -> 'paperclipSecretRedactions') > 0
  else false
end`;

// PostgreSQL can't infer the partial indexes' predicate from the CASE above,
// or push it through the UNION. Match it literally at each issue lookup so
// a run with no registered values never needs its prompt read for filtering.
function registeredIssueRun(snapshot: SQL | typeof heartbeatRuns.contextSnapshot) {
  return sql<boolean>`jsonb_typeof(${snapshot} -> 'paperclipSecretRedactions') = 'array'
    and ${snapshot} -> 'paperclipSecretRedactions' <> '[]'::jsonb`;
}

// A task notification's bounded registry read (see notificationValuesForIssue).
const NOTIFICATION_MAX_RUNS = 128;
const NOTIFICATION_MAX_VALUES = 64;
const NOTIFICATION_MAX_MATERIAL_BYTES = 64 * 1024;
const boundedRegistrySnapshot = sql`case when octet_length(coalesce((${heartbeatRuns.contextSnapshot}->'paperclipSecretRedactions')::text, '')) <= 16384
  then ${registrySnapshot} else null end`;

/** The chat preview's registry inputs, read by the chat query itself (see chatPreviewRegistryLateral). */
export type ChatPreviewRegistryRead = { runCount: number | null; snapshots: unknown };

/**
 * The chat-list preview's registry read as a lateral subquery of the chat read, so a preview adds
 * no statement of its own: the registries of the task's runs with registered values (bound by
 * `issueId` or `paperclipIssue.id`), at most one past the run budget so an exceeded budget shows.
 * A registry over its size budget reads as null. Pass the result to `redactForChatPreviewFromRegistry`.
 */
export function chatPreviewRegistryLateral(db: Db, companyId: string, issueIdColumn: SQL | typeof issues.id, alias = "chat_preview_registry") {
  const runs = db.select({ snapshot: sql`${boundedRegistrySnapshot}`.as("registry_snapshot") })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.companyId, companyId),
      sql`(${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueIdColumn}::text
        or ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->>'id' = ${issueIdColumn}::text)`,
      registeredIssueRun(heartbeatRuns.contextSnapshot),
      hasRegisteredSecretRedactions,
    ))
    .limit(NOTIFICATION_MAX_RUNS + 1)
    .as(`${alias}_runs`);
  return db.select({
    runCount: sql<number>`count(*)::int`.as(`${alias}_run_count`),
    snapshots: sql<unknown[]>`coalesce(jsonb_agg(${runs.snapshot}), '[]'::jsonb)`.as(`${alias}_snapshots`),
  }).from(runs).as(alias);
}

function boundedNotificationRows(rows: Array<{ contextSnapshot: unknown }>) {
  if (rows.length > NOTIFICATION_MAX_RUNS || rows.some(row => row.contextSnapshot === null || row.contextSnapshot === undefined)) {
    throw new Error("Task notification redaction budget exceeded");
  }
  const entries = new Map(rows.flatMap(row => registryEntries(row.contextSnapshot)).map(entry => [entry.fingerprintSha256, entry]));
  if (entries.size > NOTIFICATION_MAX_VALUES
    || [...entries.values()].reduce((bytes, entry) => bytes + Buffer.byteLength(JSON.stringify(entry.material)), 0) > NOTIFICATION_MAX_MATERIAL_BYTES) {
    throw new Error("Task notification redaction budget exceeded");
  }
  return rows;
}

export function runSecretRedactionVersionSql() {
  return sql<string>`md5(coalesce((${heartbeatRuns.contextSnapshot}->${REGISTRY_KEY})::text, ''))`;
}

type RegistryEntry = {
  fingerprintSha256: string;
  material: StoredSecretVersionMaterial;
  /** Fork: the run registered the value as the address of its AI connection. Without this, it is a secret. */
  aiAddress?: true;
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
      ? [{ fingerprintSha256: entry.fingerprintSha256, material, ...(entry.aiAddress === true ? { aiAddress: true as const } : {}) }]
      : [];
  });
}

const STRIPPED_INTERNAL_RUN_KEYS = new Set<string>([
  REGISTRY_KEY,
  OUTPUT_SECRET_KEY,
  "nativeControllerRecovery",
  "nativeTaskSessionPublication",
  "legacyProcessSettlement",
]);

function setOwnDataProperty(
  target: Record<string, unknown>,
  key: string,
  value: unknown,
) {
  if (key === "__proto__") {
    Object.defineProperty(target, key, {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  } else {
    target[key] = value;
  }
}

// A value is stored JSON-string-escaped in NDJSON logs and events, up to three times (a tool result's JSON text inside
// a native event inside an NDJSON record), and a multi-line value (an SSH key) can be read line by line: redact those
// forms too (secretOutputForms: escaped, and lines of 8+ characters), each escaped up to twice more, longest first.
const valueForms = new WeakMap<readonly string[], string[]>();
const escaped = (form: string) => JSON.stringify(form).slice(1, -1);
/** Every form of the values that redaction masks: each value, secretOutputForms (trimmed, each line of 8+ characters,
 * escaped), each escaped up to twice more; longest first. */
export function redactionForms(values: readonly string[]) {
  let forms = valueForms.get(values);
  if (!forms) valueForms.set(values, forms = [...new Set([...values, ...secretOutputForms(values)]
    .flatMap(form => [form, escaped(form), escaped(escaped(form))]))].sort((a, b) => b.length - a.length));
  return forms;
}

/** A string cut out of a longer text (a run-log byte range, a streamed delta) can begin or end inside a value, or lie
 * inside one: mask an edge, or the whole string, that is 8+ characters of a form (the floor for a registered value).
 * Edges are found on the text as read, before whole forms are replaced. */
export function registeredSecretEdges(input: string, forms: readonly string[]) {
  if (input.length >= 8 && forms.some(form => form.length > input.length && form.includes(input))) {
    return { head: input.length, tail: 0 };
  }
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
  return { head, tail };
}

function redactText(input: string, values: readonly string[]) {
  const forms = redactionForms(values);
  if (!input || forms.length === 0) return input;
  const { head, tail } = registeredSecretEdges(input, forms);
  if (head >= tail) return REDACTED_EVENT_VALUE;
  const middle = forms.reduce((result, value) => value.length > 0 ? result.split(value).join(REDACTED_EVENT_VALUE) : result,
    input.slice(head, tail));
  return (head ? REDACTED_EVENT_VALUE : "") + middle + (tail < input.length ? REDACTED_EVENT_VALUE : "");
}

function copyPrefixBeforeKey(
  record: Record<string, unknown>,
  stopKey: string,
): Record<string, unknown> {
  const copy: Record<string, unknown> = {};
  for (const existingKey in record) {
    if (!Object.prototype.hasOwnProperty.call(record, existingKey)) continue;
    if (existingKey === stopKey) break;
    setOwnDataProperty(copy, existingKey, record[existingKey]);
  }
  return copy;
}

function redactRegisteredSecretValuesInternal<T>(
  input: T,
  activeValues: readonly string[],
  credentialConnectionName: string | null,
): T {
  if (typeof input === "string") {
    return (activeValues.length === 0 ? input : redactText(input, activeValues)) as T;
  }
  if (input === null || typeof input !== "object" || input instanceof Date) {
    return input;
  }
  if (Array.isArray(input)) {
    let copy: unknown[] | null = null;
    for (let index = 0; index < input.length; index += 1) {
      const current = input[index];
      const next = redactRegisteredSecretValuesInternal(
        current,
        activeValues,
        credentialConnectionName,
      );
      if (copy) {
        copy.push(next);
      } else if (next !== current) {
        copy = input.slice(0, index);
        copy.push(next);
      }
    }
    return (copy ?? input) as T;
  }
  const record = asRecord(input);
  if (!record) return input;

  let mutated: Record<string, unknown> | null = null;
  for (const key in record) {
    if (!Object.prototype.hasOwnProperty.call(record, key)) continue;
    if (STRIPPED_INTERNAL_RUN_KEYS.has(key)) {
      if (!mutated) {
        mutated = copyPrefixBeforeKey(record, key);
      }
      continue;
    }
    const currentValue = record[key];
    const nextValue = key === "credentialAccess"
      ? (credentialConnectionName
          ? { connectionName: redactText(credentialConnectionName, activeValues) }
          : {})
      : redactRegisteredSecretValuesInternal(
          currentValue,
          activeValues,
          credentialConnectionName,
        );
    if (mutated) {
      setOwnDataProperty(mutated, key, nextValue);
    } else if (nextValue !== currentValue) {
      mutated = copyPrefixBeforeKey(record, key);
      setOwnDataProperty(mutated, key, nextValue);
    }
  }
  return (mutated ?? input) as T;
}

export function redactRegisteredSecretValues<T>(
  input: T,
  values: string[],
  credentialConnectionName: string | null = null,
): T {
  const activeValues = values.some((value) => value.length === 0)
    ? values.filter((value) => value.length > 0)
    : values;
  return redactRegisteredSecretValuesInternal(input, activeValues, credentialConnectionName);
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
    // Fork: the title that held the secret is withdrawn with it, in the same transaction.
    await db.transaction(async (tx) => {
      const scrubbed = await tx.update(issues)
        .set({ title: sql`replace(${issues.title}, ${value}, ${REDACTED_EVENT_VALUE})`, updatedAt: new Date() })
        .where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds), sql`strpos(${issues.title}, ${value}) > 0`))
        .returning({ id: issues.id });
      await recordTaskContentWithdrawn(tx, { companyId, issueIds: scrubbed.map((row) => row.id) });
    });
  }
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Fork: the entries to add to a run's `entries`, so that these values are registered. `aiAddresses` are those which the caller has
 * only as the address of the run's AI connection: their entry says so. A value that has such an entry, and now comes as a secret,
 * gets a second one that doesn't. An entry is never changed, so one from before there was this mark stays a secret's.
 */
async function entriesToAdd(entries: readonly RegistryEntry[], fingerprints: ReadonlyMap<string, string>, aiAddresses: readonly string[]) {
  const provider = getSecretProvider("local_encrypted");
  const added: RegistryEntry[] = [];
  for (const [fingerprintSha256, value] of fingerprints) {
    const aiAddress = aiAddresses.includes(value);
    if (entries.some((entry) => entry.fingerprintSha256 === fingerprintSha256 && (aiAddress || !entry.aiAddress))) continue;
    const { material } = await provider.createSecret({ value });
    added.push({ fingerprintSha256, material, ...(aiAddress ? { aiAddress } : {}) });
  }
  return added;
}

async function registerEncryptedValues(db: Db, key: string, companyId: string, runId: string, values: readonly string[], scrubTitles = true,
  aiAddresses: readonly string[] = []) {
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
    const added = await entriesToAdd(registryEntries(row.contextSnapshot, key), fingerprints, aiAddresses);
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
  const valuesForRun = async (companyId: string, runId: string) => {
    const rows = await db.select({ contextSnapshot: snapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    return Promise.all(rows.flatMap((row) => registryEntries(row.contextSnapshot, OUTPUT_SECRET_KEY))
      .map((entry) => provider.resolveVersion({ material: entry.material, externalRef: null })));
  };
  return {
    /** `aiAddresses`: those of the values that are only the address of the run's AI connection (entriesToAdd). */
    registerAll: (companyId: string, runId: string, values: readonly string[], aiAddresses: readonly string[] = []) =>
      registerEncryptedValues(db, OUTPUT_SECRET_KEY, companyId, runId, values, true, aiAddresses),
    valuesForRun,
    registerAndResolveAll: async (companyId: string, runId: string, values: readonly string[], aiAddresses: readonly string[] = []) => {
      const fingerprints = new Map(values.filter(Boolean).map((value) =>
        [createHash("sha256").update(value).digest("hex"), value] as const));
      if (fingerprints.size === 0) return valuesForRun(companyId, runId);
      let priorEntries: RegistryEntry[] = [];
      await db.transaction(async (tx) => {
        const row = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))
          .for("update")
          .then((rows) => rows[0] ?? null);
        if (!row) throw new Error("Heartbeat run redaction registration failed");
        const existingEntries = registryEntries(row.contextSnapshot, OUTPUT_SECRET_KEY);
        priorEntries = existingEntries.filter((entry) => !fingerprints.has(entry.fingerprintSha256));
        const added = await entriesToAdd(existingEntries, fingerprints, aiAddresses);
        if (added.length === 0) return;
        const contextSnapshot = asRecord(row.contextSnapshot) ?? {};
        const currentEntries = Array.isArray(contextSnapshot[OUTPUT_SECRET_KEY])
          ? contextSnapshot[OUTPUT_SECRET_KEY]
          : [];
        await tx.update(heartbeatRuns)
          .set({
            contextSnapshot: { ...contextSnapshot, [OUTPUT_SECRET_KEY]: [...currentEntries, ...added] },
            updatedAt: new Date(),
          })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      });
      const priorValues = await Promise.all(
        priorEntries.map((entry) => provider.resolveVersion({ material: entry.material, externalRef: null })),
      );
      return [...priorValues, ...fingerprints.values()];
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
  // A saved context can hold megabytes, and PostgreSQL unpacks a stored value again for every use of its column.
  // Unpack it once per run: joining an empty object returns the unpacked value itself, and OFFSET 0 keeps the planner
  // from putting the column back in place of it. All reads below use that value.
  // It stands in the FROM expression, so the statement stays a plain select, from and where; the id is then an expression.
  const context = sql`unpacked.context`;
  const rows = await db.select({
    id: sql<string>`${heartbeatRuns.id}`,
    registries: sql<Record<string, unknown>>`jsonb_build_object(
      'paperclipSecretRedactions', ${context} -> 'paperclipSecretRedactions',
      'paperclipOutputSecretRedactions', ${context} -> 'paperclipOutputSecretRedactions',
      'present', jsonb_build_array(jsonb_exists(${context}, 'paperclipSecretRedactions'),
        jsonb_exists(${context}, 'paperclipOutputSecretRedactions')))`,
  }).from(sql`${heartbeatRuns} cross join lateral (select ${heartbeatRuns.contextSnapshot} || '{}'::jsonb as context offset 0) unpacked`)
    .where(and(eq(heartbeatRuns.companyId, companyId),
      sql`(jsonb_exists(${context}, 'paperclipSecretRedactions') or jsonb_exists(${context}, 'paperclipOutputSecretRedactions'))`,
      // One array, so that every number of runs is the same statement.
      runIds ? sql`${heartbeatRuns.id} = any(${sql.param([...runIds])}::uuid[])` : undefined));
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

/**
 * Fork: the values registered for these runs under both registries, and those of them that the runs have only as the address of an
 * AI connection: no entry of any of the runs has such a value as a secret. A malformed registry fails the read.
 */
export async function registeredValuesAndAiAddresses(db: Db, companyId: string, runIds: readonly string[]): Promise<{ values: string[]; aiAddresses: string[] }> {
  if (!runIds.length) return { values: [], aiAddresses: [] };
  const entries = (await readBothRegistries(db, companyId, [...new Set(runIds)])).flatMap((row) => row.entries);
  const resolve = resolveEntries(), values = new Set<string>(), secrets = new Set<string>();
  await Promise.all(entries.map(async (entry) => {
    const value = await resolve(entry);
    values.add(value);
    if (!entry.aiAddress) secrets.add(value);
  }));
  return { values: [...values], aiAddresses: [...values].filter((value) => !secrets.has(value)) };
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

  const hasRegisteredSecretRedactionsFor = (alias: string) => {
    const col = sql.raw(`${alias}.context_snapshot`);
    return sql`case
      when jsonb_typeof(${col} -> 'paperclipSecretRedactions') = 'array'
      then jsonb_array_length(${col} -> 'paperclipSecretRedactions') > 0
      else false
    end`;
  };

  async function valuesForIssue(companyId: string, issueId: string) {
    const rows = await db
      .select({ contextSnapshot: sql<unknown>`matched.context_snapshot` })
      .from(
        sql`(
          select jsonb_build_object('paperclipSecretRedactions', hr_ctx.context_snapshot -> 'paperclipSecretRedactions') as context_snapshot
          from ${heartbeatRuns} hr_ctx
          where hr_ctx.company_id = ${companyId}::uuid
            and (hr_ctx.context_snapshot ->> 'issueId') = ${issueId}
            and ${hasRegisteredSecretRedactionsFor("hr_ctx")}
          union all
          select jsonb_build_object('paperclipSecretRedactions', hr_legacy.context_snapshot -> 'paperclipSecretRedactions') as context_snapshot
          from ${heartbeatRuns} hr_legacy
          where hr_legacy.company_id = ${companyId}::uuid
            and (hr_legacy.context_snapshot -> 'paperclipIssue' ->> 'id') = ${issueId}
            and (hr_legacy.context_snapshot ->> 'issueId') is distinct from ${issueId}
            and ${hasRegisteredSecretRedactionsFor("hr_legacy")}
        ) as matched`,
      )
      .where(sql`true`);
    return valuesForRuns(rows);
  }

  async function prepareRedactorForIssues(companyId: string, issueIds: readonly string[]) {
    const uniqueIds = [...new Set(issueIds.filter(Boolean))];
    if (uniqueIds.length === 0) {
      return <T>(_issueId: string, value: T): T => redactRegisteredSecretValues(value, []);
    }
    const requestedSet = new Set(uniqueIds);
    const rows = await db
      .select({
        contextIssueId: sql<string | null>`matched.context_issue_id`,
        paperclipIssueId: sql<string | null>`matched.paperclip_issue_id`,
        contextSnapshot: sql<unknown>`matched.context_snapshot`,
      })
      .from(
        sql`(
          select
            hr_ctx.context_snapshot ->> 'issueId' as context_issue_id,
            hr_ctx.context_snapshot -> 'paperclipIssue' ->> 'id' as paperclip_issue_id,
            jsonb_build_object('paperclipSecretRedactions', hr_ctx.context_snapshot -> 'paperclipSecretRedactions') as context_snapshot
          from ${heartbeatRuns} hr_ctx
          where hr_ctx.company_id = ${companyId}::uuid
            and (hr_ctx.context_snapshot ->> 'issueId') = any(${sql.param(uniqueIds)}::text[])
            and ${hasRegisteredSecretRedactionsFor("hr_ctx")}
          union all
          select
            hr_legacy.context_snapshot ->> 'issueId' as context_issue_id,
            hr_legacy.context_snapshot -> 'paperclipIssue' ->> 'id' as paperclip_issue_id,
            jsonb_build_object('paperclipSecretRedactions', hr_legacy.context_snapshot -> 'paperclipSecretRedactions') as context_snapshot
          from ${heartbeatRuns} hr_legacy
          where hr_legacy.company_id = ${companyId}::uuid
            and (hr_legacy.context_snapshot -> 'paperclipIssue' ->> 'id') = any(${sql.param(uniqueIds)}::text[])
            and (hr_legacy.context_snapshot ->> 'issueId') is distinct from (hr_legacy.context_snapshot -> 'paperclipIssue' ->> 'id')
            and ${hasRegisteredSecretRedactionsFor("hr_legacy")}
        ) as matched`,
      )
      .where(sql`true`);
    const entriesByIssue = new Map<string, Map<string, RegistryEntry>>();
    const addEntries = (issueId: string | null | undefined, entries: RegistryEntry[]) => {
      if (!issueId || !requestedSet.has(issueId) || entries.length === 0) return;
      let map = entriesByIssue.get(issueId);
      if (!map) {
        map = new Map();
        entriesByIssue.set(issueId, map);
      }
      for (const entry of entries) {
        if (!map.has(entry.fingerprintSha256)) {
          map.set(entry.fingerprintSha256, entry);
        }
      }
    };
    for (const row of rows) {
      const entries = registryEntries(row.contextSnapshot);
      if (entries.length === 0) continue;
      addEntries(row.contextIssueId, entries);
      addEntries(row.paperclipIssueId, entries);
    }
    const resolved = new Map<string, Promise<string>>();
    const valuesByIssue = new Map(
      await Promise.all(
        [...entriesByIssue.entries()].map(async ([issueId, entryMap]) => {
          const values = await Promise.all(
            [...entryMap.values()].map((entry) => {
              let pending = resolved.get(entry.fingerprintSha256);
              if (!pending) {
                pending = provider.resolveVersion({ material: entry.material, externalRef: null });
                resolved.set(entry.fingerprintSha256, pending);
              }
              return pending;
            }),
          );
          return [issueId, values.sort((left, right) => right.length - left.length)] as const;
        }),
      ),
    );
    return <T>(issueId: string, value: T): T =>
      redactRegisteredSecretValues(value, valuesByIssue.get(issueId) ?? []);
  }

  // A task notification counts every run of the task against its budget, as
  // upstream does. Only our chat-list preview (`registeredOnly`) leaves out runs
  // without registered values, so a busy chat keeps its preview.
  async function notificationValuesForIssue(companyId: string, issueId: string, registeredOnly = false) {
    const maxRuns = NOTIFICATION_MAX_RUNS;
    const boundedSnapshot = boundedRegistrySnapshot;
    const rowsById = new Map<string, { contextSnapshot: unknown }>();
    for (const [binding, order] of [
      [sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, desc(heartbeatRuns.createdAt)],
      [sql`${heartbeatRuns.contextSnapshot}->'paperclipIssue'->>'id' = ${issueId}`, sql`${heartbeatRuns.createdAt} desc nulls last`],
    ]) {
      const rows = await db.select({ id: heartbeatRuns.id, contextSnapshot: boundedSnapshot }).from(heartbeatRuns)
        .where(and(
          eq(heartbeatRuns.companyId, companyId), binding,
          registeredOnly ? registeredIssueRun(heartbeatRuns.contextSnapshot) : undefined,
          registeredOnly ? hasRegisteredSecretRedactions : undefined,
        ))
        .orderBy(order).limit(maxRuns + 1);
      if (rows.length > maxRuns || rows.some(row => row.contextSnapshot === null)) throw new Error("Task notification redaction budget exceeded");
      for (const row of rows) rowsById.set(row.id, row);
      if (rowsById.size > maxRuns) throw new Error("Task notification redaction budget exceeded");
    }
    return valuesForRuns(boundedNotificationRows([...rowsById.values()]));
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
    prepareRedactorForIssues,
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
    /** `redactForChatPreview` with the registries the chat read already returned (chatPreviewRegistryLateral):
     * the same runs and budgets, without a statement of its own. */
    redactForChatPreviewFromRegistry: async <T>(read: ChatPreviewRegistryRead, value: T): Promise<T> => {
      const snapshots = Array.isArray(read.snapshots) ? read.snapshots : null;
      if (!snapshots || Number(read.runCount ?? 0) !== snapshots.length) throw new Error("Task notification redaction budget exceeded");
      return redactRegisteredSecretValues(value,
        await valuesForRuns(boundedNotificationRows(snapshots.map(contextSnapshot => ({ contextSnapshot })))));
    },
    redactForIssue: async <T>(companyId: string, issueId: string, value: T): Promise<T> =>
      redactRegisteredSecretValues(value, await valuesForIssue(companyId, issueId)),
  };
}

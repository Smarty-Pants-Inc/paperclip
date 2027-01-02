import { createHash } from "node:crypto";
import { hostname } from "node:os";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { setInterval as every } from "node:timers/promises";
import { desc, eq, isNotNull, sql, type SQL } from "drizzle-orm";
import { agentIdentityKeys, companySecretVersions, executionWorkspaceSnapshots, nativeHarnessBackups, nativeRunnerCheckpoints, providerTraceRecords,
  secretsMasterKeys, secretsMasterKeyServers, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { idleQuotaRecoveryPath } from "../services/idle-local-work.js";
import { closeLocalEncryptedMasterKeyCreation, createLocalEncryptedCipher, localEncryptedMasterKeyIdOf,
  localEncryptedMasterKeyIds, localEncryptedMasterKeyPresent, setRetiredDerivationRoots } from "./local-encrypted-provider.js";
import { logger } from "../middleware/logger.js";

// Fork. A server whose master key got lost used to make itself a new one at the next write. Everything sealed before
// was then unreadable, and nothing said so. Now only a server with nothing sealed makes a key, once, while it starts.

/** How sealed material reads in a JSON column, at any depth. Inside a JSON string the quotes are escaped, so text that only quotes it does not match. */
const SEALED = '%"scheme": "local_encrypted_v1"%';

async function anyRow(db: Db, rows: SQL): Promise<boolean> {
  const found = await db.select({ found: sql<number>`1` }).from(sql`(select 1) as one_row`).where(sql`exists (${rows})`);
  return found.length > 0;
}

/** Whether one value sealed with this instance's master key exists. Asked only when the key is missing. */
async function sealedDataExists(db: Db): Promise<boolean> {
  // The places that hold it on nearly every used instance, and the largest one. Saved run states and stored run traces are always sealed.
  if (await anyRow(db, sql`select 1 from ${nativeRunnerCheckpoints}`)) return true;
  if (await anyRow(db, sql`select 1 from ${companySecretVersions} where ${companySecretVersions.material}::text like ${SEALED}`)) return true;
  if (await anyRow(db, sql`select 1 from ${providerTraceRecords} where ${providerTraceRecords.traceRef} like any (array['s3-segments-v1:%', 's3-import-v1:%'])`)) return true;
  // Encrypted with a key derived from the master key, unless the tool signing secret is set.
  if (!process.env.PAPERCLIP_TOOL_ACTION_SIGNING_SECRET?.trim() && (await anyRow(db, sql`select 1 from tool_action_requests where signed_arguments is not null`)
    || await anyRow(db, sql`select 1 from tool_mcp_tasks`)
    || await anyRow(db, sql`select 1 from tool_mcp_elicitations where sealed_request_state is not null`))) return true;
  if ((await recoveryFiles()).length > 0) return true;
  for await (const _ of sealedValues(db)) return true;
  return false;
}

/** Every encrypted value in a JSON document. */
function* materialsIn(value: unknown): Generator<Record<string, unknown>> {
  if (!value || typeof value !== "object") return;
  if ((value as Record<string, unknown>).scheme === "local_encrypted_v1") { yield value as Record<string, unknown>; return; }
  for (const inner of Object.values(value)) yield* materialsIn(inner);
}

/** The encrypted values of one row from each table that has any. Looks at every JSON column, so that a place added later is not forgotten here. */
async function* sealedValues(db: Db): AsyncGenerator<Record<string, unknown>> {
  const columns = await db.select({ table: sql<string>`c.oid::regclass::text`, column: sql<string>`quote_ident(a.attname)` })
    .from(sql`pg_class c join pg_attribute a on a.attrelid = c.oid`)
    .where(sql`c.relnamespace = 'public'::regnamespace and c.relkind = 'r' and a.attnum > 0 and not a.attisdropped
      and a.atttypid = 'jsonb'::regtype and has_table_privilege(c.oid, 'select')`);
  const byTable = new Map<string, string[]>();
  for (const { table, column } of columns) byTable.set(table, [...(byTable.get(table) ?? []), column]);
  for (const [table, names] of byTable) {
    const sealed = names.map(name => sql`${sql.raw(name)}::text like ${SEALED}`);
    const [row] = await db.execute<{ found: unknown }>(sql`select json_build_array(${sql.raw(names.join(", "))}) as found from ${sql.raw(table)}
      where ${sql.join(sealed, sql` or `)} limit 1`);
    yield* materialsIn(row?.found);
  }
}

/** The same, and then the sign-in recovery files on this server's own disk. */
async function* everywhere(db: Db): AsyncGenerator<Record<string, unknown>> {
  yield* sealedValues(db);
  for (const file of await recoveryFiles()) yield await recoveryMaterial(file);
}

/** The sign-in recovery files on this server's own disk. */
async function recoveryFiles(): Promise<string[]> {
  const root = idleQuotaRecoveryPath();
  const names = await readdir(root, { recursive: true }).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return [] as string[];
    throw error;
  });
  return names.filter((name) => name.endsWith(".json")).map((name) => join(root, name));
}

async function recoveryMaterial(file: string) {
  const contents = await readFile(file, "utf8");
  try { return JSON.parse(contents) as Record<string, unknown>; }
  catch { return {}; }
}

// Only observe the journal. Replacing it, even after a second read, can clobber a simultaneous sign-in on shared storage.
// An I/O failure is NOT evidence that neither key opens a file. The next successful survey supersedes it.
const fingerprint = (value: string) => createHash("sha256").update(value).digest("hex");
async function surveyRecoveryFiles(writing: string, log: boolean) {
  const recoveryDisk = fingerprint(process.env.PAPERCLIP_RECOVERY_DISK_ID?.trim() || hostname() + ":" + idleQuotaRecoveryPath());
  let olderFiles = 0, unreadableFiles = 0;
  try {
    for (const file of await recoveryFiles()) {
      const key = localEncryptedMasterKeyIdOf(await recoveryMaterial(file));
      if (key === writing) continue;
      if (key) olderFiles++;
      else unreadableFiles++;
      // The CLI shows counts only. The local log identifies the file without printing paths or account identifiers.
      if (log) logger.warn({ fileSha256: fingerprint(file), code: key ? "recovery_old_key" : "recovery_unreadable" },
        "Sign-in recovery file not opened by the writing key");
    }
    return { recoveryDisk, olderFiles, unreadableFiles, filesCheckedAt: sql`clock_timestamp()` };
  } catch (err) {
    logger.warn({ code: failureCode(err) }, "Could not count sign-in recovery files; key retirement must wait");
    return { recoveryDisk, olderFiles: null, unreadableFiles: null, filesCheckedAt: sql`clock_timestamp()` };
  }
}

export const lockMasterKeyRecord = (tx: Pick<Db, "execute">) =>
  tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('secrets_master_keys', 0))`);

/** Why something failed, in a form that can hold no value: an error code or nothing. */
export function failureCode(error: unknown): string {
  for (const one of [(error as { cause?: unknown } | null)?.cause, error]) {
    const code = (one as { code?: unknown } | null | undefined)?.code;
    if (typeof code === "string" && /^[A-Z0-9_]{2,40}$/i.test(code)) return code;
  }
  return "unknown";
}

/** Runs once while the server starts, before anything can seal a value. Refuses to start when the key is lost. */
export async function settleMasterKeyAtStartup(db: Db): Promise<void> {
  const present = localEncryptedMasterKeyPresent();
  // Asked again after the search: another process starting beside this one may just have made the first key and used it.
  if (!present && await sealedDataExists(db) && !localEncryptedMasterKeyPresent()) {
    throw new Error("The secrets master key is missing, and this instance has data sealed with it. Refusing to start, because a new key "
      + "could not open that data. Set PAPERCLIP_SECRETS_MASTER_KEY, or put the key file back (PAPERCLIP_SECRETS_MASTER_KEY_FILE), with the same key as before.");
  }
  try {
    closeLocalEncryptedMasterKeyCreation({ createNow: !present });
  } catch (err) {
    // As before, a new server also starts where the key file can't be written. Until a restart finds a key, it seals nothing.
    logger.warn({ code: failureCode(err) }, "Could not make the secrets master key file; this server can't store secrets until it is restarted with a key");
  }
}

/** One of the newest encrypted values in each place that nearly every used instance has. */
const NEWEST_VALUES = [
  sql`select material from ${companySecretVersions} where material->>'scheme' = 'local_encrypted_v1' order by created_at desc limit 1`,
  sql`select private_key_material as material from ${agentIdentityKeys} order by created_at desc limit 1`,
  sql`select material from ${nativeRunnerCheckpoints} where part = 'header' and material->>'scheme' = 'local_encrypted_v1' order by updated_at desc limit 1`,
  sql`select reference->'material' as material from ${nativeHarnessBackups} order by created_at desc limit 1`,
  sql`select key as material from ${executionWorkspaceSnapshots} where key is not null order by created_at desc limit 1`,
];

/**
 * For an instance that has no record of its keys yet: which of this server's keys open its newest values. `tried` counts
 * the values looked at. The last places are only read when the first ones settle nothing.
 */
async function keysInUse(db: Db, writing: string): Promise<{ tried: number; opens: Set<string> }> {
  const opens = new Set<string>();
  let tried = 0;
  for (const query of NEWEST_VALUES) {
    if (opens.has(writing)) break;
    const [row] = await db.execute<{ material: Record<string, unknown> }>(query);
    if (!row) continue;
    tried += 1;
    const keyId = localEncryptedMasterKeyIdOf(row.material);
    if (keyId) opens.add(keyId);
  }
  // Nothing in the usual places. Then whatever else is encrypted has to open.
  if (tried === 0) {
    for await (const material of everywhere(db)) {
      tried += 1;
      const keyId = localEncryptedMasterKeyIdOf(material);
      if (keyId) opens.add(keyId);
      if (opens.has(writing)) break;
    }
  }
  return { tried, opens };
}

/** A server that has not been seen for this long is gone. Running ones write every half minute. */
export const SERVER_GONE_AFTER_MINUTES = 5;
const SEEN_EVERY_MS = 30_000;

/**
 * Runs once while the server starts, after settleMasterKeyAtStartup and before anything recovers earlier work. Does
 * nothing on an instance that never began to change its key. From the first start with PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY
 * on, it records the keys that have data and refuses to start without one of them. Returns what has to run when the
 * server closes.
 */
export async function registerMasterKeysAtStartup(db: Db): Promise<() => Promise<void>> {
  const nothing = async () => undefined;
  if (!localEncryptedMasterKeyPresent()) return nothing;
  const ids = localEncryptedMasterKeyIds(), writing = ids[0]!, bootId = currentControllerBootId();
  const begun = await db.select({ keyId: secretsMasterKeys.keyId }).from(secretsMasterKeys).where(isNotNull(secretsMasterKeys.keyId));
  if (ids.length === 1 && begun.length === 0) return nothing;
  if (ids.length > 1 && !process.env.PAPERCLIP_TOOL_ACTION_SIGNING_SECRET?.trim()) {
    throw new Error("Set PAPERCLIP_TOOL_ACTION_SIGNING_SECRET before you change the secrets master key. Without it servers sign waiting tool calls with a "
      + "secret derived from their master key, and two servers with different ones would cancel each other's calls. Refusing to start.");
  }
  await db.transaction(async (tx) => {
    // Servers that start at the same moment take turns here.
    await lockMasterKeyRecord(tx);
    const known = await tx.select().from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince));
    if (known.some((row) => row.keyId === writing && row.retiredAt)) {
      throw new Error(`The secrets master key ${writing} was retired. Refusing to start with it as the writing key.`);
    }
    const missing = known.filter((row) => !row.retiredAt && !ids.includes(row.keyId)).map((row) => row.keyId);
    if (missing.length > 0) {
      throw new Error(`This instance has data encrypted with the secrets master key ${missing.join(", ")}, and this server has only ${ids.join(", ")}. `
        + "Refusing to start. Put that key in PAPERCLIP_SECRETS_MASTER_KEY, or in PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY if another one shall encrypt.");
    }
    if (known.length === 0) {
      const { tried, opens } = await keysInUse(tx as unknown as Db, writing);
      if (tried > 0 && opens.size === 0) {
        throw new Error(`None of the secrets master keys ${ids.join(", ")} opens what this instance has encrypted. Refusing to begin a change of the key. `
          + "Set PAPERCLIP_SECRETS_MASTER_KEY to the key used before.");
      }
      // The change began with this very start: the key from before has data and has to stay.
      const before = [...opens].filter((keyId) => keyId !== writing);
      if (before.length) await tx.insert(secretsMasterKeys).values(before.map((keyId) => ({ keyId, writingSince: new Date(0) })));
    }
    if (known[0]?.keyId !== writing) {
      // A reversal invalidates the old cursor, even if another process was still between batches.
      const now = { writingSince: sql`clock_timestamp()`, progress: null, lastReplacedAt: null };
      await tx.insert(secretsMasterKeys).values({ keyId: writing, ...now }).onConflictDoUpdate({ target: secretsMasterKeys.keyId, set: now });
    }
    const cipher = createLocalEncryptedCipher("read");
    setRetiredDerivationRoots(known.flatMap(({ derivationRoot }) => {
      if (!derivationRoot) return [];
      try { return [cipher.decryptBytes(derivationRoot)]; }
      catch {
        logger.error("A retired derivation root could not be opened; some stored traces may be unreadable");
        return [];
      }
    }));
    // Preserve the last possible write time and the last report for each disk, even when the machine is down.
    await tx.execute(sql`delete from ${secretsMasterKeyServers} where boot_id in (select boot_id from (
      select boot_id, coalesce(stopped_at, seen_at) as ended, row_number() over (partition by key_id, recovery_disk order by
        coalesce(stopped_at, seen_at + make_interval(mins => ${SERVER_GONE_AFTER_MINUTES}::int)) desc) as place
      from ${secretsMasterKeyServers}) ended_servers where place > 1 and ended < clock_timestamp() - interval '1 day')`);
    // Counted from the start of the process: what it read before this moment is older than this row.
    const survey = ids.length > 1 && process.env.PAPERCLIP_SECRETS_MASTER_KEY?.trim()
      ? await surveyRecoveryFiles(writing, true) : {};
    await tx.insert(secretsMasterKeyServers).values({ bootId, keyId: writing, ...survey,
      startedAt: sql`clock_timestamp() - make_interval(secs => ${process.uptime()}::float8)`, seenAt: sql`clock_timestamp()` })
      .onConflictDoUpdate({ target: secretsMasterKeyServers.bootId, set: { keyId: writing, ...survey, seenAt: sql`clock_timestamp()`, stoppedAt: null } });
  });
  logger.info({ writes: writing, onlyReads: ids.slice(1) }, "Secrets master keys of this server");

  const note = async (set: { seenAt: SQL } | { stoppedAt: SQL }) => {
    // Read anew each time: a key file can change under a running server, and then it encrypts with that one.
    try {
      const keyId = localEncryptedMasterKeyIds()[0]!;
      const survey = ids.length > 1 && process.env.PAPERCLIP_SECRETS_MASTER_KEY?.trim()
        ? await surveyRecoveryFiles(keyId, false) : {};
      await db.update(secretsMasterKeyServers).set({ ...set, keyId, ...survey }).where(eq(secretsMasterKeyServers.bootId, bootId));
    } catch (err) {
      logger.warn({ code: failureCode(err) }, "Could not note whether this server still uses its secrets master key");
    }
  };
  const closing = new AbortController();
  void (async () => {
    for await (const _ of every(SEEN_EVERY_MS, undefined, { ref: false, signal: closing.signal })) await note({ seenAt: sql`clock_timestamp()` });
  })().catch(() => undefined); // Only ever ends by `closing`.
  return async () => {
    closing.abort();
    await note({ stoppedAt: sql`clock_timestamp()` });
  };
}

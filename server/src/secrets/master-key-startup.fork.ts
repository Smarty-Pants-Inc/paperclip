import { randomUUID } from "node:crypto";
import { open, readdir, readFile, rename, rm } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { setInterval as every } from "node:timers/promises";
import { desc, eq, inArray, sql, type SQL } from "drizzle-orm";
import { agentIdentityKeys, companySecretVersions, executionWorkspaceSnapshots, nativeHarnessBackups, nativeRunnerCheckpoints, providerTraceRecords,
  secretsMasterKeys, secretsMasterKeyServers, type Db } from "@paperclipai/db";
import { syncDirectory } from "../lib/durable-directory.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { idleQuotaRecoveryPath } from "../services/idle-local-work.js";
import { closeLocalEncryptedMasterKeyCreation, createLocalEncryptedCipher, localEncryptedMasterKeyIdOf, localEncryptedMasterKeyIds, localEncryptedMasterKeyPresent,
  setRetiredDerivationRoots } from "./local-encrypted-provider.js";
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

/** Every encrypted value in a JSON document, with the way to it. */
export function* materialsIn(value: unknown, path: string[] = []): Generator<{ path: string[]; material: Record<string, unknown> }> {
  if (!value || typeof value !== "object") return;
  if ((value as Record<string, unknown>).scheme === "local_encrypted_v1") { yield { path, material: value as Record<string, unknown> }; return; }
  for (const [name, inner] of Object.entries(value)) yield* materialsIn(inner, [...path, name]);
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
    for (const { material } of materialsIn(row?.found)) yield material;
  }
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
    for await (const material of sealedValues(db)) {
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
 * Encrypts the sign-in recovery files on this server's own disk again, when an earlier key still encrypts them. Returns
 * how many it could not, so that the earlier key stays.
 */
async function encryptRecoveryFilesAgain(writing: string): Promise<number> {
  let older = 0;
  for (const file of await recoveryFiles()) {
    const temporary = `${file}.${randomUUID()}.tmp`;
    try {
      const text = await readFile(file, "utf8"), material = JSON.parse(text) as Record<string, unknown>;
      if (material.keyId === writing) continue;
      const cipher = createLocalEncryptedCipher("read");
      const handle = await open(temporary, "wx", 0o600);
      try { await handle.writeFile(JSON.stringify(cipher.encryptBytes(cipher.decryptBytes(material)))); await handle.sync(); } finally { await handle.close(); }
      // Another process on the same disk may have settled or replaced the file meanwhile. Its version counts.
      if (await readFile(file, "utf8") === text) { await rename(temporary, file); await syncDirectory(dirname(file)); }
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") continue;
      older += 1;
      logger.warn({ code: failureCode(err), file: basename(file) }, "A sign-in recovery file could not be encrypted again with the current master key");
    } finally { await rm(temporary, { force: true }).catch(() => undefined); }
  }
  return older;
}

/**
 * Runs once while the server starts, after settleMasterKeyAtStartup and before anything recovers earlier work. Refuses to
 * start without a key that still has data, records the key that encrypts from now on, and loads what retired keys' run
 * traces need. Returns what has to run when the server closes.
 */
export async function registerMasterKeysAtStartup(db: Db): Promise<() => Promise<void>> {
  if (!localEncryptedMasterKeyPresent()) return async () => undefined;
  const ids = localEncryptedMasterKeyIds(), writing = ids[0]!, bootId = currentControllerBootId();
  await db.transaction(async (tx) => {
    // Servers that start at the same moment, and the last step of a key change, take turns here.
    await lockMasterKeyRecord(tx);
    let known = await tx.select().from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince));
    const again = known.find((row) => row.keyId === writing);
    if (again?.retiredAt && known[0]!.keyId !== writing) {
      throw new Error(`The secrets master key ${writing} was retired, and the servers encrypt with ${known[0]!.keyId}. Refusing to start. Set PAPERCLIP_SECRETS_MASTER_KEY `
        + `to the current key. To encrypt with the retired one again, first run "secrets-master-key accept-key --key=${writing}".`);
    }
    const missing = known.filter((row) => !row.retiredAt && !ids.includes(row.keyId)).map((row) => row.keyId);
    if (missing.length > 0) {
      if (await sealedDataExists(tx as unknown as Db)) {
        throw new Error(`This instance has data encrypted with the secrets master key ${missing.join(", ")}, and this server has only ${ids.join(", ")}. `
          + "Refusing to start. Put that key in PAPERCLIP_SECRETS_MASTER_KEY, or in PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY if another one shall encrypt. "
          + `If that key is lost for good, run "secrets-master-key accept-key --key=${writing}".`);
      }
      // A key that was made or set and never encrypted anything.
      await tx.delete(secretsMasterKeys).where(inArray(secretsMasterKeys.keyId, missing));
      known = known.filter((row) => !missing.includes(row.keyId));
    }
    if (known.length === 0) {
      const { tried, opens } = await keysInUse(tx as unknown as Db, writing);
      if (tried > 0 && opens.size === 0) {
        throw new Error(`The secrets master key ${ids.join(", ")} does not open this instance's newest encrypted values. Refusing to start, because it is `
          + "the wrong key. Set PAPERCLIP_SECRETS_MASTER_KEY, or PAPERCLIP_SECRETS_MASTER_KEY_FILE, to the key used before. "
          + `If that key is lost for good, run "secrets-master-key accept-key --key=${writing}".`);
      }
      // The change began with this very start: the key from before has data and has to stay until it is retired.
      const before = [...opens].filter((keyId) => keyId !== writing);
      if (before.length) await tx.insert(secretsMasterKeys).values(before.map((keyId) => ({ keyId, writingSince: new Date(0) })));
    }
    if (known[0]?.keyId !== writing) await recordWritingKey(tx, writing);
    const cipher = createLocalEncryptedCipher("read");
    setRetiredDerivationRoots(known.flatMap((row) => {
      if (!row.derivationRoot || row.keyId === writing) return [];
      try { return [cipher.decryptBytes(row.derivationRoot)]; } catch {
        // Old run traces are no reason to keep the whole server down.
        logger.error({ key: row.keyId }, "Run traces from the time of a retired secrets master key can't be opened any more");
        return [];
      }
    }));
    // One row for each start would pile up. What an earlier key needs is kept until that key is retired.
    await tx.delete(secretsMasterKeyServers).where(sql`${secretsMasterKeyServers.keyId} = ${writing}
      and coalesce(${secretsMasterKeyServers.stoppedAt}, ${secretsMasterKeyServers.seenAt}) < clock_timestamp() - interval '1 day'`);
    // Counted from the start of the process: what it read before this moment is older than this row.
    await tx.insert(secretsMasterKeyServers).values({ bootId, keyId: writing,
      startedAt: sql`clock_timestamp() - make_interval(secs => ${process.uptime()}::float8)`, seenAt: sql`clock_timestamp()` })
      .onConflictDoUpdate({ target: secretsMasterKeyServers.bootId, set: { keyId: writing, seenAt: sql`clock_timestamp()`, stoppedAt: null } });
  });
  const olderFiles = await encryptRecoveryFilesAgain(writing).catch((err: unknown) => {
    logger.warn({ code: failureCode(err) }, "The sign-in recovery files could not be looked through");
    return 1;
  });
  if (olderFiles > 0) await db.update(secretsMasterKeyServers).set({ olderFiles }).where(eq(secretsMasterKeyServers.bootId, bootId));
  logger.info({ writes: writing, onlyReads: ids.slice(1) }, "Secrets master keys of this server");

  const own = eq(secretsMasterKeyServers.bootId, bootId);
  const note = async (set: { seenAt: SQL } | { stoppedAt: SQL }) => {
    // Read anew each time: a key file can change under a running server, and then it encrypts with that one.
    try { await db.update(secretsMasterKeyServers).set({ ...set, keyId: localEncryptedMasterKeyIds()[0]! }).where(own); } catch (err) {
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

/** One at a time: starting servers, the operator's commands and the last step. Held until the transaction ends. */
export async function lockMasterKeyRecord(tx: Pick<Db, "execute">): Promise<void> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('secrets_master_keys', 0))`);
}

/** A new writing key, or the way back to an earlier one: older values have to be gone through from the beginning. */
export async function recordWritingKey(tx: Pick<Db, "insert">, keyId: string): Promise<void> {
  const now = { writingSince: sql`clock_timestamp()`, retiredAt: null, derivationRoot: null, progress: null, lastReplacedAt: null };
  await tx.insert(secretsMasterKeys).values({ keyId, ...now }).onConflictDoUpdate({ target: secretsMasterKeys.keyId, set: now });
}

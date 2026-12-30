import { sql, type SQL } from "drizzle-orm";
import { companySecretVersions, nativeRunnerCheckpoints, providerTraceRecords, type Db } from "@paperclipai/db";
import { closeLocalEncryptedMasterKeyCreation, localEncryptedMasterKeyPresent } from "./local-encrypted-provider.js";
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
  if (await anyRow(db, sql`select 1 from ${providerTraceRecords} where ${providerTraceRecords.traceRef} like 's3-segments-v1:%'`)) return true;
  // Then every JSON column there is, so that a place added later is not forgotten here.
  const columns = await db.select({ table: sql<string>`c.oid::regclass::text`, column: sql<string>`quote_ident(a.attname)` })
    .from(sql`pg_class c join pg_attribute a on a.attrelid = c.oid`)
    .where(sql`c.relnamespace = 'public'::regnamespace and c.relkind = 'r' and a.attnum > 0 and not a.attisdropped
      and a.atttypid = 'jsonb'::regtype`);
  const byTable = new Map<string, string[]>();
  for (const { table, column } of columns) byTable.set(table, [...(byTable.get(table) ?? []), column]);
  for (const [table, names] of byTable) {
    const sealed = names.map(name => sql`${sql.raw(name)}::text like ${SEALED}`);
    if (await anyRow(db, sql`select 1 from ${sql.raw(table)} where ${sql.join(sealed, sql` or `)}`)) return true;
  }
  return false;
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
    logger.warn({ err }, "Could not make the secrets master key file; this server can't store secrets until it is restarted with a key");
  }
}

import { randomUUID } from "node:crypto";
import { desc, eq, inArray, is, ne, sql, type SQL } from "drizzle-orm";
import { getTableConfig, PgTable } from "drizzle-orm/pg-core";
import * as product from "@paperclipai/db";
import { controllerInstances, secretsMasterKeys, secretsMasterKeyServers, type Db } from "@paperclipai/db";
import { tryAcquireAdvisoryLockOnHandle } from "../services/session-advisory-lock.js";
import { controllerInstanceEffectiveExpirySql } from "../services/controller-instance-lease.js";
import { lockMasterKeyRecord, materialsIn, recordWritingKey, SERVER_GONE_AFTER_MINUTES } from "./master-key-startup.fork.js";
import { createLocalEncryptedCipher, localEncryptedDerivationRoots, localEncryptedMasterKeyIds } from "./local-encrypted-provider.js";

// Fork. The second half of a change of the secrets master key: every server already encrypts with the new key and still
// reads the old one. This encrypts what the old key encrypted again, while the servers work, in short transactions.
// It handles keys and ciphertext only: nothing it returns or throws holds a value.

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Material = Record<string, unknown>;
type Column = { name: string; type: string };
type Table = { name: string; key: Column[]; columns: string[]; hasUpdatedAt: boolean; hasCompany: boolean; writable: boolean };
type TableProgress = { after: string[] | null; done: boolean; again: string[][] };
type Progress = { owner: string; tables: Record<string, TableProgress> };
export type RoundResult = { sealedAgain: number; unreadable: number; leftForLater: number; stopped: boolean };
export type Remaining = { table: string; values: number; unreadable: number };

const SCHEME = "local_encrypted_v1";
const PAGE_ROWS = 200, BATCH_ROWS = 50, BATCH_BYTES = 4 * 1024 * 1024;
// Each replaced value copies the whole document inside the database, so one statement replaces only a few.
// A second statement on the same row costs a check of its foreign keys; nearly every row needs only one.
const VALUES_PER_UPDATE = 20;
// Text held back while a turn runs. Only the newest event of a running turn is ever opened, so finished turns are left as they are.
const LEFT_OUT = new Set(["heartbeat_run_events"]);

const raw = (text: string) => sql.raw(text);
const list = (parts: SQL[]) => sql.join(parts, sql`, `);

const OWN_TABLES = new Set(Object.values(product).flatMap((value) => is(value, PgTable) ? [getTableConfig(value).name] : []));

/** Every table with a JSON column that this role may read. Of our own tables it has to read and change each one. */
async function tablesWithJson(db: Db): Promise<Table[]> {
  const rows = await db.execute<Omit<Table, "key"> & { plainName: string; readable: boolean; key: Column[] | null }>(sql`
    select c.oid::regclass::text as name, c.relname::text as "plainName",
      has_table_privilege(c.oid, 'select') as readable, has_table_privilege(c.oid, 'update') as writable,
      exists (select 1 from pg_attribute a where a.attrelid = c.oid and a.attname = 'company_id' and not a.attisdropped) as "hasCompany",
      (select json_agg(quote_ident(a.attname) order by a.attnum) from pg_attribute a
        where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped and a.atttypid = 'jsonb'::regtype) as columns,
      (select json_agg(json_build_object('name', quote_ident(a.attname), 'type', format_type(a.atttypid, a.atttypmod)) order by k.place)
        from pg_index i cross join lateral unnest(i.indkey) with ordinality as k(attnum, place)
        join pg_attribute a on a.attrelid = c.oid and a.attnum = k.attnum where i.indrelid = c.oid and i.indisprimary) as key,
      exists (select 1 from pg_attribute a where a.attrelid = c.oid and a.attname = 'updated_at' and not a.attisdropped) as "hasUpdatedAt"
    from pg_class c where c.relnamespace = 'public'::regnamespace and c.relkind = 'r'
      and exists (select 1 from pg_attribute a where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped and a.atttypid = 'jsonb'::regtype)
    order by 1`);
  const closed = rows.filter((row) => OWN_TABLES.has(row.plainName) && !(row.readable && row.writable)).map((row) => row.name);
  if (closed.length > 0) throw new MasterKeyChangeRefused(`This database role may not read and change ${closed.join(", ")}. Use the role of the servers, with both rights on every table.`);
  // Another program's table in the same schema: left alone when it is closed to us, counted when it can be read.
  return rows.filter((row) => row.readable && !LEFT_OUT.has(row.name)).map((row) => ({ ...row, key: row.key ?? [] }));
}

/** How many values in these columns of a row were not encrypted with the key named `keyId`. */
const olderValues = (table: Table, keyId: string) => sql.join(table.columns.map((column) => sql`case when ${raw(column)}::text like ${`%"scheme": "${SCHEME}"%`}
  then (select count(*)::int from jsonb_path_query(${raw(column)}, ${`strict $.** ? (@.scheme == "${SCHEME}")`}::jsonpath, silent => true) as m(v)
    where m.v->>'keyId' is distinct from ${keyId}) else 0 end`), sql` + `);

/** A row that work under way compares as a whole, or may write back. It is left for a later round. */
function busy(table: Table, quietMinutes: number): SQL {
  const rules: SQL[] = [];
  // Saves of a running agent are only ever replaced under a row lock, never compared.
  if (table.hasUpdatedAt && table.name !== "native_runner_checkpoints") {
    rules.push(sql`coalesce(t.updated_at > now() - make_interval(mins => ${quietMinutes}::int), false)`);
  }
  if (table.name === "execution_workspace_snapshots") rules.push(sql`(t.status = 'pending' and t.created_at > now() - interval '1 day')`);
  if (table.name === "execution_workspaces") {
    // An import under way keeps a sum over the whole record and compares it when it goes on.
    rules.push(sql`coalesce(t.metadata ? 'remoteWorkspaceMigration', false)`);
    rules.push(sql`exists (select 1 from heartbeat_runs r where r.company_id = t.company_id and r.context_snapshot ? 'executionWorkspaceId'
      and r.context_snapshot->>'executionWorkspaceId' = t.id::text and r.status in ('queued', 'running', 'scheduled_retry'))`);
  }
  return rules.length ? sql.join(rules, sql` or `) : sql`false`;
}

const keyValues = (table: Table, key: string[]) => list(key.map((value, i) => sql`${value}::${raw(table.key[i]!.type)}`));
const keyColumns = (table: Table, prefix = "") => list(table.key.map((column) => raw(`${prefix}${column.name}`)));
const keyAsText = (table: Table) => sql`json_build_array(${list(table.key.map((column) => raw(`t.${column.name}::text`)))})`;

const keyIn = (table: Table, keys: string[][]) => sql`(${keyColumns(table, "t.")}) in (${list(keys.map((key) => sql`(${keyValues(table, key)})`))})`;

type PageRow = { key: string[]; bytes: number; older: number; busy: boolean };
async function readPage(db: Db, table: Table, writing: string, quietMinutes: number, where: SQL, limit: number): Promise<PageRow[]> {
  const size = sql.join(table.columns.map((column) => sql`coalesce(pg_column_size(${raw(`t.${column}`)}), 0)`), sql` + `);
  return [...await db.execute<PageRow>(sql`select ${keyAsText(table)} as key, (${size})::int as bytes,
    (${olderValues(table, writing)}) as older, (${busy(table, quietMinutes)}) as busy
    from ${raw(table.name)} t where ${where} order by ${keyColumns(table, "t.")} limit ${limit}`)];
}

export class MasterKeyChangeRefused extends Error {}
export class MasterKeyChangeTakenOver extends Error {
  constructor() { super("Another run of this program has started and goes on from here."); }
}

/** The key that encrypts, once the servers' own record agrees that it is this one. */
export async function writingKey(db: Db | Tx) {
  const ids = localEncryptedMasterKeyIds();
  const [newest] = await db.select().from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince)).limit(1);
  if (!newest) throw new MasterKeyChangeRefused("No server has recorded its secrets master key yet. Start the servers with this version first.");
  if (newest.keyId !== ids[0]) {
    throw new MasterKeyChangeRefused(`This program would encrypt with ${ids[0]}, but the server that started last encrypts with ${newest.keyId}. Give both the same keys.`);
  }
  return { ids, writing: ids[0]!, record: newest };
}

type Server = { bootId: string; keyId: string | null; startedAt: string; olderFiles: number };
/**
 * Servers that still run, as far as the database can show: by their own notes, by the lease of a release without notes,
 * and by their open connections, which carry the server's id. An idle server lets its lease lapse while it lives on.
 */
async function runningServers(db: Db | Tx): Promise<Server[]> {
  return [...await db.execute<Server>(sql`
    with connected as (select substr(application_name, 11) as boot_id, min(backend_start) as since from pg_stat_activity
      where datname = current_database() and application_name like 'paperclip:%' group by 1)
    select boot_id as "bootId", key_id as "keyId", started_at::text as "startedAt", older_files as "olderFiles" from secrets_master_key_servers s
      where (stopped_at is null and seen_at > clock_timestamp() - make_interval(mins => ${SERVER_GONE_AFTER_MINUTES}::int))
        or exists (select 1 from connected c where c.boot_id = s.boot_id)
    union all select boot_id, null, min(since)::text, 0 from (
      select boot_id, coalesce(since, now()) as since from connected
      union all select ${controllerInstances.bootId}, ${controllerInstances.startedAt} from ${controllerInstances}
        where ${controllerInstances.stoppedAt} is null and ${controllerInstances.fencedAt} is null and ${controllerInstanceEffectiveExpirySql()} > clock_timestamp()
      ) o where not exists (select 1 from secrets_master_key_servers s where s.boot_id = o.boot_id) group by boot_id`)];
}

/** Every running server has to encrypt with the same key as this program. Otherwise older values keep coming. */
export async function assertServersWriteWith(db: Db | Tx, writing: string): Promise<Server[]> {
  const servers = await runningServers(db), others = servers.filter((server) => server.keyId !== writing);
  if (others.length > 0) {
    throw new MasterKeyChangeRefused(`${others.length} running servers do not encrypt with ${writing} yet (${others.map((server) => server.keyId ?? "an older release").join(", ")}). `
      + `Restart them first. A server that was killed counts as gone after ${SERVER_GONE_AFTER_MINUTES} minutes.`);
  }
  return servers;
}

/** Encrypts one row's older values again. Runs inside the caller's transaction, which holds the row. */
async function sealRow(tx: Tx, table: Table, key: string[], row: Record<string, unknown>, writing: string,
  cipher: ReturnType<typeof createLocalEncryptedCipher>, result: RoundResult) {
  let columns = new Map<string, SQL>(), values = 0;
  const save = async () => {
    if (columns.size) {
      const sets = [...columns].map(([column, value]) => sql`${raw(column)} = ${value}`);
      // The row has to be the one that was read, in the same company.
      const company = table.hasCompany ? sql` and company_id is not distinct from ${row.company as string | null}::uuid` : sql``;
      const changed = await tx.execute(sql`update ${raw(table.name)} set ${list(sets)} where (${keyColumns(table)}) = (${keyValues(table, key)})${company} returning 1`);
      if (changed.length !== 1) throw new Error("master_key_change_row_lost");
    }
    columns = new Map();
    values = 0;
  };
  for (const [i, column] of table.columns.entries()) {
    for (const { path, material } of materialsIn(row[`c${i}`])) {
      if (material.keyId === writing) continue;
      let again: Material;
      try {
        const plain = cipher.decryptBytes(material);
        // Other fields beside the encrypted value, such as the broker of a Google token, stay with it.
        again = { ...material, ...cipher.encryptBytes(plain) };
        // The old value goes for good with this update, so the new one has to open first.
        if (!cipher.decryptBytes(again).equals(plain)) throw new Error("not the same");
        plain.fill(0);
      } catch { result.unreadable += 1; continue; }
      const value = sql`${JSON.stringify(again)}::jsonb`;
      // Only the value itself is replaced. The document around it stays as the database has it.
      columns.set(column, path.length === 0 ? value
        : sql`jsonb_set(${columns.get(column) ?? raw(column)}, array[${list(path.map((step) => sql`${step}`))}]::text[], ${value}, false)`);
      result.sealedAgain += 1;
      if (++values === VALUES_PER_UPDATE) await save();
    }
  }
  await save();
}

export type RoundOptions = { quietMinutes?: number; megabytesPerSecond?: number; signal?: AbortSignal; onTable?: (table: string, sealedAgain: number) => void };

/**
 * Goes once through every table and encrypts older values again. Its place is saved with each batch, so a run that was
 * stopped or killed goes on from there. Rows in use are left and counted; the next call looks at those alone. A call
 * after a finished round starts a new one.
 */
export async function sealAgainRound(db: Db, options: RoundOptions = {}): Promise<RoundResult> {
  const quietMinutes = options.quietMinutes ?? 10, bytesPerMs = (options.megabytesPerSecond ?? 20) * 1024 * 1024 / 1000;
  const { writing, record } = await writingKey(db);
  await assertServersWriteWith(db, writing);
  const owner = randomUUID(), cipher = createLocalEncryptedCipher("read");
  const saved = record.progress as Progress | null;
  const progress: Progress = { owner, tables: saved?.tables ?? {} };
  const result: RoundResult = { sealedAgain: 0, unreadable: 0, leftForLater: 0, stopped: false };
  await db.update(secretsMasterKeys).set({ progress }).where(eq(secretsMasterKeys.keyId, writing));

  /** Runs one batch and saves the place in the same transaction. */
  const step = (work: (tx: Tx) => Promise<void>) => db.transaction(async (tx) => {
    // Beside other batches, but never beside a server that starts or the last step: those see all of a batch or nothing.
    await tx.execute(sql`select pg_advisory_xact_lock_shared(hashtextextended('secrets_master_keys', 0))`);
    const [held] = await tx.select().from(secretsMasterKeys).where(eq(secretsMasterKeys.keyId, writing)).for("update");
    if ((held?.progress as Progress | null)?.owner !== owner) throw new MasterKeyChangeTakenOver();
    // A server that started meanwhile may have made another key the writing one. Then this program would work against it.
    const [newest] = await tx.select({ keyId: secretsMasterKeys.keyId }).from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince)).limit(1);
    if (newest?.keyId !== writing) throw new MasterKeyChangeRefused(`The servers encrypt with ${newest?.keyId} now, so encrypting again with ${writing} has stopped.`);
    const before = result.sealedAgain;
    await work(tx);
    await tx.update(secretsMasterKeys).set({ progress, ...(result.sealedAgain > before ? { lastReplacedAt: sql`clock_timestamp()` } : {}) }).where(eq(secretsMasterKeys.keyId, writing));
  });
  const pause = async (bytes: number) => {
    if (bytesPerMs > 0 && Number.isFinite(bytesPerMs)) await new Promise((resolve) => setTimeout(resolve, bytes / bytesPerMs));
  };

  for (const table of await tablesWithJson(db)) {
    if (table.key.length === 0 || !table.writable) continue; // olderValuesLeft counts these, and the old key then stays.
    const place = progress.tables[table.name] ??= { after: null, done: false, again: [] };
    const before = result.sealedAgain;

    /** Handles rows in small batches. `advance` moves the place past a batch and is saved in the same transaction. */
    const handle = async (page: PageRow[], advance: (batch: PageRow[]) => void) => {
      for (let from = 0; from < page.length;) {
        if (options.signal?.aborted) { result.stopped = true; return; }
        let to = from, bytes = 0, work = 0;
        while (to < page.length && work < BATCH_ROWS && (to === from || bytes + page[to]!.bytes <= BATCH_BYTES)) {
          bytes += page[to]!.bytes;
          if (page[to]!.older > 0 && !page[to]!.busy) work += 1;
          to += 1;
        }
        const batch = page.slice(from, to);
        await step(async (tx) => {
          const todo: PageRow[] = [], held = new Set<string>();
          for (const row of batch) {
            if (row.older === 0 || row.busy) continue;
            // Reopening or closing a work folder reads its record, works, and compares it. It holds this lock meanwhile.
            if (table.name === "execution_workspaces" && !await tryAcquireAdvisoryLockOnHandle(tx, `execution_workspace_lifecycle:${row.key[0]}`)) continue;
            todo.push(row);
          }
          if (todo.length) {
            const rows = await tx.execute<Record<string, unknown> & { key: string[] }>(sql`
              select ${keyAsText(table)} as key, ${table.hasCompany ? sql`t.company_id::text` : sql`null`} as company,
                ${list(table.columns.map((column, n) => sql`t.${raw(column)} as ${raw(`c${n}`)}`))} from ${raw(table.name)} t
              where ${keyIn(table, todo.map((row) => row.key))} and not (${busy(table, quietMinutes)}) for update of t skip locked`);
            for (const row of rows) {
              held.add(JSON.stringify(row.key));
              await sealRow(tx, table, row.key, row, writing, cipher, result);
            }
          }
          advance(batch);
          // In use, or locked by somebody at this moment.
          place.again.push(...batch.filter((row) => row.older > 0 && !held.has(JSON.stringify(row.key))).map((row) => row.key));
        });
        await pause(bytes);
        from = to;
      }
    };

    // First the rows an earlier round left, each once. A row deleted since then drops out of the list.
    for (let open = place.again.length; open > 0 && !result.stopped;) {
      const keys = place.again.slice(0, Math.min(open, BATCH_ROWS));
      const found = await readPage(db, table, writing, quietMinutes, keyIn(table, keys), keys.length);
      const gone = new Set(keys.map((key) => JSON.stringify(key)));
      for (const row of found) gone.delete(JSON.stringify(row.key));
      if (gone.size) await step(async () => { place.again = place.again.filter((key) => !gone.has(JSON.stringify(key))); });
      await handle(found, (batch) => {
        const taken = new Set(batch.map((row) => JSON.stringify(row.key)));
        place.again = place.again.filter((key) => !taken.has(JSON.stringify(key)));
      });
      open -= keys.length;
    }
    while (!place.done && !result.stopped) {
      const page = await readPage(db, table, writing, quietMinutes,
        place.after ? sql`(${keyColumns(table, "t.")}) > (${keyValues(table, place.after)})` : sql`true`, PAGE_ROWS);
      if (page.length === 0) await step(async () => { place.done = true; });
      else await handle(page, (batch) => { place.after = batch.at(-1)!.key; });
    }
    result.leftForLater += place.again.length;
    options.onTable?.(table.name, result.sealedAgain - before);
    if (result.stopped) break;
  }
  // A finished round forgets its place, so that the next one looks at every row again: a row that was already passed can
  // get an older value back, from work that had read it before.
  if (!result.stopped && result.leftForLater === 0) await step(async () => { progress.tables = {}; });
  return result;
}

/**
 * Reads everything once, whatever an earlier round noted, and counts the values the writing key did not encrypt.
 * `unreadable` ones open with none of this server's keys, so no key it has is needed for them.
 */
export async function olderValuesLeft(db: Db): Promise<Remaining[]> {
  const { writing } = await writingKey(db);
  const cipher = createLocalEncryptedCipher("read"), left: Remaining[] = [];
  for (const table of await tablesWithJson(db)) {
    if (table.key.length === 0) {
      const [row] = await db.execute<{ values: number }>(sql`select coalesce(sum(${olderValues(table, writing)}), 0)::int as values from ${raw(table.name)} t`);
      if (row!.values > 0) left.push({ table: table.name, values: row!.values, unreadable: 0 });
      continue;
    }
    const count: Remaining = { table: table.name, values: 0, unreadable: 0 };
    for (let after: string[] | null = null; ;) {
      const page: PageRow[] = await readPage(db, table, writing, 0, after ? sql`(${keyColumns(table, "t.")}) > (${keyValues(table, after)})` : sql`true`, PAGE_ROWS);
      if (page.length === 0) break;
      for (const { key } of page.filter((row) => row.older > 0)) {
        const [row] = await db.execute<Record<string, unknown>>(sql`
          select ${list(table.columns.map((column, n) => sql`t.${raw(column)} as ${raw(`c${n}`)}`))} from ${raw(table.name)} t where ${keyIn(table, [key])}`);
        for (const { material } of materialsIn(Object.values(row ?? {}))) {
          if (material.keyId === writing) continue;
          count.values += 1;
          try { cipher.decryptBytes(material).fill(0); } catch { count.unreadable += 1; }
        }
      }
      after = page.at(-1)!.key;
    }
    if (count.values > 0) left.push(count);
  }
  return left;
}

/**
 * The last step: from here on servers may start without the earlier keys. It refuses while a value, a running turn, a
 * moved saved state or a server can still need one. Keeps what the retired keys' run traces need, encrypted with the
 * writing key.
 */
export async function retireReadOnlyKeys(db: Db): Promise<{ retired: string[]; unreadable: number }> {
  const check = async (handle: Db | Tx) => {
    const { ids, writing, record } = await writingKey(handle);
    const known = await handle.select().from(secretsMasterKeys);
    const unused = ids.filter((keyId) => !known.some((row) => row.keyId === keyId));
    if (unused.length > 0) throw new MasterKeyChangeRefused(`${unused.join(", ")} never encrypted anything here, so it can't be the key from before. Check PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY.`);
    const retiring = known.filter((row) => !row.retiredAt && row.keyId !== writing).map((row) => row.keyId);
    if (retiring.length === 0) throw new MasterKeyChangeRefused("There is no earlier key left to retire.");
    const absent = retiring.filter((keyId) => !ids.includes(keyId));
    if (absent.length > 0) throw new MasterKeyChangeRefused(`Keep ${absent.join(", ")} in PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY for this step. Without it nobody can tell what still needs it.`);
    // A server can write back what it read before the program replaced it, such as the end of a long save or a Stop.
    const servers = await assertServersWriteWith(handle, writing);
    const early = record.lastReplacedAt ? servers.filter((server) => new Date(server.startedAt) <= record.lastReplacedAt!).length : 0;
    if (early > 0) {
      throw new MasterKeyChangeRefused(`${early} running servers started before the last value was encrypted again (${record.lastReplacedAt!.toISOString()}). `
        + "They can still write an older value back. Restart them, keep both keys, then run this again.");
    }
    const files = servers.reduce((sum, server) => sum + Number(server.olderFiles), 0);
    if (files > 0) throw new MasterKeyChangeRefused(`${files} sign-in recovery files on the servers' own disks could not be encrypted again. Each server's log names them. Make them writable and restart that server.`);
    // What a turn stored on a server with an earlier key is not replaced, and it may need it until it ends. A moved
    // saved state holds values of its time in a file that this program does not reach.
    const [since] = await handle.execute<{ at: string; turns: number; moved: number }>(sql`
      with last as (select greatest(${record.writingSince.toISOString()}::timestamptz, max(coalesce(stopped_at, seen_at + make_interval(mins => ${SERVER_GONE_AFTER_MINUTES}::int)))) as at
        from secrets_master_key_servers where key_id <> ${writing})
      select last.at::text as at,
        (select count(*)::int from heartbeat_runs where status = 'running' and coalesce(started_at, created_at) < last.at) as turns,
        (select count(*)::int from native_runner_checkpoints where part = 'moved' and updated_at < last.at) as moved from last`);
    if (since!.turns > 0) throw new MasterKeyChangeRefused(`${since!.turns} running turns began while a server still encrypted with an earlier key (until ${since!.at}). The key has to stay until they have ended.`);
    if (since!.moved > 0) throw new MasterKeyChangeRefused(`${since!.moved} saved states were moved out of the database under an earlier key (until ${since!.at}). Put them back first.`);
    return { retiring, writing };
  };
  const { writing } = await check(db);
  const left = await olderValuesLeft(db);
  const needed = left.reduce((sum, row) => sum + row.values - row.unreadable, 0);
  if (needed > 0) throw new MasterKeyChangeRefused(`${needed} values still need an earlier key than ${writing}: ${left.map((row) => `${row.table} ${row.values - row.unreadable}`).join(", ")}.`);
  const roots = localEncryptedDerivationRoots(), cipher = createLocalEncryptedCipher("read");
  const retired = await db.transaction(async (tx) => {
    // Counting takes a while. Under this lock no server can start, so what is checked now still holds at the commit.
    await lockMasterKeyRecord(tx);
    const { retiring } = await check(tx);
    for (const keyId of retiring) {
      await tx.update(secretsMasterKeys).set({ retiredAt: new Date(), derivationRoot: cipher.encryptBytes(roots.get(keyId)!), progress: null })
        .where(eq(secretsMasterKeys.keyId, keyId));
    }
    await tx.delete(secretsMasterKeyServers).where(ne(secretsMasterKeyServers.keyId, writing));
    return retiring;
  });
  return { retired, unreadable: left.reduce((sum, row) => sum + row.unreadable, 0) };
}

/**
 * For an instance whose earlier key is lost for good, and for going back to a retired one. What a lost key encrypted can't
 * be opened any more, with or without this. From here on servers start with the key that is named, and the record no
 * longer asks for the lost one.
 */
export async function acceptKey(db: Db, keyId: string): Promise<{ accepted: string; givenUp: string[]; tracesGivenUp: string[] }> {
  const ids = localEncryptedMasterKeyIds();
  if (keyId !== ids[0]) throw new MasterKeyChangeRefused(`PAPERCLIP_SECRETS_MASTER_KEY is ${ids[0]} here, not ${keyId}.`);
  return db.transaction(async (tx) => {
    await lockMasterKeyRecord(tx);
    const known = await tx.select().from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince));
    const givenUp = known.filter((row) => !row.retiredAt && !ids.includes(row.keyId)).map((row) => row.keyId);
    if (givenUp.length > 0) {
      const others = (await runningServers(tx)).filter((server) => server.keyId !== keyId);
      if (others.length > 0) throw new MasterKeyChangeRefused(`${others.length} running servers still encrypt with another key (${others.map((server) => server.keyId ?? "an older release").join(", ")}), so it isn't lost. Take it from there.`);
      await tx.update(secretsMasterKeys).set({ retiredAt: new Date(), progress: null }).where(inArray(secretsMasterKeys.keyId, givenUp));
    }
    // What an earlier change kept for old run traces was encrypted with the lost key, too.
    const cipher = createLocalEncryptedCipher("read"), tracesGivenUp: string[] = [];
    for (const row of known) {
      if (!row.derivationRoot) continue;
      try { cipher.decryptBytes(row.derivationRoot).fill(0); } catch { tracesGivenUp.push(row.keyId); }
    }
    if (tracesGivenUp.length > 0) await tx.update(secretsMasterKeys).set({ derivationRoot: null }).where(inArray(secretsMasterKeys.keyId, tracesGivenUp));
    if (known[0]?.keyId !== keyId) await recordWritingKey(tx, keyId);
    return { accepted: keyId, givenUp, tracesGivenUp };
  });
}

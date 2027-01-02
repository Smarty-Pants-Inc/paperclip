import { randomUUID } from "node:crypto";
import { desc, eq, sql, type SQL } from "drizzle-orm";
import { secretsMasterKeys, type Db } from "@paperclipai/db";
import { tryAcquireAdvisoryLockOnHandle } from "../services/session-advisory-lock.js";
import { lockMasterKeyRecord, SERVER_GONE_AFTER_MINUTES } from "./master-key-startup.fork.js";
import { assertServersWriteWith, MasterKeyChangeRefused, writingKey } from "./master-key-servers.fork.js";
import { createLocalEncryptedCipher, localEncryptedDerivationRoots } from "./local-encrypted-provider.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Material = Record<string, unknown>;
type Column = { name: string; type: string };
type Table = { name: string; key: Column[]; columns: string[]; hasUpdatedAt: boolean; company: string };
type TableProgress = { after: string[] | null; done: boolean; again: string[][] };
type Progress = { owner: string; tables: Record<string, TableProgress> };
export type RoundResult = { sealedAgain: number; unreadable: number; leftForLater: number; stopped: boolean };
const SCHEME = "local_encrypted_v1";
const PAGE_ROWS = 200, BATCH_ROWS = 50, BATCH_BYTES = 4 * 1024 * 1024;
const VALUES_PER_UPDATE = 20; // Bound the number of whole-document copies PostgreSQL holds at once.
const raw = (text: string) => sql.raw(text);
const list = (parts: SQL[]) => sql.join(parts, sql`, `);

// Fork. Only product columns containing local-encrypted material. Never search arbitrary user JSON or other applications.
// Finished event rows and object-store traces stay byte for byte as written. See the turn fence and trace roots below.
const inventory: Record<string, string[]> = {
  company_secret_versions: ["material"],
  company_secret_proposals: ["value_ciphertext"],
  agent_identity_keys: ["private_key_material"],
  company_workload_identity_keys: ["private_key_material"],
  primary_agent_link_signing_keys: ["private_key_material"],
  agent_setup_progress: ["encrypted_oauth_client"],
  google_pending_revocations: ["token_material"],
  mcp_event_subscriptions: ["delivery_material"],
  native_runner_checkpoints: ["material"],
  native_harness_backups: ["reference"],
  native_provider_artifacts: ["reference"],
  execution_workspace_snapshots: ["key", "metadata"],
  execution_workspaces: ["metadata"],
  heartbeat_runs: ["context_snapshot", "result_json"],
  chat_actions: ["result"],
  chat_teams_file_transfers: ["private_state"],
};

// File-backed event copies are optional on earlier schemas. Include their key envelopes when present.
async function inventoryOn(db: Db) {
  const tables = { ...inventory };
  for (const { name, column } of await db.execute<{ name: string; column: string }>(sql`
    select c.relname as name, quote_ident(a.attname) as column from pg_class c join pg_attribute a on a.attrelid = c.oid
    where c.relnamespace = 'public'::regnamespace and c.relname in ('heartbeat_run_event_copies','heartbeat_run_event_shortenings')
    and not a.attisdropped and a.attnum > 0 and a.atttypid = 'jsonb'::regtype`)) (tables[name] ??= []).push(column);
  const rows = await db.execute<{ name: string; allowed: boolean; updated: boolean }>(sql`
    select c.relname as name, has_table_privilege(c.oid, 'select') and has_table_privilege(c.oid, 'update') as allowed,
      exists(select from pg_attribute a where a.attrelid = c.oid and a.attname = 'updated_at' and not a.attisdropped) as updated
    from pg_class c where c.relnamespace = 'public'::regnamespace and c.relname in (${list(Object.keys(tables).map(name => sql`${name}`))})`);
  if (rows.length !== Object.keys(tables).length || rows.some(row => !row.allowed)) throw new MasterKeyChangeRefused("missing_table_or_permission");
  return rows.map(({ name, updated }) => {
    const key = name === "native_runner_checkpoints" ? [{ name: "run_id", type: "uuid" }, { name: "part", type: "text" }]
      : [{ name: name === "agent_identity_keys" ? "agent_id" : name.startsWith("heartbeat_run_event_") ? "run_id" : "id",
        type: name === "mcp_event_subscriptions" ? "text" : "uuid" }];
    return { name, key, columns: tables[name]!, hasUpdatedAt: updated };
  }).sort((a, b) => a.name.localeCompare(b.name));
}

// Enumerate owner IDs only (including retained backups with no remaining company row). Every payload query, lock,
// retry and write below has one owner. Secret versions belong to the company through the parent secret.
async function* scopes(db: Db) {
  for (const table of await inventoryOn(db)) {
    const owners = table.name === "company_secret_versions" ? "company_secrets" : table.name;
    const companies = await db.execute<{ company: string }>(sql`select distinct company_id as company from ${raw(owners)} order by company_id`);
    for (const { company } of companies) yield { ...table, company };
  }
}

function scope(table: Table) {
  if (table.name === "company_secret_versions") {
    return sql`exists (select from company_secrets s where s.id = t.secret_id and s.company_id = ${table.company}::uuid)`;
  }
  return sql`t.company_id = ${table.company}::uuid${table.name === "native_runner_checkpoints" ? sql` and t.part <> 'moved'` : sql``}`;
}

function* materialsIn(value: unknown, path: string[] = []): Generator<{ material: Material; path: string[] }> {
  if (!value || typeof value !== "object") return;
  if ((value as Material).scheme === SCHEME) { yield { material: value as Material, path }; return; }
  for (const [key, child] of Object.entries(value)) yield* materialsIn(child, [...path, key]);
}

// Only sealed receipt fields, answers and redaction registries belong to this operation. A run's own output can
// contain arbitrary JSON, including examples of encrypted material. Never reinterpret it as server metadata.
function managed(column: string, path: string[]) {
  const [field, , leaf] = path;
  if (column === "result_json") return path.length === 3 && (
    ((field === "apiToolReceipts" || field === "scriptToolReceipts") && leaf === "encryptedResult")
    || (field === "scriptToolReceipts" && leaf === "encryptedError")
    || (field === "nativeRuntimeResponses" && leaf === "sealedResolution"));
  if (column === "context_snapshot") return path.length === 3 && leaf === "material"
    && (field === "paperclipSecretRedactions" || field === "paperclipOutputSecretRedactions");
  return true;
}

function projection(column: string): SQL {
  if (column === "result_json") return sql`jsonb_build_object(
    'apiToolReceipts', t.result_json->'apiToolReceipts', 'scriptToolReceipts', t.result_json->'scriptToolReceipts',
    'nativeRuntimeResponses', t.result_json->'nativeRuntimeResponses')`;
  if (column === "context_snapshot") return sql`jsonb_build_object(
    'paperclipSecretRedactions', t.context_snapshot->'paperclipSecretRedactions',
    'paperclipOutputSecretRedactions', t.context_snapshot->'paperclipOutputSecretRedactions')`;
  return sql`t.${raw(column)}`;
}
const payload = (table: Table) => list(table.columns.map((column, n) => sql`${projection(column)} as ${raw(`c${n}`)}`));

/** How many values in these columns of a row were not encrypted with the key named `keyId`. */
const olderValues = (table: Table, keyId: string) => sql.join(table.columns.map((column) => sql`case when ${projection(column)}::text like ${`%"scheme": "${SCHEME}"%`}
  then (select count(*)::int from jsonb_path_query(${projection(column)}, ${`strict $.** ? (@.scheme == "${SCHEME}")`}::jsonpath, silent => true) as m(v)
    where m.v->>'keyId' is distinct from ${keyId}) else 0 end`), sql` + `);

/** A row that work under way compares as a whole, or may write back. It is left for a later round. */
function busy(table: Table, quietMinutes: number): SQL {
  const rules: SQL[] = [];
  // Saves of a running agent are only ever replaced under a row lock, never compared.
  if (table.hasUpdatedAt && table.name !== "native_runner_checkpoints") {
    rules.push(sql`coalesce(t.updated_at > now() - make_interval(mins => ${quietMinutes}::int), false)`);
  }
  if (table.name === "heartbeat_runs") rules.push(sql`t.status in ('running', 'queued', 'scheduled_retry')`); // Do not race Stop.
  if (table.name === "execution_workspace_snapshots") rules.push(sql`(t.status = 'pending' and t.created_at > now() - interval '1 day')`);
  if (table.name === "execution_workspaces") {
    // A reservation that appeared after preflight also stays untouched.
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
    from ${raw(table.name)} t where ${scope(table)} and (${where}) order by ${keyColumns(table, "t.")} limit ${limit}`)];
}

// Check before the first replacement, not as a deferred row. An interrupted import has no worker left to clear
// its reservation and compares a fingerprint over the complete metadata, including its encrypted restore point.
async function assertNoImports(db: Db | Tx) {
  const [row] = await db.execute<{ n: number }>(sql`select count(*)::int as n from execution_workspaces
    where metadata ? 'remoteWorkspaceMigration'`);
  if (row!.n) throw new MasterKeyChangeRefused(`workspace_import_in_progress_or_interrupted: ${row!.n}. Finish or resume the work-folder import first.`);
}

async function changeKeys(db: Db | Tx) {
  const { ids, writing, record } = await writingKey(db);
  const known = await db.select().from(secretsMasterKeys);
  const retiring = known.filter(row => !row.retiredAt && row.keyId !== writing).map(row => row.keyId);
  if (!process.env.PAPERCLIP_SECRETS_MASTER_KEY?.trim()) throw new MasterKeyChangeRefused("inline_writing_key_required");
  if (retiring.some(id => !ids.includes(id)) || ids.slice(1).some(id => !retiring.includes(id))) {
    throw new MasterKeyChangeRefused("wrong_or_missing_read_only_keys");
  }
  return { writing, record, retiring };
}

function reseal(cipher: ReturnType<typeof createLocalEncryptedCipher>, plain: Buffer) {
  try {
    const next = cipher.encryptBytes(plain);
    const verified = cipher.decryptBytes(next);
    try {
      if (!verified.equals(plain)) throw new Error("master_key_change_verification_failed");
      return next;
    } finally { verified.fill(0); }
  } finally { plain.fill(0); }
}

/** Encrypts one row's older values again. Runs inside the caller's transaction, which holds the row. */
async function sealRow(tx: Tx, table: Table, key: string[], row: Record<string, unknown>, writing: string,
  cipher: ReturnType<typeof createLocalEncryptedCipher>, result: RoundResult) {
  let columns = new Map<string, SQL>(), values = 0;
  const save = async () => {
    if (columns.size) {
      const sets = [...columns].map(([column, value]) => sql`${raw(column)} = ${value}`);
      const changed = await tx.execute(sql`update ${raw(table.name)} t set ${list(sets)} where ${scope(table)} and (${keyColumns(table, "t.")}) = (${keyValues(table, key)}) returning 1`);
      if (changed.length !== 1) throw new Error("master_key_change_row_lost");
    }
    columns = new Map();
    values = 0;
  };
  for (const [i, column] of table.columns.entries()) {
    for (const { path, material } of materialsIn(row[`c${i}`])) {
      if (material.keyId === writing || !managed(column, path)) continue;
      let plain: Buffer;
      try { plain = cipher.decryptBytes(material); }
      catch { result.unreadable++; continue; }
      // A failure to seal or verify is fatal, NOT an unreadable input. Merge in PostgreSQL rather than round-tripping
      // the original object through JS: brokerId, receipt metadata and even high-precision JSON numbers stay exact.
      const envelope = sql`${JSON.stringify(reseal(cipher, plain))}::jsonb`;
      const location = sql`array[${list(path.map(step => sql`${step}`))}]::text[]`;
      const original = raw(column);
      columns.set(column, path.length === 0 ? sql`${original} || ${envelope}`
        : sql`jsonb_set(${columns.get(column) ?? original}, ${location}, (${original} #> ${location}) || ${envelope}, false)`);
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
  await assertNoImports(db);
  const { writing, progress } = await db.transaction(async tx => {
    await lockMasterKeyRecord(tx);
    const { writing, record, retiring } = await changeKeys(tx);
    if (!retiring.length) throw new MasterKeyChangeRefused("no_earlier_key");
    await assertServersWriteWith(tx, writing);
    const saved = record.progress as Progress | null;
    const progress: Progress = { owner: randomUUID(), tables: saved?.tables ?? {} };
    await tx.update(secretsMasterKeys).set({ progress }).where(eq(secretsMasterKeys.keyId, writing));
    return { writing, progress };
  });
  const cipher = createLocalEncryptedCipher("read");
  const result: RoundResult = { sealedAgain: 0, unreadable: 0, leftForLater: 0, stopped: false };

  /** Runs one batch and saves the place in the same transaction. */
  const step = (work: (tx: Tx) => Promise<void>) => db.transaction(async (tx) => {
    // Beside other batches, but never beside a server that starts or the last step: those see all of a batch or nothing.
    await tx.execute(sql`select pg_advisory_xact_lock_shared(hashtextextended('secrets_master_keys', 0))`);
    const [held] = await tx.select().from(secretsMasterKeys).where(eq(secretsMasterKeys.keyId, writing)).for("update");
    if ((held?.progress as Progress | null)?.owner !== progress.owner) throw new MasterKeyChangeRefused("encryption_taken_over");
    // A server that started meanwhile may have made another key the writing one. Then this program would work against it.
    const [newest] = await tx.select({ keyId: secretsMasterKeys.keyId }).from(secretsMasterKeys).orderBy(desc(secretsMasterKeys.writingSince)).limit(1);
    if (newest?.keyId !== writing) throw new MasterKeyChangeRefused("writing_key_changed");
    const before = result.sealedAgain;
    await work(tx);
    await tx.update(secretsMasterKeys).set({ progress, ...(result.sealedAgain > before ? { lastReplacedAt: sql`clock_timestamp()` } : {}) }).where(eq(secretsMasterKeys.keyId, writing));
  });
  const pause = async (bytes: number) => {
    if (bytesPerMs > 0 && Number.isFinite(bytesPerMs)) await new Promise((resolve) => setTimeout(resolve, bytes / bytesPerMs));
  };

  for await (const table of scopes(db)) {
    const place = progress.tables[`${table.name}:${table.company}`] ??= { after: null, done: false, again: [] };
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
              select ${keyAsText(table)} as key,
                ${payload(table)} from ${raw(table.name)} t
              where ${scope(table)} and ${keyIn(table, todo.map((row) => row.key))} and not (${busy(table, quietMinutes)}) for update of t skip locked`);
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

/** Fresh pass, never trust a cursor or a previous estimate for retirement. */
async function countStored(db: Db, writing: string) {
  const cipher = createLocalEncryptedCipher("read");
  let stillOnAnotherKey = 0, unreadable = 0;
  for await (const table of scopes(db)) {
    let after: string[] | null = null;
    for (;;) {
      const page: PageRow[] = await readPage(db, table, writing, 0, after ? sql`(${keyColumns(table, "t.")}) > (${keyValues(table, after)})` : sql`true`, PAGE_ROWS);
      if (!page.length) break;
      for (const { key, older } of page) {
        if (!older) continue;
        const [row] = await db.execute<Record<string, unknown>>(sql`
          select ${payload(table)} from ${raw(table.name)} t
          where ${scope(table)} and ${keyIn(table, [key])}`);
        for (const [i, column] of table.columns.entries()) {
          for (const { material, path } of materialsIn(row?.[`c${i}`])) {
            if (material.keyId === writing || !managed(column, path)) continue;
            try { cipher.decryptBytes(material).fill(0); stillOnAnotherKey++; }
            catch { unreadable++; }
          }
        }
      }
      after = page.at(-1)!.key;
    }
  }
  return { stillOnAnotherKey, unreadable };
}

// The final old writer, not the first new one, determines the turn cutoff. Keep stopped disks in the inventory;
// only a later report for the same disk can supersede an older one. Never rewrap a moved marker: its key also
// tells us which writer sealed the records INSIDE the file. A recent timestamp alone would miss a stale mover.
async function dependencies(db: Db | Tx, writing: string) {
  const [counts] = await db.execute<{ runningTurns: number; movedStates: number; olderFiles: number;
    unreadableFiles: number; uncheckedDisks: number; epoch: string }>(sql`
    with cutoff as (
      select greatest(k.writing_since, (select max(coalesce(stopped_at, seen_at + make_interval(mins => ${SERVER_GONE_AFTER_MINUTES}::int)))
        from secrets_master_key_servers where key_id <> ${writing})) as at,
        concat_ws('/', k.writing_since, k.last_replaced_at) as epoch
      from secrets_master_keys k where key_id = ${writing}
    ), reports as (
      select distinct on (recovery_disk) key_id, files_checked_at, older_files, unreadable_files
      from secrets_master_key_servers where recovery_disk is not null
      order by recovery_disk, files_checked_at desc nulls first
    )
    select epoch,
      (select count(*)::int from heartbeat_runs where status = 'running' and coalesce(started_at, created_at) <= cutoff.at) as "runningTurns",
      (select count(*)::int from native_runner_checkpoints where part = 'moved' and
        (updated_at <= cutoff.at or material->>'schema' is distinct from 'paperclip.native-runner-checkpoint-moved.v1'
          or material #>> '{key,keyId}' is distinct from ${writing})) as "movedStates",
      (select coalesce(sum(older_files), 0)::int from reports) as "olderFiles",
      (select coalesce(sum(unreadable_files), 0)::int from reports) as "unreadableFiles",
      (select count(*)::int from reports where key_id <> ${writing} or older_files is null or files_checked_at is null
        or files_checked_at <= cutoff.at) as "uncheckedDisks" from cutoff`);
  return counts!;
}

export async function olderValuesLeft(db: Db) {
  const { writing } = await changeKeys(db);
  const { epoch: _, ...counts } = await dependencies(db, writing);
  return { ...counts, ...await countStored(db, writing) };
}

async function ready(db: Db | Tx) {
  const { writing, retiring, record } = await changeKeys(db);
  if (!retiring.length) throw new MasterKeyChangeRefused("no_earlier_key");
  const servers = await assertServersWriteWith(db, writing);
  if (!servers.length || servers.some(server => !server.surveyed)) throw new MasterKeyChangeRefused("server_disk_report_missing");
  const early = servers.filter(server => record.lastReplacedAt && new Date(server.startedAt) <= record.lastReplacedAt).length;
  if (early) throw new MasterKeyChangeRefused(`restart_servers_after_last_replacement: ${early}`);
  await assertNoImports(db);
  const { runningTurns, movedStates, olderFiles, uncheckedDisks, unreadableFiles, epoch } = await dependencies(db, writing);
  if (uncheckedDisks) throw new MasterKeyChangeRefused(`unchecked_recovery_disks: ${uncheckedDisks}`);
  if (olderFiles) throw new MasterKeyChangeRefused(`recovery_files_need_old_key: ${olderFiles}`);
  if (runningTurns) throw new MasterKeyChangeRefused(`running_turns_need_old_key: ${runningTurns}`);
  if (movedStates) throw new MasterKeyChangeRefused(`restore_moved_saved_states: ${movedStates}`);
  return { writing, retiring, unreadableFiles, epoch };
}

export async function retireReadOnlyKeys(db: Db) {
  const before = await ready(db);
  const { stillOnAnotherKey, unreadable } = await countStored(db, before.writing);
  if (stillOnAnotherKey) throw new MasterKeyChangeRefused(`stored_values_need_old_key: ${stillOnAnotherKey}`);
  return db.transaction(async tx => {
    // Do not hold a lock during the long pass. Revalidate after serializing with startup, reversal and every batch.
    await lockMasterKeyRecord(tx);
    const { writing, retiring, unreadableFiles, epoch } = await ready(tx);
    if (writing !== before.writing || epoch !== before.epoch) throw new MasterKeyChangeRefused("change_during_count");
    const cipher = createLocalEncryptedCipher("read"), roots = localEncryptedDerivationRoots();
    try {
      for (const row of await tx.select().from(secretsMasterKeys)) {
        if (row.keyId === writing) continue;
        // Rewrap previous generations too. Never surrender a trace root that cannot be read back.
        const plain = row.derivationRoot ? cipher.decryptBytes(row.derivationRoot) : roots.get(row.keyId);
        if (!plain) throw new MasterKeyChangeRefused("trace_root_unavailable");
        await tx.update(secretsMasterKeys).set({ retiredAt: row.retiredAt ?? sql`clock_timestamp()`,
          derivationRoot: reseal(cipher, plain), progress: null }).where(eq(secretsMasterKeys.keyId, row.keyId));
      }
    } finally { for (const root of roots.values()) root.fill(0); }
    await tx.update(secretsMasterKeys).set({ progress: null }).where(eq(secretsMasterKeys.keyId, writing));
    // End this disk inventory. A later rotation will collect fresh reports.
    await tx.execute(sql`update secrets_master_key_servers set recovery_disk = null where recovery_disk is not null`);
    return { retired: retiring.length, unreadable, unreadableFiles };
  });
}

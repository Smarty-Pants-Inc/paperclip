// Manual only. No background worker imports this module.
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { getStorageService } from "../../storage/index.js";
import { runningServers, type MasterKeyServer } from "../../secrets/master-key-servers.fork.js";
import { postgresErrorCode } from "../transient-lock-contention.js";
import { readNativeControllerRecovery } from "./controller-recovery-metadata.fork.js";
import { loadNativeRunnerCheckpoint, nativeRunnerCheckpointRevisionSql } from "./native-runner-checkpoint.js";
import { bounded, fetchPiece, type Tx } from "./checkpoint-restore.fork.js";
import { checkpointListing, openCheckpointPiece, pieceGroups, sealPiece, wrapCheckpointKey,
  type Listing, type SavedRecord, type SavedRun } from "./checkpoint-file.fork.js";

type Candidate = SavedRun & {
  session: string; agent: string; runner: string; reason: string | null;
  serversEndedBefore?: string;
  snapshot: { identity?: Record<string, unknown> }; recovery: unknown;
};
type Row = SavedRecord & { revision: string };
type Version = Pick<Row, "part" | "revision">;
const revision = nativeRunnerCheckpointRevisionSql(sql`c`);
const MiB = 1024 * 1024;
export class Refused extends Error {}
export class InvalidServerCutoff extends Refused {}

export function checkpointTimeout(error: unknown) {
  switch (postgresErrorCode(error)) {
    case "57014": return "database query timed out or was cancelled";
    case "55P03": return "database lock wait timed out";
    case "25P03": return "idle database transaction timed out";
    default: return undefined;
  }
}

const refuse = (reason: string): never => { throw new Refused(reason); };

// Reuse the writer proof at preflight. Under the locks, take a fresh
// inventory: even an idle boot with no registration can still be connected.
// Keep timestamps as database text until comparison (including microseconds).
export async function assertServerCutoff(tx: Tx, time: string, checked?: MasterKeyServer[]) {
  const servers = checked ?? await runningServers(tx);
  const [state] = await tx.execute<{ future: boolean; live: number }>(sql`
    select ${time}::timestamptz > statement_timestamp() as future, count(*)::int as live
    from jsonb_to_recordset(${JSON.stringify(servers)}::jsonb) as s("bootId" text, "startedAt" timestamptz)
    left join controller_instances b on b.boot_id=s."bootId"
    where least(s."startedAt", b.started_at) < ${time}::timestamptz or exists (
      select from native_run_finalizations f where f.controller_boot_id=s."bootId"
        and f.controller_process_started_at < ${time}::timestamptz)`);
  if (!state || state.future) throw new InvalidServerCutoff("--servers-ended-before cannot be in the future");
  if (state.live) {
    throw new InvalidServerCutoff(`--servers-ended-before refused: ${state.live} live server${state.live === 1 ? "" : "s"} started before ${time}`);
  }
  // Without a key registration, startedAt can be just a connection or
  // lease start. Reconnecting does not prove that the process is new.
  if (servers.some(server => server.keyId === null)) {
    throw new InvalidServerCutoff("--servers-ended-before refused: unverified server start (no key registration)");
  }
}

// A completed attachment may be saved under a later run's authority.
// Registration requires that run's own coordinator and boot. Check all
// recorded starts (including restart claims), not just the current lease.
// Older installations can lack either the boot registry or the stamp.
function endedWriters(time?: string) {
  if (!time) return sql``;
  const cutoff = sql`${time}::timestamptz`;
  // Process start probes can round down. Apply the margin only to the
  // alternative writer proof, never to live leases or row timestamps.
  const latestStart = sql`(${cutoff} - interval '5 seconds')`;
  return sql`when ${cutoff} <= clock_timestamp()
    and not exists (select from native_runner_checkpoints p
      where p.run_id=r.id and p.updated_at>=${cutoff})
    and not exists (select from heartbeat_runs o
      join native_run_finalizations g on g.run_id=o.id
      left join controller_instances b on b.boot_id=g.controller_boot_id
      where o.company_id=r.company_id and o.native_session_id=r.native_session_id
        and (o.created_at>=r.created_at or o.finished_at>=r.finished_at)
        and (g.controller_process_started_at>${latestStart} or b.started_at>${latestStart}
          or exists (select from jsonb_array_elements(g.recovery_history) claim
            left join controller_instances prior on prior.boot_id=claim->>'controllerBootId'
            where prior.started_at>${latestStart} or (claim->>'controllerProcessStartedAt')::timestamptz>${latestStart})))
    then null`;
}

// One predicate for the header walk, the manifest and the final check.
// Explicit process termination is an alternative to the two close receipts
// only. An expired lease alone does not prevent a late save.
function eligibility(days: number, serversEndedBefore?: string) {
  const cutoff = sql`now() - make_interval(hours => ${days * 24}::int)`;
  return sql`case
    when r.id is null or i.id is null then 'missing task or run'
    when i.status not in ('done','cancelled') or
      (case when i.status='done' then i.completed_at else i.cancelled_at end < ${cutoff}) is not true then 'task not closed long enough'
    when r.status <> 'succeeded' or r.runtime_mode <> 'native' or r.finished_at is null or r.finished_at >= ${cutoff}
      then 'not an old successful native run'
    when r.result_json ? 'recoveredExecutionFailure' or f.failure_code is not null then 'recovered or failed execution'
    when f.phase is distinct from 'committed' or f.result_id is null or f.lease_owner is not null
      or f.recovery_state is not null then 'not settled'
    when r.native_session_id is null or nullif(r.runner_profile_json #>> '{sessionCheckpoint,providerSessionId}','') is null
      then 'missing session'
    when c.part is null or c.material->>'schema' like 'paperclip.native-runner-checkpoint-retirement.%' then 'missing or retired header'
    when exists (select from native_runner_checkpoints m where m.run_id=r.id and m.part='moved') then 'already moved'
    when exists (select from heartbeat_runs o where o.company_id=r.company_id
      and (o.issue_id=r.native_issue_id or o.native_issue_id=r.native_issue_id or o.native_session_id=r.native_session_id)
      and (o.finished_at is null or o.finished_at >= ${cutoff} or o.status in ('queued','running','scheduled_retry')))
      then 'recent or unfinished work'
    ${endedWriters(serversEndedBefore)}
    when (r.runner_profile_json #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}'='per_turn'
      or (r.runner_profile_json #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}'='warm'
        and f.controller_boot_id is not null and f.failure_detail #>> '{warmSessionClosed,controllerBootId}'=f.controller_boot_id
        and f.failure_detail #>> '{warmSessionClosed,heldByRunId}' is null)) is not true then 'possible late save'
    when exists (select from heartbeat_runs o left join native_run_finalizations g on g.run_id=o.id
      where o.company_id=r.company_id and o.native_session_id=r.native_session_id and o.created_at>=r.created_at and o.id<>r.id
        and o.runner_profile_json #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' is distinct from 'per_turn'
        and (g.controller_boot_id is null or g.failure_detail #>> '{warmSessionClosed,controllerBootId}' is distinct from g.controller_boot_id
          or g.failure_detail #>> '{warmSessionClosed,heldByRunId}' is not null)) then 'possible successor save'
    end`;
}

function candidates(tx: Tx, scope: SQL, days: number, serversEndedBefore?: string) {
  return tx.execute<Candidate>(sql`with h as materialized (${scope})
    select h.run_id as "runId", h.company_id as "companyId", r.native_issue_id as "issueId",
      r.native_session_id as session, r.agent_id as agent, r.runner_instance_id as runner,
      r.runner_profile_json->'sessionCheckpoint' as snapshot, r.runner_profile_json->'nativeControllerRecovery' as recovery,
      ${eligibility(days, serversEndedBefore)} as reason
    from h left join heartbeat_runs r on r.id=h.run_id and r.company_id=h.company_id
    left join issues i on i.id=r.native_issue_id and i.company_id=h.company_id
    left join native_run_finalizations f on f.run_id=r.id and f.company_id=r.company_id and f.issue_id=r.native_issue_id
    left join native_runner_checkpoints c on c.run_id=r.id and c.company_id=r.company_id and c.part='header'
    order by h.run_id`);
}

export async function* walk(db: Db, company: string, days: number): AsyncGenerator<Candidate> {
  let after: string | undefined;
  for (;;) {
    const page = await bounded(db, tx => candidates(tx, sql`select run_id, company_id from native_runner_checkpoints
      where part='header' and company_id=${company}::uuid ${after ? sql`and run_id>${after}::uuid` : sql``}
      order by run_id limit 500`, days));
    if (!page.length) return;
    for (const run of page) { after = run.runId; yield run; }
  }
}

export async function candidate(tx: Tx, company: string, id: string, days: number, serversEndedBefore?: string) {
  const [run] = await candidates(tx, sql`select ${company}::uuid as company_id, ${id}::uuid as run_id`, days, serversEndedBefore);
  if (!run || run.reason) throw new Refused(run?.reason ?? "run missing");
  return { ...run, serversEndedBefore };
}

function prove(run: Candidate) {
  if (run.reason) throw new Refused(run.reason);
  const { runId, agent, companyId, issueId, session, runner } = run;
  const identity = run.snapshot?.identity;
  const record = readNativeControllerRecovery(run.recovery, run.snapshot)?.checkpoint;
  if (!runner || !record || record.runId !== runId || record.normalizedSessionId !== session || record.runnerInstanceId !== runner
    || identity?.runId !== runId || identity.companyId !== companyId || identity.agentId !== agent
    || identity.issueId !== issueId || identity.sessionId !== session) refuse("unproved recovery");
}

function owner(run: SavedRun) {
  return sql`c.company_id=${run.companyId}::uuid and c.issue_id=${run.issueId}::uuid and c.run_id=${run.runId}::uuid`;
}

function records(tx: Tx, run: SavedRun, scope = sql`true`) {
  return tx.execute<Row>(sql`select c.part, to_char(c.updated_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US') as at,
    c.material::text as material, ${revision} as revision from native_runner_checkpoints c
    where ${owner(run)} and ${scope} order by c.part collate "C"`);
}

function match(versions: Map<string, string>, rows: Version[]) {
  if (rows.length !== versions.size || rows.some(row => versions.get(row.part) !== row.revision)) refuse("rows changed");
}

// The sender keeps a random share, never an opening key or wrapped key
// across a store call. The other input is available only from the original
// live header. Serialize each bounded local use with retirement and deletion.
async function local<T>(tx: Tx, run: SavedRun, header: string, seed: Buffer, use: (key: Buffer) => T) {
  const [live] = await tx.execute<{ share: Buffer; revision: string }>(sql`
    select sha256(convert_to(c.material::text,'UTF8')) as share, ${revision} as revision
    from native_runner_checkpoints c where ${owner(run)} and c.part='header'
    and coalesce(c.material->>'schema','') not like 'paperclip.native-runner-checkpoint-retirement.%' for share`);
  if (!live || live.revision !== header) throw new Refused("header changed or retired");
  const key = createHmac("sha256", seed).update(live.share).digest();
  live.share.fill(0);
  try { return use(key); }
  finally { key.fill(0); }
}

async function commit(tx: Tx, run: Candidate, days: number, versions: Map<string, string>, index: Listing, seed: Buffer, writer?: Cipher) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${"runner-checkpoints:" + run.session},0))`);
  await tx.execute(sql`select 1 from issues where id=${run.issueId}::uuid and company_id=${run.companyId}::uuid for update`);
  await tx.execute(sql`select 1 from native_run_finalizations where run_id=${run.runId}::uuid for update`);
  await tx.execute(sql`select 1 from heartbeat_runs where id=${run.runId}::uuid for update`);
  await tx.execute(sql`select 1 from native_runner_checkpoints c where ${owner(run)} and part='header' for update`);
  const locked = await tx.execute<Version>(sql`select part, ${revision} as revision from native_runner_checkpoints c
    where ${owner(run)} for update`);
  match(versions, locked);
  // Take a fresh snapshot after every lock wait, including loose parts.
  const current = await candidate(tx, run.companyId, run.runId, days, run.serversEndedBefore);
  prove(current);
  if (JSON.stringify(current) !== JSON.stringify(run)) refuse("recovery changed");
  if (run.serversEndedBefore) await assertServerCutoff(tx, run.serversEndedBefore);
  const wrapped = await local(tx, run, versions.get("header")!, seed, key => wrapCheckpointKey(run, index, key, writer));
  const deleted = await tx.execute(sql`delete from native_runner_checkpoints c where ${owner(run)} and c.part<>'header' returning part`);
  if (deleted.length !== versions.size - 1) refuse("delete count changed");
  const marker = { ...index, key: wrapped, removed: [] };
  await tx.execute(sql`insert into native_runner_checkpoints(company_id,issue_id,run_id,part,material)
    values (${run.companyId}::uuid,${run.issueId}::uuid,${run.runId}::uuid,'moved',${JSON.stringify(marker)}::jsonb)`);
}

async function inspect(db: Db, run: Candidate, expected?: string) {
  prove(run);
  const sizes = await bounded(db, tx => tx.execute<{part:string; size:number}>(sql`
    select c.part, octet_length(c.material::text) as size from native_runner_checkpoints c where ${owner(run)}`));
  if (sizes.length < 2 || sizes.some(r => r.part === "moved" || r.size > 4 * MiB)
    || sizes.reduce((sum,row) => sum + row.size, 0) > 64 * MiB) refuse("empty, changed or oversized journal");
  const rows = await bounded(db, tx => records(tx, run));
  const versions = new Map(rows.map(r => [r.part, r.revision]));
  if (!versions.has("header") || versions.has("moved")) refuse("missing or changed header");
  const hash = createHash("sha256");
  for (const row of rows) hash.update(JSON.stringify([run.companyId, run.issueId, run.runId, row.part, row.at, row.material]) + "\n");
  if (expected !== undefined && hash.digest("hex") !== expected) refuse("archive comparison mismatch");
  const journal = await bounded(db, tx => loadNativeRunnerCheckpoint(tx, run)).catch(error => {
    if (expected === undefined && checkpointTimeout(error)) throw error;
    return null;
  });
  if (!journal || journal.recoveryEvidence.runnerInstanceId !== run.runner
    || journal.recoveryEvidence.normalizedSessionId !== run.session) refuse("unproved journal");
  match(versions, await bounded(db, tx => tx.execute<Version>(sql`select c.part, ${revision} as revision
    from native_runner_checkpoints c where ${owner(run)}`)));
  // Return neither the original header nor decrypted journal to the upload loop.
  return { versions, rows: rows.filter(r => r.part !== "header") };
}

type Cipher = ReturnType<typeof createLocalEncryptedCipher>;

// Checkpoint envelopes can be compressed binary. Keep their exact bytes,
// including the part binding, and never carry plaintext across a store call.
function opened<T>(reader: Cipher, row: SavedRecord, use: (bytes: Buffer) => T) {
  const bytes = reader.decryptBytes(JSON.parse(row.material));
  try { return use(bytes); } finally { bytes.fill(0); }
}

function reseal(rows: SavedRecord[], reader: Cipher, writer = createLocalEncryptedCipher("read")) {
  return rows.map(row => ({
    part: row.part, at: row.at,
    material: opened(reader, row, bytes => JSON.stringify(writer.encryptBytes(bytes))),
  }));
}

export async function moveCheckpoint(db: Db, run: Candidate, days: number, expected?: string, apply = false, writer?: Cipher) {
  if (apply && !expected) refuse("independent comparison required");
  const { versions, rows } = await inspect(db, run, expected);
  if (!apply) return rows.length;
  const source = createLocalEncryptedCipher("read");
  const seed = randomBytes(32), id = randomUUID(), pieces: Listing["pieces"] = [];
  const header = versions.get("header")!;
  try {
    for (const group of pieceGroups(rows)) {
      const file = await bounded(db, tx => local(tx, run, header, seed, key =>
        sealPiece(run, id, pieces.length, key, reseal(group, source, writer))));
      await getStorageService().putFile({ companyId: run.companyId, namespace: "runner-checkpoints", objectKey: file.piece.name,
        originalFilename: null, contentType: "application/octet-stream", body: file.bytes, signal: AbortSignal.timeout(30_000) })
        .catch(() => refuse("upload failed"));
      pieces.push(file.piece);
      const sealed = await fetchPiece(run, file.piece);
      const index = checkpointListing(run, id, pieces);
      const fresh = await bounded(db, tx => records(tx, run, sql`c.part in ${group.map(row => row.part)}`));
      await bounded(db, tx => local(tx, run, header, seed, key => {
        const copy = openCheckpointPiece(run, index, file.piece, wrapCheckpointKey(run, index, key, writer), sealed);
        const archived = createLocalEncryptedCipher("read");
        if (fresh.length !== copy.length || fresh.some((row, n) => row.revision !== versions.get(row.part)
          || row.part !== copy[n]!.part || row.at !== copy[n]!.at
          || !opened(source, row, original => opened(archived, copy[n]!, value => value.equals(original))))) {
          refuse("piece changed");
        }
      }));
    }
    await bounded(db, tx => commit(tx, run, days, versions, checkpointListing(run, id, pieces), seed, writer));
    return rows.length;
  } finally { seed.fill(0); }
}

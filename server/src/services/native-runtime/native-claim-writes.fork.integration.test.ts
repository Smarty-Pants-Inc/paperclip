import { fork, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, resolve } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import type { ClaimWorkerInput, ClaimWorkerMessage } from "../../__tests__/helpers/native-claim-writes.fork.test-worker.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

type Db = ReturnType<typeof createDb>;
const GATE = 7_402_301, WITNESS = 7_402_302;

// The claim writes the lease (native_run_finalizations), then the run row (heartbeat_runs). Only an
// execution claim raises the attempt. Both triggers log inside the claim's own transaction, so the log
// shares its fate. The second one runs before its row is written: it reads the lease as that statement
// sees it, says so through a granted lock (visible to every session, unlike uncommitted rows), and waits
// for the gate the test holds.
async function installClaimTriggers(db: Db) {
  for (const statement of [
    `create table if not exists claim_writes (run_id uuid, write text, attempt int, lease_owner text,
      transaction_id xid8 default pg_current_xact_id(), primary key (run_id, write, attempt))`,
    `create or replace function log_claim_lease() returns trigger language plpgsql as $$ begin
      insert into claim_writes values (new.run_id, 'lease', new.attempt, new.lease_owner);
      return null;
    end $$`,
    `create or replace function hold_claim_run() returns trigger language plpgsql as $$
    declare lease record;
    begin
      select f.attempt, f.lease_owner, f.xmin = pg_current_xact_id()::xid as own_write into lease
        from native_run_finalizations f join claim_writes w on w.run_id = f.run_id and w.write = 'lease' and w.attempt = f.attempt
        where f.run_id = new.id and f.lease_owner is not null
          and not exists (select from claim_writes r where r.run_id = f.run_id and r.write = 'run' and r.attempt = f.attempt);
      if found then
        if lease.own_write then perform pg_advisory_xact_lock(${WITNESS}, lease.attempt); end if;
        perform pg_advisory_xact_lock_shared(${GATE}, 0);
        insert into claim_writes values (new.id, 'run', lease.attempt, lease.lease_owner);
      end if;
      return new;
    end $$`,
    `create or replace trigger log_claim_lease after update on native_run_finalizations
      for each row when (new.attempt > old.attempt) execute function log_claim_lease()`,
    `create or replace trigger hold_claim_run before update on heartbeat_runs for each row execute function hold_claim_run()`,
  ]) await db.execute(sql.raw(statement));
}

/** The claim's transaction, waiting at the gate, as another session sees it. */
async function heldClaim(db: Db, applicationName: string) {
  const [held] = await db.execute<{ pid: number; query: string; ownLeaseAttempt: number | null }>(sql`
    select a.pid, a.query, (select w.objid::int from pg_locks w where w.pid = a.pid and w.locktype = 'advisory'
      and w.classid = ${WITNESS}::oid and w.granted) as "ownLeaseAttempt"
    from pg_locks g join pg_stat_activity a on a.pid = g.pid
    where g.locktype = 'advisory' and g.classid = ${GATE}::oid and not g.granted and a.application_name = ${applicationName}`);
  return held;
}

/** Everything the claim writes, in one statement and so from one snapshot. xmin names the transaction that wrote a row. */
async function claimState(db: Db, runId: string) {
  const [state] = await db.execute<{ lease: Record<string, unknown>; run: Record<string, unknown>; log: Array<Record<string, unknown>> }>(sql`
    select to_jsonb(f) || jsonb_build_object('xmin', f.xmin::text) as lease, to_jsonb(r) || jsonb_build_object('xmin', r.xmin::text) as run,
      (select coalesce(jsonb_agg(to_jsonb(w) order by w.write), '[]') from claim_writes w where w.run_id = r.id) as log
    from heartbeat_runs r join native_run_finalizations f on f.run_id = r.id where r.id = ${runId}`);
  return state!;
}

describeEmbeddedPostgres("native execution claim", () => {
  const environment = nativeRestartFixture();
  const workers = new Set<ChildProcess>();
  // A failed assertion must not leave its server behind.
  afterEach(async () => {
    await Promise.all([...workers].map(async worker => {
      if (worker.exitCode !== null || worker.signalCode !== null) return;
      const exited = once(worker, "exit");
      worker.kill("SIGKILL");
      await exited;
    }));
    workers.clear();
  });

  async function claimFixture(label: string) {
    const { temporary, companyId, agentId, runtimeRoot, paperclipHome } = environment.current;
    const seeded = await environment.seedRun(label);
    const { db, issueId, runId, native } = seeded;
    await installClaimTriggers(db);
    const root = resolve(runtimeRoot, runId), codexHome = resolve(root, "codex-home"), calls = resolve(root, "provider-calls.log");
    const cwd = resolve(root, "workspace");
    for (const directory of [codexHome, cwd]) await mkdir(directory, { recursive: true });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const issue = { id: issueId, identifier: task!.identifier!, title: task!.title, description: null, workMode: "standard" as const };
    const { row, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: agentId });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Complete the task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, issue, runId, normalizedSessionId: native.normalizedSessionId,
      runtimeContext, taskPrompt: "Complete the task once.", workspace: { id: runId, cwd, repoUrl: null, repoRef: null, branchName: null },
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      completionContract: { id: row.id, sha256: row.canonicalSha256, schemaVersion: row.schemaVersion, contract } });
    const { runnerBinary, codexCommand, prpIdentity } = environment.transportOptions(seeded, root);
    const input: Omit<ClaimWorkerInput, "restarted"> = { connectionString: temporary.connectionString, execution, transport: {
      runnerBinary, codexCommand, stateDirectory: root, prpIdentity, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      codexArgs: ["--state-file", resolve(root, "provider.json"), "--call-log", calls, "--record-process-start"] } };

    /** One server process of its own, named in pg_stat_activity. */
    const start = (name: string, restarted: boolean) => {
      const applicationName = `${name}-${runId}`.slice(0, 63);
      const worker = fork(resolve(import.meta.dirname, "../../__tests__/helpers/native-claim-writes.fork.test-worker.ts"), [], {
        cwd: resolve(import.meta.dirname, "../../.."), execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
        env: { PATH: `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`, HOME: paperclipHome, PAPERCLIP_HOME: paperclipHome,
          CODEX_HOME: codexHome, TMPDIR: process.env.TMPDIR, DATABASE_APPLICATION_NAME: applicationName,
          PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT: process.env.PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT },
        timeout: 150_000, killSignal: "SIGKILL",
      });
      workers.add(worker);
      const exited = once(worker, "exit");
      const messages: ClaimWorkerMessage[] = [];
      worker.on("message", message => { messages.push(message as ClaimWorkerMessage); });
      worker.send({ ...input, restarted } satisfies ClaimWorkerInput);
      const until = (description: string, condition: () => boolean | Promise<boolean>) => waitForCondition(description, () => {
        const failed = messages.find(message => "error" in message);
        if (failed || worker.exitCode !== null) throw new Error(`Worker ended before ${description}: ${JSON.stringify(failed ?? worker.exitCode)}`);
        return condition();
      }, 120_000);
      return { worker, exited, messages, applicationName, until,
        claimed: () => until("the committed claim", () => messages.some(message => "claimed" in message)) };
    };
    const connections = async (applicationName: string) => (await db.execute(sql`
      select pid from pg_stat_activity where application_name = ${applicationName}`)).length;
    /** The provider ran one turn to one accepted result, under one claim. */
    const expectRanOnce = async (server: ReturnType<typeof start>, recovery: string | null) => {
      server.worker.send("proceed");
      expect(await server.exited).toEqual([0, null]);
      expect(server.messages).toEqual([{ claimed: true }, { exitCode: 0, recovery }]);
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const provider = (await readFile(calls, "utf8")).split("\n");
      expect(provider.filter(call => call === "process-start")).toHaveLength(1);
      expect(provider.filter(call => call === "turn/start")).toHaveLength(1);
      expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId))).toMatchObject([{ schemaStatus: "accepted" }]);
      expect(await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))
        .toMatchObject([{ phase: "committed", attempt: 1 }]);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, issueId))).toMatchObject([{ id: runId, status: "succeeded" }]);
      expect((await claimState(db, runId)).log).toHaveLength(2);
    };
    return { db, runId, calls, start, connections, expectRanOnce };
  }

  /** Both writes are there, by one transaction: the one that is logged for each of them. */
  function expectWholeClaim(state: Awaited<ReturnType<typeof claimState>>) {
    expect(state.lease).toMatchObject({ phase: "observed", attempt: 1, controller_generation: 1, lease_owner: expect.any(String) });
    const written = { attempt: 1, lease_owner: state.lease.lease_owner, transaction_id: state.log[0]?.transaction_id };
    expect(state.log).toMatchObject([{ write: "lease", ...written }, { write: "run", ...written }]);
    // The run row's own trace of the claim: this attempt's admission state and the time it shares with the lease.
    expect(state.run.runner_profile_json).toHaveProperty("nativeProviderPackAdmissionState");
    expect(state.run.native_phase_updated_at).toBe(state.lease.updated_at);
  }

  async function withGate(db: Db, work: (gate: { open: () => Promise<void> }) => Promise<void>) {
    const session = await db.$client.reserve();
    let closed = true;
    const open = async () => {
      if (!closed) return;
      closed = false;
      await session`select pg_advisory_unlock(${GATE}::int, 0)`;
    };
    try {
      await session`select pg_advisory_lock(${GATE}::int, 0)`;
      await work({ open });
    } finally { await open(); session.release(); }
  }

  async function expectHeldBetweenWrites(claim: Awaited<ReturnType<typeof claimFixture>>, server: ReturnType<typeof claim.start>, observer: Db) {
    let held: Awaited<ReturnType<typeof heldClaim>>;
    await server.until("the claim's second write", async () => Boolean(held = await heldClaim(observer, server.applicationName)));
    expect(held!.query).toMatch(/^update "heartbeat_runs" set/);
    // Soft: with separate transactions the state after the kill is the finding.
    expect.soft(held!.ownLeaseAttempt, "the second write sees the lease its own transaction wrote").toBe(1);
    return claimState(observer, claim.runId);
  }
  function expectUnclaimed(state: Awaited<ReturnType<typeof claimState>>, when: string) {
    expect.soft(state, when).toMatchObject({ lease: { attempt: 0, controller_generation: 0, lease_owner: null,
      lease_expires_at: null, controller_boot_id: null, controller_pid: null, recovery_history: [] }, log: [] });
    expect.soft(state.run.runner_profile_json, when).not.toHaveProperty("nativeProviderPackAdmissionState");
  }

  realProcessIt.each([
    ["the database drops the held claim", true],
    ["the held write runs on without its server", false],
  ] as const)("leaves nothing of a claim whose server is killed between its two writes: %s", async (_name, dropped) => {
    const claim = await claimFixture(`CLAIM-KILL-${dropped ? "DROPPED" : "RAN-ON"}`);
    const { db, runId } = claim;
    // An independent session, sharing nothing with the killed process or the gate.
    const observer = createDb(environment.current.temporary.connectionString);
    // PostgreSQL notices a dead client in a waiting statement only when it is told to look.
    await db.execute(sql.raw(`do $$ begin execute format('alter database %I set client_connection_check_interval = ${dropped ? 50 : 0}', current_database()); end $$`));
    await withGate(db, async gate => {
      const first = claim.start("killed-server", false);
      const held = await expectHeldBetweenWrites(claim, first, observer);
      expectUnclaimed(held, "while the second write waits");
      expect(first.worker.kill("SIGKILL")).toBe(true);
      expect(await first.exited).toEqual([null, "SIGKILL"]);
      if (!dropped) await gate.open();
      await waitForCondition("the killed server's connections to end", async () => await claim.connections(first.applicationName) === 0);
      const after = await claimState(observer, runId);
      expectUnclaimed(after, "after the kill");
      expect(after, "the committed rows are the ones from before the kill").toEqual(held);
      expect(first.messages).toEqual([]);
      expect(existsSync(claim.calls)).toBe(false);
    });
    const restarted = claim.start("restarted-server", true);
    await restarted.claimed();
    await claim.expectRanOnce(restarted, "bootstrap_incomplete");
  }, 300_000);

  realProcessIt("shows both writes of a claim together when its server lives", async () => {
    const claim = await claimFixture("CLAIM-WHOLE");
    const observer = createDb(environment.current.temporary.connectionString);
    await withGate(claim.db, async gate => {
      const server = claim.start("live-server", false);
      expectUnclaimed(await expectHeldBetweenWrites(claim, server, observer), "while the second write waits");
      await gate.open();
      await server.claimed();
      expectWholeClaim(await claimState(observer, claim.runId));
      await claim.expectRanOnce(server, null);
    });
  }, 300_000);
});

// Fork: a failed start's files are saved, and then the provider does not confirm that their sandbox has stopped again. The files and
// the conversation are safe all the same: the task goes on in the saved conversation in another box, and the old one is stopped when
// the provider answers. Real queue, worker, PostgreSQL, executor and Runner. The provider (at its plug-in's RPC edge) and the model
// are stand-ins.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, environmentLeases, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { requestTaskRetry } from "../task-retry.js";

const WORDS = "Check April too.", MORE = "And May, please.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("files that are saved, in a sandbox whose second stop is not confirmed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, firstRun = "";
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); t.provider.reopenRecordedFolder = true; await t.worksInFolder();
    // The cases share a database, and each one's clock and clean-up move every task in it: one that still waits stays out of this case's boxes.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId)); });
  afterEach(async () => { await t?.close(); });

  const folder = (run: Awaited<ReturnType<Task["runs"]>>[number]) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const leasesOf = (box: string) => t.db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.providerLeaseId, box)));
  const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.nativeSessionId, run.error]),
    saves: (await t.holds()).map(hold => readSystemRecovery(hold.evidence)).filter(Boolean).map(save => [save!.state, save!.failure?.code]) });

  /** One finished turn. The upload at the next start, or at the next two, is refused. Its files are saved, and from then on the provider refuses to stop that box. */
  async function savedAndNotStopped(starts: number, isSaved: (box: string) => Promise<void> = async () => undefined) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    firstRun = first!.id;
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    let refusals = 0, saved: string | null = null;
    const refused = { stops: true, count: 0 }, manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && ++refusals <= starts;
    manager.call = async (plugin, method, params, ...rest) => {
      const box = params.lease?.providerLeaseId ?? params.providerLeaseId;
      if (method === "environmentStopLease" && box === saved && refused.stops) {
        if (!refused.count++) await isSaved(box);
        throw new JsonRpcCallError({ code: -32000, message: "Boat request failed: 502 Bad Gateway" });
      }
      const answer = await call(plugin, method, params, ...rest);
      if (!saved && method === "environmentSyncOut" && refusals >= starts && JSON.stringify(params).includes("workspace.pcws")) saved = box;
      return answer;
    };
    const saving = async () => (await t.holds()).some(hold => readSystemRecovery(hold.evidence)?.state === "running");
    /** The server's looks, one minute apart. */
    async function minutes(until: () => Promise<boolean>, most: number) {
      for (let n = 1; n <= most; n++) {
        await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
          .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await expect.poll(saving, { timeout: 30_000 }).toBe(false);
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date());
        await t.drain();
        if (await until()) return n;
      }
      return most + 1;
    }
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    return { first: first!, refused, minutes, box: () => { expect(saved, "the files were saved").not.toBeNull(); return saved!; } };
  }
  const heard = async () => await t.heard(WORDS) > 0;

  boxIt.each([1, 2])("goes on in the saved conversation after %i failed start(s), and stops the old box when the provider answers again", async starts => {
    const { first, refused, minutes, box } = await savedAndNotStopped(starts);
    const minute = await minutes(heard, 20), last = (await t.runs()).at(-1)!, old = box();
    expect(refused.count, "the second stop was refused").toBeGreaterThan(0);
    expect.soft(last.status, await seen()).toBe("succeeded");
    expect.soft(last.nativeSessionId, await seen()).toBe(first.nativeSessionId);
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1]);
    expect.soft(await t.heard(WORDS)).toBe(1);
    expect.soft(minute, "it does not wait for the stop").toBeLessThan(10);
    expect.soft(folder(last).providerLeaseId, "another box").not.toBe(old);
    // Nobody got the old box, and its stop is still owed.
    const owed = await leasesOf(old), runs = (await t.runs()).slice(0, -1).map(run => run.id);
    expect.soft(owed.filter(lease => lease.status === "pending_cleanup"), "one lease owes the stop").toHaveLength(1);
    expect.soft(owed.every(lease => runs.includes(lease.heartbeatRunId!))).toBe(true);
    refused.stops = false;
    await minutes(async () => (await leasesOf(old)).some(hasConfirmedSandboxStopAndRetain), 20);
    const settled = await leasesOf(old);
    expect(settled.map(lease => lease.status), "the provider confirmed the stop").not.toContain("pending_cleanup");
    expect(settled.some(hasConfirmedSandboxStopAndRetain)).toBe(true);
    expect(await t.runs(), "and nothing ran again").toHaveLength(starts + 2);
  }, 240_000);

  // The person does not wait for that stop either.
  boxIt.each(["writes again", "presses Retry"])("goes on in the saved conversation when the person %s before the provider has answered", async what => {
    const { first, minutes, box } = await savedAndNotStopped(1);
    if (what === "writes again") await t.say(MORE);
    else {
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session",
        observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(receipt.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
    }
    await t.drain();
    const minute = await minutes(async () => await heard() && (what !== "writes again" || await t.heard(MORE) > 0), 20), last = (await t.runs()).at(-1)!;
    expect.soft(minute, await seen()).toBeLessThan(10);
    expect.soft(last.status, await seen()).toBe("succeeded");
    expect.soft(last.nativeSessionId, await seen()).toBe(first.nativeSessionId);
    const turns = (await t.turns()).map(turn => turn.before);
    expect.soft(turns, "each turn knew every turn before it").toEqual(turns.map((_turn, n) => n));
    expect.soft(await t.heard(WORDS)).toBe(1);
    expect(folder(last).providerLeaseId, "another box").not.toBe(box());
  }, 240_000);

  boxIt("waits for the second stop, as before, when the first one is not proven to be older than the save", async () => {
    // The record says that the box was opened a moment before that stop was confirmed.
    await t.db.execute(sql.raw(`create or replace function opened_too_early() returns trigger language plpgsql as $$ begin
      new.metadata := jsonb_set(new.metadata, '{sandboxStopAndRetain,openedAt}', to_jsonb(to_char((coalesce(new.metadata #>> '{sandboxStopAndRetain,openedAfterStop,confirmedAt}',
        new.metadata #>> '{sandboxStopAndRetain,priorStop,remoteExecutionTermination,confirmedAt}')::timestamptz - interval '1 millisecond') at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))); return new; end $$;
      drop trigger if exists opened_too_early on environment_leases;
      create trigger opened_too_early before update on environment_leases for each row
        when (new.metadata #>> '{sandboxStopAndRetain,openedAt}' is not null and coalesce(new.metadata #>> '{sandboxStopAndRetain,openedAfterStop,confirmedAt}',
          new.metadata #>> '{sandboxStopAndRetain,priorStop,remoteExecutionTermination,confirmedAt}') is not null and new.company_id = '${t.companyId}') execute function opened_too_early();`));
    try {
      const { first, minutes } = await savedAndNotStopped(1);
      expect(await minutes(heard, 7), await seen()).toBe(8);
      await minutes(heard, 20);
      expect((await t.runs()).at(-1)!.nativeSessionId, await seen()).not.toBe(first.nativeSessionId);
    } finally { await t.db.execute(sql`drop trigger opened_too_early on environment_leases`); }
  }, 240_000);

  // Our own records decide whether anything else was in the box: another lease of it, or a command of a run in it.
  boxIt.each(["another lease of that box", "a command of a run in it"])("waits for the second stop, as before, when a record since the first shows %s", async what => {
    const { first, minutes } = await savedAndNotStopped(1, async box => {
      const lease = (await leasesOf(box)).find(row => row.heartbeatRunId === firstRun)!;
      if (what === "another lease of that box") await t.db.insert(environmentLeases).values({ ...lease, id: randomUUID(), heartbeatRunId: null, issueId: null, status: "expired",
        acquiredAt: new Date(), releasedAt: new Date(), metadata: {} });
      else await t.db.insert(workspaceOperations).values({ companyId: t.companyId, heartbeatRunId: firstRun, phase: "workspace_provision", status: "running", startedAt: new Date() });
    });
    expect(first.id).toBe(firstRun);
    expect(await minutes(heard, 7), await seen()).toBe(8);
  }, 240_000);

  // By design, not by accident: the agent and every program it had started ended with the first stop. What a program of the box's own
  // writes after the save is in no save. The task goes on without it, nothing tells the person, and it stays in the old box until that
  // is removed. (If a run of ours works in the box, the save doesn't count: the cases above.)
  boxIt("leaves what is written into the old box after the save in that box", async () => {
    const { first, minutes, box } = await savedAndNotStopped(1);
    let late = "";
    await minutes(async () => {
      const failed = (await t.runs())[1]!;
      if (!late && (await t.holds()).some(hold => (readSystemRecovery(hold.evidence)?.preservationOperationIds.length ?? 0) > 0)) {
        late = join(t.boxes.get(box())!.outside(folder(failed).remoteCwd), "late.txt");
        await writeFile(late, "written after the save\n");
      }
      return heard();
    }, 20);
    const last = (await t.runs()).at(-1)!;
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect(last.nativeSessionId, await seen()).toBe(first.nativeSessionId);
    expect(folder(last).providerLeaseId, "another box").not.toBe(box());
    expect(existsSync(join(t.boxes.get(folder(last).providerLeaseId)!.outside(folder(last).remoteCwd), "late.txt"))).toBe(false);
    expect(late && existsSync(late), "it is still in the old box").toBe(true);
  }, 240_000);
});

// Fork: the save of a run's files at the end of its turn stands among the run's events, and the page is told that the run saves.
// Real queue, PostgreSQL, object store, executor, Runner and save; the other server is a process of its own. Only the provider
// and the model are stand-ins.
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { activityService } from "../activity.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { executionProjectionForRun } from "../execution-projection.js";
import { attemptNativeWorkspaceFinalization, recordNativeWorkspaceFinalizationFailure } from "./native-workspace-finalizer.js";

describeEmbeddedPostgres("the save at the end of a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });

  const last = async () => (await t.runs()).at(-1)!;
  const events = async (runId: string) => t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, "native.workspace_save"))).orderBy(asc(heartbeatRunEvents.seq));
  const page = async (runId: string) => {
    const { saving, phase, label, cause } = (await executionProjectionForRun(t.db, t.companyId, runId))!;
    return { saving, phase, label, cause };
  };
  const SAVING = { saving: true, phase: "finishing", label: "Saving…", cause: null };
  /** Each save takes the files out of the box in one archive, named by its operation. This is asked for the one at the end of a turn. */
  function atSave(answer: (runId: string) => Promise<boolean>) {
    t.provider.refuse = async ({ direction, from }) => {
      const id = direction === "out" ? /\/workspace-snapshots\/([^/]+)\/captured\/workspace\.pcws$/.exec(from)?.[1] : undefined;
      const [save] = id ? await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.id, id)) : [];
      return save?.metadata?.boundary === "final" ? answer(save.heartbeatRunId!) : false;
    };
  }
  /** One turn, while the database does this with each of these events before it is stored. */
  async function turnWith(body: string) {
    await t.db.execute(sql.raw(`create function on_save_event() returns trigger language plpgsql as $$ begin ${body} end $$`));
    try {
      await t.db.execute(sql.raw(`create trigger on_save_event before insert on heartbeat_run_events for each row
        when (new.event_type = 'native.workspace_save') execute function on_save_event()`));
      await t.writeMonthOnNextTurn();
      const run = (await t.wake()).at(-1)!;
      expect(run.status, run.error ?? "turn").toBe("succeeded");
      return run;
    } finally {
      await t.db.execute(sql.raw("drop function on_save_event cascade"));
    }
  }
  const outcomes = async (runId: string) => (await events(runId)).map(({ payload }) => payload!.outcome ?? payload!.state);

  boxIt("has a start and an end with the save's own times, and is no act of the agent's", async () => {
    t = await refusingSandboxTask(fixture);
    let during: Awaited<ReturnType<typeof page>> | undefined, begun: unknown[] = [], before = 0;
    atSave(async runId => { before = (await last()).lastOutputAt?.getTime() ?? 0; begun = await outcomes(runId); during = await page(runId); return false; });
    // The clock of these events is an hour ahead: whoever counts one as the agent's then says so.
    const run = await turnWith("new.created_at := new.created_at + interval '1 hour'; return new;");
    expect(begun, "the start stands before the files travel").toEqual(["started"]);
    expect(during).toEqual(SAVING);
    const [start, end, ...more] = await events(run.id);
    expect(more).toEqual([]);
    expect(end!.payload).toMatchObject({ state: "ended", outcome: "saved", durationMs: expect.any(Number), timing: { captureMs: expect.any(Number),
      transferMs: expect.any(Number), uploadMs: expect.any(Number), publishMs: expect.any(Number), entries: expect.any(Number), byteSize: expect.any(Number) } });
    expect(JSON.stringify([start, end].map(event => [event!.message, event!.payload]))).not.toMatch(/\/|month|March|pcws/);
    expect(await page(run.id)).toMatchObject({ phase: "completed" });
    expect(await page(run.id)).not.toHaveProperty("saving", true);
    const after = await last();
    // The server may still write down the agent's last output. Its hour is the output's own.
    expect(after.lastOutputAt!.getTime()).toBeLessThanOrEqual(Date.parse(String(start!.payload!.startedAt)));
    expect(after.lastOutputAt!.getTime()).toBeGreaterThanOrEqual(before);
expect(after.lastUsefulActionAt!.getTime(), "the save is no useful act of the agent's").toBeLessThanOrEqual(Date.now());
    // A run without that hour gets it when its task's runs are read.
    await t.db.update(heartbeatRuns).set({ livenessState: null, lastUsefulActionAt: null }).where(eq(heartbeatRuns.id, run.id));
    await activityService(t.db).runsForIssue(t.companyId, t.issueId);
    await expect.poll(async () => (await last()).livenessState, { timeout: 30_000 }).not.toBeNull();
    expect((await last()).lastUsefulActionAt?.getTime() ?? 0).toBeLessThanOrEqual(Date.now());
    expect(await t.runs(), "nobody is woken").toHaveLength(1);
    // The next turn leaves the files as they are.
    await t.say("Check April too.");
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "second turn").toBe("succeeded");
    expect(await outcomes(next.id)).toEqual(["started", "unchanged"]);
  }, 240_000);

  boxIt("says that it failed, and a second try has a start and an end of its own", async () => {
    t = await refusingSandboxTask(fixture);
    await t.writeMonthOnNextTurn();
    let refuse = true, during: Awaited<ReturnType<typeof page>> | undefined;
    atSave(async runId => { during = await page(runId); return refuse; });
    await t.wake();
    const { id } = await last();
    expect(await outcomes(id)).toEqual(["started", "failed"]);
    expect(during).toEqual(SAVING);
    const again = async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, id));
      const result = await attemptNativeWorkspaceFinalization({ db: t.db, runId: id,
        environmentRuntime: environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }) });
      if (result.kind !== "completed") throw new Error(`no try: ${result.kind}`);
      if (result.operation.status !== "succeeded") await recordNativeWorkspaceFinalizationFailure(t.db, id, result.operation);
      return result.operation.status;
    };
    expect(await again()).toBe("failed");
    expect(await page(id), "between two tries nothing is saved").toMatchObject({ saving: undefined, label: expect.not.stringContaining("Saving") });
    refuse = false; during = undefined;
    expect(await again()).toBe("succeeded");
    expect(during, "the earlier failure is not the state of a try that runs").toEqual(SAVING);
    expect(await outcomes(id)).toEqual(["started", "failed", "started", "failed", "started", "saved"]);
    expect(await page(id)).not.toHaveProperty("saving", true);
  }, 240_000);

  boxIt("changes nothing in the closing when it cannot be written", async () => {
    t = await refusingSandboxTask(fixture);
    // A sequence keeps its count when the insert that asked it is refused.
    await t.db.execute(sql.raw("create sequence refused_save_events"));
    const run = await turnWith("perform nextval('refused_save_events'); raise exception 'refused';");
    expect(await t.db.execute(sql.raw("select last_value::int as tries from refused_save_events")), "a start and an end").toMatchObject([{ tries: 2 }]);
    expect(await outcomes(run.id)).toEqual([]);
    expect(await t.db.select({ saved: sql<string>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'state'` }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, run.id))).toEqual([{ saved: "saved" }]);
  }, 240_000);

  boxIt.each([["alone", false], ["beside others", true]] as const)("is over on the page when its server dies, the server %s", async (_how, shared) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "4000");
    t = await refusingSandboxTask(fixture);
    const other = await t.otherServer();
    let during: Awaited<ReturnType<typeof page>> | undefined;
    atSave(async runId => {
      if (during) return false;
      during = await page(runId);
      other.child.kill("SIGKILL");
      return false;
    });
    await t.writeMonthOnNextTurn();
    void t.say("Check March.", {}, other.wakeup).catch(error => console.log("OTHER", String(error).slice(0, 600)));
    await expect.poll(() => during !== undefined, { timeout: 120_000 }).toBe(true);
    const { id } = await last();
    expect(await outcomes(id), "no end was written").toEqual(["started"]);
    // Alone, a server never has another one's save beside it: what an earlier one began is over.
    expect(during!.saving).toBe(shared ? true : undefined);
    await expect.poll(async () => (await page(id)).saving, { timeout: 30_000 }).toBe(undefined);
    // Nobody stands behind this run any more. It ends here, or the next case's servers take it up.
    await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, id));
    await t.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
  }, 240_000);
});

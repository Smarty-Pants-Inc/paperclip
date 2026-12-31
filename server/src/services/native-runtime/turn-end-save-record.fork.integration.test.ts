// Fork: the save of a run's files at the end of its turn stands among the run's events. Real queue,
// PostgreSQL, object store, executor, Runner and save. Only the provider and the model are stand-ins.
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { activityService } from "../activity.js";
import { environmentRuntimeService } from "../environment-runtime.js";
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
    let begun: unknown[] = [], before = 0;
    atSave(async runId => { before = (await last()).lastOutputAt?.getTime() ?? 0; begun = await outcomes(runId); return false; });
    // The clock of these events is an hour ahead: whoever counts one as the agent's then says so.
    const run = await turnWith("new.created_at := new.created_at + interval '1 hour'; return new;");
    expect(begun, "the start stands before the files travel").toEqual(["started"]);
    const [start, end, ...more] = await events(run.id);
    expect(more).toEqual([]);
    expect(end!.payload).toMatchObject({ state: "ended", outcome: "saved", durationMs: expect.any(Number), timing: { captureMs: expect.any(Number),
      transferMs: expect.any(Number), uploadMs: expect.any(Number), publishMs: expect.any(Number), entries: expect.any(Number), byteSize: expect.any(Number) } });
    expect(JSON.stringify([start, end].map(event => [event!.message, event!.payload]))).not.toMatch(/\/|month|March|pcws/);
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
    let refuse = true;
    atSave(async () => refuse);
    await t.wake();
    const { id } = await last();
    expect(await outcomes(id)).toEqual(["started", "failed"]);
    const again = async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, id));
      const result = await attemptNativeWorkspaceFinalization({ db: t.db, runId: id,
        environmentRuntime: environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }) });
      if (result.kind !== "completed") throw new Error(`no try: ${result.kind}`);
      if (result.operation.status !== "succeeded") await recordNativeWorkspaceFinalizationFailure(t.db, id, result.operation);
      return result.operation.status;
    };
    expect(await again()).toBe("failed");
    refuse = false;
    expect(await again()).toBe("succeeded");
    expect(await outcomes(id)).toEqual(["started", "failed", "started", "failed", "started", "saved"]);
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
});

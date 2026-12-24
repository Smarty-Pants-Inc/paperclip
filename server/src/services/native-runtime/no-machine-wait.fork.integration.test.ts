// Fork: a provider that has no machine to give right now. The task waits outside a run and goes on by itself, in its own box and
// conversation; nobody gets a hold or a Retry. Real queue, worker, PostgreSQL, executor and Runner; the provider is a stand-in at
// its plug-in's RPC edge, with the errors the plug-in's own SDK sends over that edge.
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRuns, issues, plugins, sandboxCreationOperations } from "@paperclipai/db";
import { environmentAcquireErrorData, environmentResumeErrorData, JsonRpcCallError, PluginEnvironmentAcquisitionError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.", BUDGET_MS = 300_000, MINUTE = 60_000;
const START = "environmentAcquireLease", WAKE = "environmentResumeLease", LOOK = "environmentInspectLease";

describeEmbeddedPostgres("a start while the provider has no machine", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // As the real plug-in declares: it can be asked later which box a creation made.
    await t.db.update(plugins).set({ manifestJson: sql`jsonb_set(${plugins.manifestJson}, '{environmentDrivers,0,creationOperationVersion}', '1')` })
      .where(eq(plugins.packageName, "@test/boat"));
  });
  afterEach(async () => { await t?.close(); });

  /** Every start and wake is answered with this error until the returned function gives the provider a machine again. */
  function refuseStarts(refusal: (method: string) => Error) {
    const asked: string[] = [], lookedFor: string[] = [], call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    let refusing = true;
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: { creationOperation?: { id: string } }, ...rest: unknown[]) => {
      if (method === START || method === WAKE) {
        asked.push(method);
        if (refusing) throw refusal(method);
      }
      if (method === LOOK && params.creationOperation) {
        // The look went through and found no box. A look that fails is an error instead, and is repeated.
        lookedFor.push(params.creationOperation.id);
        return { providerLeaseId: params.creationOperation.id, state: "unknown" };
      }
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    return { asked, lookedFor, machineIsBack: () => { refusing = false; } };
  }
  const rpc = (data: unknown) => new JsonRpcCallError({ code: -32000, message: "Boat has no free machine", data });
  /** "No machine, ask again in a minute", as a plug-in reports it for a box it was to make or to wake. */
  const noMachine = (elapsedMs = 1_600) => (method: string) => {
    const cause = Object.assign(new Error("no_ready_machine"), { status: 503, unavailableUntil: new Date(Date.now() + MINUTE).toISOString() });
    return rpc(method === WAKE ? environmentResumeErrorData(cause) : environmentAcquireErrorData(new PluginEnvironmentAcquisitionError(
      "Boat has no free machine", { phase: "create", elapsedMs, budgetMs: BUDGET_MS }, cause)));
  };

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  /** The task waits: one run is due later in the provider's lane, and no person is asked for anything. */
  async function expectWaiting() {
    const runs = await t.runs(), last = runs.at(-1)!;
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.scheduledRetryReason ?? "-"} ${run.error ?? ""}`).join("\n");
    expect(last, seen).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "environment_provider_wait" });
    expect(runs.at(-2), seen).toMatchObject({ status: "failed", errorCode: "environment_provider_unavailable" });
    const current = await task();
    expect(current.status, seen).toBe("in_progress");
    expect((await t.holds()).filter(hold => hold.status === "active"), seen).toEqual([]);
    expect(await taskInterruptionPresentation(t.db, current), seen).toMatchObject({ state: "working", canRetry: false,
      retryWait: { reason: "environment_provider_wait", message: expect.stringContaining("Paperclip continues this task automatically") } });
    return last;
  }
  /** The waiting run after this much more time: it is due, and the wait is that much older. */
  async function later(minutes: number) {
    const last = (await t.runs()).at(-1)!, by = `${minutes} minutes`;
    const earlier = (key: string) => sql`to_jsonb(to_char(((${heartbeatRuns.contextSnapshot} #>> ${`{environmentProviderWait,${key}}`}::text[])::timestamptz
      - ${by}::interval) at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))`;
    await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000),
      contextSnapshot: sql`jsonb_set(jsonb_set(${heartbeatRuns.contextSnapshot}, '{environmentProviderWait,waitingSince}', ${earlier("waitingSince")}),
        '{environmentProviderWait,unavailableUntil}', ${earlier("unavailableUntil")})` }).where(eq(heartbeatRuns.id, last.id));
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.drain();
  }
  const makeChat = () => t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active",
    scope: "chat" }).where(eq(issues.id, t.issueId));
  const ownCreations = () => eq(sandboxCreationOperations.issueId, t.issueId);
  const creations = async () => (await t.db.select({ id: sandboxCreationOperations.id }).from(sandboxCreationOperations)
    .where(ownCreations()).orderBy(sandboxCreationOperations.createdAt)).map(row => row.id);
  /** The server's own cleanup a day later: it asks the provider about every creation whose end it does not know. */
  async function cleanUpADayLater() {
    const dayAgo = new Date(Date.now() - 24 * 60 * MINUTE);
    await t.db.update(sandboxCreationOperations).set({ nextAttemptAt: dayAgo,
      metadata: sql`${sandboxCreationOperations.metadata} || ${JSON.stringify({ creationSettleAt: dayAgo.toISOString() })}::jsonb` }).where(ownCreations());
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  }
  /** The person's Stop button. */
  async function stop(runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }), errorHandler);
    const response = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
    expect(response.status, JSON.stringify(response.body)).toBe(200);
  }

  /** One finished turn, and its box asleep. */
  async function firstTurnThenAsleep() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    return first!;
  }

  boxIt.each(["task", "person's chat"])("a %s keeps its sleeping box and its conversation, past the 30 minutes too", async kind => {
    if (kind !== "task") await makeChat();
    const first = await firstTurnThenAsleep(), [box] = t.boxes.keys();
    const shortage = refuseStarts(noMachine());
    await t.say(WORDS);
    await t.drain();
    await expectWaiting();
    expect(shortage.asked, "asked once, and no other box").toEqual([WAKE]);
    await t.say(MORE);
    await t.drain();
    await later(40);
    await expectWaiting();
    await later(25);
    await expectWaiting();
    expect(shortage.asked).toEqual([WAKE, WAKE, WAKE]);

    shortage.machineIsBack();
    await later(5);
    await t.drain();
    const last = (await t.runs()).filter(run => run.status === "succeeded").at(-1)!;
    expect(last).toMatchObject({ nativeSessionId: first.nativeSessionId });
    expect(last.id).not.toBe(first.id);
    expect([...t.boxes.keys()], "the same box").toEqual([box]);
    const opens = await t.opens(), thread = opens[0]!.thread;
    expect(opens.slice(1).every(open => open.event === "resume" && open.thread === thread), "the same conversation").toBe(true);
    expect([await t.heard(WORDS), await t.heard(MORE)], "each message reaches the model once").toEqual([1, 1]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 280_000);

  boxIt("a person's Stop ends the wait, and nothing starts when a machine is back", async () => {
    await makeChat();
    await firstTurnThenAsleep();
    const shortage = refuseStarts(noMachine());
    await t.say(WORDS);
    await t.drain();
    const waiting = await expectWaiting();
    await stop(waiting.id);
    shortage.machineIsBack();
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * MINUTE));
    await t.drain();
    const runs = await t.runs();
    expect(runs.at(-1), runs.map(run => `${run.id} ${run.status} ${run.errorCode ?? "-"} ${run.invocationSource} ${JSON.stringify(run.contextSnapshot?.wakeReason)}`).join("\n"))
      .toMatchObject({ id: waiting.id, status: "cancelled" });
    expect(shortage.asked).toEqual([WAKE]);
  }, 180_000);

  boxIt.each([
    ["was refused at once", 1_600],
    ["stood in the provider's line to its end", BUDGET_MS],
  ] as const)("a new box that %s: the task waits after the first refusal", async (_how, elapsedMs) => {
    const shortage = refuseStarts(noMachine(elapsedMs));
    await t.say(WORDS);
    await t.drain();
    await expectWaiting();
    expect(shortage.asked).toEqual([START]);
    // Whatever the refusal said, the server looks once whether a box was made after all. When there is none, it does not ask again.
    const [creation, ...more] = await creations();
    expect(more).toEqual([]);
    await cleanUpADayLater();
    await cleanUpADayLater();
    expect(shortage.lookedFor).toEqual([creation]);
    shortage.machineIsBack();
    await later(5);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded" });
    expect(await t.heard(WORDS)).toBe(1);
    expect(t.boxes.size).toBe(1);
  }, 180_000);

  boxIt("a refusal that names no time and no passing status stops as before", async () => {
    const shortage = refuseStarts(() => new JsonRpcCallError({ code: -32000, message: "creator_logins_box_refused: sandbox access is forbidden" }));
    await t.say(WORDS);
    await t.drain();
    const runs = await t.runs();
    expect(runs[0]).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    expect(runs.filter(run => run.scheduledRetryReason === "environment_provider_wait")).toEqual([]);
    expect(shortage.asked.length).toBeGreaterThan(0);
    expect(await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.issueId, t.issueId), eq(environmentLeases.status, "active")))).toEqual([]);
  }, 180_000);
});

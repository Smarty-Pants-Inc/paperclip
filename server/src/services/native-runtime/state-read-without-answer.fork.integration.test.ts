// Fork: a person writes to an agent whose computer is slow for a moment. The server's look at the saved conversation gets no answer.
// That never counts as "nothing there": he goes on in the same conversation, also when a start fell over it and the server begins
// again by itself. Real queue, PostgreSQL, executor and Runner; the provider is a stand-in at its plug-in RPC edge.
import { randomUUID } from "node:crypto";
import { readdir, rm } from "node:fs/promises";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { reconcileSafeNativeReplacements } from "./native-safe-replacement.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** What the server gets instead of an answer: errors in the plug-in's words, or a command cut off at its limit. */
const UNSURE = "Boat command result_unconfirmed, evidence=unknown (possibly ran).", API = "Boat API call failed (unavailable) (timeout).",
  LINE = "socket hang up", LATE = "cut off at its limit";
/** The server asks twice: before the start takes over, when it lacks the files of the last turn, and again when it opens the conversation. */
const BEFORE = "asked before the start", AFTER = "asked at the opening", BOTH = "both";
const lookOf = (command: string) => /^sh -c test -f \S+\/runner-state\.json. && base64 < \S+$/.test(command) ? BEFORE
  : /^sh -c test -f \S+\/runner-state\.json. && test -f \S+ && base64 < \S+$/.test(command) ? AFTER : null;

describeEmbeddedPostgres("a look at the saved conversation that gets no answer", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** The looks until the conversation was opened again. */
  let looks: string[];
  /** What a look gets. Nothing: the computer's own answer. */
  let instead: (look: string, box: string, command: string) => string | undefined | Promise<undefined>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    type Call = (plugin: string, method: string, params: any, ...rest: unknown[]) => Promise<unknown>;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    instead = () => undefined;
    looks = [];
    manager.call = async (plugin, method, params, ...rest) => {
      const command = method === "environmentExecute" ? [params.command, ...params.args ?? []].join(" ") : "";
      const box = params.providerLeaseId ?? params.lease?.providerLeaseId;
      const look = lookOf(command);
      if (look && (await t.opens()).length === 1) looks.push(look);
      const got = look ? await instead(look, box, command) : undefined;
      if (got === LATE) return { exitCode: null, signal: null, stdout: "", stderr: "", timedOut: true };
      if (got) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: got });
      return call.call(manager, plugin, method, params, ...rest);
    };
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    looks = [];
  });

  const saveFiles = async () => { await Promise.all(await reconcileRetainedWorkspaces(t.db,
    environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments, true) ?? []); };

  /** What the server does by itself after a fall, every wait it has recorded already over, until the next start has ended. */
  async function nextStart() {
    const before = (await t.runs()).length;
    for (let minute = 60; minute < 120; minute += 5) {
      const now = new Date(Date.now() + minute * 60_000);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await saveFiles();
      await reconcileSafeNativeReplacements(t.db);
      await settleUnrecoverableExecutions(t.db, new Date());
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(now);
      const runs = await t.drain();
      if (runs.length > before || runs.at(-1)!.status === "succeeded") break;
    }
  }
  const putAside = async () => (await Promise.all([t.controller, ...[...t.boxes.values()].map(box => box.outside("/box"))]
    .map(folder => readdir(folder, { recursive: true }).catch(() => [])))).flat().filter(name => /continuity-break[^/]*$/.test(name));

  /** So many starts fell. Then he answered once, and knew what they had been talking about. */
  async function expectSameConversation(falls: number) {
    const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`LOOKS ${JSON.stringify(looks)} BOXES ${t.boxes.size} OPENS ${JSON.stringify(await t.opens())}\n${seen}\n`);
    expect(runs.map(run => run.status), seen).toEqual(["succeeded", ...Array(falls).fill("failed"), "succeeded"]);
    expect(await putAside()).toEqual([]);
    const [opened] = await t.opens();
    expect(await t.opens(), seen).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect(runs.filter(run => run.nativeSessionId !== runs[0]!.nativeSessionId || run.contextSnapshot?.forceFreshSession === true)).toEqual([]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect([await t.heard(WORDS), await t.answerCount()]).toEqual([1, 2]);
  }
  async function expectFall() {
    await t.say(WORDS);
    const fallen = (await t.drain()).at(-1)!;
    expect([fallen.status, await putAside(), await t.heard(WORDS)], fallen.error ?? "no error").toEqual(["failed", [], 0]);
    return fallen;
  }

  boxIt.each([[UNSURE, BEFORE], [API, BEFORE], [LATE, BEFORE], [UNSURE, AFTER], [LINE, AFTER], [LATE, AFTER]] as const)(
    "goes on at once when the first look gets no answer: %s, %s", async (what, where) => {
    let cut = 0;
    instead = look => look === where && cut++ === 0 ? what : undefined;
    await t.say(WORDS);
    await t.drain();
    await expectSameConversation(0);
  }, 180_000);

  boxIt.each([[UNSURE, BEFORE, 1], [API, BEFORE, 1], [LATE, BEFORE, 1], [UNSURE, AFTER, 1], [API, BOTH, 3]] as const)(
    "keeps the conversation when no look gets an answer: %s, %s, starts: %s", async (what, where, falls) => {
    let silent = true;
    instead = look => silent && (where === BOTH || look === where) ? what : undefined;
    await expectFall();
    for (let n = 1; n <= falls; n++) {
      silent = n < falls;
      await nextStart();
    }
    await expectSameConversation(falls);
  }, 300_000);

  boxIt("goes on in the same conversation in another computer when this one never answers again", async () => {
    const [silent] = t.boxes.keys();
    instead = (_look, box) => box === silent ? UNSURE : undefined;
    await expectFall();
    await nextStart();
    await nextStart();
    await expectSameConversation(2);
    const last = (await t.runs()).at(-1)!;
    expect((await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id)))[0]!.providerLeaseId).not.toBe(silent);
  }, 300_000);

  boxIt.each(["at once", "when his files are saved"])("goes on in the same conversation when the person presses Retry after the fall %s", async when => {
    let silent = true;
    instead = look => silent && look === BEFORE ? UNSURE : undefined;
    const fallen = await expectFall();
    silent = false;
    if (when !== "at once") await saveFiles();
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: fallen.id, idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    if (retry.requestId) await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId);
    if ((await t.drain()).length === 2) await nextStart();
    await expectSameConversation(1);
  }, 300_000);

  boxIt.each([1, 2])("keeps the save when it has been brought into a new computer and the look at it gets no answer: %s", async times => {
    let cut = 0;
    t.provider.resume = () => "expired";
    instead = () => { t.provider.resume = undefined; return cut++ < times ? LATE : undefined; };
    await t.say(WORDS);
    await t.drain();
    if (times === 2) await nextStart();
    await expectSameConversation(times - 1);
  }, 300_000);

  boxIt("takes the computer's word after one look when nothing is there", async () => {
    let gone = false;
    instead = async (look, box, command) => {
      if (look === AFTER && !gone) await rm(t.boxes.get(box)!.outside(/test -f '(\S+)'/.exec(command)![1]!));
      gone ||= look === AFTER;
      return undefined;
    };
    await t.say(WORDS);
    const last = (await t.drain()).at(-1)!;
    expect([last.status, last.error, looks]).toEqual(["failed", expect.stringContaining("resumed_unavailable"), [BEFORE, AFTER]]);
    await nextStart();
    process.stdout.write(`THEN ${JSON.stringify([(await t.runs()).map(run => [run.status, run.errorCode, run.error, run.contextSnapshot?.forceFreshSession]), await t.opens(), await t.heard(WORDS)])}\n`);
  }, 180_000);
});

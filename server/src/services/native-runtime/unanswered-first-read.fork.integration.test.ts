// Fork: a person writes to an agent, and another server than last time takes her message. It lacks the files of the last turn and asks
// the agent's computer, which is slow for a moment and gives no answer. One such start keeps the conversation. A second one, or one
// on a task that waits for a person, goes the way it always went. Real queue, PostgreSQL, executor and Runner; the provider is a
// stand-in at its plug-in RPC edge.
import { randomUUID } from "node:crypto";
import { desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, approvals, environmentLeases, issueApprovals, issueComments, issues, issueThreadInteractions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { requestTaskRetry } from "../task-retry.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { reconcileSafeNativeReplacements } from "./native-safe-replacement.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** What the server gets instead of an answer: errors in the plug-in's words, or a command cut off at its limit. */
const UNSURE = "Boat command result_unconfirmed, evidence=unknown (possibly ran).", API = "Boat API call failed (unavailable) (timeout).",
  LATE = "cut off at its limit";
/** The look, by the conversation it is about. */
const lookedFor = (command: string) => /^sh -c test -f \S+\/sessions\/(\w+)\/\S*runner-state\.json. && base64 < \S+$/.exec(command)?.[1];

describeEmbeddedPostgres("the first look at the last turn gets no answer", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** What the server gets when it looks for the state of the first conversation. Nothing: the computer's own answer. */
  let instead: () => string | undefined;
  let looks: number;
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
    looks = 0;
    let conversation: string | undefined;
    manager.call = async (plugin, method, params, ...rest) => {
      const command = method === "environmentExecute" ? [params.command, ...params.args ?? []].join(" ") : "";
      const about = lookedFor(command);
      const got = about && about === (conversation ??= about) && ++looks ? instead() : undefined;
      if (got === LATE) return { exitCode: null, signal: null, stdout: "", stderr: "", timedOut: true };
      if (got) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: got });
      return call.call(manager, plugin, method, params, ...rest);
    };
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    looks = 0;
  });

  const saveFiles = async () => { await Promise.all(await reconcileRetainedWorkspaces(t.db,
    environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments, true) ?? []); };

  /** What the server does by itself after a fall, until the next start has ended. By the real clock, or with every wait already over.
   * Returns the seconds. */
  async function nextStart(clock: "real" | "ahead" = "ahead") {
    const before = (await t.runs()).length, began = Date.now(), ahead = clock === "ahead";
    for (let round = 0; round < (ahead ? 12 : 90); round++) {
      const now = new Date(Date.now() + (ahead ? 60 + 5 * round : 0) * 60_000);
      if (ahead) await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await saveFiles();
      await reconcileSafeNativeReplacements(t.db);
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(now);
      if ((await t.drain()).length > before) break;
      if (!ahead) await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    return (Date.now() - began) / 1_000;
  }
  /** The marks the starts left, oldest first. */
  const marks = async () => Promise.all((await t.runs()).map(async run => (await t.db.select({ detail: nativeRunFinalizations.failureDetail })
    .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]?.detail?.savedConversationUntouched === true));

  /** So many starts fell. Then he answered her words once: in the same conversation, knowing the turn before, or in a new one, and she is told. */
  async function expectAnswer(conversation: "same" | "new", falls: number) {
    const runs = await t.runs(), opens = await t.opens(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`LOOKS ${looks} BOXES ${t.boxes.size} OPENS ${JSON.stringify(opens)} MARKS ${JSON.stringify(await marks())}\n${seen}\n`);
    expect(runs.map(run => run.status), seen).toEqual(["succeeded", ...Array(falls).fill("failed"), "succeeded"]);
    const same = conversation === "same";
    expect(opens.map(open => [open.event, open.thread === opens[0]!.thread])).toEqual([["start", true], [same ? "resume" : "start", same]]);
    expect(runs.at(-1)!.nativeSessionId === runs[0]!.nativeSessionId).toBe(same);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, same ? 1 : 0]);
    expect([await t.heard(WORDS), await t.answerCount()]).toEqual([1, 2]);
    const [told] = await t.db.select({ body: issueComments.body }).from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${runs.at(-1)!.id} and ${issueComments.body} like 'New session%'`).orderBy(desc(issueComments.createdAt));
    expect(!!told, told?.body).toBe(!same);
  }
  async function expectFall(wakeup?: Parameters<typeof t.say>[2]) {
    await t.say(WORDS, {}, wakeup);
    const fallen = (await t.drain()).at(-1)!;
    expect([fallen.status, fallen.errorCode, await t.heard(WORDS)], fallen.error ?? "no error")
      .toEqual(["failed", "native_continuation_requires_reconciliation", 0]);
    return fallen;
  }
  const withoutSave = async () => {
    await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.companyId, t.companyId));
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'nativeHarnessBackup'` }).where(eq(environmentLeases.companyId, t.companyId));
  };

  boxIt.each([UNSURE, API, LATE])("goes on at once when the second look is answered: %s", async what => {
    instead = () => looks === 1 ? what : undefined;
    await t.say(WORDS);
    await t.drain();
    await expectAnswer("same", 0);
  }, 180_000);

  boxIt("keeps the conversation after one start without an answer, and goes on within a minute and a half", async () => {
    instead = () => looks <= 2 ? UNSURE : undefined;
    await expectFall();
    const seconds = await nextStart("real");
    process.stdout.write(`SECONDS from the fall to the end of the next start, by the real clock: ${seconds}\n`);
    await expectAnswer("same", 1);
    expect(seconds).toBeLessThan(90);
  }, 300_000);

  boxIt.each([[API, "his last turn is saved"], [LATE, "his last turn is saved"], [UNSURE, "there is no save"]])(
    "keeps the conversation after one start without an answer: %s, %s", async (what, save) => {
    if (save === "there is no save") await withoutSave();
    // However often this start looks: this line asks again more often when a command was cut off at its limit than after an error.
    let fell = false;
    instead = () => fell ? undefined : what;
    await expectFall();
    process.stdout.write(`LOOKS of the start that fell: ${looks}\n`);
    fell = true;
    await nextStart();
    await expectAnswer("same", 1);
  }, 300_000);

  boxIt.each(["his last turn is saved", "there is no save"])("answers in a new conversation after two starts without an answer: %s", async save => {
    if (save === "there is no save") await withoutSave();
    instead = () => UNSURE;
    await expectFall();
    await nextStart();
    expect([(await t.runs()).map(run => run.status), await marks()]).toEqual([["succeeded", "failed", "failed"], [false, true, false]]);
    await nextStart();
    await expectAnswer("new", 2);
  }, 300_000);

  boxIt.each(["in review", "a question waits", "an approval waits"])("leaves everything as before when she writes on a task that waits for a person: %s", async wait => {
    instead = () => UNSURE;
    await expectFall(async (...wake) => {
      const scope = { companyId: t.companyId, issueId: t.issueId };
      if (wait === "in review") await t.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, t.issueId));
      else if (wait === "a question waits") await t.db.insert(issueThreadInteractions).values({ ...scope, kind: "ask_user_questions", status: "pending",
        createdByAgentId: t.agentId, payload: { version: 1, questions: [{ id: "ledger", prompt: "Which ledger?", selectionMode: "single", required: true,
          options: [{ id: "plum", label: "Plum ledger" }, { id: "teal", label: "Teal ledger" }] }] } });
      else {
        const [approval] = await t.db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: t.agentId, payload: { title: "Close March?" } }).returning();
        await t.db.insert(issueApprovals).values({ ...scope, approvalId: approval!.id });
      }
      return t.heartbeat.wakeup(...wake);
    });
    // In review, or while an approval waits, she gets her answer in a new conversation. With a question open the recovery waits for the person.
    expect(await marks()).toEqual([false, false]);
    await nextStart();
    if (wait !== "a question waits") await expectAnswer("new", 1);
    else expect([(await t.runs()).map(run => run.status), await t.opens()]).toEqual([["succeeded", "failed"], [(await t.opens())[0]]]);
  }, 300_000);

  boxIt.each(["before", "after"])("answers her Retry on the very next start %s the files are saved", async when => {
    instead = () => looks <= 2 ? UNSURE : undefined;
    const fallen = await expectFall();
    expect(await marks()).toEqual([false, true]);
    const saves = async () => (await t.holds()).flatMap(hold => {
      const save = readSystemRecovery(hold.evidence);
      return save?.sourceRunId === fallen.id ? [save.state] : [];
    });
    if (when === "after") await expect.poll(async () => {
      await saveFiles();
      return saves();
    }, { timeout: 60_000 }).toContain("complete");
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: fallen.id, idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    expect(retry.requestId).toBeTruthy();
    if (when === "before") expect((await saves()).some(state => ["scheduled", "running", "awaiting_evidence"].includes(state))).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    if (when === "before") {
      // A dirty writer's capture now precedes admission. No empty workspace,
      // second press or clock advance: deliver the same receipt after the save.
      expect(await t.drain()).toHaveLength(2);
      expect(await t.heard(WORDS)).toBe(0);
      const [waiting] = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!));
      expect(waiting).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await expect.poll(async () => { await saveFiles(); return saves(); }, { timeout: 60_000 }).toContain("complete");
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, requestId: retry.requestId! });
      await t.drain();
    } else if ((await t.drain()).length === 2) await nextStart();
    await expectAnswer("same", 1);
    const receiver = (await t.runs())[2]!;
    expect(receiver.contextSnapshot?.taskRetryRequestId).toBe(retry.requestId);
    if (when === "before") {
      expect(receiver.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "saved",
        workspaceId: (fallen.runnerProfileJson!.remoteWorkspace as { workspaceId: string }).workspaceId });
      expect(receiver.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: receiver.id, failedStartId: fallen.id });
    }
  }, 300_000);

  boxIt("hears both messages once when she writes again right after the fall", async () => {
    instead = () => looks <= 2 ? UNSURE : undefined;
    await expectFall();
    const more = "And check May, please.";
    await t.say(more);
    if ((await t.drain()).length === 2) await nextStart();
    await expectAnswer("same", 1);
    expect(await t.heard(more)).toBe(1);
  }, 300_000);
});

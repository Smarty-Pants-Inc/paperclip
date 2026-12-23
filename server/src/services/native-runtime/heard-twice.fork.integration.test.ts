// Fork: a file transfer the sandbox provider refuses before a turn never costs the conversation, and a person's
// message reaches the model once. Real queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at
// its plug-in's RPC edge. Exercise both a text-only refusal and the worker's bounded delay hint.
import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions,
  issues, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_PROGRESS_BOUND_MS, FRESH_CONTINUATION_SAVED_WORK_BOUND_MS } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment, warmIdleCloseRetryTiming } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** How long the provider's edge holds a transfer before it answers that the provider's own server cannot be reached. */
const UNREACHABLE_MS = 19_700;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a transfer the sandbox provider refuses before a turn", () => {
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs;
  let t: Task;
  // The server runs teardown hooks in order. Close the warm owner while its database is still open.
  afterEach(async () => { warmIdleCloseRetryTiming.retryMs = idleRetryMs; await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  /** One finished turn, its session held warm and its conversation saved. */
  async function firstTurn(chat = false) {
    if (chat) await t.say("Check March.", { conversationSessionGeneration: 0 });
    const [first] = chat ? await t.drain() : await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (chat) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return first!;
  }

  /** The conversation went on: same session, the model knew every turn before, and heard the person once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof firstTurn>>, known = [0, 1], heard = 1) {
    const runs = await t.runs(), last = runs.at(-1)!, [opened] = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`CONVERSATION before=${first.nativeSessionId} after=${last.nativeSessionId} heard=${await t.heard(WORDS)}`
      + ` opens=${JSON.stringify(await t.opens())}\n${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(last.contextSnapshot?.forceFreshSession, seen).not.toBe(true);
    expect.soft(await t.opens(), seen).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(known);
    expect(await t.heard(WORDS)).toBe(heard);
  }

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass(due?: Map<string, number>, stopBeforeDelivery = false) {
    const last = (await t.runs()).at(-1)!;
    // A pass can observe a save still running and set the next check relative
    // to its supplied clock. Advance to that deadline, not the previous pass.
    const signIn = last.errorCode === "runner_ingress_startup_failed";
    const checks = (await t.holds()).map(h => {
      const check = h.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
      // An idle restore reaches the progress bound before the board deadline.
      const bound = signIn ? FRESH_CONTINUATION_PROGRESS_BOUND_MS : FRESH_CONTINUATION_SAVED_WORK_BOUND_MS;
      return Math.max(check?.nextCheckAt ?? 0, (check?.firstPendingAt ?? 0) + bound);
    });
    const later = new Date(Math.max(Date.now() + (signIn ? 2 : 60) * 60_000, ...checks) + 1);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    if (due) {
      // Read what another server would pick up before advancing to that deadline.
      await settleUnrecoverableExecutions(t.db, new Date());
      for (const { evidence } of await t.holds()) {
        const check = evidence.freshContinuationCheck as { nextCheckAt?: number } | undefined;
        if (check?.nextCheckAt && typeof evidence.runId === "string") {
          due.set(evidence.runId, Math.min(due.get(evidence.runId) ?? Infinity, check.nextCheckAt));
        }
      }
    }
    await settleUnrecoverableExecutions(t.db, later);
    if (stopBeforeDelivery) return last;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each([false, true])("leaves the box that cannot export a completed turn before asking for another answer, stop receipt delayed: %s", async delayed => {
    const first = await firstTurn();
    const [box] = t.boxes.keys();
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out";
    await t.say("The second turn, never saved.");
    await t.drain();
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    for (let i = 0; i < 3; i++) await pass();
    const second = (await t.runs())[1]!;
    expect(second.errorCode).toBe("native_workspace_sync_out_retry_exhausted");
    const extra = "Once more, please.";
    await t.say(extra);
    let last = (await t.drain()).at(-1)!;
    if (delayed) await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` })
      .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.providerLeaseId} = ${box}`);
    for (let i = 0; i < 8 && last.status !== "succeeded"; i++) last = await pass();
    const all = await t.runs(), turns = await t.turns();
    process.stdout.write(`HEARD-CHECK delayed=${delayed} boxes=${t.boxes.size} firstBoxKept=${t.boxes.has(box!)} heardWords=${await t.heard(WORDS)} heardExtra=${await t.heard(extra)} answers=${await t.answerCount()} lastStatus=${last.status}\n`
      + all.map((r, n) => `HEARD-RUN ${n} ${r.status} ${r.errorCode ?? "-"} session=${String(r.nativeSessionId).slice(0, 8)} retryOf=${all.findIndex(x => x.id === r.retryOfRunId)}`).join("\n") + "\n"
      + turns.map((x, n) => `HEARD-TURN ${n} thread=${x.thread.slice(0, 8)} knew=${x.before} words=${x.text!.includes(WORDS)} extra=${x.text!.includes(extra)} chars=${x.text!.length} start=${JSON.stringify(x.text!.slice(0, 160))}`).join("\n") + "\n");
    expect(t.boxes.has(box!)).toBe(true);
    expect(t.boxes.size).toBe(2);
    expect(last.status, last.error ?? "replacement").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.heard(extra)).toBe(1);
    expect(await t.answerCount()).toBe(3);
  }, 200_000);
});

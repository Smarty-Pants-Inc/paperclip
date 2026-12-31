// Real queue, delivery, Runner, journal and object storage. Seed the interrupted turn at the point
// where its sandbox has restarted. The provider and the model are the sandbox fixture's stand-ins.
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, isNotNull } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { activityLog, agentTaskSessions, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { freshAfterReset, resetBeforeTurn } from "../../__tests__/helpers/reset-before-turn.fork.js";
import { lastSavedTurn, newestRealTurn } from "./last-saved-turn.fork.js";

const CUT = "Reconcile the violet ledger.", NEXT = "Check the orange ledger too.";
/** How often the agent is told these words. The task's objective repeats the newest order as its measure, and that is no second telling. */
const told = (text: string | null | undefined, words: string) => text!.split(/\\*"criteria\\*":/)[0]!.split(words).length - 1;

describeEmbeddedPostgres("opening the last saved turn a second time", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let active: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
  let survivor: ChildProcess | undefined;
  async function endSurvivor() {
    if (survivor && survivor.exitCode === null && survivor.signalCode === null) {
      const exited = once(survivor, "exit");
      survivor.kill("SIGKILL");
      await exited;
    }
    survivor = undefined;
  }
  afterEach(async () => { await endSurvivor(); await active?.close(); active = undefined; });

  async function savedConversation(enabled = true, bootsAnew = true) {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", enabled ? "1" : "0");
    const t = active = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = bootsAnew;
    const { db, companyId, agentId, issueId, environmentId } = t;
    const current = async () => (await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, issueId),
      eq(nativeHarnessBackups.status, "current"))))[0]!;
    const close = async () => expect(await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    const [first] = await t.wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    await close();
    const shorter = await current();
    await t.say("Check April.");
    const saved = (await t.drain()).at(-1)!;
    expect(saved.status, saved.error ?? "second turn").toBe("succeeded");
    await close();
    expect((await current()).runId).toBe(saved.id);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    // Draining the queue alone doesn't settle the fallen start's lease or release a waiting comment.
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: t.pluginWorkerManager });
    const recover = async (who = "the server") => {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      if (who === "the person") {
        await Promise.all(await reconcileRetainedWorkspaces(db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      } else {
        await settleUnrecoverableExecutions(db, new Date(Date.now() + 60_000));
        await deliverReconciledExecutions(db, t.heartbeat.wakeup);
      }
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    };
    const afterCrash = async (failedId: string, who = "the server") => {
      // Stop at the first successor, even if it fails. Never send another wake to make the test pass.
      const admitted = async () => (await t.runs()).at(-1)!.id !== failedId;
      if (!await admitted()) await waitForCondition("the next start after the crash", async () => {
        await recover(who);
        return admitted();
      }, 90_000);
      return t.drain();
    };
    return { ...t, current, shorter, saved, recover, afterCrash, session: { companyId, agentId, issueId, sessionId: saved.nativeSessionId! } };
  }

  // Start with a real journal and archive. Seed only the failed start, not a new session or a recovery decision.
  async function refusedStart(submitted: boolean, enabled = true) {
    const t = await savedConversation(enabled), { db, companyId, agentId, issueId, saved } = t;
    const runId = randomUUID(), errorCode = submitted ? "runner_harness_state_mismatch" : "native_checkpoint_resume_refused";
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    const [comment] = submitted ? await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: t.owner, body: CUT }).returning() : [];
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", id: runId, responsibleUserId: t.owner,
      status: "failed", runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: saved.nativeSessionId,
      startedAt: new Date(), finishedAt: new Date(), processStartedAt: saved.startedAt, runnerInstanceId: saved.runnerInstanceId,
      errorCode, error: submitted ? "runner_harness_state_mismatch: provider_identity_incomplete (identity_binding)"
        : "The saved Pi conversation could not be resumed exactly after a provider crash.",
      contextSnapshot: { issueId, taskId: issueId, ...(comment ? { wakeCommentId: comment.id } : { requireSameSession: true }) },
      resultJson: submitted ? { firstTurnDispatchCommitted: true } : {} });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", failureCode: errorCode,
      recoveryState: "blocked", attempt: submitted ? 2 : 1 });
    if (submitted) {
      await db.insert(heartbeatRunEvents).values(["session.resumed", "turn.submitted"].map((eventType, seq) => ({ companyId, agentId, runId, eventType, seq: seq + 1 })));
      const [providerLeaseId, box] = [...t.boxes][0]!;
      await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, providerLeaseId, status: "released" });
      box.halt();
      t.provider.rebootedAt = new Date().toISOString();
    }
    expect(await db.select({ id: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)))).toEqual([{ id: saved.id }]);
    return { ...t, runId };
  }

  boxIt.each(["person", "server"])("after a refused exact crash resume the %s continues without stepping back", async who => {
    await followRefusal(false, who);
  }, 300_000);

  boxIt.each(["person", "server"])("after an unconfirmed submission the %s opens the save, not the uncertain turn", async who => {
    await followRefusal(true, who);
  }, 300_000);

  async function followRefusal(submitted: boolean, who: string) {
    const t = await refusedStart(submitted), { agentId, issueId, saved, runId } = t;
    if (who === "person") await t.say(NEXT);
    else await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.assigned_work_invariant", previousRunId: runId } });
    const next = (await t.drain()).at(-1)!;
    expect(next, next.error ?? "next start").toMatchObject({ status: "succeeded", nativeSessionId: saved.nativeSessionId });
    if (submitted) expect(next.runnerProfileJson?.lastSavedTurn).toMatchObject({ savedRunId: saved.id, missingRunIds: [runId],
      retry: { failedRunId: runId }, sandbox: "unconfirmed" });
    else expect(next.runnerProfileJson?.lastSavedTurn).toBeUndefined();
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
    if (submitted) expect(turns[2]!.text).toContain("acceptance wasn't confirmed");
    expect(told(turns[2]!.text, NEXT)).toBe(who === "person" ? 1 : 0);
    expect(told(turns[2]!.text, CUT)).toBe(submitted ? 1 : 0);
    await t.recover();
    expect(await t.turns()).toHaveLength(3);
  }

  boxIt("a submission stays a barrier with history steps off", async () => {
    const t = await refusedStart(true, false);
    await t.say(NEXT);
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "fresh start").toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(t.saved.nativeSessionId);
    expect(next.runnerProfileJson?.lastSavedTurn).toBeUndefined();
    expect((await t.turns()).at(-1)?.before).toBe(0);
  }, 300_000);

  async function cutTurn(sameBoot = false) {
    const t = await savedConversation(true, !sameBoot), { db, companyId, agentId, issueId, saved } = t;
    const cut = randomUUID();
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: t.owner, body: CUT }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", id: cut, responsibleUserId: t.owner,
      status: "failed", runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: saved.nativeSessionId,
      ...(sameBoot ? { runnerInstanceId: saved.runnerInstanceId } : {}),
      runnerProfileJson: saved.runnerProfileJson, startedAt: new Date(), finishedAt: new Date(), resultJson: { firstTurnDispatchCommitted: true },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id } });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: cut, eventType: "turn.started", seq: 1 });
    expect(t.boxes.size).toBe(1);
    const [providerLeaseId, box] = [...t.boxes][0]!;
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: cut, providerLeaseId, status: "released" });
    box.halt();
    t.provider.rebootedAt = (sameBoot ? new Date(0) : new Date()).toISOString();
    const start = (context = {}) => t.heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, previousRunId: cut, ...context } });
    return { ...t, cut, box, start };
  }

  boxIt.each(["complete", "one missing", "wrong start", "no cut Runner", "live Runner", "live tool", "off"])("same boot with receipts: %s", async which => {
    const t = await cutTurn(true), { box, cut, saved, db, companyId } = t;
    const { remoteCwd } = saved.runnerProfileJson!.remoteWorkspace as { remoteCwd: string };
    const sessions = join(box.outside(remoteCwd), ".paperclip-runtime/paperclip-runner/sessions");
    const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
    // This fixture shares the host's PID namespace. Keep the writer alive through the choice
    // of conversation, then release it at port admission, which is a separate stop policy.
    const instance = saved.runnerInstanceId!;
    let ticks = "123";
    if (which.startsWith("live")) {
      survivor = spawn(process.execPath, ["-e", "setInterval(()=>require('fs').appendFileSync('notes.txt','x'),50)",
        "--", "--runner-id", instance], { cwd: box.outside(remoteCwd), detached: true, stdio: "ignore" });
      const stat = await readFile(`/proc/${survivor.pid}/stat`, "utf8");
      ticks = stat.slice(stat.lastIndexOf(") ") + 2).split(" ")[19]!;
    }
    // Neither a free port nor a receipt for another start of the same instance suffices.
    for (const [index, runId] of [which === "no cut Runner" ? saved.id : cut, saved.id].entries()) {
      const name = createHash("sha256").update(index ? randomUUID() : saved.nativeSessionId!).digest("hex");
      const dir = join(sessions, name, "runner"), live = !index && which === "live Runner";
      const pid = String(live ? survivor!.pid : 8_000_000 + index), start = `linux:${boot}:${live ? ticks : 123}`;
      await mkdir(dir, { recursive: true });
      await writeFile(join(dir, "runner-process.identity"), [randomUUID(), pid, new Date().toISOString(), instance, start, ""].join("\n"));
      await writeFile(join(dir, "runner-state.json"), JSON.stringify({ runId, runnerInstanceId: instance, outbox: [{}] }));
      if (!index && which === "live tool") {
        await mkdir(join(dir, "process-lineage"), { recursive: true });
        await writeFile(join(dir, "process-lineage/lineage-1.json"), JSON.stringify({ members: [[survivor!.pid, Number(ticks)]] }));
        continue;
      }
      if (index && which === "one missing") continue;
      await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "workspace-recovery", action: "native.runner_lineage_reaped",
        entityType: "heartbeat_run", entityId: runId, runId, details: { runnerPid: pid, runnerInstanceId: instance,
          runnerStartFingerprint: index && which === "wrong start" ? `linux:${boot}:124` : start } });
    }
    let inventories = 0, survived = false;
    t.provider.needs = async command => {
      if (command.includes("paperclip-runner-boot-proof")) inventories++;
      if (survivor && inventories && command.includes("paperclip-runner-port-holders")) {
        survived = survivor.exitCode === null && survivor.signalCode === null;
        await endSurvivor();
      }
      return 0;
    };
    if (which === "off") vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "0");
    await t.start({ forceFreshSession: true, freshOnlyAfterUnfinishedRun: true });
    const next = (await t.drain()).at(-1)!, turns = await t.turns();
    expect(next.status, next.error ?? "next start").toBe("succeeded");
    expect(t.boxes.size).toBe(1);
    expect(inventories > 0).toBe(which !== "off");
    if (which.startsWith("live")) expect(survived).toBe(true);
    if (which === "complete") {
      expect(next.nativeSessionId).toBe(saved.nativeSessionId);
      expect(next.runnerProfileJson?.lastSavedTurn).toMatchObject({ savedRunId: saved.id, lostRunId: cut, sandbox: "reaped" });
      expect(turns.map(turn => turn.before)).toEqual([0, 1, 2]);
      expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
      expect(told(turns[2]!.text, CUT)).toBe(1);
      expect(await t.answerCount()).toBe(3);
    } else {
      expect(next.runnerProfileJson?.lastSavedTurn).toBeUndefined();
      expect(next.nativeSessionId).not.toBe(saved.nativeSessionId);
      expect(turns.map(turn => turn.before)).toEqual([0, 1, 0]);
      expect(turns[2]!.thread).not.toBe(turns[0]!.thread);
    }
  }, 300_000);

  async function fallenOpening() {
    const t = await cutTurn(), { cut, saved } = t;
    await t.holdNextResume();
    await t.start();
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen, fallen.error ?? "opening").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed",
      resultJson: { providerCrash: { failedStage: "thread_open" } }, nativeSessionId: saved.nativeSessionId,
      runnerProfileJson: { lastSavedTurn: { savedRunId: saved.id, lostRunId: cut } } });
    expect(fallen.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
    expect(await t.turns()).toHaveLength(2);
    return { ...t, fallen };
  }

  boxIt("the first start behind a cut turn has its message once in the request", async () => {
    const t = await cutTurn();
    await t.start();
    const next = (await t.drain()).at(-1)!;
    expect(next, next.error ?? "the start behind the cut turn").toMatchObject({ status: "succeeded", nativeSessionId: t.saved.nativeSessionId,
      runnerProfileJson: { lastSavedTurn: { savedRunId: t.saved.id, missingRunIds: [t.cut] } } });
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(turns[2]!.text).toContain("Your last turn was cut off");
    expect(told(turns[2]!.text, CUT)).toBe(1);
  }, 300_000);

  boxIt("Reset after opening the last saved turn leaves both messages for a new conversation", async () => {
    const t = await cutTurn();
    await t.pauseResume();
    await t.say(NEXT, { previousRunId: t.cut });
    const drained = t.drain();
    let opening: string;
    try {
      await expect.poll(t.resumed, { timeout: 60_000 }).toBe(true);
      opening = await resetBeforeTurn(t);
    } finally { await t.releaseResume(); }
    const runs = await drained;
    expect(runs[3]).toMatchObject({ id: opening, runnerProfileJson: { lastSavedTurn: { savedRunId: t.saved.id, lostRunId: t.cut } } });
    expect((await t.opens()).at(-1)).toEqual({ event: "resume", thread: (await t.turns())[0]!.thread });
    expect(await t.turns()).toHaveLength(2);
    await freshAfterReset(t, opening);
    await t.recover();
    await t.drain();
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 0]);
    expect(turns[2]!.thread).not.toBe(turns[0]!.thread);
    expect(told(turns[2]!.text, CUT)).toBe(1);
    expect(told(turns[2]!.text, NEXT)).toBe(1);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
  }, 360_000);

  boxIt.each(["the server", "the person"])("%s resumes the same two turns and delivers each message once", async who => {
    const t = await fallenOpening(), { db, saved, fallen, cut } = t;
    const current = await t.current();
    expect(current.runId, "the opening did not replace its source").toBe(saved.id);
    if (who === "the person") {
      // Model the older publication with a real, shorter archive in the very same scope. A thread ID alone cannot catch it.
      await db.update(nativeHarnessBackups).set({ status: "superseded", updatedAt: new Date() }).where(eq(nativeHarnessBackups.id, current.id));
      await db.update(nativeHarnessBackups).set({ status: "current", runId: fallen.id }).where(eq(nativeHarnessBackups.id, t.shorter.id));
      expect((await t.current()).runId).toBe(fallen.id);
      await t.say(NEXT);
    }
    const runs = await t.afterCrash(fallen.id, who), next = runs.at(-1)!;
    expect(runs).toHaveLength(5);
    if (who === "the server") expect(next).toMatchObject({ retryOfRunId: fallen.id, contextSnapshot: { requireSameSession: true } });
    expect(next, next.error ?? "second opening").toMatchObject({ status: "succeeded", nativeSessionId: saved.nativeSessionId,
      runnerProfileJson: { lastSavedTurn: { savedRunId: saved.id, lostRunId: cut, missingRunIds: [cut], openingRunIds: [fallen.id],
        retry: { failedRunId: fallen.id, manifestSha256: current.manifestSha256 }, answers: 0 } } });
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
    expect(turns[2]!.text).toContain("Your last turn was cut off");
    expect(told(turns[2]!.text, CUT)).toBe(1);
    expect(told(turns[2]!.text, NEXT)).toBe(who === "the person" ? 1 : 0);
    expect(await db.select().from(issueComments).where(eq(issueComments.clientRequestId, `last-saved-turn:${cut}`))).toHaveLength(1);
    await t.recover();
    expect(await t.drain()).toHaveLength(5);
    expect(await t.turns()).toHaveLength(3);
  }, 360_000);

  async function rebootDuringOpening() {
    const t = await cutTurn();
    await t.endlessTurns(true);
    await t.start();
    const opening = (await t.runs()).at(-1)!;
    try {
      // Count the Runner's event, not the second copy emitted for the page.
      await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, opening.id),
        eq(heartbeatRunEvents.eventType, "turn.started"), isNotNull(heartbeatRunEvents.sourceEventId)))).length, { timeout: 90_000 }).toBe(1);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    } finally {
      // The turn goes on with a new Runner at once. It must not begin an endless one there.
      await t.endlessTurns(false);
      t.box.halt();
    }
    return { t, opening };
  }

  boxIt("a start lost after turn.started is itself the newest turn", async () => {
    const { t, opening } = await rebootDuringOpening();
    const runs = await t.drain();
    expect(runs[3]).toMatchObject({ id: opening.id, runnerProfileJson: { lastSavedTurn: { lostRunId: t.cut } },
      resultJson: { firstTurnDispatchCommitted: true } });
    const runId = runs[4]?.id ?? randomUUID();
    expect(await newestRealTurn(t.db, { ...t.session, runId })).toMatchObject({ id: opening.id });
    expect(await lastSavedTurn(t.db, { ...t.session, currentRunId: runId, newestRunId: t.cut, cut: true })).toBeNull();
  }, 300_000);

  boxIt("the opening continues once in the same run and finishes within two minutes of reboot", async () => {
    const { t, opening } = await rebootDuringOpening();
    // Bound the wait from the halt, not from setup, and don't wait on an endless drain to check it.
    try {
      await expect.poll(async () => (await t.runs()).find(run => run.id === opening.id)?.finishedAt,
        { timeout: 120_000, interval: 250 }).toBeTruthy();
    } catch (error) {
      await t.heartbeat.cancelRun(opening.id); // Let fixture cleanup drain the stuck run on failure.
      throw error;
    }
    const runs = await t.drain();
    expect(runs).toHaveLength(4);
    expect(runs[3]).toMatchObject({ id: opening.id, status: "succeeded", nativeSessionId: t.saved.nativeSessionId });
    const failures = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, opening.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"), isNotNull(heartbeatRunEvents.sourceEventId)));
    expect(failures.map(event => event.payload?.prpEvent)).toMatchObject([
      { payload: { error: { code: "provider_turn_lost_on_restore", recoverable: true } } },
    ]);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2, 3]);
    expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
    expect(told(turns[2]!.text, CUT)).toBe(1);
    expect(told(turns[3]!.text, CUT)).toBe(0);
    expect(await t.answerCount()).toBe(3); // Two saved answers and one after the reboot.
  }, 300_000);

  boxIt("after two failed openings the next message gets a fresh handoff", async () => {
    const t = await fallenOpening();
    await t.holdNextResume();
    const second = (await t.afterCrash(t.fallen.id)).at(-1)!;
    expect(second).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed", retryOfRunId: t.fallen.id,
      runnerProfileJson: { lastSavedTurn: { savedRunId: t.saved.id, lostRunId: t.cut } } });
    expect(await t.turns()).toHaveLength(2);
    await t.say(NEXT);
    const runs = await t.afterCrash(second.id, "the person"), last = runs.at(-1)!;
    expect(runs).toHaveLength(6);
    expect(runs.filter(run => run.runnerProfileJson?.lastSavedTurn)).toHaveLength(2);
    expect(last.status, last.error ?? "handoff").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(t.saved.nativeSessionId);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 0]);
    expect(turns[2]!.text).toContain("## Fresh session handoff");
    expect(turns[2]!.text).toContain(CUT);
    expect(await t.heard(NEXT)).toBe(1);
  }, 400_000);

  boxIt("switching off before pickup leaves the queued reset alone", async () => {
    const t = await cutTurn();
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "0");
    await t.start({ forceFreshSession: true, freshOnlyAfterUnfinishedRun: true });
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "fresh start").toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(t.saved.nativeSessionId);
    expect(next.runnerProfileJson?.lastSavedTurn).toBeUndefined();
    expect((await t.turns()).at(-1)?.before).toBe(0);
  }, 300_000);

  boxIt("off leaves ordinary exact crash delivery alone", async () => {
    const t = await savedConversation(false);
    await t.holdNextResume();
    await t.say(NEXT);
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen.errorCode).toBe("native_provider_process_crashed");
    const runs = await t.afterCrash(fallen.id);
    expect(runs).toHaveLength(4);
    expect(runs.at(-1)).toMatchObject({ status: "succeeded", retryOfRunId: fallen.id, contextSnapshot: { requireSameSession: true }, nativeSessionId: t.saved.nativeSessionId });
    expect(runs.every(run => !run.runnerProfileJson?.lastSavedTurn && !run.runnerProfileJson?.historyContinueAfter)).toBe(true);
    expect(await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.agentId, t.agentId),
      eq(heartbeatRunEvents.eventType, "native.last_saved_turn.selected")))).toEqual([]);
    expect(await t.heard(NEXT)).toBe(1);
  }, 300_000);
});

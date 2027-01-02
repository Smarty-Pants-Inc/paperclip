// Fork: a person presses the company's Emergency STOP, on the board's own route, on a server that holds no agent. Whichever
// server holds him, and also when that server is gone: his sandbox is down within a minute and keeps its disk, nobody wakes
// before Resume, and afterwards the task goes on in the same sandbox, in the same conversation unless nobody could end his turn in order. Real PostgreSQL, routes, queue, workers,
// executor and Runner. The provider and the model are the stand-ins of refusing-sandbox-provider.fork.ts.
import { randomUUID } from "node:crypto";
import { cpSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { setInterval as samples } from "node:timers/promises";
import { asc, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { nativeRunNeverLaunchedRunner } from "../environment-lease-release-deferral.js";
import { emergencyButton, joinSplitServers, startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { emergencyStopCompany, getCompanyStopStatus } from "../company-emergency-stop.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { registerDbPluginWorkerManager } from "../plugin-worker-registry.js";

describeEmbeddedPostgres("an agent's sandbox after the company's Emergency STOP", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const repeats = ["same owner", "another owner", "another server"] as const;
  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
  async function pressAgain(t: Task, other: Awaited<ReturnType<Task["otherServer"]>>, by: typeof repeats[number]) {
    const before = await getCompanyStopStatus(t.db, t.companyId);
    expect(before.emergencyStopped).toBe(true);
    if (by === "another server") await other.emergencyStop();
    else {
      const owner = by === "same owner" ? t.owner : randomUUID();
      if (owner !== t.owner) {
        await t.db.insert(authUsers).values({ id: owner, name: "Second owner", email: `${owner}@example.test`, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: owner, principalType: "user", membershipRole: "owner", status: "active" });
      }
      await emergencyButton(t.db, t.companyId, owner)("emergency-stop");
    }
    expect.soft((await getCompanyStopStatus(t.db, t.companyId)).stoppedAt, "the original stop deadline").toEqual(before.stoppedAt);
  }

  boxIt.each([
    ["task", "during", "once"], ["task", "after", "once"], ["chat", "after", "once"],
    ["task", "during", "holder still preparing"],
    ...repeats.flatMap(by => [["task", "after", by], ["chat", "after", by]] as const),
  ] as const)("the first %s message is heard once when STOP comes %s the initial save (%s)", async (kind, when, by) => {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    const initialSave = process.env.PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE", "");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const press = emergencyButton(t.db, t.companyId, t.owner);
    let stopWorkers = async () => {}, held = false, release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const words = "Check the April ledger.";
    try {
      const other = await t.otherServer();
      t.provider.reopenRecordedFolder = true;
      // Hold the capture or its cleanup on the provider side, after the dirty writer is published but before selection.
      t.provider.before = async method => {
        if (held || method !== "environmentExecute") return;
        const [run] = await t.runs();
        const ref = remoteWorkspaceRunReferenceSchema.safeParse(run?.runnerProfileJson?.remoteWorkspace);
        if (!ref.success || ref.data.state !== "prepared" || Boolean(ref.data.snapshotId) !== (when === "after")) return;
        held = true;
        await gate;
      };
      if (kind === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner,
        conversationState: "active" }).where(eq(issues.id, t.issueId));
      const working = t.say(words, kind === "chat" ? { conversationSessionGeneration: 0 } : {}, other.wakeup);
      await expect.poll(() => held, { timeout: 60_000 }).toBe(true);
      const [first] = await t.runs();
      expect(first).toMatchObject({ status: "running", runtimeMode: "legacy", runtimeModeResolvedAt: null });
      const ref = remoteWorkspaceRunReferenceSchema.parse(first!.runnerProfileJson?.remoteWorkspace);
      const folder = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, ref.workspaceId)))[0]!;
      expect((await folder()).metadata?.remoteWorkspace).toMatchObject({ dirty: true, writerRunId: first!.id, epoch: 1 });
      // Model a file left by preparation. No Runner was needed to put it there.
      if (!ref.snapshotId) writeFileSync(join(t.boxes.get(ref.providerLeaseId)!.outside(ref.remoteCwd), "prepared.txt"), "April");
      stopWorkers = await startServerWorkers(t);
      await press("emergency-stop");
      await expect.poll(async () => (await t.runs())[0]!.status, { timeout: 60_000 }).toBe("cancelled");
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, ref.leaseId)))[0]!;
      if (by === "holder still preparing") {
        // Don't let the preparer unwind until the emergency worker has stopped its box for it.
        await expect.poll(lease, { timeout: 90_000, interval: 500 }).toMatchObject({ status: "released", metadata: {
          stoppedForHolder: { leaseId: ref.leaseId }, sandboxLeaseAcquisition: { outcome: "created" },
          remoteExecutionTermination: { state: "stopped" },
        } });
      }
      release();
      const comment = await working;
      await expect.poll(() => getCompanyStopStatus(t.db, t.companyId), { timeout: 90_000 }).toMatchObject({ verifiedStopped: true });
      const handback = () => t.db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${first!.id}`));
      await expect.poll(handback, { timeout: 10_000 }).toMatchObject([{ status: "deferred_issue_execution", runId: null,
        requestedByActorId: t.owner, payload: { commentId: comment.id, executionWait: { savedAtPauseStop: true } } }]);
      expect(await nativeRunNeverLaunchedRunner(t.db, first!.id, t.companyId)).toBe(true);
      expect(await t.turns()).toEqual([]);
      expect(await t.runs()).toHaveLength(1);
      if (by !== "once" && by !== "holder still preparing") {
        const [saved] = await handback();
        await pressAgain(t, other, by);
        expect(await handback()).toMatchObject([{ id: saved!.id, status: "deferred_issue_execution", runId: null,
          requestedByActorId: t.owner, payload: { commentId: comment.id, executionWait: { savedAtPauseStop: true } } }]);
        expect(await t.turns()).toEqual([]);
      }
      const calls: string[] = [];
      if (by === "holder still preparing") {
        t.provider.needs = command => {
          if (calls.at(-1) === "environmentResumeLease" && command.includes("paperclip-runner-boot-proof")) calls.push("check Runner list");
          return 0;
        };
        t.provider.before = async (method, box) => {
          // A later turn can resume the same box. Count only the save's own stop-only claim.
          if (box === ref.providerLeaseId && ["environmentResumeLease", "environmentStopLease"].includes(method)
            && (await lease()).metadata?.sandboxStopAndRetain) calls.push(method);
        };
      }
      await press("emergency-resume");
      if (by === "holder still preparing") {
        const recovery = async () => readSystemRecovery((await t.holds()).find(row => row.evidence.runId === first!.id
          && row.evidence.workspaceRestoreRecovery)?.evidence);
        await expect.poll(async () => {
          const save = await recovery();
          return save?.state === "complete" || (save?.state === "awaiting_evidence" && calls.filter(c => c === "environmentStopLease").length >= 2);
        }, { timeout: 150_000, interval: 500 }).toBe(true);
        const save = await recovery();
        expect({ calls, state: save?.state }, save?.failure?.code).toEqual({
          calls: ["environmentResumeLease", "check Runner list", "environmentStopLease"], state: "complete",
        });
      }
      if (!ref.snapshotId) {
        // Distinguish an unfinished save from a finished one that still blocks the message.
        await expect.poll(async () => (await t.holds()).find(row => row.evidence.runId === first!.id
          && row.evidence.workspaceRestoreRecovery)?.evidence, { timeout: 90_000, interval: 500 }).toMatchObject({
          systemRecovery: { state: "complete" }, workspaceRecovery: { status: "recovered" },
        });
      }
      await expect.poll(async () => {
        // Observe only: draining here would run the saved-message pass for the server.
        const runs = await t.runs();
        return runs.map(run => run.errorCode === "workspace_busy" ? run.errorCode : run.status);
      }, { timeout: 180_000, interval: 500 }).toEqual(["cancelled", "succeeded"]);
      const [cut, next] = await t.runs();
      const saved = remoteWorkspaceRunReferenceSchema.parse(cut!.runnerProfileJson?.remoteWorkspace);
      expect(saved).toMatchObject({ state: "saved", workspaceId: ref.workspaceId, snapshotId: ref.snapshotId ?? expect.any(String) });
      const used = remoteWorkspaceRunReferenceSchema.parse(next!.runnerProfileJson?.remoteWorkspace);
      expect(used).toMatchObject({ workspaceId: ref.workspaceId, epoch: 2 });
      expect((await folder()).metadata?.remoteWorkspaceAbandonedEpochs).toBeUndefined();
      if (!ref.snapshotId) {
        const operations = await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, cut!.id));
        expect(operations).toContainEqual(expect.objectContaining({ phase: "remote_workspace_snapshot", status: "succeeded",
          metadata: expect.objectContaining({ boundary: "final", snapshotId: saved.snapshotId }) }));
        expect(readFileSync(join(t.boxes.get(used.providerLeaseId)!.outside(used.remoteCwd), "prepared.txt"), "utf8")).toBe("April");
      }
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      expect(await t.drain()).toHaveLength(2);
      expect(await handback()).toMatchObject([{ runId: next!.id }]);
      expect(await t.heard(words)).toBe(1);
      expect(await t.turns()).toHaveLength(1);
    } finally {
      release();
      t.provider.before = undefined;
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await stopWorkers();
      await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
        .where(eq(companies.id, t.companyId));
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
      vi.stubEnv("PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE", initialSave);
    }
  }, 360_000);

  boxIt.each(repeats)("STOP twice (%s): a message behind a working turn is heard once after Resume", async by => {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const press = emergencyButton(t.db, t.companyId, t.owner);
    let stopWorkers = async () => {};
    try {
      const other = await t.otherServer();
      t.provider.reopenRecordedFolder = true;
      await t.endlessTurns(true);
      const working = t.say("Start March.", {}, other.wakeup);
      await expect.poll(() => t.heard("Start March."), { timeout: 60_000 }).toBe(1);
      // A new session boundary keeps this message behind the turn, not steered into it.
      const words = "Now check April.", comment = await t.say(words, { forceFreshSession: true });
      const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
        .filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(comment.id));
      expect(await waiting()).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      stopWorkers = await startServerWorkers(t);
      await press("emergency-stop");
      await working;
      await t.endlessTurns(false);
      await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped, { timeout: 90_000 }).toBe(true);
      const saved = await waiting();
      expect(saved).toMatchObject([{ status: "deferred_issue_execution", runId: null, payload: { executionWait: { savedAtPauseStop: true } } }]);
      await pressAgain(t, other, by);
      expect(await waiting()).toMatchObject([{ id: saved[0]!.id, status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { savedAtPauseStop: true } } }]);
      expect(await t.heard(words)).toBe(0);
      await press("emergency-resume");
      await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 180_000, interval: 500 })
        .toEqual(["cancelled", "succeeded"]);
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      expect(await t.drain()).toHaveLength(2);
      expect(await t.heard(words)).toBe(1);
      expect(await t.turns()).toHaveLength(2);
    } finally {
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await stopWorkers();
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 360_000);

  boxIt.each(["task", "chat"])("the answer was finished when STOP interrupted its save (%s)", async place => {
    const t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const press = emergencyButton(t.db, t.companyId, t.owner);
    let stopWorkers = async () => {};
    let copying = false, release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const answer = "I checked the ledger and saved March.";
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    try {
      const other = await t.otherServer();
      const say = (text: string) => t.say(text, { conversationSessionGeneration: 0 }, other.wakeup);
      if (place === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner,
        conversationState: "active" }).where(eq(issues.id, t.issueId));
      await t.finalAnswer("The ledger is open.");
      await say("Open the ledger.");
      expect((await t.runs())[0]?.status).toBe("succeeded");
      if (place === "chat") await t.db.update(issues).set({ conversationState: "active" }).where(eq(issues.id, t.issueId));
      await t.finalAnswer(answer);
      await t.writeMonthOnNextTurn();
      t.provider.reopenRecordedFolder = true;
      t.provider.freezes = true;
      t.provider.refuse = async transfer => {
        if (transfer.direction !== "out") return false;
        if (!copying) {
          const current = (await t.runs())[1];
          if (!current || current.nativePhase !== "workspace_finalizing") return false;
        }
        copying = true;
        await held;
        return true;
      };
      const saving = say("Check March.");
      await expect.poll(() => copying, { timeout: 60_000 }).toBe(true);
      const run = (await t.runs())[1]!;
      const end = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!;
      const replies = async () => (await t.db.select().from(issueComments).where(eq(issueComments.createdByRunId, run.id)))
        .filter(c => c.authorAgentId === t.agentId).map(c => c.body);
      const accepted = (await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, run.id)))[0]!;
      expect(accepted).toMatchObject({ schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: "succeeded" } } });
      expect(await end()).toMatchObject({ resultId: accepted.id, phase: "workspace_finalizing" });
      stopWorkers = await startServerWorkers(t);
      await press("emergency-stop");
      await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 60_000 }).toBe("cancelled");
      release();
      await saving;
      const cause = "native_workspace_sync_out_retry_exhausted";
      const hold = async () => (await t.holds()).find(h => h.cause === cause && h.evidence.runId === run.id);
      await expect.poll(async () => (await hold())?.status, { timeout: 180_000 }).toBe("active");
      expect(await end()).toMatchObject({ phase: "terminal_failure", failureCode: cause });
      expect((await task()).status).toBe("blocked");
      expect((await t.runs())[1]?.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "prepared" });
      expect(await replies()).toEqual([]);
      t.provider.refuse = () => false;
      await press("emergency-resume");
      // No message or Retry helps. First distinguish the files arriving from the answer appearing.
      await expect.poll(async () => (await t.runs())[1]?.runnerProfileJson?.remoteWorkspace, { timeout: 180_000 }).toMatchObject({ state: "saved" });
      await expect.poll(replies, { timeout: 90_000 }).toEqual([answer]);
      await expect.poll(async () => (await hold())?.outcome, { timeout: 60_000 }).toBe("restored");
      await expect.poll(task, { timeout: 30_000 }).toMatchObject(place === "chat" ? { status: "in_review", conversationState: "waiting" } : { status: "done" });
      expect(await end()).toMatchObject({ phase: "committed", resultId: accepted.id });
      expect(await t.runs()).toMatchObject([{}, { status: "succeeded", errorCode: null }]);
      const prior = (await t.turns())[1]!;
      await t.finalAnswer("April too.");
      if (place === "chat") await t.db.update(issues).set({ conversationState: "active" }).where(eq(issues.id, t.issueId));
      await t.say("Check April.", { conversationSessionGeneration: 0 });
      await expect.poll(async () => (await t.drain())[2]?.status, { timeout: 120_000 }).toBe("succeeded");
      expect(await t.turns()).toMatchObject([{}, {}, { thread: prior.thread, before: prior.before! + 1 }]);
      const next = (await t.runs())[2]!;
      expect(next.nativeSessionId).toBe(run.nativeSessionId);
      const folder = next.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
      expect(readFileSync(join(t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), "month.txt"), "utf8")).toBe("March");
      expect(await replies()).toEqual([answer]);
    } finally {
      release();
      t.provider.freezes = false;
      await stopWorkers();
      await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
        .where(eq(companies.id, t.companyId));
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 600_000);

  /** Where the agent is when she presses, and what goes wrong. */
  const cases = {
    "works here": {},
    "works on another server": { other: true },
    "waits on another server": { other: true, idle: true },
    "works on another server, which is slow to end him after his run is closed": { other: true, slowHolder: true },
    "works on another server, his program takes 4 s to end, and his stop job comes late": { other: true, sluggish: true },
    "works on another server, his stop job closes his run, and nobody writes to him": { other: true, byStopJob: true, alone: true },
    "works here, and his program hangs": { stuck: true },
    "worked on a server that is gone": { other: true, cut: "killed" },
    "worked on a server that is gone, and she holds him when she resumes the company": { other: true, cut: "killed", held: true },
    "works on a server that hangs until he is down": { other: true, cut: "hangs" },
    "is being saved on another server, which takes 48 s": { other: true, cut: "long save" },
    "works here, and the provider doesn't answer the stop for 25 s": { silent: true },
    "waits on another server, and she resumes after 5 s": { other: true, idle: true, quickResume: true },
    "is just being woken here, and the provider doesn't answer": { idle: true, waking: true },
  } as Record<string, { byStopJob?: boolean; alone?: boolean; held?: boolean; waking?: boolean; stuck?: boolean; sluggish?: boolean; slowHolder?: boolean; other?: boolean; idle?: boolean; cut?: "killed" | "hangs" | "long save"; silent?: boolean; quickResume?: boolean }>;

  boxIt.each(Object.keys(cases))("he %s", async where => {
    const { other: elsewhere, idle, cut, silent, quickResume, slowHolder, stuck, sluggish, waking, byStopJob, alone, held: heldByHand } = cases[where]!;
    const t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const button = emergencyButton(t.db, t.companyId, t.owner);
    // With many agents the press gets to his run only after his own stop job has closed it. Otherwise the two race for it.
    const press: typeof button = async which => byStopJob && which === "emergency-stop"
      ? void await emergencyStopCompany(t.db, t.companyId, { actor: { actorType: "user", actorId: t.owner } }, { cancelRun: async (...stop) => {
        await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000, interval: 50 }).toBe("cancelled");
        return t.heartbeat.cancelRun(...stop);
      } }) : button(which);
    let stopWorkers = async () => {}, other: Awaited<ReturnType<typeof t.otherServer>> | null = null;
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))
      .orderBy(asc(environmentLeases.createdAt))).at(-1)!;
    const verified = async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped;
    async function forSeconds(seconds: number, check: () => void | Promise<void>) {
      const since = Date.now();
      for await (const _ of samples(250)) {
        await check();
        if (Date.now() - since > seconds * 1_000) break;
      }
    }
    try {
      if (elsewhere) other = await t.otherServer();
      const say = async (words: string) => {
        await t.say(words, {}, other?.wakeup);
        if (!other) await t.drain();
      };
      await t.writeMonthOnNextTurn();
      await say("Check March.");
      let working: Promise<void> = Promise.resolve();
      if (!idle) {
        await t.endlessTurns(true);
        working = say("Check April.");
        await expect.poll(() => t.heard("Check April."), { timeout: 60_000 }).toBe(1);
      }
      if (cut === "killed") {
        const gone = new Promise(resolve => other!.child.once("exit", resolve));
        other!.child.kill("SIGKILL");
        await gone;
        void working.catch(() => undefined);
      }
      const held = await lease(), id = held.providerLeaseId!, box = t.boxes.get(id)!;
      expect(box.runners()).toBe(1);
      // His sandbox sleeps: the cleanup's first pass finds that it wasn't used since yesterday.
      if (waking) await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 24 * 3_600_000) }).where(eq(environmentLeases.id, held.id));
      // Only now, so that the turn is where the case wants it.
      let stops = 0, answered = !silent, pressed = 0, answeredMs = 0;
      stopWorkers = await startServerWorkers(t, () => !sluggish || pressed > 0 && Date.now() - pressed > 25_000);
      const late: string[] = [];
      if (waking) {
        await expect.poll(async () => (await lease()).status, { timeout: 60_000 }).toBe("released");
        answered = false;
      }
      let wakes = 0;
      t.provider.before = async (method, box) => {
        if (box !== id) return;
        if (waking && method === "environmentResumeLease" && ++wakes) {
          await expect.poll(() => answered, { timeout: 60_000 }).toBe(true);
          throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: "the wake got no answer" });
        }
        if (method === "environmentStopLease") {
          stops++;
          await expect.poll(() => answered, { timeout: 60_000 }).toBe(true);
        } else if (stops && /Resume|Execute|Sync|Ingress/.test(method)) late.push(method);
        else if (slowHolder && pressed) await new Promise(resolve => setTimeout(resolve, Math.max(0, pressed + 6_000 - Date.now())));
      };

      if (waking) {
        working = say("Check April.");
        await expect.poll(() => wakes, { timeout: 60_000 }).toBe(1);
      }
      // His programs only sleep in a sandbox that others put down, as at the provider: who wakes it wakes them.
      t.provider.freezes = cut !== undefined || slowHolder || stuck || sluggish;
      if (stuck || sluggish) box.freeze(true);
      pressed = Date.now();
      if (cut === "hangs") other!.child.kill("SIGSTOP");
      if (cut === "long save") t.provider.refuse = async ({ direction }) => {
        if (direction === "out") await new Promise(resolve => setTimeout(resolve, pressed + 48_000 - Date.now()));
        return false;
      };
      const pressing = press("emergency-stop").then(() => { answeredMs = Date.now() - pressed; });
      if (sluggish) setTimeout(() => box.freeze(false), 4_000);
      if (silent) {
        await expect.poll(() => stops, { timeout: 30_000 }).toBe(1);
        await forSeconds(25, async () => { expect(await verified(), "the page says stopped while the provider is silent").toBe(false); });
        answered = true;
      }
      if (waking) {
        // His run is over, and all rows say that nothing runs. A sandbox can be starting all the same.
        await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).activeRuns, { timeout: 60_000 }).toBe(0);
        await forSeconds(10, async () => { expect(await verified(), "the page says stopped while a wake is on its way").toBe(false); });
        answered = true;
        await expect.poll(async () => ({ stops, verified: await verified() }), { timeout: 60_000 }).toEqual({ stops: 1, verified: true });
        t.provider.before = async (method, box) => { if (box === id && method === "environmentStopLease") stops++; };
        expect(wakes, "not woken a second time").toBe(1);
      }
      if (quickResume) {
        await pressing;
        await forSeconds(5, () => undefined);
      } else {
        await expect.poll(async () => {
          const row = await lease();
          return { status: row.status, sandbox: (row.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state,
            keptByNote: row.metadata?.sandboxStopAndRetainReceipt !== undefined, runners: box.runners() };
        }, { timeout: 60_000, interval: 250 }).toEqual({ status: "released", sandbox: "stopped", keptByNote: true, runners: 0 });
        const row = await lease(), byItsHolder = row.metadata?.stoppedForHolder === undefined;
        console.info("EMERGENCY STOP", { where, downMs: Date.now() - pressed, byItsHolder });
        expect(row.id).toBe(held.id);
        if (slowHolder) expect({ byItsHolder, afterHisEnd: Date.now() - pressed > 6_000 }, "nobody takes it from the server that still ends him").toEqual({ byItsHolder: true, afterHisEnd: true });
        // The press alone closes his run, while his own server still ends him, and must not take the turn from it.
        if (sluggish || byStopJob) {
          const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, held.heartbeatRunId!));
          expect({ byItsHolder, closedBy: run!.errorCode }, "his own server ends him").toEqual({ byItsHolder: true, closedBy: byStopJob ? "cancelled" : "company_emergency_stop" });
        }
        if (cut || stuck || waking) expect(byItsHolder).toBe(false);
        const [end] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, held.heartbeatRunId!));
        if (byItsHolder) expect(end!.failureDetail?.warmSessionClosed, "his program was seen to end before").toBeDefined();
        if (cut === "hangs") other!.child.kill("SIGCONT");
        // With several servers another one is often first to close the run, and writes its own reason.
        if (cut === "killed") await t.db.update(heartbeatRuns).set({ errorCode: "agent_not_invokable" }).where(eq(heartbeatRuns.id, held.heartbeatRunId!));
        // The save of a turn that its holder ended can wake the sandbox, but never with the agent's program in it.
        const turns = (await t.turns()).length, runs = (await t.runs()).length;
        // Trial: the same look as below, but every 2 ms, so that it always falls into the clean-up of the save.
        if (["works on another server", "works here, and the provider doesn't answer the stop for 25 s"].includes(where)) {
          for (const until = Date.now() + 30_000; Date.now() < until; await new Promise(resolve => setTimeout(resolve, 2))) expect(box.runners(), "the clean-up, counted as a Runner").toBe(0);
        }
        await forSeconds(cut === "long save" ? 45 : 30, () => {
          expect(box.runners()).toBe(0);
          if (cut) expect({ stops, late }, "stopped once, and nobody asks it again").toEqual({ stops: 1, late: [] });
        });
        expect({ turns: (await t.turns()).length, runs: (await t.runs()).length }).toEqual({ turns, runs });
        await pressing;
        console.info("THE BUTTON ANSWERS", { where, answeredMs });
        expect(answeredMs, "she waits for no server that is gone").toBeLessThan(5_000);
        if (cut !== "killed") await working;
        await t.endlessTurns(false);
      }

      const lifecycle = createAgentLifecycle(t.db);
      if (heldByHand) await lifecycle.pauseAgent(t.agentId);
      await press("emergency-resume");
      const resumed = Date.now();
      if (heldByHand) {
        // Longer than the claim of the dead server on his turn. Only after that are his files to be saved.
        await forSeconds(120, () => { expect({ runners: box.runners(), stops, late }, "nobody wakes him while she holds him").toEqual({ runners: 0, stops: 1, late: [] }); });
        expect((await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state), "his files wait to be saved").toContain("scheduled");
        await lifecycle.resumeAgent(t.agentId);
      }
      const before = stops, turnsBefore = (await t.turns()).length;
      await expect.poll(async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState, { timeout: 120_000 }).toBe("ready");
      if (!alone) await t.say("Check May.");
      let said = "";
      await expect.poll(async () => {
        await t.drain();
        const last = (await t.runs()).at(-1)!, now = `${last.id} ${last.status} ${last.scheduledRetryReason}`;
        // A start that waits says for what, each time that this changes.
        if (now !== said && last.status !== "running") console.info("AFTER RESUME, HIS NEXT RUN", { afterPressMs: Date.now() - pressed, now, error: last.errorCode, retryAt: last.scheduledRetryAt,
          runs: (await t.runs()).map(run => [run.id, run.status, run.errorCode, run.resultJson?.workspaceBusy]),
          turns: (await t.db.select().from(nativeRunFinalizations)).map(row => [row.runId, row.phase, row.failureCode, row.leaseOwner, row.leaseExpiresAt, row.recoveryState, row.nextAttemptAt]),
          leases: (await t.db.select().from(environmentLeases)).map(row => [row.heartbeatRunId, row.status, row.leasePolicy, row.cleanupStatus, row.failureReason, Object.keys(row.metadata ?? {})]),
          recoveries: JSON.stringify((await t.db.select().from(issueRecoveryActions)).map(row => [row.cause, row.status, row.evidence])) });
        said = now;
        return last.status;
      }, { timeout: cut === "killed" ? 600_000 : 300_000, interval: 500 }).toBe("succeeded");
      if (alone) {
        console.info("HE GOES ON BY HIMSELF", { where, afterResumeMs: (await t.runs()).at(-1)!.startedAt!.getTime() - resumed });
        await forSeconds(30, async () => { expect((await t.turns()).length, "one turn for the one that was cut").toBe(turnsBefore + 1); });
      } else expect(await t.heard("Check May.")).toBe(1);
      const began = (await t.runs()).at(-1)!.startedAt!.getTime(), old = (await t.atWork()).filter(at => at > resumed);
      console.info("HIS OLD PROGRAM AFTER RESUME", { where, lines: old.length, forMs: old.length ? old.at(-1)! - old[0]! : 0 });
      expect.soft(old.filter(at => at > began), "his old program beside the new turn").toEqual([]);
      const next = (await t.runs()).at(-1)!, { forceFreshSession, explicitUserContinuation, previousRunId } = next.contextSnapshot ?? {};
      console.info("AFTER RESUME", { where, startedAfterPressMs: next.startedAt!.getTime() - pressed, sameSession: next.nativeSessionId === (await t.runs())[0]!.nativeSessionId,
        forceFreshSession, explicitUserContinuation, previousRunId });
      if (quickResume) await forSeconds(30, () => { expect({ stops, runners: box.runners() }, "no late stop under the new turn").toEqual({ stops: before, runners: 1 }); });
      if (!alone) expect.soft((await lease()).providerLeaseId, "the same sandbox").toBe(id);
      // A turn that his own server ended in order is in the save, so the conversation goes on. Without that a new one begins.
      expect.soft(new Set((await t.turns()).map(turn => turn.thread)).size, "the conversations").toBe(idle || !cut && !stuck && !byStopJob ? 1 : 2);
      const folder = ((await t.runs()).at(-1)!.runnerProfileJson as { remoteWorkspace?: { remoteCwd?: string } }).remoteWorkspace!.remoteCwd!;
      const month = join(t.boxes.get((await lease()).providerLeaseId!)!.outside(folder), "month.txt");
      expect(existsSync(month) && readFileSync(month, "utf8"), "the file of the first turn").toBe("March");
      const notices = await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
      // Of an agent who is held himself after the Resume, the open task is put to a person. That is an older rule, and not asked here.
      if (!heldByHand) expect.soft(notices.filter(row => row.kind === "stranded_assigned_issue").map(row => row.status), "his task was put to a person").toEqual([]);
    } finally {
      t.provider.before = undefined;
      t.provider.freezes = false;
      if (cut === "hangs") other?.child.kill("SIGCONT");
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await stopWorkers();
      // The cases share the company: one that fell during the STOP must not leave it stopped for the next.
      await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
        .where(eq(companies.id, t.companyId));
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 900_000);
  // Two servers. The other one holds him, idle; this one prepares her next message when she presses, and the press closes that start
  // before his stop job does, with its own reason.
  // His last turn is saved: this server puts his sandbox down at once, before the other's order to suspend has reached the program in it.
  // At the provider a stopped sandbox keeps its memory for a while: woken, that program lives on, and the close that his own server owes
  // it can never be proven any more. Not saved: the sandbox waits for that save, which takes longer than the STOP waits.
  boxIt.each(["saved", "not saved"])("he waits on another server, his last turn %s, while this one prepares her message", async last => {
    const t = await refusingSandboxTask(fixture, { ownCompany: true, agentFiles: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const press = emergencyButton(t.db, t.companyId, t.owner), deadline = { timeout: 60_000 };
    let stopWorkers = async () => {}, pressed = 0;
    try {
      const other = await t.otherServer();
      // Every server has the agent's own files.
      const files = join(dirname(t.controller), "server0", "home", relative(process.env.PAPERCLIP_HOME!, t.agentFiles));
      mkdirSync(dirname(files), { recursive: true });
      cpSync(t.agentFiles, files, { recursive: true });
      if (last === "not saved") t.provider.refuse = ({ direction, from }) => direction === "out" && from.includes("/.paperclip-checkpoint-");
      await t.writeMonthOnNextTurn();
      await t.say("Check March.", {}, other.wakeup);
      const [held] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
      const id = held!.providerLeaseId!, box = t.boxes.get(id)!;
      expect(box.runners()).toBe(1);
      stopWorkers = await startServerWorkers({ ...t, settleNativeHolds: true }, () => pressed > 0 && Date.now() - pressed > 15_000);

      let woken = false, off = false, preparing = false, refusedAt = 0, goOn = () => {};
      const stopped = new Promise<void>(resolve => { goOn = resolve; });
      t.provider.freezes = true;
      t.provider.before = async (method, sandbox) => {
        if (sandbox !== id) return;
        if (method === "environmentResumeLease") { woken = true; off = false; }
        else if (method === "environmentStopLease") off = true;
        else if (woken && !preparing) { preparing = true; await stopped; }
        else if (off) {
          refusedAt = Date.now();
          throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "the sandbox is stopped" });
        }
      };
      await t.say("Check April.");
      await expect.poll(() => preparing, deadline).toBe(true);
      if (last === "saved") box.freeze(true);
      pressed = Date.now();
      t.provider.refuse = async ({ direction, from }) => {
        if (last === "not saved" && direction === "out" && from.includes("/.paperclip-checkpoint-")) await new Promise(resolve => setTimeout(resolve, pressed + 30_000 - Date.now()));
        return false;
      };
      const pressing = press("emergency-stop");
      await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).emergencyStopped, deadline).toBe(true);
      goOn();
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { ...deadline, interval: 50 }).toBe("cancelled");
      if (last === "saved") off = true;
      await pressing;
      await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped, deadline).toBe(true);
      expect(box.runners()).toBe(0);
      // Her message only waits for the Resume: once the cut start is settled, nobody is asked to look after his task.
      await expect.poll(async () => {
        const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
        return { task: task!.status, holds: (await t.holds()).filter(hold => hold.outcome !== "false_positive").length };
      }, { timeout: 45_000 }).toEqual({ task: "in_progress", holds: 0 });
      // His server tries to close him every five seconds at first, then far less often. She resumes the company after that.
      if (last === "saved") await expect.poll(() => refusedAt > 0 && Date.now() - refusedAt > 10_000, deadline).toBe(true);

      // Only his own server starts anything now.
      closeProcessRunAdmission();
      const before = (await t.runs()).length;
      await press("emergency-resume");
      const resumed = Date.now();
      await expect.poll(() => t.heard("Check April."), { timeout: 120_000, interval: 250 }).toBe(1);
      console.info("HEARD AFTER RESUME", { ms: Date.now() - resumed });
      await expect.poll(async () => (await t.runs()).at(-1)!.status, deadline).toBe("succeeded");
      expect((await t.runs()).slice(before).map(run => run.status), "no start failed").toEqual(["succeeded"]);
      expect(await t.heard("Check April.")).toBe(1);
      expect((await t.turns()).map(turn => turn.before), "one conversation").toEqual([0, 1]);
      const lease = (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)).orderBy(asc(environmentLeases.createdAt))).at(-1)!;
      expect(lease.providerLeaseId, "the same sandbox").toBe(id);
      const { remoteCwd } = remoteWorkspaceRunReferenceSchema.parse((await t.runs()).at(-1)!.runnerProfileJson?.remoteWorkspace);
      expect(readFileSync(join(box.outside(remoteCwd), "month.txt"), "utf8"), "the file of the first turn").toBe("March");
    } finally {
      t.provider.before = undefined;
      t.provider.freezes = false;
      for (const box of t.boxes.values()) box.freeze(false);
      resetProcessRunAdmissionForTests();
      await stopWorkers();
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 480_000);
});

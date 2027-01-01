import { afterAll, beforeAll, describe, expect } from "vitest";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, readlinkSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { and, desc, eq, inArray } from "drizzle-orm";
import { remoteExecutionHasStopped, remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { activityLog, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { notifyExecutionRunWork } from "../services/execution-control-notifications.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../services/execution-control-deadline.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "../services/native-runtime/native-restart-recovery.js";
import { registerNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "../services/native-runtime/native-runner-ownership.js";
import { defaultCapabilityRunnerdBinary, DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. The real server as its own process, the real Runner program, and the repository's Codex protocol fixture as the provider. An agent
// that gets a new Runner for each turn has had its first turn. A person writes again, the server asks for a Runner, and its process is there
// but never signs in. The person's Stop is recorded and never confirmed, and the start fails. A retry of the same run is refused for good.
// So the run has to end by itself when that retry is due, exactly as the same Stop does when the run reaches its control deadline ("deadline").
// All tasks go through this at once. What no person can bring about on purpose is written on the failed run before its retry is due.

type Case = {
  how?: "interrupt" | "cancel the task" | "pause the task";
  /** Avery writes before the Stop, and Blake after it. */
  messages?: boolean;
  retry?: boolean;
  /** Who stopped it, or that the Stop was confirmed. */
  written?: "acknowledged" | "manager" | "system";
  /** The run whose server was gone before it could settle the Stop. */
  deadline?: boolean;
  /** What says that something of the run may still work. */
  mayWork?: "process" | "lease" | "unclear owner";
  /** Its retry stays ahead until the test says so. */
  later?: boolean;
};
const cases = {
  "a Stop": {}, "a Stop, deadline": { deadline: true }, "an acknowledged Stop": { written: "acknowledged" },
  "a Stop between two messages": { messages: true }, "a Stop between two messages, deadline": { messages: true, deadline: true },
  "a Stop, then Retry": { retry: true },
  "a manager's interrupt": { written: "manager" }, "a manager's interrupt, deadline": { written: "manager", deadline: true },
  "a system cancel": { written: "system" }, "a system cancel, deadline": { written: "system", deadline: true },
  "a person's interrupt": { how: "interrupt" }, "a person's interrupt, deadline": { how: "interrupt", deadline: true },
  "a Stop of the whole task": { how: "cancel the task" }, "a Stop of the whole task, deadline": { how: "cancel the task", deadline: true },
  "a pause of the task": { how: "pause the task" }, "a pause of the task, deadline": { how: "pause the task", deadline: true },
  "a Stop, and a process of the run": { mayWork: "process" }, "a Stop, and a live lease": { mayWork: "lease" }, "a Stop, and an unclear owner": { mayWork: "unclear owner" },
  "an acknowledged Stop, saved remote Runner": { written: "acknowledged", later: true },
  "a Stop, two servers": { later: true }, "a Stop, restart": { later: true }, "an acknowledged Stop, restart": { written: "acknowledged", later: true },
} satisfies Record<string, Case>;
type Name = keyof typeof cases;
type Started = Case & { name: Name; agentId: string; taskId: string; first: any; runId: string; before: string | null; after: string | null; retried: number | null };

describe("a stopped run whose Runner never signed in, on the real server (fork)", () => {
  let server: Server | null = null;
  const alive: ReturnType<typeof spawn>[] = [];
  const started = new Map<Name, Started>();
  const originalFailures = new Map<string, unknown>();
  const failure = ({ errorCode, error, resultJson, finishedAt }: typeof heartbeatRuns.$inferSelect) =>
    ({ errorCode, error, resultJson, finishedAt });

  const runsOf = async (taskId: string) => await server!.avery<Array<{ runId: string; status: string }>>("list task runs", "GET", `/api/issues/${taskId}/runs`);
  const readRun = (id: string) => server!.avery("read run", "GET", `/api/heartbeat-runs/${id}`);
  const say = async (who: "avery" | "blake", taskId: string, body: string) =>
    (await server![who]("post comment", "POST", `/api/issues/${taskId}/comments`, { body })).id as string;
  const coordinatorOf = async (runId: string) => (await server!.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];
  const taskOf = async (taskId: string) => (await server!.db.select().from(issues).where(eq(issues.id, taskId)))[0]!;
  const parked = async (runId: string) => (await coordinatorOf(runId))?.phase === "retryable_failure";

  async function firstTurn(name: Name): Promise<Started> {
    const { avery, companyId } = server!;
    const agentId = (await avery("create agent", "POST", `/api/companies/${companyId}/agents`, { name: `Worker for ${name}`, role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" } })).id as string;
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await avery("read agent", "GET", `/api/agents/${agentId}`)).status));
    const taskId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: `Check March: ${name}`,
      description: "Read the made-up March report.", assigneeAgentId: agentId, status: "todo" })).id as string;
    const [first] = await until("the first turn", async () => { const runs = await runsOf(taskId);
      return runs.length > 0 && runs.every(run => terminal.includes(run.status)) && runs; });
    return { ...cases[name] as Case, name, agentId, taskId, first: await readRun(first!.runId), runId: "", before: null, after: null, retried: null };
  }

  /** From the next message to the failed start. */
  async function stoppedStart(t: Started) {
    const { avery, db } = server!, { taskId } = t;
    await say("avery", taskId, "Check April too.");
    t.runId = (await until("the message's run", async () => (await runsOf(taskId)).find(run => run.runId !== t.first.id), 120_000)).runId;
    const { runId } = t;
    await until("the server's request for a Runner", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "native.process_start_requested"))))[0], 120_000);
    if (t.messages) t.before = await say("avery", taskId, "And February?");
    const stop = t.how === "interrupt" ? avery("interrupt", "POST", `/api/issues/${taskId}/comments`, { body: "Only April.", interrupt: true })
      : t.how === "cancel the task" ? avery("cancel the task", "PATCH", `/api/issues/${taskId}`, { status: "cancelled" })
      : t.how === "pause the task" ? avery("pause the task", "POST", `/api/issues/${taskId}/tree-holds`, { mode: "pause", reason: "Wait" })
      : avery("press Stop", "POST", `/api/heartbeat-runs/${runId}/cancel`, {});
    const answer = await stop.then(() => "taken", error => String(error.message));
    if (t.how !== "pause the task") expect(answer, t.name).toMatch(/-> 409$/);
    if (t.messages) t.after = await say("blake", taskId, "Only April, please.");
    // The last word of the start that failed. Nothing of it writes on the run after that.
    await until("the start to fail", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.message, "task.run.measured"))))[0], 180_000);
    expect(await parked(runId), `${t.name}: waits for a retry`).toBe(true);
    const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(failed, t.name).toMatchObject({ status: "failed", resultJson: { nativeCancellation: { scope: "run", dispatchState: "pending" } } });
    expect((await taskOf(taskId)).executionRunId, t.name).toBe(runId);
    if (t.name === "a Stop") originalFailures.set(runId, failure(failed!));
    if (t.retry) t.retried = await avery("press Retry", "POST", `/api/issues/${taskId}/retry`, { idempotencyKey: randomUUID(), observedRunId: runId })
      .then(() => 200, error => Number(String(error.message).slice(-3)));
    if (t.written || t.deadline || t.mayWork || t.later) await write(t, failed!);
  }

  /** The start's own retry is still ahead, so nothing has looked at the failed run yet. */
  async function write(t: Started, failed: typeof heartbeatRuns.$inferSelect) {
    const { db, companyId } = server!, ofRun = eq(heartbeatRuns.id, t.runId), ofCoordinator = eq(nativeRunFinalizations.runId, t.runId);
    const { cancelledByActorType: _type, cancelledByUserId: _user, ...rest } = failed.resultJson as Record<string, any>, manager = server!.agents.warm;
    const resultJson = t.written === "manager" ? { ...rest, cancelledByActorType: "agent", operatorInterrupted: true, interruptionSource: "issue_comment_interrupt",
        interruptedIssueId: t.taskId, interruptedByActorType: "agent", interruptedByActorId: manager,
        startupCancellation: { ...rest.startupCancellation, errorCode: "operator_interrupted" },
        cancellation: { ...rest.cancellation, initiator: { type: "agent", id: manager }, reason: "Interrupted by the manager" } }
      : t.written === "system" ? { ...rest, cancellation: { ...rest.cancellation, source: "control_plane", initiator: { type: "system" }, reason: "Cancelled" } }
      : t.written === "acknowledged" ? { ...failed.resultJson, nativeCancellation: { ...rest.nativeCancellation, dispatchState: "acknowledged",
        acknowledgedAt: new Date().toISOString(), acknowledgementAuditId: randomUUID() } } : failed.resultJson;
    const child = t.mayWork && t.mayWork !== "lease" ? spawn("sleep", ["3600"], { detached: true, stdio: "ignore" }) : null;
    if (child) alive.push(child);
    await db.transaction(async tx => {
      const [owner] = await tx.select().from(nativeRunFinalizations).where(ofCoordinator).for("update");
      expect(owner, `${t.name}: written before the retry`).toMatchObject({ phase: "retryable_failure", controlDeadlineAt: null });
      await tx.update(heartbeatRuns).set({ resultJson,
        ...(t.mayWork ? { processPid: child?.pid ?? null, processGroupId: child?.pid ?? null, processStartedAt: child ? new Date() : null } : {}),
        ...(t.mayWork === "unclear owner" ? { errorCode: NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } : {}),
        ...(t.deadline ? { status: "running", nativePhase: "observed", error: null, errorCode: null, finishedAt: null, executionControlDeadlineAt: new Date() } : {}),
      }).where(ofRun);
      if (t.later) await tx.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() + 3_600_000) }).where(ofCoordinator);
      if (t.mayWork === "lease") await tx.update(nativeRunFinalizations).set({ leaseOwner: `${randomUUID()}:${randomUUID()}`,
        leaseExpiresAt: new Date(Date.now() + 3_600_000) }).where(ofCoordinator);
      if (t.deadline) {
        await tx.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.taskId));
        await tx.update(nativeRunFinalizations).set({ phase: "observed", failureCode: null, failureDetail: null, nextAttemptAt: null, recoveryState: null }).where(ofCoordinator);
      }
      await notifyExecutionRunWork(tx, { companyId, runId: t.runId });
    });
  }

  /** What a person finds once the run has ended: the task, what holds it, who has a card, and the run. */
  async function found(t: Started) {
    const { avery, blake, companyId, db } = server!;
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.taskId)).orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
    const cards = async (who: typeof avery) => ((await who("read the inbox", "GET", `/api/companies/${companyId}/attention?view=mine`)).items as any[])
      .filter(item => item.subject?.id === t.taskId || item.relatedIssue?.id === t.taskId).map(item => [item.sourceKind, item.whyNow, item.audience?.kind]);
    const owner = (await coordinatorOf(t.runId))!;
    if (originalFailures.has(t.runId)) expect(failure(run!)).toEqual(originalFailures.get(t.runId));
    return { task: (await taskOf(t.taskId)).status, run: [run!.status, owner.failureCode, owner.failureDetail?.nextAction], coordinator: owner.phase,
      hold: [hold!.cause, hold!.status, hold!.outcome, hold!.ownerType, hold!.nextAction], cards: { avery: await cards(avery), blake: await cards(blake) } };
  }

  /** The runs that came after the stopped one, each with whom it is for, how it goes on and how often it answers. */
  async function next(t: Started) {
    const answersOf = async (runId: string) => (await server!.avery<any[]>("list comments", "GET", `/api/issues/${t.taskId}/comments`))
      .filter(comment => comment.createdByRunId === runId && comment.authorAgentId === t.agentId).length;
    // The answer can be published a moment after its run has ended.
    const runs = await until("the next run and its answer", async () => {
      const all = (await runsOf(t.taskId)).filter(run => run.runId !== t.first.id && run.runId !== t.runId);
      for (const run of all) if (!terminal.includes(run.status) || (run.status === "succeeded" && !await answersOf(run.runId))) return null;
      return all.length > 0 && all;
    }, 120_000);
    return await Promise.all(runs.map(async ({ runId }) => {
      const run = await readRun(runId);
      return { status: run.status, for: run.responsibleUserId, asked: run.contextSnapshot?.wakeCommentId ?? null, answers: await answersOf(runId),
        throughHold: Boolean(run.contextSnapshot?.explicitUserContinuation), fresh: run.contextSnapshot?.forceFreshSession === true,
        sameConversation: run.nativeSessionId === t.first.nativeSessionId };
    }));
  }
  const of = (name: Name) => started.get(name)!;
  const holdsTask = async (name: Name) => (await taskOf(of(name).taskId)).executionRunId === of(name).runId;
  /** The run lets go of its task, and the pass over what holds the task has been there. */
  const settled = (name: Name) => until(`the task of "${name}" to be let go`, async () => !await holdsTask(name)
    && !(await server!.db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, of(name).taskId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]))))[0], 90_000);
  /** Avery writes once the task is let go. */
  const told = new Map<Name, ReturnType<typeof next>>();
  const tell = (name: Name) => told.get(name) ?? told.set(name, (async () => {
    await settled(name);
    const message = await say("avery", of(name).taskId, "Only April, please.");
    return (await next(of(name))).map(run => ({ ...run, for: run.for === of(name).first.responsibleUserId ? "Avery" : run.for, asked: run.asked === message ? "that message" : run.asked }));
  })()).get(name)!;

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    server = await startServer({ slowRunner: true });
    const names = Object.keys(cases) as Name[];
    for (let from = 0; from < names.length; from += 4) await Promise.all(names.slice(from, from + 4).map(async name => { started.set(name, await firstTurn(name)); }));
    const slow = path.join(server.providerDir, "SLOW");
    writeFileSync(slow, "");
    await Promise.all([...started.values()].map(stoppedStart));
    rmSync(slow);
  }, 900_000);
  afterAll(async () => { for (const child of alive) child.kill("SIGKILL"); await server?.stop(); }, 120_000);

  const blocked = { task: "blocked", coordinator: "terminal_failure", run: ["failed", EXECUTION_FINALIZATION_DEADLINE_EXCEEDED, expect.any(String)],
    hold: [EXECUTION_FINALIZATION_DEADLINE_EXCEEDED, "resolved", "blocked", "board", expect.any(String)] };
  const answered = { status: "succeeded", for: "Avery", asked: "that message", answers: 1, throughHold: true, fresh: true, sameConversation: false };

  realProcessIt.each(["a Stop", "an acknowledged Stop"] as const)("%s ends the run by itself, with the block, the hold and the card of its control deadline", async name => {
    await settled("a Stop, deadline");
    const deadline = await found(of("a Stop, deadline"));
    expect(deadline).toMatchObject(blocked);
    expect(deadline.cards).toEqual({ avery: [["blocker_attention", expect.any(String), "user"]], blake: [] });
    await settled(name);
    expect(await found(of(name))).toEqual(deadline);
  }, 240_000);

  realProcessIt.each(["a manager's interrupt", "a system cancel", "a person's interrupt", "a Stop of the whole task", "a pause of the task"] as const)("%s ends the run as at its control deadline", async name => {
    const both = [name, `${name}, deadline`] as const;
    for (const each of both) await settled(each);
    // The system's own cancel is no decision about the task, so the task goes on by itself. Compare once both have.
    if (name === "a system cancel") for (const each of both) expect(await next(of(each))).toMatchObject([{ status: "succeeded", answers: 1 }]);
    expect(await found(of(both[0]))).toEqual(await found(of(both[1])));
  }, 240_000);

  realProcessIt.each(["a Stop, and a process of the run", "a Stop, and a live lease", "a Stop, and an unclear owner"] as const)("%s: the run is not let go", async name => {
    // By then the server has gone through every retry that was due.
    await until("the server's pass over the due retries", async () => (await server!.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, of("a Stop").runId), eq(heartbeatRunEvents.eventType, "native.local_process_stopped"))))[0], 90_000);
    await settled("a Stop, deadline");
    // And this process goes through them as another server would.
    expect(await claimNativeSessionResumptions({ db: server!.db, runnerInstanceId: "another-server", runIds: [of(name).runId], now: new Date(Date.now() + 60_000) })).toEqual([]);
    await reconcileAbandonedExecutionControl(server!.db);
    expect(await holdsTask(name)).toBe(true);
    expect(await parked(of(name).runId)).toBe(true);
  }, 240_000);

  // No sandbox runs here. The run's records say that its Runner is in one and may be reached again, which is what a claim goes by.
  realProcessIt("a confirmed Stop is not undone by going back to a saved remote Runner", async () => {
    const { db, companyId, providerDir } = server!, t = of("an acknowledged Stop, saved remote Runner"), { runId, taskId, agentId } = t;
    const binding = { companyId, issueId: taskId, runId }, ofRun = eq(heartbeatRuns.id, runId), ofCoordinator = eq(nativeRunFinalizations.runId, runId);
    const [run] = await db.select().from(heartbeatRuns).where(ofRun), controller = await currentNativeControllerIdentity(), sessionId = run!.nativeSessionId!;
    const [environment] = await db.insert(environments).values({ name: "Saved remote", driver: "sandbox" }).returning();
    // Convert the local fixture's lease with the run. An extra unrelated lease
    // would (correctly) leave remoteExecutionHasStopped without proof for every lease.
    const leases = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
    expect(leases).toHaveLength(1);
    const lease = { id: leases[0]!.id, companyId, issueId: taskId, heartbeatRunId: runId, environmentId: environment!.id,
      provider: "sandbox-test", providerLeaseId: "sandbox" };
    const ofLease = and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, lease.id));
    await db.update(environmentLeases).set({ provider: lease.provider, providerLeaseId: lease.providerLeaseId,
      environmentId: lease.environmentId, status: "active", releasedAt: null, cleanupStatus: null }).where(ofLease);
    const authority = new DurablePrpControlPlane({ stateDirectory: path.join(providerDir, "remote-control-plane"), expectedRunnerVersion: "fixture",
      expectedRunnerDigest: `sha256:${"a".repeat(64)}`, identity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: lease.id, runId,
        normalizedSessionId: sessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` } });
    try {
      await db.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null, runnerProfileJson: { ...run!.runnerProfileJson,
        nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v1", state: "prepared", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
          workspaceId: randomUUID(), leaseId: lease.id, providerLeaseId: lease.providerLeaseId, remoteCwd: "/workspace" },
        sessionCheckpoint: { identity: { ...binding, agentId, sessionId }, providerSessionId: "remote-provider" } } }).where(ofRun);
      await db.update(nativeRunFinalizations).set({ controllerBootId: controller.bootId, leaseOwner: "earlier", leaseExpiresAt: new Date(Date.now() + 60_000) }).where(ofCoordinator);
      await registerNativeRunnerCheckpoint({ db, binding, bootId: controller.bootId, authority });
      await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(ofCoordinator);
      // The acknowledgement alone cannot release this session. A provider receipt can.
      const [waiting] = await claimNativeRestartRecoveries({ db, controller: { ...controller, bootId: randomUUID() },
        restartKind: "hard", runIds: [runId], now: new Date(Date.now() + 2 * 3_600_000) });
      expect(waiting).toMatchObject({ kind: "awaiting_evidence", reason: "native_stopped_remote_exit_unconfirmed" });
      expect(await holdsTask(t.name)).toBe(true);
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
        metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } }).where(ofLease);
      expect(await remoteExecutionHasStopped(db, companyId, runId)).toBe(true);
      const [decided] = await claimNativeRestartRecoveries({ db, controller: { ...controller, bootId: randomUUID() }, restartKind: "hard", runIds: [runId],
        now: new Date(Date.now() + 2 * 3_600_000) });
      expect(decided).toMatchObject({ kind: "blocked", reason: "native_retry_stopped", runId });
      await until("the end", async () => { await reconcileAbandonedExecutionControl(db, new Date(Date.now() + 2 * 3_600_000)); return !await holdsTask(t.name); }, 60_000);
      expect((await coordinatorOf(runId))!.phase).toBe("terminal_failure");
    } finally { await authority.stop(); }
  }, 120_000);

  realProcessIt("two servers at once end the run once", async () => {
    const { db, companyId } = server!, { runId, taskId } = of("a Stop, two servers");
    await db.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(eq(nativeRunFinalizations.runId, runId));
      await notifyExecutionRunWork(tx, { companyId, runId });
    });
    await until("the end", async () => {
      await Promise.all([1, 2, 3].map(async () => { await claimNativeSessionResumptions({ db, runnerInstanceId: "another-server", runIds: [runId] });
        await reconcileAbandonedExecutionControl(db); }));
      return !await holdsTask("a Stop, two servers");
    }, 60_000, 20);
    await settled("a Stop, two servers");
    expect(await found(of("a Stop, two servers"))).toMatchObject(blocked);
    const holds = await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, taskId));
    expect(holds.filter(hold => hold.cause === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED)).toHaveLength(1);
    expect(await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.runId, runId), eq(activityLog.action, "issue.execution_recovery_settled")))).toHaveLength(1);
  }, 240_000);

  // The process of the start's first try is still there and not on record any more. Now it becomes a Runner and tries to sign in, again and again.
  realProcessIt("a Runner that signs in after the end changes nothing, also while the next message is answered", async () => {
    await settled("a Stop");
    const { db, providerDir } = server!, { runId } = of("a Stop"), held = path.join(providerDir, "held");
    const owner = async () => { const row = (await coordinatorOf(runId))!; return [row.phase, row.attempt, row.controllerGeneration, row.leaseOwner]; };
    const record = async () => [(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0], await owner(),
      await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq)];
    const before = await record(), waiting = readFileSync(held, "utf8").trim().split("\n").filter(pid => existsSync(`/proc/${pid}`));
    expect(waiting, "a Runner is still there to sign in").not.toEqual([]);
    rmSync(held);
    const program = (pid: string) => { try { return readlinkSync(`/proc/${pid}/exe`); } catch { return null; } };
    await until("the Runner programs", async () => waiting.every(pid => [null, realpathSync(defaultCapabilityRunnerdBinary())].includes(program(pid))));
    expect(await tell("a Stop")).toEqual([answered]);
    expect(await record()).toEqual(before);
  }, 300_000);

  realProcessIt.each(["a Stop", "an acknowledged Stop"] as const)("after %s the next message gets one run and one answer, as after the control deadline", async name => {
    expect(await tell(name)).toEqual([answered]);
    expect(await tell("a Stop, deadline")).toEqual([answered]);
  }, 240_000);

  realProcessIt("starts the message from after the Stop once, for its writer, and not the one from before it", async () => {
    const saved = async (name: Name) => { await settled(name); const t = of(name);
      return (await next(t)).map(run => ({ ...run, asked: run.asked === t.after ? "the later message" : run.asked === t.before ? "the earlier message" : run.asked })); };
    const runs = await saved("a Stop between two messages");
    expect(runs).toMatchObject([{ status: "succeeded", asked: "the later message", answers: 1 }]);
    expect(runs[0]!.for).not.toBe(of("a Stop between two messages").first.responsibleUserId);
    expect(runs).toEqual(await saved("a Stop between two messages, deadline"));
  }, 240_000);

  realProcessIt("a Retry pressed before the end starts a new run, and never the stopped one", async () => {
    await settled("a Stop, then Retry");
    const t = of("a Stop, then Retry");
    expect(t.retried).toBe(200);
    expect(await next(t)).toMatchObject([{ status: "succeeded", answers: 1 }]);
    expect((await readRun(t.runId)).status).toBe("failed");
  }, 240_000);

  // Last, because the server of all the others goes.
  describe("after a restart of the server", () => {
    const names = ["a Stop, restart", "an acknowledged Stop, restart"] as const;
    const attempts = async (name: Name) => { const owner = await coordinatorOf(of(name).runId); return [owner!.attempt, owner!.controllerGeneration]; };
    const before = new Map<Name, number[]>();
    beforeAll(async () => {
      if (!server) return;
      for (const name of names) before.set(name, await attempts(name));
      await server.restart(async () => { await server!.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() })
        .where(inArray(nativeRunFinalizations.runId, names.map(name => of(name).runId))); });
    }, 400_000);
    realProcessIt.each(names)("%s: the run does not go on, and the next message is answered", async name => {
      const same = async () => String(await attempts(name)) === String(before.get(name));
      await until("the next server to decide about the run", async () => !await holdsTask(name) || !await same(), 90_000);
      expect(await attempts(name), "nobody took the run up again").toEqual(before.get(name));
      await settled(name);
      expect(await found(of(name))).toMatchObject(blocked);
      expect(await tell(name)).toEqual([answered]);
    }, 240_000);
  });
});

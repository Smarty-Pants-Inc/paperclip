// Fork: a conversation the server marked as kept goes on when the failed run's folder was given up. The next start gets
// a new box, the same folder name and the last saved files; the unchecked files stay as they are in the old box. Real
// queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge.
import { createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { executionWorkspaces, heartbeatRunEvents, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

/** What one run of the setup command leaves: never the same twice. */
const PREPARED = /^prepared \d+\n$/;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("a kept conversation whose folder was given up", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); await t.worksInFolder(); });
  afterEach(async () => { await t?.close(); });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const outside = (run: Run) => t.boxes.get(folder(run).providerLeaseId)!.outside(folder(run).remoteCwd);
  const read = (run: Run, name: string) => existsSync(join(outside(run), name)) ? readFileSync(join(outside(run), name), "utf8") : null;
  /** Every file under this path, with the digest of its bytes. */
  const bytes = (root: string) => Object.fromEntries(readdirSync(root, { recursive: true, withFileTypes: true }).filter(item => item.isFile())
    .map(item => join(item.parentPath, item.name)).sort()
    .map(path => [path.slice(root.length + 1), createHash("sha256").update(readFileSync(path)).digest("hex")]));

  /** The task's own setup command, run at every start: after it, nobody can say that the folder is still as it was saved. */
  const setupAtEveryStart = () => t.db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata}
    || jsonb_build_object('config', coalesce(${executionWorkspaces.metadata}->'config', '{}'::jsonb)
      || ${JSON.stringify({ runtimeProvisionCommand: "echo prepared $(date +%s%N) >> setup.txt" })}::jsonb)` }).where(eq(executionWorkspaces.sourceIssueId, t.issueId));

  /** One finished turn: its files and its conversation are saved, its box stays up. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    expect(read(first!, "ledger.txt")).toBe("turn 1\n");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return first!;
  }

  /** The server's own periodic work, each time some minutes later, so that every wait it recorded is over. */
  async function pass(n: number) {
    const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + (60 + 5 * n) * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    // That pass also looks whether the failed start's files can be saved after all. The decision comes after that has ended.
    await expect.poll(async () => {
      const states = (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state).filter(state => state !== undefined);
      if (!states.length || (states.includes("exhausted") && !states.includes("running"))) return "ended";
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      return states.join();
    }, { timeout: 30_000 }).toBe("ended");
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return (await t.drain()).at(-1)!;
  }

  /** The server's passes until another run follows this one. The failed run's folder is read before the first. */
  async function nextStart(failed: Run) {
    const before = bytes(outside(failed));
    expect(failed.status).toBe("failed");
    expect(folder(failed).state, "the folder was prepared and never saved").toBe("prepared");
    let last = failed;
    for (let n = 0; n < 6 && last.id === failed.id; n++) last = await pass(n);
    const [decision] = (await t.holds()).map(hold => hold.evidence.freshContinuation as Record<string, unknown> | undefined)
      .filter(fresh => fresh?.sourceRunId === failed.id);
    expect(decision, "the server marked the conversation as kept").toMatchObject({ session: "kept", isolation: "remote_epoch" });
    // Given up with this decision or shortly before it.
    const [workspace] = await t.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId));
    expect(workspace!.metadata!.remoteWorkspaceAbandonedEpochs, "and the folder was given up").toEqual([expect.objectContaining({ runId: failed.id,
      location: expect.objectContaining({ providerLeaseId: folder(failed).providerLeaseId, remoteCwd: folder(failed).remoteCwd }) })]);
    return { last, before, decision: decision! };
  }

  const notResumed = (run: Run) => t.db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "native.kept_session_not_resumed")));

  /** As without the kept name: a new conversation in a folder of its own, from the last saved files, at the first start. */
  async function expectNewConversation(first: Run, failed: Run, next: { last: Run; before: Record<string, string> }) {
    const { last, before } = next, seen = `folder ${basename(folder(failed).remoteCwd)} -> ${basename(folder(last).remoteCwd)}\n${last.error ?? ""}`;
    expect.soft(bytes(outside(failed)), "the unchecked files are byte for byte the same").toEqual(before);
    expect.soft(basename(folder(last).remoteCwd), seen).not.toBe(basename(folder(failed).remoteCwd));
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect.soft(read(last, "ledger.txt")).toBe("turn 1\nturn 1\n");
    expect(await t.runs(), "one start after the failed one").toHaveLength(3);
    // The loss is named once on that run, with its reason and without a path.
    const said = await notResumed(last);
    expect(said.map(event => event.payload)).toEqual([{ reason: "workspace_folder_moved" }]);
    expect(said[0]!.message).not.toContain("/");
  }

  /** The conversation went on in a new box, in a folder of the same name, with the saved files and none of the others. */
  async function expectKept(first: Run, failed: Run, next: { last: Run; before: Record<string, string> }) {
    const { last, before } = next, [opened] = await t.opens();
    const seen = `folder ${basename(folder(failed).remoteCwd)} -> ${basename(folder(last).remoteCwd)}\n`
      + `session ${failed.nativeSessionId} -> ${last.nativeSessionId}\nopened ${JSON.stringify(await t.opens())}\n${last.error ?? ""}`;
    process.stdout.write(`KEPT ${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(folder(last).providerLeaseId, "a new box").not.toBe(folder(failed).providerLeaseId);
    expect.soft(basename(folder(last).remoteCwd), seen).toBe(basename(folder(failed).remoteCwd));
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft((await t.opens()).at(-1), seen).toEqual({ event: "resume", thread: opened!.thread });
    expect.soft((await t.opens()).filter(open => open.event === "start"), seen).toHaveLength(1);
    // The turn began from the last saved files.
    expect.soft(read(last, "ledger.txt")).toBe("turn 1\nturn 2\n");
    // Its own setup ran once there: the unchecked result of the failed start did not come along.
    expect.soft(read(last, "setup.txt")).toMatch(PREPARED);
    expect.soft(read(last, "setup.txt")).not.toBe(read(failed, "setup.txt"));
    expect.soft(await t.runs(), "one start after the failed one").toHaveLength(3);
    expect.soft(await notResumed(last)).toEqual([]);
    expect(bytes(outside(failed)), "the old box keeps the unchecked files byte for byte").toEqual(before);
  }

  /** The box of the saved turn is gone. The next start restores the files into another one, runs the setup and is refused there. */
  async function refusedStaging() {
    await setupAtEveryStart();
    t.provider.resume = () => "expired";
    let refusals = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/paperclip-runner/bin/") && ++refusals === 1;
    const failed = (await t.wake()).at(-1)!;
    t.provider.resume = undefined;
    expect(refusals).toBe(1);
    expect(await t.turns(), "no turn began").toHaveLength(1);
    expect(read(failed, "setup.txt"), "the files nobody checked").toMatch(PREPARED);
    return failed;
  }

  boxIt("goes on in a new box when a start whose files cannot be proven unchanged was refused before its turn", async () => {
    const first = await firstTurn(), failed = await refusedStaging();
    const next = await nextStart(failed);
    // One of the two rules that keep a conversation: the refused upload names the saved run before it.
    expect(next.decision).toMatchObject({ keptCheckpoint: { stage: true, writerId: first.id } });
    await expectKept(first, failed, next);
  }, 180_000);

  /** The next start works in the box and folder of the saved turn, runs the setup, and may not put the session before it away: the
   * provider refuses that download for as long as the start waits for it. The conversation was already saved after its turn. */
  async function refusedPutAway() {
    await setupAtEveryStart();
    let refusals = 0;
    t.provider.refuse = async ({ direction, to }) => direction === "out" && to.includes("/failover-backups/")
      && (await t.runs())[1]!.status !== "failed" && ++refusals > 0;
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, refreshTools: true } });
    const failed = (await t.drain()).at(-1)!;
    expect(refusals).toBeGreaterThan(0);
    expect(await t.turns(), "no turn began").toHaveLength(1);
    expect(read(failed, "setup.txt"), "the files nobody checked").toMatch(PREPARED);
    return failed;
  }

  boxIt("goes on in a new box when a start failed while the session before it was being put away", async () => {
    const first = await firstTurn(), failed = await refusedPutAway();
    const next = await nextStart(failed);
    // The other rule: a start that began no turn names the run that saved the conversation last.
    expect(next.decision).toMatchObject({ preTurnWriter: { lastRunId: first.id } });
    await expectKept(first, failed, next);
  }, 240_000);

  // No other box can be had: the provider answers the request for a new one with the box it has. Without the fence the first of
  // these would fail on the occupied folder, and the second would replace it, because that folder was saved once.
  boxIt("never uses the old folder name in the box that still holds the unchecked files the failed start left", async () => {
    const first = await firstTurn(), failed = await refusedStaging();
    t.provider.handsOut = folder(failed).providerLeaseId;
    const next = await nextStart(failed);
    expect.soft(bytes(outside(failed)), "the unchecked files are byte for byte the same").toEqual(next.before);
    expect.soft(folder(next.last).providerLeaseId, "the same box").toBe(folder(failed).providerLeaseId);
    await expectNewConversation(first, failed, next);
  }, 240_000);

  boxIt("never uses the old folder name in the box whose folder was saved once and then left with unchecked files", async () => {
    await firstTurn();
    const failed = await refusedPutAway();
    t.provider.handsOut = folder(failed).providerLeaseId;
    const { last, before } = await nextStart(failed);
    expect.soft(bytes(outside(failed)), "the unchecked files are byte for byte the same").toEqual(before);
    expect.soft(folder(last).providerLeaseId, "the same box").toBe(folder(failed).providerLeaseId);
    expect.soft(basename(folder(last).remoteCwd)).not.toBe(basename(folder(failed).remoteCwd));
    // As before for a start that must take up exactly this conversation: in another folder it is refused, once, and a person decides.
    expect.soft(last).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect.soft((await notResumed(last)).map(event => event.payload)).toEqual([{ reason: "workspace_folder_moved" }]);
    expect(await t.runs(), "one start after the failed one").toHaveLength(3);
  }, 240_000);

  boxIt("starts a new conversation, as before, when no other box could open the kept one", async () => {
    const first = await firstTurn(), failed = await refusedStaging();
    // Neither the store nor this server's own disk has the saved conversation any more.
    await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    const state = process.env.PAPERCLIP_RUNNER_STATE_DIR!;
    for (const item of readdirSync(state, { recursive: true, withFileTypes: true })) {
      if (item.name === "failover-backups") rmSync(join(item.parentPath, item.name), { recursive: true, force: true });
    }
    await expectNewConversation(first, failed, await nextStart(failed));
  }, 180_000);

  boxIt("starts a new conversation, as before, after a turn that was cut in the middle", async () => {
    const first = await firstTurn();
    await t.endlessTurns(true);
    const cut = t.wake();
    await expect.poll(async () => (await t.turns()).filter(turn => turn.endless).length, { timeout: 60_000 }).toBe(1);
    // Everything that ran in the box is gone, as when its machine is lost under a running turn. Its files stay.
    for (const box of t.boxes.values()) box.halt();
    const failed = (await cut).at(-1)!;
    await t.endlessTurns(false);
    expect(read(failed, "ledger.txt")).toBe("turn 1\nunchecked 2\n");
    const next = await nextStart(failed);
    expect.soft(read(next.last, "unchecked.txt")).toBeNull();
    await expectNewConversation(first, failed, next);
  }, 180_000);
});

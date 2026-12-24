// Fork: the sandbox provider doesn't confirm ONE command of a start that is claimed and has begun no turn: "possibly ran". The command may
// have been carried out or not. The next start goes on in the same conversation, the message is answered once, and no second Runner starts
// beside one that may still be there. Real queue, PostgreSQL, executor, Runner, tar and rm; the provider is a stand-in at its plug-in's
// RPC edge, and the model is one too.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, heartbeatRuns, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Call = (plugin: string, method: string, params: { command?: string; args?: string[] }, ...rest: unknown[]) => Promise<unknown>;

/** For so long the sandbox answers no look for a Runner's mark: longer than the 20 seconds that a launch looks for it. */
const SILENT_MS = 26_000;
const isDelete = (command: string) => /^sh -c rm -rf -- \S+\/provider-pack.$/.test(command);
const isUnpacking = (command: string) => /tar --zstd .* -xf \S+\/provider-pack\.upload-/.test(command);
/** The command that starts the Runner in the sandbox. */
const isLaunch = (command: string) => command.includes(" paperclip-runner-launch ");
/** A look for the mark that a started Runner leaves, or the attempt to stop a Runner by it. */
const isMark = (command: string) => command.includes(" paperclip-runner-process-identity ") || command.includes(" paperclip-runner-identity-failure-cleanup ");

describeEmbeddedPostgres("a start whose sandbox provider doesn't confirm one command", () => {
  let t: Task;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); });

  /** The server's own periodic work, some minutes later. */
  async function pass(wakeup: Task["heartbeat"]["wakeup"] = t.heartbeat.wakeup) {
    const later = new Date(Date.now() + 20 * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, wakeup);
    await t.db.execute(sql`update environment_leases set metadata = jsonb_set(metadata, '{releaseDeferral,retryAt}', to_jsonb('2000-01-01T00:00:00.000Z'::text)) where metadata ? 'releaseDeferral'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }

  /** Another agent's message, written in a run of its own. */
  async function agentSays(body: string) {
    const peer = randomUUID(), review = randomUUID();
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
    await t.db.insert(heartbeatRuns).values({ id: review, companyId: t.companyId, agentId: peer, status: "running", responsibleUserId: t.owner, startedAt: new Date() });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: "agent", authorAgentId: peer,
      createdByRunId: review, onBehalfOfUserId: t.owner }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: peer, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }

  boxIt.each([
    ["the delete of the old provider pack", "did run", "a person", isDelete],
    ["the delete of the old provider pack", "did not run", "an agent", isDelete],
    ["the unpacking of the new one", "did run", "an agent", isUnpacking],
    ["the unpacking of the new one", "did not run", "a person", isUnpacking],
    ["the start of the Runner", "did run", "a person", isLaunch],
    ["the start of the Runner", "did not run", "a person", isLaunch],
    ["the start of the Runner", "did run", "an agent", isLaunch],
    ["the start of the Runner", "did not run", "an agent", isLaunch],
    ["the start of the Runner", "did run, and its mark is seen late", "an agent", isLaunch],
    ["the start of the Runner", "did run, and its mark is never seen", "an agent", isLaunch],
    ["the start of the Runner", "did run, and its mark is seen in the middle of the turn", "an agent", isLaunch],
    ["the start of the Runner", "ran only when nobody waited any more", "an agent", isLaunch],
    ["the start of the Runner", "did not run, and another server goes on", "a person", isLaunch],
    ["the start of the Runner", "ran only when nobody waited any more, and another server goes on", "an agent", isLaunch],
  ] as const)("goes on in the same conversation: %s got no answer, and it %s, after the message of %s", async (_what, ran, who, which) => {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 30_000 }).toContain("current");
    if (which === isLaunch) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    else await t.upgradePack();

    const manager = t.pluginWorkerManager as unknown as { call: Call }, original = manager.call;
    const unconfirmed = () => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
    const other = ran.endsWith("another server goes on") ? await t.otherServer() : null;
    const turnGoesOn = ran.endsWith("of the turn");
    if (turnGoesOn) await t.hold("answer");
    let lost = 0, lostAt = 0, looks = 0, late: undefined | (() => Promise<unknown>);
    let second: Awaited<ReturnType<Task["runs"]>>[number] | undefined;
    const beside: number[] = [];
    manager.call = async (plugin, method, params, ...rest) => {
      const command = [params.command, ...params.args ?? []].join(" "), order = method === "environmentExecute";
      // How many Runners live when a start asks for one.
      if (order && isLaunch(command)) beside.push([...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0));
      if (order && lost && isMark(command) && (await t.runs()).at(-1)!.id === second?.id) {
        looks++;
        if (ran.endsWith("never seen") || (ran.endsWith("seen late") && looks < 4) || (turnGoesOn && Date.now() - lostAt < SILENT_MS)) throw unconfirmed();
        if (turnGoesOn) setTimeout(() => void t.release("answer"), 2_000);
      }
      if (!order || lost || !which(command)) return original(plugin, method, params, ...rest);
      lost++; lostAt = Date.now();
      second = (await t.runs()).at(-1);
      if (ran.startsWith("did run")) await original(plugin, method, params, ...rest);
      if (ran.startsWith("ran only")) late = () => original(plugin, method, params, ...rest);
      throw unconfirmed();
    };
    if (who === "an agent") await agentSays(WORDS); else await t.say(WORDS);
    await t.drain();
    expect(lost, "one answer was lost").toBe(1);
    await late?.();
    await expect.poll(async () => { if (await t.heard(WORDS)) return 1; await pass(other?.wakeup as never); return t.heard(WORDS); }, { timeout: 120_000 }).toBe(1);
    await t.drain();
    const runs = await t.runs(), last = runs.at(-1)!;
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first!.nativeSessionId);
    expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect.soft((await t.turns()).map(turn => turn.before), "the second turn knows the first").toEqual([0, 1]);
    expect.soft(await t.heard(WORDS), "answered once").toBe(1);
    // The launch did run and its mark is there: the start itself goes on, and nothing has fallen.
    if (ran.startsWith("did run") && which === isLaunch) expect.soft(runs.filter(run => run.agentId === t.agentId).map(run => run.status), seen).toEqual(["succeeded", "succeeded"]);
    expect(beside.every(count => count === 0), `no Runner starts beside another: ${beside}`).toBe(true);
  }, 280_000);
});

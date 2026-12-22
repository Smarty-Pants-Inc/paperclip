// Fork: a start that falls while its folder is being prepared has written nothing, so it costs the task neither its folder nor its
// conversation, also when the environment was saved since the last turn. Real queue, worker, PostgreSQL, executor and Runner; the
// other server is a process of its own. Only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, nativeHarnessBackups, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { runOwnerFenceHeldSql } from "../remote-workspace-writer-hold.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
const WORDS = "Only May, please.";

describeEmbeddedPostgres("a start cut off while its folder is prepared", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId)))
    .find(row => row.sourceIssueId === t.issueId)!;
  const givenUp = async () => ((await workspace()).metadata as { remoteWorkspaceAbandonedEpochs?: unknown[] }).remoteWorkspaceAbandonedEpochs?.length ?? 0;
  const folderOf = (run: typeof heartbeatRuns.$inferSelect) => (run.runnerProfileJson as { remoteWorkspace?: { remoteCwd?: string } }).remoteWorkspace?.remoteCwd;
  const operations = async (runId: string) => (await t.db.select({ phase: workspaceOperations.phase }).from(workspaceOperations)
    .where(eq(workspaceOperations.heartbeatRunId, runId))).map(row => row.phase);
  const ownerAtWork = async (runId: string) => (await t.db.select({ held: runOwnerFenceHeldSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.held;

  /** The half-minute pass over what ended owners left behind, on another server: it shares nothing with this one but the database. */
  async function passOfAnotherServer(): Promise<{ settled: number }> {
    const here = (path: string) => fileURLToPath(new URL(path, import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [here("../../../node_modules/tsx/dist/cli.mjs"),
      here("../../__tests__/helpers/ownership-pass-process.fork.ts"), fixture.current.temporary.connectionString], { timeout: 60_000, maxBuffer: 16 << 20 });
    return JSON.parse(stdout.split("\n").find(line => line.startsWith("OWNERSHIP "))!.slice("OWNERSHIP ".length));
  }

  /** From the first command on the agent's files the provider is down. That command's answer stays unknown, and once the run has
   * failed every further call hangs until it is let go, so the run's own server still tidies up and holds it. Then calls fail at
   * once, so the box cannot be stopped and the start after waits, until the provider is back. */
  function outage(fallingRun: () => Promise<string | undefined>) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let down = false, hanging = 0, letGo = () => {};
    const over = new Promise<void>(resolve => { letGo = resolve; });
    manager.call = async (plugin, method, params, ...rest) => {
      const first = !down && method === "environmentExecute" && (params.args ?? []).join(" ").includes("const cwd=fs.realpathSync(");
      if (!down && !first) return call(plugin, method, params, ...rest);
      down = true;
      if (first) await call(plugin, method, params, ...rest);
      else if (await fallingRun() === "failed") { hanging++; await over; }
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: method === "environmentExecute"
        ? "Boat command result_unconfirmed, evidence=unknown (possibly ran)." : "Boat request failed: 502 Bad Gateway" });
    };
    return { hanging: () => hanging, letGo: () => letGo(), end: () => { manager.call = call; letGo(); } };
  }

  /** Two finished turns, the conversation saved, the box asleep, the environment saved with nothing changed in it. Then the start
   * that falls, and the other server's pass: once while the run's own server still holds it, once when it is done. */
  async function fallenStart(options: { chat: boolean; writes?: boolean; setUpCommand?: boolean }) {
    const context = options.chat ? { conversationSessionGeneration: 0 } : {};
    if (options.chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    for (const words of ["Check March.", "Check April too."]) { await t.say(words, context); await t.drain(); }
    const second = (await t.runs())[1]!, [box] = t.boxes.keys(), lease = eq(environmentLeases.providerLeaseId, box!);
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
        (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
    }, { timeout: 60_000 }).toBe(true);
    expect(await t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")))
      .toContainEqual({ runId: second.id });
    await t.db.update(environments).set({ updatedAt: new Date() }).where(eq(environments.id, t.environmentId));
    if (options.setUpCommand) {
      const { id, metadata } = await workspace();
      await t.db.update(executionWorkspaces).set({ metadata: { ...metadata, config: { ...(metadata as { config?: object }).config,
        runtimeProvisionCommand: "echo made > provisioned.txt" } } }).where(eq(executionWorkspaces.id, id));
    }

    const provider = outage(async () => (await t.runs())[2]?.status);
    try {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery", ...context } });
      const falling = t.drain();
      await expect.poll(() => provider.hanging(), { timeout: 60_000 }).toBeGreaterThan(0);
      const third = (await t.runs())[2]!;
      expect(third).toMatchObject({ status: "failed", errorCode: "adapter_failed", runtimeMode: "legacy", nativeSessionId: null });
      expect(await operations(third.id)).toEqual(options.setUpCommand
        ? expect.arrayContaining(["workspace_config_freshness", "remote_workspace_provision"]) : ["workspace_config_freshness"]);
      if (options.writes) await t.say(WORDS, context);
      expect(await ownerAtWork(third.id), "its own server still holds the run").toBe(true);
      expect(await passOfAnotherServer()).toMatchObject({ settled: 0 });
      expect(await givenUp(), "given up while its own server still held it").toBe(0);
      provider.letGo();
      await falling;
      await expect.poll(() => ownerAtWork(third.id), { timeout: 60_000 }).toBe(false);
      expect(await passOfAnotherServer()).toMatchObject({ settled: 1 });
    } finally { provider.end(); }
    return second;
  }

  /** The server's own work, until the start after the fallen one has ended. */
  async function untilItGoesOn() {
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.drain();
      const runs = await t.runs();
      return runs.length > 3 && runs.every(run => ["succeeded", "failed"].includes(run.status));
    }, { timeout: 60_000, interval: 250 }).toBe(true);
  }

  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    try { await body(); } finally { await t.close(); }
  }

  boxIt.each([["chat", "goes on by itself", true, false], ["chat", "gets a message meanwhile", true, true],
    ["task", "goes on by itself", false, false], ["task", "gets a message meanwhile", false, true]] as const)(
    "a %s keeps folder and conversation when it %s", (_kind, _how, chat, writes) => onTask(async () => {
      const second = await fallenStart({ chat, writes });
      expect.soft(await givenUp(), "the folder was given up").toBe(0);
      await untilItGoesOn();
      const runs = await t.runs(), last = runs.at(-1)!, turns = await t.turns(), opens = await t.opens();
      const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} folder=${folderOf(run)}`).join("\n");
      expect.soft(last.status, seen).toBe("succeeded");
      expect.soft(last.nativeSessionId, seen).toBe(second.nativeSessionId);
      expect.soft(folderOf(last), seen).toBe(folderOf(second));
      expect.soft(opens.every(open => open.thread === opens[0]!.thread), "one provider conversation").toBe(true);
      expect.soft(turns.length, seen).toBeGreaterThan(2);
      expect.soft(turns.map(turn => turn.before), "each turn knew every turn before it").toEqual(turns.map((_turn, n) => n));
      expect(await t.heard(WORDS)).toBe(writes ? 1 : 0);
    }), 240_000);

  boxIt("still gives the folder up when a set-up command wrote into it", () => onTask(async () => {
    await fallenStart({ chat: false, setUpCommand: true });
    expect(await givenUp()).toBe(1);
  }), 240_000);
});

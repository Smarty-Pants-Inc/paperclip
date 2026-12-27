// Fork: a task gets two starts at once, on two servers. The second one stops the first one's idle Runner in the sandbox and takes its
// port. The first server used to start its Runner again and again on that port. That left the first conversation in a state that no later
// start could open: the person's next message ran into it and failed, although the last turn was saved. Two server processes, the real
// queue, database, executor and Runner. The sandbox provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agentTaskSessions, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { joinServers } from "../../__tests__/helpers/one-of-several-servers.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "Yes, it may delete them.";

describeEmbeddedPostgres("a conversation whose sandbox a second start of the task took", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, leave: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    t.provider.reopenRecordedFolder = true;
    leave = await joinServers(t.db, fixture.current.temporary.connectionString);
  });
  afterEach(async () => { await leave?.(); leave = undefined; await t?.close(); });

  type Run = Awaited<ReturnType<typeof t.runs>>[number];
  type Order = { command: string; args?: string[] };
  const saves = async (run: Run) => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id))).map(save => save.status);
  const inBox = (order: Order) => t.pluginWorkerManager.call("", "environmentExecute", { ...order, providerLeaseId: [...t.boxes.keys()][0] } as never) as Promise<{ stdout: string }>;
  const asleep = () => { for (const box of t.boxes.values()) box.halt(); };

  /** The task's two starts. The first one's server ends either when it has let its conversation go, or before it notices anything. */
  async function twoStarts(firstServer: "notices" | "has ended") {
    const start = (own: boolean) => [t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: t.issueId, mutation: "create" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.create", wakeReason: "issue_assigned",
        // It was made before the first one had a conversation to go on with, so it has its own.
        ...(own ? { forceFreshSession: true } : {}) } }] as unknown as Parameters<typeof t.heartbeat.wakeup>;
    const server = await t.otherServer(), orders: Order[] = [];
    const end = async () => { const ended = new Promise(done => server.child.once("exit", done)); server.child.kill("SIGKILL"); await ended; };
    t.provider.beforeOrder = async order => { if (order.args?.[2] === "paperclip-runner-launch") orders.push(order); };
    await server.wakeup(...start(false));
    const first = (await t.runs())[0]!;
    expect(first.status, first.error ?? "first start").toBe("succeeded");
    await expect.poll(() => saves(first), { timeout: 60_000 }).toEqual(["current"]);
    if (firstServer === "has ended") await end();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    // It was claimed just before the first one was written down as over. Nobody can bring about that moment on demand, so the time of
    // that end is written by hand.
    t.provider.beforeOrder = async order => {
      const next = order.args?.[2] === "paperclip-runner-launch" ? (await t.runs())[1] : undefined;
      if (next?.startedAt) await t.db.update(heartbeatRuns).set({ finishedAt: new Date(next.startedAt.getTime() + 687) }).where(eq(heartbeatRuns.id, first.id));
    };
    await t.heartbeat.wakeup(...start(true));
    const second = (await t.drain())[1]!;
    delete t.provider.beforeOrder;
    expect(second.status, second.error ?? "second start").toBe("succeeded");
    expect(second.nativeSessionId).not.toBe(first.nativeSessionId);
    await expect.poll(() => saves(second), { timeout: 60_000 }).toEqual(["current"]);
    return { first, second, launch: orders[0]!, end };
  }

  /** What a server without the repair of the restarts left behind. The task still names the first conversation. Its Runner was started again
   * with the very command of its first start: on the port that the second one holds, and once more with nobody there to hear its reports. */
  async function damagedFirstConversation() {
    const { first, second, launch } = await twoStarts("has ended");
    const left = async () => JSON.parse((await inBox({ command: "sh", args: ["-c", `cat "$(dirname "$1")/runner-state.json"`, "test", launch.args![3]!] })).stdout) as
      { diagnostics: string[]; outbox: unknown[] };
    await inBox(launch);
    await expect.poll(async () => (await left()).diagnostics.join(), { timeout: 30_000 }).toContain("runner_ingress_bind_conflict");
    asleep();
    await inBox(launch);
    await expect.poll(async () => (await left()).outbox.length, { timeout: 30_000 }).toBeGreaterThan(0);
    asleep();
    await t.db.update(agentTaskSessions).set({ lastRunId: first.id, sessionDisplayId: first.sessionIdAfter,
      sessionParamsJson: { ...(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)))[0]!.sessionParamsJson, sessionId: first.nativeSessionId } })
      .where(eq(agentTaskSessions.taskKey, t.issueId));
    return { first, second, launch };
  }

  const setAside = async (launch: Order, run: Run) => (await inBox({ command: "sh",
    args: ["-c", `ls -d "$(dirname "$(dirname "$1")")".crashed-before-"$2" 2>/dev/null || true`, "test", launch.args![3]!, run.id] })).stdout.trim();

  boxIt("is let go by the first server, and the person's next message is answered at once by the conversation that worked last", async () => {
    const { first, second, end } = await twoStarts("notices");
    // The first server has said that it holds the conversation no more.
    await expect.poll(async () => ((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id)))[0]
      ?.failureDetail as { warmSessionClosed?: unknown } | null)?.warmSessionClosed !== undefined, { timeout: 60_000 }).toBe(true);
    expect(t.launches.filter(id => id === first.runnerInstanceId), "starts of the first Runner").toHaveLength(1);
    await end();
    asleep();
    await t.say(WORDS);
    const runs = await t.drain();
    expect(runs.map(run => [run.status, run.nativeSessionId]), runs.at(-1)!.error ?? "answer").toEqual([["succeeded", first.nativeSessionId],
      ["succeeded", second.nativeSessionId], ["succeeded", second.nativeSessionId]]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  boxIt("goes on from its save when its Runner had been started again on the taken port: no run fails, and nobody has to press Retry", async () => {
    const { first, second, launch } = await damagedFirstConversation();
    await t.say(WORDS);
    const runs = await t.drain(), answer = runs.at(-1)!;
    expect(runs.map(run => [run.status, run.nativeSessionId]), answer.error ?? "answer").toEqual([["succeeded", first.nativeSessionId],
      ["succeeded", second.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    // The conversation knows its earlier turn, and it was asked once.
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
    // What the Runner had left is still there, beside the save, and one Runner stands.
    expect(await setAside(launch, answer)).not.toBe("");
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
    // The answer is saved, and the next message goes on from it.
    await expect.poll(() => saves(answer), { timeout: 60_000 }).toEqual(["current"]);
    await t.say("And the older ones?");
    const next = (await t.drain()).at(-1)!;
    expect([next.status, next.nativeSessionId], next.error ?? "next answer").toEqual(["succeeded", first.nativeSessionId]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1, 2]);
  }, 300_000);

  boxIt("is left alone while something of it still lives in the sandbox", async () => {
    const { launch } = await damagedFirstConversation();
    // A tool that the agent had started: it names the conversation's folder, as each of them does.
    let alive = false;
    t.provider.beforeOrder = async order => {
      if (alive || order.args?.[2] !== "paperclip-runner-left-in-sandbox") return;
      alive = true;
      await inBox({ command: "sh",
        args: ["-c", `TOOL_OF="$1" setsid sleep 300 </dev/null >/dev/null 2>&1 &`, "test", launch.args![3]!] });
    };
    await t.say(WORDS);
    await t.drain();
    expect(alive, "the sandbox was asked").toBe(true);
    const run = (await t.runs())[2]!;
    expect(run.status).toBe("failed");
    expect(await setAside(launch, run)).toBe("");
  }, 300_000);
});

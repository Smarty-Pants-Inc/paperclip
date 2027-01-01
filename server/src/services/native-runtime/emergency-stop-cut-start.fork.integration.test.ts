// Fork: the company's Emergency STOP comes while an agent's sandbox is being woken for a person's message. After Resume the message is heard
// once, in the conversation the task had. A task that is deleted meanwhile doesn't keep the STOP open, and somebody who keeps the task's row
// locked doesn't keep the Resume button waiting. Real PostgreSQL, board routes, queue, workers, executor and Runner. The sandbox provider and
// the model are the stand-ins of refusing-sandbox-provider.fork.ts.
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agents, companies, issues } from "@paperclipai/db";
import { sandboxBoard } from "../../__tests__/helpers/cut-line-sandbox-board.fork.js";
import { emergencyButton, joinSplitServers, startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getCompanyStopStatus } from "../company-emergency-stop.js";
import { registerDbPluginWorkerManager } from "../plugin-worker-registry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("the company's Emergency STOP while a sandbox is being woken", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const words = "Check the May ledger.", soon = { timeout: 60_000 }, later = { timeout: 180_000, interval: 500 };

  /** `play` begins once the provider has been asked for the sandbox and hasn't answered yet; `answer` lets it. */
  async function whileWaking(place: "task" | "chat", firstStart: boolean, play: (s: { t: Awaited<ReturnType<typeof refusingSandboxTask>>;
    press: ReturnType<typeof emergencyButton>; answer: () => void; stopped: () => Promise<void> }) => Promise<void>) {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    let stopWorkers = async () => {}, answer!: () => void, asked = false, working: Promise<unknown> = Promise.resolve();
    const gate = new Promise<void>(resolve => { answer = resolve; });
    try {
      t.provider.reopenRecordedFolder = true;
      if (place === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner,
        conversationState: "active" }).where(eq(issues.id, t.issueId));
      const context = place === "chat" ? { conversationSessionGeneration: 0 } : {};
      if (!firstStart) {
        await t.say("Check the April ledger.", context);
        await t.drain();
        await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" } as never);
      }
      stopWorkers = await startServerWorkers(t);
      t.provider.before = async method => {
        if (asked || method !== (firstStart ? "environmentExecute" : "environmentResumeLease")) return;
        asked = true;
        await gate;
      };
      working = t.say(words, context);
      await expect.poll(() => asked, soon).toBe(true);
      await play({ t, press: emergencyButton(t.db, t.companyId, t.owner), answer,
        stopped: () => expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped, { timeout: 90_000 }).toBe(true) });
    } finally {
      answer();
      await working.catch(() => undefined);
      t.provider.before = undefined;
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await stopWorkers();
      await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
        .where(eq(companies.id, t.companyId));
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }
  const heardInTheOldConversation = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>) => {
    await expect.poll(() => t.heard(words), later).toBe(1);
    await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
    await t.drain();
    const turns = await t.turns();
    expect(turns).toHaveLength(2);
    expect(turns[1]).toMatchObject({ thread: turns[0]!.thread, before: 1 });
  };

  boxIt.each([["task", "once"], ["chat", "once"], ["task", "twice"], ["chat", "twice"]] as const)("the message is heard once, in the old conversation (%s, STOP %s)",
    (place, presses) => whileWaking(place, false, async ({ t, press, answer, stopped }) => {
      await press("emergency-stop");
      answer();
      await stopped();
      if (presses === "twice") {
        await press("emergency-stop");
        await stopped();
      }
      expect(await t.heard(words)).toBe(0);
      await press("emergency-resume");
      await heardInTheOldConversation(t);
    }), 360_000);

  boxIt("a task deleted meanwhile doesn't keep the STOP open", () => whileWaking("task", true, async ({ t, press, answer, stopped }) => {
    await press("emergency-stop");
    await sandboxBoard(t.db, t.pluginWorkerManager, t).remove();
    answer();
    await stopped();
    for (const box of t.boxes.values()) expect(box.runners()).toBe(0);
    await press("emergency-resume");
    await expect.poll(async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState, later).toBe("ready");
    expect(await t.turns()).toEqual([]);
  }), 360_000);

  boxIt("Resume answers while somebody keeps the task's row locked", () => whileWaking("task", false, async ({ t, press, answer }) => {
    await press("emergency-stop");
    let unlock!: () => void, locked!: () => void;
    const until = new Promise<void>(resolve => { unlock = resolve; }), holds = new Promise<void>(resolve => { locked = resolve; });
    const holder = t.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("update");
      locked();
      await until;
    });
    try {
      await holds;
      answer();
      // The start writes its sandbox down, then waits for the task's row. By then it holds the company's.
      await expect.poll(async () => [...await t.db.execute(sql`select 1 from pg_stat_activity
        where cardinality(pg_blocking_pids(pid)) > 0 and query like 'update "environment_leases"%'`)].length, soon).toBeGreaterThan(0);
      const resumed = press("emergency-resume").then(() => "answered");
      expect(await Promise.race([resumed, new Promise(resolve => setTimeout(resolve, 10_000, "still waiting after 10 s"))])).toBe("answered");
    } finally {
      unlock();
      await holder;
    }
    await heardInTheOldConversation(t);
  }), 360_000);
});

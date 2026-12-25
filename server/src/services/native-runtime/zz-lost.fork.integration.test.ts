// Play: a task goes on after a break. In which conversation?
import { and, eq, ne } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
vi.hoisted(() => { Object.assign(process.env, { PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT: "true" }); });

describeEmbeddedPostgres("lost box", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); }, 180_000);
  boxIt.each((process.env.LOST ?? "task gone,chat gone,task woke,chat woke,task back,chat back,task asleep,chat asleep").split(","))("%s", async asked => {
    const [where, how] = asked.split(" ") as [string, string], log: string[] = [], began = Date.now();
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    t.provider.reopenRecordedFolder = true;
    t.provider.files = () => "whole";
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    if (where === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" } as never).where(eq(issues.id, t.issueId));
    const context = where === "chat" ? { conversationSessionGeneration: 0 } : {};
    await t.say("Check March.", context);
    await expect.poll(async () => (await t.drain())[0]?.status, { timeout: 120_000 }).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await t.endlessNextTurn();
    void t.say("Check April too.", context).catch(error => log.push(`say ${String(error).slice(0, 200)}`));
    await expect.poll(async () => { void t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 90_000, interval: 20 }).toBe(2);
    if (process.env.EARLY !== "1") await expect.poll(async () => (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, (await t.runs())[1]!.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length, { timeout: 60_000 }).toBeGreaterThan(0);
    const [[id, box]] = [...t.boxes.entries()] as [[string, any]];
    t.provider.outage = true;
    if (!["asleep", "woke"].includes(how)) { box.halt(); box.cut(); } else box.cut();
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 240_000, interval: 100 }).not.toBe("running");
    const at = new Date();
    if (how === "back") t.provider.lastReboot = () => at;
    if (how === "gone") { await box.stop(); t.boxes.delete(id); }
    if (how === "asleep") t.provider.resume = (asked: string) => asked === id ? "unknown" : undefined;
    t.provider.outage = false;
    let ahead = 0;
    const tries: string[] = [], quietly = async (name: string, what: () => Promise<unknown>) => { try { await what(); } catch (error) { const line = `${name}: ${String(error).slice(0, 160)}`; if (!tries.includes(line)) tries.push(line); } };
    const scope = { companyId: t.companyId, issueId: t.issueId };
    for (let pass = 0; pass < 24; pass++) {
      await quietly("reap", () => t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }));
      await quietly("sweep", () => t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }));
      await quietly("settle", () => settleUnrecoverableExecutions(t.db, new Date()));
      await quietly("deliver", () => deliverReconciledExecutions(t.db, t.heartbeat.wakeup));
      await quietly("promote", () => t.heartbeat.promoteDueScheduledRetries(new Date()));
      await quietly("stranded", () => t.heartbeat.reconcileStrandedAssignedIssues(scope));
      await quietly("assigned", () => t.heartbeat.checkAssignedWorkInvariant(scope));
      await quietly("drain", () => t.drain());
      const runs = await t.runs();
      if (runs.length > 2 && runs.at(-1)!.status === "succeeded" || runs.length >= 8) break;
      if (pass % 3 === 2) { ahead += 10; await quietly("time", () => advanceStoredTime(t.db, 10 * 60_000)); }
      await new Promise(resolve => setTimeout(resolve, 300));
    }
    const runs = await t.runs(), turns = await t.turns(), last = runs.at(-1)!;
    const verdict = runs.length < 3 || last.status !== "succeeded" ? "NOT ANSWERED" : last.nativeSessionId === runs[0]!.nativeSessionId ? "SAME" : "NEW CONVERSATION";
    for (const run of runs) log.push(`run ${run.id.slice(0, 4)} ${run.status} ${run.errorCode ?? "-"} "${(run.error ?? "").replace(/\s+/g, " ").slice(0, 150)}" conversation=${run.nativeSessionId?.slice(0, 6)} wake=${run.contextSnapshot?.wakeReason} fresh=${run.contextSnapshot?.forceFreshSession ?? "-"} pin=${JSON.stringify((run.runnerProfileJson as any)?.lastSavedTurn ?? null)}`);
    for (const lease of await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.issueId, t.issueId)))) log.push(`lease of ${lease.heartbeatRunId?.slice(0, 4)} box=${lease.providerLeaseId?.slice(0, 4)} ${lease.status} cleanup=${lease.cleanupStatus}`);
    for (const line of await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))) log.push(`the person reads: "${line.body.slice(0, 260)}"`);
    const text = turns.length > 2 ? turns.at(-1)!.text! : "";
    log.push(`the agent reads (${text.length}): ${JSON.stringify(text.slice(0, 1800))}`);
    log.push(`passes that threw: ${tries.join(" | ") || "none"}`);
    console.log(`RESULT ${verdict} | ${asked} | runs=${runs.length} after=${ahead}min turns=${turns.map(turn => turn.before).join(",")} told: may-have-acted=${/may already have acted|had already used tools/.test(text)} forgets=${/don't remember/.test(text)} words-again=${text.includes("Check April too.")} ${Math.round((Date.now() - began) / 1000)}s\n${log.map(line => `LOG ${line}`).join("\n")}`);
    expect(verdict).toBe("SAME");
  }, 900_000);
});

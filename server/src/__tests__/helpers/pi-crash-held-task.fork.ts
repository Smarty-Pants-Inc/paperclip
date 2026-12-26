import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { piCrashFixture } from "./pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { recoveryService } from "../../services/recovery/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

export const minutes = (n: number) => new Date(Date.now() + n * 60_000);
export const timer = (at: Date) => ({ monitor: { nextCheckAt: at.toISOString(), notes: "Look at the March file again", scheduledBy: "assignee" as const } });

export function heldTaskFixture() {
  const task = piCrashFixture();

  /** `workspace`: the crash also left the record of the saved files, as on a server with a task folder. */
  return async function heldTask(fault: "exit" | "timeout" = "exit", during?: "workspace") {
    const t = await task(fault, during);
    const holds = await t.holds();
    expect(holds).toHaveLength(during === "workspace" ? 2 : 1);
    expect(holds).toContainEqual(expect.objectContaining({
      cause: "native_provider_process_crashed", ownerType: "system", status: "active",
    }));
    if (during === "workspace") {
      expect(holds).toContainEqual(expect.objectContaining({
        cause: "native_continuation_requires_reconciliation", ownerType: "system", status: "resolved",
        fingerprint: `workspace:${t.crashed.id}`,
      }));
    }
    const recovery = recoveryService(t.db, { enqueueWakeup: t.heartbeat.wakeup });
    // The agent writes from a run of its own that has no task. It fills the agent's only place, so that a run which the
    // write asks for starts afterwards, on the server that knows the provider.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [writer] = await t.db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: t.companyId, agentId: t.agentId, status: "running",
      startedAt: new Date(), responsibleUserId: t.owner }).returning();
    const api = (as: "agent" | "person") => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = as === "agent" ? { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: t.agentId, runId: writer!.id }
          : { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
            memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), t.companyId)))));
      app.use(errorHandler);
      return request(app);
    };
    const written = async (response: request.Response, wakes: boolean) => {
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      // The route asks for the agent after its answer. Its server finds no free place; the next pass here waits for that.
      if (wakes) {
        await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
          .filter(wake => wake.reason !== "manual").length, { timeout: 60_000 }).toBeGreaterThan(0);
        await t.heartbeat.resumeQueuedRuns();
      }
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, writer!.id));
      // The update gave the task to the writing run. The server's own sweep takes it back from an ended run.
      await recovery.sweepStaleIssueLocks({ companyId: t.companyId, issueId: t.issueId });
    };
    /** The runs of the task itself, after the system's recovery passes. */
    const recovered = async () => (await t.recover("ok")).filter(run => run.id !== writer!.id);
    const cancelledHolds = async () => (await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
      eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.recovery_action_resolved")))).filter(row => row.details?.source === "source_revalidation").length;
    return { ...t, recovery, api, written, recovered, cancelledHolds };
  };
}

export type Held = Awaited<ReturnType<ReturnType<typeof heldTaskFixture>>>;

export const stored = async (t: Held) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
/** The task had this policy before its provider ended. */
export const had = (t: Held, policy: { monitor: { nextCheckAt: string } } & Record<string, unknown>) => t.db.update(issues).set({
  executionPolicy: { mode: "normal", commentRequired: true, stages: [], ...policy }, monitorNextCheckAt: new Date(policy.monitor.nextCheckAt),
}).where(eq(issues.id, t.issueId));

export async function expectResumedOnce(t: Held, wakes: boolean) {
  expect.soft(await t.cancelledHolds()).toBe(0);
  await t.recovered();
  // A second pass starts nothing more, and the ordinary sweep closes what a finished task left open.
  const runs = await t.recovered();
  expect.soft(runs.slice(2).map(run => run.status)).toEqual(["succeeded"]);
  expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  // The provider got the message once. A document is not sent, the agent reads it.
  const delivered = (await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").map(Number);
  expect(delivered).toEqual([0, wakes ? 1 : 0]);
  await t.recovery.reconcileActiveRecoveryActions({ companyId: t.companyId });
  expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.cause)).toEqual([]);
}

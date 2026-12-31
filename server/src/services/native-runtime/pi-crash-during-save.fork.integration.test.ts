import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { expediteFreshContinuationChecks } from "../fresh-continuation-fallback.js";
import { recoveryService } from "../recovery/service.js";
import { updateSystemRecovery } from "../system-recovery.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../workspace-restore-recovery-state.js";
import { createSystemRecovery, reserveSystemRecoveryAttempt } from "../system-recovery-state.js";

describeEmbeddedPostgres("messages while a crashed resume's files are being saved", () => {
  const task = piCrashFixture();
  afterEach(() => { vi.useRealTimers(); });

  type Task = Awaited<ReturnType<typeof task>>;

  async function api(t: Task, as: "peer" | "writer" | "person") {
    const runId = randomUUID();
    const { db, companyId, agentId } = t;
    const id = as === "peer" ? randomUUID() : agentId;
    if (as === "peer") await db.insert(agents).values({ companyId, id, name: `Sender ${id}`, role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    if (as !== "person") await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: id, status: "running",
      startedAt: new Date(), responsibleUserId: t.owner });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = as === "person" ? { type: "board", source: "session", userId: t.owner, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] }
        : { type: "agent", source: "agent_jwt", companyId, agentId: id, runId };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(t.root, "storage")))));
    app.use(errorHandler);
    return { client: request(app), runId };
  }

  // The workspace sibling is resolved but still owes the files. Model the external save with
  // its start and finalization receipts; use the recovery worker's transitions and notifications.
  async function startSave(t: Task) {
    const { db, companyId, issueId } = t;
    const [workspace] = (await t.holds()).filter(h => h.fingerprint === `workspace:${t.crashed.id}`);
    expect(workspace).toMatchObject({ status: "resolved", outcome: "blocked" });
    const source = { companyId, issueId, runId: t.crashed.id, actionId: workspace!.id };
    const initial = createSystemRecovery(source.runId);
    const saving = { ...reserveSystemRecoveryAttempt(initial)!, phase: "preserve_files" as const };
    const retained = { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [randomUUID()] } };
    await db.update(heartbeatRuns).set({ resultJson: { ...t.crashed.resultJson, ...retained } }).where(eq(heartbeatRuns.id, t.crashed.id));
    const evidence = { ...workspace!.evidence, ...retained, systemRecovery: initial };
    await db.update(issueRecoveryActions).set({ evidence }).where(eq(issueRecoveryActions.id, workspace!.id));
    expect(await updateSystemRecovery(db, source, initial, saving)).toBe(true);
    return async () => {
      const operation = { companyId, issueId, heartbeatRunId: source.runId, status: "succeeded", finishedAt: new Date() };
      const preservationOperationIds = [randomUUID()];
      await db.transaction(async tx => {
        await tx.insert(workspaceOperations).values([
          { ...operation, phase: "workspace_recovery", id: preservationOperationIds[0], metadata: { recoveryActionId: source.actionId } },
          { ...operation, phase: "workspace_finalize", metadata: { owningService: "workspace_recovery", preservationOperationIds } },
        ]);
        expect(await updateSystemRecovery(tx as unknown as typeof db, source, saving, { ...saving, state: "complete",
          phase: "reconcile_effects", revision: saving.revision + 1, preservationOperationIds })).toBe(true);
        await expediteFreshContinuationChecks(tx as unknown as typeof db, source);
      });
    };
  }

  realProcessIt.each([
    { name: "two agents" },
    { name: "two agents, a document and a due monitor", monitor: true },
    { name: "a person and an agent", person: true },
    { name: "two agents with an intervening dispatch refusal", refusal: true },
  ])("resumes once after the save for $name",
    async ({ person, monitor, refusal }) => {
      const t = await task("exit", "workspace");
      const { db, companyId, issueId, agentId } = t;
      const completeSave = await startSave(t);
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 3 } } }).where(eq(agents.id, agentId));
      const active = async () => (await t.holds()).filter(h => h.status === "active");
      const crash = { cause: "native_provider_process_crashed", ownerType: "system", evidence: { runId: t.crashed.id } };
      const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
      const letter = async (by: "person" | "peer", body: string) => {
        const { client } = await api(t, by);
        const response = await client.post(`/api/issues/${issueId}/comments`).send({ body, ...(by === "peer" ? { resume: true } : {}) });
        expect(response.status, JSON.stringify(response.body)).toBe(201);
        await expect.poll(async () => (await wakes()).some(w =>
          w.payload?.commentId === response.body.id || queuedCommentIdsFromWakePayload(w.payload).includes(response.body.id)), { timeout: 10_000 }).toBe(true);
        await t.drain();
        expect.soft(await active()).toMatchObject([crash]);
        return response.body.id as string;
      };
      vi.useFakeTimers({ toFake: ["Date"] });
      const advance = (minutes: number) => vi.setSystemTime(Date.now() + minutes * 60_000);
      if (monitor) {
        const next = new Date(Date.now() + 5 * 60_000);
        await db.update(issues).set({ monitorNextCheckAt: next, executionPolicy: { mode: "normal", commentRequired: true, stages: [],
          monitor: { nextCheckAt: next.toISOString(), notes: "Check March", scheduledBy: "assignee" } } }).where(eq(issues.id, issueId));
      }
      const firstId = await letter(person ? "person" : "peer", "Check the violet ledger");
      if (refusal) {
        // Normally the hold defers the receipt before queueing. Also exercise the dispatch gate
        // when the first message already has a queued attempt by the time the gate sees the hold.
        const [attempt] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", responsibleUserId: t.owner,
          contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: firstId } }).returning();
        expect((await t.drain()).find(r => r.id === attempt!.id)).toMatchObject({
          status: "cancelled", startedAt: null, errorCode: "execution_reconciliation_required",
        });
      }
      advance(3);
      await letter("peer", "Check the orange ledger");
      let writerId: string | undefined;
      if (monitor) {
        const { client, runId } = await api(t, "writer");
        writerId = runId;
        const page = await client.put(`/api/issues/${issueId}/documents/notes`).send({ title: "Notes", format: "markdown", body: "March arrived." });
        expect(page.status, JSON.stringify(page.body)).toBeLessThan(300);
        advance(3);
        // The writer briefly holds the checkout. Its release lets the timer see the crash hold.
        await t.heartbeat.tickIssueMonitors(new Date());
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await recoveryService(db, { enqueueWakeup: t.heartbeat.wakeup }).sweepStaleIssueLocks({ companyId, issueId });
        await t.heartbeat.tickIssueMonitors(new Date());
        expect.soft(await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
          eq(activityLog.action, "issue.monitor_deferred")))).toHaveLength(1);
        const [stored] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect.soft(stored).toMatchObject({ monitorLastTriggeredAt: null, monitorNextCheckAt: expect.any(Date) });
      }
      const starts = async () => (await t.runs()).slice(2).filter(r => r.id !== writerId && r.startedAt);
      vi.useRealTimers();
      await t.recover("ok");
      expect.soft((await active())[0]?.evidence.freshContinuationCheck).toMatchObject({ reason: "saved_work_recovery_running" });
      expect.soft(await active()).toMatchObject([crash]);
      expect.soft(await starts()).toHaveLength(0);
      expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume]);
      await completeSave();
      await t.recover("ok");
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId });
      if (monitor) await t.heartbeat.tickIssueMonitors(new Date(Date.now() + 120 * 60_000));
      await t.recover("ok");
      expect.soft((await active()).map(h => [h.cause, h.ownerType])).toEqual([]);
      expect.soft((await starts()).map(r => [r.status, r.nativeSessionId])).toEqual([["succeeded", t.first.nativeSessionId]]);
      expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      for (const file of ["deliveries", "edited"]) {
        const counts = (await readFile(join(t.root, file), "utf8")).trim().split("\n").map(Number);
        expect.soft(counts, file).toEqual([0, 1]);
      }
    }, 180_000);

  realProcessIt("retires the old crash hold when a newer run actually owns the task", async () => {
    const t = await task("exit", "workspace");
    const { issueId, db } = t;
    const { client, runId } = await api(t, "writer");
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, taskId: issueId } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await client.put(`/api/issues/${issueId}/documents/notes`).send({ title: "Notes", format: "markdown", body: "March arrived." }).expect(201);
    expect((await t.holds()).find(h => h.cause === "native_provider_process_crashed")?.status).toBe("cancelled");
  }, 180_000);
});

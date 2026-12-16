// Fork suite: delivery retry timing for a released case handoff whose target agent cannot accept it.
// The upstream case handoff suite, case-handoffs.test.ts, stays unchanged.
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { activityLog, agentWakeupRequests, agents, caseHandoffs, caseIssueLinks, cases, companies, createDb, documentRevisions, documents, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { caseHandoffService } from "./case-handoffs.js";
import { caseHandoffDeliveryService } from "./case-handoff-delivery.js";
import { recordCaseHandoffExecutionReleased } from "./heartbeat/case-handoff-lifecycle.js";
import { instanceSettingsService } from "./instance-settings.js";
import type { AuthorizationActor } from "./authorization.js";

describe("case handoff delivery backoff (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const board = { type: "board" as const, source: "local_implicit" as const };
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("case-handoff-delivery-fork-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableCases: true });
  });
  afterAll(async () => { await temporary?.cleanup(); });
  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(caseHandoffs); await db.delete(caseIssueLinks); await db.delete(cases);
    await db.delete(documentRevisions); await db.delete(documents);
    await db.delete(issues); await db.delete(heartbeatRuns); await db.delete(agentWakeupRequests);
    await db.delete(agents); await db.delete(companies);
  });

  // A triage agent hands the task to an engineer while its own run is still
  // executing, so the handoff waits in awaiting_release for the run's release.
  async function releasedHandoff() {
    const companyId = randomUUID(), triage = randomUUID(), engineer = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Factory", issuePrefix: `F${companyId.slice(0, 6)}` });
    await db.insert(agents).values([
      { id: triage, companyId, name: "Triage", role: "ceo", status: "active", adapterType: "process" },
      { id: engineer, companyId, name: "Engineer", role: "engineer", status: "active", adapterType: "process", reportsTo: triage },
    ]);
    const service = caseHandoffService(db);
    let at = new Date(Date.now() + 60_000);
    const wakeup = vi.fn(async (agentId: string, options: any) => {
      const receipt = options.durableCaseHandoffRequest;
      await db.insert(agentWakeupRequests).values({ id: receipt.wakeupRequestId, companyId, agentId, source: options.source,
        status: "queued", reason: options.reason, payload: options.payload, idempotencyKey: options.idempotencyKey }).onConflictDoNothing();
      return { id: receipt.wakeupRequestId };
    });
    const worker = caseHandoffDeliveryService(db, { heartbeat: { wakeup } as any, now: () => at });
    const first = await service.handoff(companyId, board, { idempotencyKey: randomUUID(),
      case: { create: { caseType: "work", title: "Implement the feature", summary: "Overall objective" } },
      toAgentId: triage, phase: "triage", instructions: "Research and decide the next step",
      workflow_document_text: "# Workflow\nTriage → implementation → done." });
    await worker.sweepPending();
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: triage, status: "running", runtimeMode: "legacy",
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: first.taskId } });
    await db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, first.taskId));
    const [task] = await db.select().from(issues).where(eq(issues.id, first.taskId));
    const actor = { type: "agent", agentId: triage, companyId, runId, source: "agent_jwt" } satisfies AuthorizationActor;
    const receipt = await service.handoff(companyId, actor, { case: { id: first.caseId }, idempotencyKey: randomUUID(),
      expectedHandoffVersion: 1, expectedIssueStatusVersion: task!.statusVersion,
      toAgentId: engineer, phase: "implementation", instructions: "Use the saved findings" });
    expect(receipt.state).toBe("awaiting_release");
    const handoff = async () => (await db.select().from(caseHandoffs).where(eq(caseHandoffs.id, receipt.handoffId)))[0]!;
    return { engineer, wakeup, handoff,
      async release() {
        await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
        await recordCaseHandoffExecutionReleased(db, runId, first.taskId);
      },
      async sweep(advanceMs: number) { at = new Date(at.getTime() + advanceMs); await worker.sweepPending(); return at; },
    };
  }

  it("backs off a released handoff whose target agent cannot accept it, instead of re-claiming it on every sweep", async () => {
    const f = await releasedHandoff();
    await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.engineer));
    await f.release();
    const at = await f.sweep(60_000);
    const held = await f.handoff();
    expect(held).toMatchObject({ state: "awaiting_release", lastErrorCode: "access_or_admission_blocked" });
    expect(held.lastError).toMatch(/target agent is not active/i);

    // The failed transfer signals the delivery queue, which sweeps again at once.
    // That sweep, at the same instant, must not claim the handoff again.
    await f.sweep(0);
    expect((await f.handoff()).attemptCount).toBe(held.attemptCount);
    expect(f.wakeup).toHaveBeenCalledTimes(1);
    // The source's release proof answers only the release gate. This failure
    // comes after it, so the handoff takes the ordinary backoff.
    expect(held.nextAttemptAt.getTime()).toBeGreaterThan(at.getTime());
  });
});

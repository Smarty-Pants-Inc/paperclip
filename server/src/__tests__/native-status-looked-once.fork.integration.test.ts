import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, approvals, assets, companies, completionContracts, createDb, heartbeatRuns, issueApprovals, issueAttachments, issueRelations, issues,
  issueThreadInteractions, issueWorkProducts, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { issueService } from "../services/issues.js";
import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { notifyNativeStatusReassessment } from "../services/native-status-reassessment-notifications.js";
import { workProductService } from "../services/work-products.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// When something moves on a task, each server looks again at the task's earlier turns whose status decision changed
// nothing, in case a newer file or pull request now fulfils the task. A look without a result is not repeated until
// there is something new to see; whatever is new brings the look at once.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a turn looked at without a result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), later = () => new Date(Date.now() + 1000);
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-looked-once-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Looked once", issuePrefix: "LKO" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  const task = async (values: Partial<typeof issues.$inferInsert> = {}) =>
    (await db.insert(issues).values({ companyId, title: "Write the report", status: "in_progress", assigneeAgentId: agentId, ...values }).returning())[0]!.id;
  const product = async (issueId: string, id = randomUUID()) => (await db.insert(issueWorkProducts).values({ id, companyId, issueId,
    type: "artifact", provider: "paperclip", title: "Report", status: "ready_for_review", updatedAt: later() }).returning())[0]!.id;
  /** A task with `turns` ended turns that each cite `refs` and whose decision left the status as it was. */
  async function ended(turns: number, refs: string[], values: Partial<typeof issues.$inferInsert> = {}) {
    const issueId = await task(values), contractId = randomUUID(), at = new Date(Date.now() - 60_000), runs: string[] = [];
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "r1", criteria: refs.map(id => ({ id, requirement: id })) }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    for (let index = 0; index < turns; index += 1) {
      const runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        completionContractId: contractId, contextSnapshot: { issueId }, createdAt: at, startedAt: at, finishedAt: at });
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, serverFingerprint: runId,
        canonicalSha256: resultId, schemaStatus: "accepted", createdAt: at, resultJson: { terminal: { runTerminalState: "succeeded" }, result: {
          reportedWorkDisposition: "done", summary: "Written", attentionRequests: [], completionClaim: { contractRevision: "r1", objectiveSatisfied: true,
            criteria: refs.map(ref => ({ criterionId: ref, status: "satisfied", evidenceRefs: [ref] })), remainingWork: [] },
          verification: refs.map(ref => ({ commandOrCheck: ref, status: "passed", artifactRef: ref })) } } });
      await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId, triggerKind: "native_result",
        triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0, policyVersion: "test",
        assessmentJson: { allCriteriaSatisfied: false }, inputDigest: assessmentId, createdAt: at });
      await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: index + 1, policyVersion: "test",
        fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "completion_claim_incomplete", decisionDigest: decisionId,
        decisionJson: { statusAction: "preserve", projectedStatusVersion: 0, effects: [] }, applicationState: "applied", appliedAt: at, createdAt: at });
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "committed", resultId, assessmentId, decisionId });
      runs.push(runId);
    }
    return { issueId, runs };
  }
  /** What one hint does on one server: how many turns it looked at. */
  async function hint(server: ReturnType<typeof nativeStatusReassessmentWork>, issueId: string) {
    const entries = await server.load({ companyId, issueId });
    for (const entry of entries) await server.check(entry);
    return entries.length;
  }
  const statusOf = async (issueId: string) => (await issueService(db).getById(issueId))!.status;

  it("fifty turns are looked at once after a file changed, and not again for ten comments", async () => {
    const productId = randomUUID(), { issueId } = await ended(50, [`work_product:${productId}`]);
    await product(issueId, productId);
    const errors: unknown[] = [], counted = { looks: 0, loads: 0 }, debug = db.$client.options.debug;
    db.$client.options.debug = (_connection, query) => {
      if (query.startsWith('select "answered_conversation_status"')) counted[query.includes('"native_run_finalizations"."run_id" = $') ? "looks" : "loads"] += 1;
    };
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const worker = nativeStatusReassessmentWork(db).register(coordinator, () => true);
    const after = async (change: () => Promise<unknown>) => {
      const before = { ...counted };
      await change();
      await expect.poll(() => counted.loads > before.loads && worker.reconciliationSnapshot().reconciled && coordinator.nextWakeAt() === null,
        { timeout: 60_000 }).toBe(true);
      return counted.looks - before.looks;
    };
    // A comment sends its hint with what follows it (the queued message, the turn it starts), not when it is stored.
    const comment = async (text: string) => {
      await issueService(db).addComment(issueId, text, { userId: "person" });
      await db.transaction(tx => notifyNativeStatusReassessment(tx, { companyId, issueId }));
    };
    try {
      const looks = [await after(() => worker.ready), await after(() => workProductService(db).update(productId, { title: "Report, second page" }))];
      for (let index = 0; index < 10; index += 1) looks.push(await after(() => comment(`Comment ${index}`)));
      looks.push(await after(() => workProductService(db).update(productId, { title: "Report, third page" })));
      console.log(`[looked-once] looks after the start, a changed file, ten comments, a changed file: ${looks.join(" ")}`);
      expect(looks).toEqual([50, 50, ...Array(10).fill(0), 50]);
      expect(errors).toEqual([]);
    } finally { db.$client.options.debug = debug; await coordinator.stop(); }
  }, 300_000);

  it("whatever is new brings the look at once, and the last missing piece finishes the task", async () => {
    const productId = randomUUID(), approvalId = randomUUID(), cardId = randomUUID(), attachmentId = randomUUID();
    const { issueId, runs: [runId] } = await ended(1, [`work_product:${productId}`, `approval:${approvalId}`, `interaction:${cardId}`, `attachment:${attachmentId}`, "event:1"]);
    const server = nativeStatusReassessmentWork(db), other = nativeStatusReassessmentWork(db);
    const child = await task({ parentId: issueId }), blocker = await task(), extra = randomUUID(), products = workProductService(db);
    const news: Array<[string, () => Promise<unknown>]> = [
      ["new file", () => product(issueId, productId)], ["second file", () => product(issueId, extra)],
      ["changed file", () => products.update(extra, { summary: "Longer" })], ["removed file", () => products.remove(extra)],
      ["merged file", () => products.update(productId, { status: "merged" })],
      ["approval asked", async () => { await db.insert(approvals).values({ id: approvalId, companyId, type: "plan", payload: {} });
        await db.insert(issueApprovals).values({ companyId, issueId, approvalId }); }],
      ["approval given", () => db.update(approvals).set({ status: "approved" }).where(eq(approvals.id, approvalId))],
      ["card asked", () => db.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, kind: "request_confirmation",
        payload: { version: 1, prompt: "Good?" } })],
      ["card accepted", () => db.update(issueThreadInteractions).set({ status: "accepted" }).where(eq(issueThreadInteractions.id, cardId))],
      ["blocker", () => db.insert(issueRelations).values({ companyId, issueId: blocker, relatedIssueId: issueId, type: "blocks" })],
      ["blocker gone", () => db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker))],
      ["subtask closed", () => db.update(issues).set({ status: "done" }).where(eq(issues.id, child))],
      ["attachment", async () => { const [asset] = await db.insert(assets).values({ companyId, provider: "local", objectKey: randomUUID(),
        contentType: "text/plain", byteSize: 1, sha256: "x" }).returning(); await db.insert(issueAttachments).values({ id: attachmentId, companyId, issueId, assetId: asset!.id }); }],
    ];
    for (const [name, change] of news) {
      await change();
      expect({ name, looks: [await hint(server, issueId), await hint(server, issueId)] }).toEqual({ name, looks: [1, 0] });
    }
    // Each server remembers for itself, and one that starts anew looks once.
    expect([await hint(other, issueId), await hint(other, issueId)]).toEqual([1, 0]);
    expect(await statusOf(issueId)).toBe("in_progress");
    await appendHeartbeatRunEvent(db, { companyId, runId: runId!, agentId, eventType: "run.evidence",
      payload: { prpEvent: { sourceKind: "control_plane", payload: { evidenceOutcome: "accepted" } } } });
    // A look that fails, and one that has to wait, do not count.
    await db.execute(sql`alter table completion_contracts rename to completion_contracts_away`);
    await expect(hint(server, issueId)).rejects.toThrow();
    await db.execute(sql`alter table completion_contracts_away rename to completion_contracts`);
    const transaction = db.transaction.bind(db), finalization = eq(nativeRunFinalizations.runId, runId!);
    const race = vi.spyOn(db, "transaction").mockImplementationOnce((async (callback, options) => {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() + 60_000) }).where(finalization);
      return transaction(callback, options);
    }) as typeof db.transaction);
    try { expect(await hint(server, issueId)).toBe(1); } finally { race.mockRestore(); }
    expect(await statusOf(issueId)).toBe("in_progress");
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: null }).where(finalization);
    expect(await hint(server, issueId)).toBe(1);
    expect(await statusOf(issueId)).toBe("done");
  }, 120_000);

  it("a changed status and a retired review are looked at as before, a chat at every hint, and beyond its bound the memory looks once more", async () => {
    const missing = [`work_product:${randomUUID()}`], server = nativeStatusReassessmentWork(db);
    const decisions = async (issueId: string) => (await db.select().from(statusDecisions).where(eq(statusDecisions.issueId, issueId))).length;
    for (const news of ["status", "review"] as const) {
      const { issueId, runs: [runId] } = await ended(1, missing);
      const [decision] = await db.select().from(statusDecisions).where(and(eq(statusDecisions.issueId, issueId), eq(statusDecisions.runId, runId!)));
      await db.update(issues).set({ lastStatusDecisionId: decision!.id }).where(eq(issues.id, issueId));
      await product(issueId);
      expect([await hint(server, issueId), await hint(server, issueId), await decisions(issueId)]).toEqual([1, 0, 1]);
      if (news === "status") await db.update(issues).set({ status: "blocked", statusVersion: 1 }).where(eq(issues.id, issueId));
      else await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "request_confirmation", status: "cancelled",
        payload: { version: 1, prompt: "Good?", target: { type: "custom", key: "native_completion_review", revisionId: decision!.id } },
        result: { version: 1, outcome: "withdrawn", reason: "automatic_completion_review_removed" } as never });
      expect({ news, looks: await hint(server, issueId), decisions: await decisions(issueId) }).toEqual({ news, looks: 1, decisions: 2 });
    }
    const chat = await ended(1, missing, { conversationAgentId: agentId, conversationUserId: "person", conversationState: "active" });
    await product(chat.issueId);
    expect([await hint(server, chat.issueId), await hint(server, chat.issueId)]).toEqual([1, 1]);
    const small = nativeStatusReassessmentWork(db, 2), three = await ended(3, missing);
    await product(three.issueId);
    expect([await hint(small, three.issueId), await hint(small, three.issueId)]).toEqual([3, 1]);
  }, 120_000);
});

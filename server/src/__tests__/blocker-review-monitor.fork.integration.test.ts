import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { issueRelations, issues } from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { issueService, preloadBlockerAttentionGraph } from "../services/issues.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a review monitor on a blocking task", () => {
  const h = createAttentionServiceHarness();

  it.each([
    { edge: "dependency", monitor: "scheduled", covered: true },
    { edge: "child", monitor: "scheduled", covered: true },
    { edge: "dependency", monitor: "overdue", covered: false },
    { edge: "child", monitor: "overdue", covered: false },
    { edge: "dependency", monitor: "attempts exhausted", covered: false },
    { edge: "child", monitor: "state timeout", covered: false },
  ])("$edge with $monitor monitor agrees across the task list, graph readers and cards", async ({ edge, monitor, covered }) => {
    const { companyId, reviewerId } = await h.seedCompany("MON");
    const rootId = await h.insertIssue({ companyId, identifier: "MON-1", title: "Parent", status: "blocked" });
    const reviewId = await h.insertIssue({
      companyId, identifier: "MON-2", title: "Review", status: "in_review", assigneeAgentId: reviewerId,
      parentId: edge === "child" ? rootId : null,
    });
    const past = new Date(Date.now() - 2 * 60_000);
    const nextCheckAt = monitor === "overdue" ? past : new Date(Date.now() + 15 * 60_000);
    await h.db.update(issues).set({
      monitorNextCheckAt: nextCheckAt,
      monitorAttemptCount: monitor === "attempts exhausted" ? 3 : 0,
      executionPolicy: { monitor: { nextCheckAt: nextCheckAt.toISOString(), maxAttempts: 3 } },
      executionState: monitor === "state timeout" ? { monitor: { timeoutAt: past.toISOString() } } : null,
    }).where(eq(issues.id, reviewId));
    if (edge === "dependency") {
      await h.db.insert(issueRelations).values({ companyId, issueId: reviewId, relatedIssueId: rootId, type: "blocks" });
    }

    const svc = issueService(h.db);
    const [review] = await svc.list(companyId, { status: "in_review" });
    expect(review).toMatchObject({ id: reviewId, reviewAttention: covered
      ? { state: "covered", paths: [{ kind: "monitor", label: "Scheduled review monitor" }] }
      : { state: "stalled" } });
    const roots = await svc.list(companyId, { status: "blocked" });
    const graph = await preloadBlockerAttentionGraph(h.db, companyId, roots);
    expect(graph?.status).toBe("loaded");
    const fast = await svc.listBlockerAttentionBatch(companyId, roots, h.db, { preloadedGraph: graph });
    const bfs = await svc.listBlockerAttentionBatch(companyId, roots, h.db, { disableRecursiveFastPath: true });
    const result = fast.attention.get(rootId);
    expect(bfs.attention.get(rootId)).toEqual(result);
    expect(roots[0]).toMatchObject({ id: rootId, blockerAttention: result });
    expect.soft(result).toMatchObject({
      state: covered ? "covered" : "stalled",
      reason: covered ? (edge === "child" ? "active_child" : "active_dependency") : "stalled_review",
      unresolvedBlockerCount: 1, coveredBlockerCount: covered ? 1 : 0, stalledBlockerCount: covered ? 0 : 1,
      attentionBlockerCount: 0, blockingTreeLive: covered, sampleBlockerIdentifier: "MON-2",
      sampleStalledBlockerIdentifier: covered ? null : "MON-2", terminalBlockerIssueId: reviewId,
    });
    const feed = await attentionService(h.db).list(companyId, { userId: "board-user", view: "all" });
    const cards = feed.items.filter(item => item.sourceKind === "blocker_attention");
    expect(cards.map(item => item.subject.id)).toEqual(covered ? [] : [reviewId]);
  });

  it("counts a live review branch without marking its overdue sibling covered", async () => {
    const { companyId, reviewerId } = await h.seedCompany("MIX");
    const rootId = await h.insertIssue({ companyId, identifier: "MIX-1", title: "Parent", status: "blocked" });
    const [, late] = await h.db.insert(issues).values([15, -2].map(minutes => ({
      companyId, parentId: rootId, title: "Review", status: "in_review", assigneeAgentId: reviewerId,
      monitorNextCheckAt: new Date(Date.now() + minutes * 60_000),
    }))).returning();
    const svc = issueService(h.db);
    const roots = await svc.list(companyId, { status: "blocked" });
    const fast = await svc.listBlockerAttentionBatch(companyId, roots);
    const bfs = await svc.listBlockerAttentionBatch(companyId, roots, h.db, { disableRecursiveFastPath: true });
    expect(fast.attention.get(rootId)).toEqual(bfs.attention.get(rootId));
    expect(fast.attention.get(rootId)).toMatchObject({
      state: "stalled", reason: "stalled_review", blockingTreeLive: true, coveredBlockerCount: 1,
      stalledBlockerCount: 1, terminalBlockerIssueId: late!.id,
    });
  });
});

import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { applyChatTaskReviewContainment } from "../../services/chat-channels/inbound/task-trust.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { resolveAndRetainRunTrustPreset } from "../../services/run-trust-preset.js";
import { boardSessionApp } from "../helpers/route-census-fixture.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres } from "./providers.js";

const head = "b".repeat(40);
const url = "https://github.com/paperclipai/paperclip/pull/418";

describeEmbeddedPostgres("GitHub review publication to the registered writer", () => {
  const h = createChatChannelHarness();
  const { toolReplyFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));
  beforeAll(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID()); });
  afterAll(() => { vi.unstubAllEnvs(); });

  async function fixture(contained = true) {
    const db = h.db;
    const f = await toolReplyFixture("github:paperclipai/paperclip:418");
    const { companyId, assignedAgentId: reviewerId, replacementAgentId: writerId } = f;
    const app = boardSessionApp(db, () => null);
    const post = (agentId: string, runId: string, path: string) => request(app).post(`/api/issues/${path}`)
      .set("Authorization", `Bearer ${createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, "owner-user")}`)
      .set("X-Paperclip-Run-Id", runId);
    const [writer] = await db.insert(issues).values({
      companyId, title: "Implement change", status: "in_progress", assigneeAgentId: writerId, responsibleUserId: "owner-user",
    }).returning();
    const [writerRun] = await db.insert(heartbeatRuns).values({
      companyId, agentId: writerId, runtimeMode: "native", nativeIssueId: writer.id, status: "running",
      contextSnapshot: { issueId: writer.id, taskId: writer.id },
    }).returning();
    const registration = await post(writerId, writerRun.id, `${writer.id}/work-products`).send({
      type: "pull_request", provider: "github", title: "Implementation", status: "ready_for_review", url,
    });
    expect(registration.status, JSON.stringify(registration.body)).toBe(201);
    expect(registration.body).toMatchObject({ issueId: writer.id, createdByRunId: writerRun.id, url });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, writerRun.id));

    const reviewId = f.session.issueId!;
    const [agent] = await db.select().from(agents).where(eq(agents.id, reviewerId));
    await db.update(heartbeatRuns).set({ nativeIssueId: reviewId }).where(eq(heartbeatRuns.id, f.run.id));
    if (contained) {
      const [endpoint] = await h.readChatEndpointsById(f.endpoint.id);
      const [task] = await h.readIssuesById(reviewId);
      await applyChatTaskReviewContainment(db, endpoint, task);
    }
    const [issue] = await h.readIssuesById(reviewId);
    const { trustPreset } = await resolveAndRetainRunTrustPreset(db, {
      companyId, agentId: reviewerId, runId: f.run.id, agent, issue,
    });
    if (contained) expect(trustPreset).toMatchObject({ kind: "low_trust_review", boundary: { issueIds: [reviewId] } });
    else expect(trustPreset.kind).toBe("standard");
    const comment = (issueId: string) => post(reviewerId, f.run.id, `${issueId}/comments`).send({ body: "Review report" });
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const existing = new Set((await wakes()).map(row => row.id));
    return { ...f, writer, writerId, reviewId, comment, newWakes: async () => (await wakes()).filter(row => !existing.has(row.id)) };
  }

  it("refuses the same contained run on the writer but accepts its own quarantined comment", async () => {
    const f = await fixture();
    const denied = await f.comment(f.writer.id);
    expect(denied.status).toBe(404);
    expect(denied.body).toMatchObject({ error: "Issue not found" });
    expect(await h.readIssueCommentsByIssueId(f.writer.id)).toEqual([]);
    expect(await f.newWakes()).toEqual([]);
    const own = await f.comment(f.reviewId);
    expect(own.status, JSON.stringify(own.body)).toBe(201);
    expect(own.body.sourceTrust).toMatchObject({ disposition: "quarantined", sourceIssueId: f.reviewId });
  });

  it("still accepts a standard-trust report to the visible writer task", async () => {
    const f = await fixture(false);
    const response = await f.comment(f.writer.id);
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    expect(response.body).toMatchObject({ issueId: f.writer.id, authorAgentId: f.assignedAgentId });
  });

  it.each(["blocking", "passing", "stale head", "changed owner"] as const)("publishes only the appropriate writer event: %s", async scenario => {
    const f = await fixture();
    let currentHead = head;
    f.setSupplementalProviderFetch(async (input, init) => {
      const path = String(input);
      if (path.endsWith("/pulls/418")) return Response.json({ number: 418, state: "open", draft: false,
        head: { sha: currentHead }, base: { sha: "a".repeat(40), ref: "master" }, user: { id: 42, login: "octocat" }, labels: [] });
      if (path.includes("/files?")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (path.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (path.endsWith("/check-runs") && init?.method === "POST") return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    const service = githubChatReviewService(h.db, f.providerFetch);
    await service.execute(f.session, "begin_review", { reviewedCommit: head });
    if (scenario === "stale head") currentHead = "c".repeat(40);
    if (scenario === "changed owner") {
      const [other] = await h.db.insert(agents).values({ companyId: f.companyId, name: "Other", role: "engineer", status: "idle" }).returning();
      await h.db.update(issues).set({ assigneeAgentId: other.id }).where(eq(issues.id, f.writer.id));
    }
    const marker = `BLOCKING-${randomUUID()}`;
    const passing = scenario === "passing";
    const assessment = {
      reviewedCommit: head, score: passing ? 5 : 2, complete: true, summary: "Review complete", rationale: "Reviewed the file",
      coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] },
      findings: passing ? [] : [{ key: "one", path: "src/math.ts", line: 1, side: "RIGHT", severity: "error", category: "correctness", body: marker }],
    };
    const submit = () => service.execute(f.session, "submit_review", assessment, "publish");
    if (scenario === "stale head") {
      await expect(submit()).rejects.toThrow("different pull request head");
    } else {
      const result = await submit();
      expect(result).toMatchObject({ status: "processed", conclusion: passing ? "success" : "failure" });
      if (!passing) expect([...f.responseComments.values()].some(row => row.body.includes(marker))).toBe(true);
      expect(await submit()).toMatchObject({ status: "processed" });
    }
    const wakes = await f.newWakes();
    if (scenario !== "blocking") return expect(wakes).toEqual([]);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ agentId: f.writerId, payload: { issueId: f.writer.id } });
    expect(JSON.stringify(wakes[0].payload?._paperclipWakeContext)).toContain(marker);
  });
});

import { and, eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { chatActions, heartbeatRuns, issues, projects, toolInvocations, toolPolicies, toolRateLimitCounters } from "@paperclipai/db";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { buildPaperclipRuntimeMcpServers } from "../../services/heartbeat/run-preparation.js";
import { githubBotToolsForSession } from "../../services/chat-github-tools.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("staged bot replies after a project move", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  it.each(["direct", "assigned", "move after write"])("rechecks the publication receipt without spending a new slot: %s", async mode => {
    const f = await reviews.toolReplyFixture();
    const db = h.db, companyId = f.companyId, connectionId = f.endpoint.connectionId!;
    const [b] = await db.insert(projects).values({ companyId, name: "Destination" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...f.run.contextSnapshot, admittedProjectId: null } })
      .where(eq(heartbeatRuns.id, f.run.id));
    const gateway = createToolGatewayService(db);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(() => { vi.unstubAllEnvs(); });
    const [assigned] = mode === "assigned" ? await buildPaperclipRuntimeMcpServers({ db, runId: f.run.id,
      agent: { companyId, id: f.session.agentId, name: "Reviewer" } }) : [];
    if (mode === "assigned") expect(Boolean(assigned?.token)).toBe(true);
    const auth = assigned ? { sessionToken: assigned.token, gatewayPublicId: assigned.url.split("/").at(-1)! }
      : { sessionToken: (await gateway.createSession(f.session)).token };
    const tool = (await githubBotToolsForSession(db, f.session)).find(t => t.upstreamToolName === "comment")!;
    const selectors = { connectionId, toolName: tool.name };
    await db.insert(toolPolicies).values({ companyId, name: "Allow comments", policyType: "allow", selectors });
    const move = () => db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, f.session.issueId));
    if (mode !== "move after write") await move();
    const [limit] = await db.insert(toolPolicies).values({ companyId, name: "One comment", policyType: "rate_limit",
      selectors: { ...selectors, projectId: b!.id }, config: { limit: 1, windowSeconds: 3600 } }).returning();
    // The gateway dispatches through the same local GitHub transport as the outbox.
    vi.stubGlobal("fetch", f.providerFetch);
    onTestFinished(() => { vi.unstubAllGlobals(); });
    const parameters = { body: "First comment", idempotencyKey: "first" };
    const post = (args: typeof parameters) => gateway.executeTool({ ...auth, tool: tool.name,
      parameters: args, idempotencyKey: args.idempotencyKey });
    await post(parameters);
    const [action] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_publication")));
    expect(action?.status).toBe("processed");
    if (mode === "move after write") await move();
    const read = () => githubChatReviewService(db, f.providerFetch).readPublicationReceipt(f.session, "comment", parameters,
      String(action!.payload.invocationId));
    await expect(read()).resolves.toMatchObject({ status: "processed" });
    await expect(post(parameters)).resolves.toMatchObject({ status: "completed" });
    if (mode === "move after write") {
      expect(await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, limit!.id))).toHaveLength(0);
      expect(f.responseWrites).toHaveLength(1);
      await expect(post({ body: "New request", idempotencyKey: "new" })).resolves.toMatchObject({ status: "completed" });
      expect((await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, limit!.id))).map(row => row.remaining)).toEqual([0]);
      return;
    }
    await expect(post({ ...parameters, body: "Not the same request" })).rejects.toMatchObject({ reasonCode: "rate_limited" });
    await expect(post({ body: "Second comment", idempotencyKey: "second" })).rejects.toMatchObject({ reasonCode: "rate_limited" });
    expect(f.responseWrites).toHaveLength(1);
    const counters = await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, limit!.id));
    expect(counters.map(row => row.remaining)).toEqual([0]);
    // A receipt cannot exempt a revised rate rule, or a later block.
    await db.update(toolPolicies).set({ priority: 10 }).where(eq(toolPolicies.id, limit!.id));
    await expect(read()).rejects.toMatchObject({ status: 403 });
    await db.insert(toolPolicies).values({ companyId, name: "Stop writes", policyType: "block", selectors: { connectionId, projectId: b!.id } });
    await expect(read()).rejects.toMatchObject({ status: 403 });
  });

  it("records a new destination slot when retrying an unstaged review, not just reading a result", async () => {
    const f = await reviews.publicationRetryFixture();
    const db = h.db, companyId = f.companyId;
    const [b] = await db.insert(projects).values({ companyId, name: "Destination" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...f.run.contextSnapshot, admittedProjectId: null } })
      .where(eq(heartbeatRuns.id, f.run.id));
    let unavailable = true;
    f.setSupplementalProviderFetch(async (input, init) => {
      if (unavailable && String(input).endsWith("/pulls/418")) throw new Error("No metadata on first preflight");
      return f.provider(input, init);
    });
    vi.stubGlobal("fetch", f.providerFetch);
    onTestFinished(() => { vi.unstubAllGlobals(); });
    const gateway = createToolGatewayService(db), session = await gateway.createSession(f.session);
    const tool = (await githubBotToolsForSession(db, f.session)).find(t => t.upstreamToolName === "submit_review")!;
    await db.insert(toolPolicies).values({ companyId, name: "Allow reviews", policyType: "allow", selectors: { toolName: tool.name } });
    const [limit] = await db.insert(toolPolicies).values({ companyId, name: "One review", policyType: "rate_limit",
      selectors: { toolName: tool.name, projectId: b!.id }, config: { limit: 1, windowSeconds: 3600 } }).returning();
    const idempotencyKey = "unstaged-review";
    const send = () => gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: f.assessment, idempotencyKey });
    await expect(send()).rejects.toThrow("GitHub is temporarily unavailable");
    expect(await f.action()).toBeUndefined();
    unavailable = false;
    await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, f.session.issueId));
    await send();
    const [saved] = await db.select().from(toolInvocations).where(eq(toolInvocations.idempotencyKey, idempotencyKey));
    expect.soft((await f.action())?.status).toBe("processed");
    expect(saved?.policyExplanation?.consumedRateAdmissions).toMatchObject([{ policyId: limit!.id }]);
  });

  it.each([false, true])("rechecks a projectless admission against the destination's block: %s", async blocked => {
    const f = await reviews.toolReplyFixture();
    const db = h.db;
    const [project] = await db.insert(projects).values({ companyId: f.companyId, name: "Destination" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...f.run.contextSnapshot, admittedProjectId: null } })
      .where(eq(heartbeatRuns.id, f.run.id));
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, f.session.issueId));
    if (blocked) await db.insert(toolPolicies).values({ companyId: f.companyId, name: "No publication here", policyType: "block",
      selectors: { projectId: project!.id, connectionId: f.endpoint.connectionId! } });
    // Use the existing local provider fixture. The real publication queue performs its own policy check after staging.
    await githubChatReviewService(db, f.providerFetch).execute(f.session, "comment", {
      body: "Checked the requested change.", idempotencyKey: "project-review",
    });
    const actions = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_publication")));
    expect(actions.map(action => action.status)).toEqual([blocked ? "cancelled" : "processed"]);
    expect(f.responseWrites).toHaveLength(blocked ? 0 : 1);
  });
});

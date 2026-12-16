import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Fork-only: a PR created through the API carries no labels, so the label that
// completes requiredLabels starts the review, and a head has one review.
describeEmbeddedPostgres("chat channels: github review started by a label", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  it("admits one review per head: label, then reopen, is one request and one wake", async () => {
    const f = await rev.reviewBotFixture();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: {
      ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts: true,
        events: [...new Set([...saved.configuration.defaults.events, "opened" as const, "reopened" as const, "synchronize" as const])],
        requiredLabels: ["native-sample"] } } }, "owner-user");
    const headA = "d".repeat(40);
    const headB = "e".repeat(40);
    const pull = { number: 419, title: "Review", body: "", state: "open", draft: true,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: headA },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] as Array<{ name: string }> };
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/419")) return Response.json(pull);
      if (url.includes("/pulls/419/files?"))
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method) return Response.json({ id: 420, html_url: "https://github.com/checks/420" });
      return undefined;
    });
    const webhook = (action: string, delivery: string, label?: string) => f.service.handleWebhook(f.endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: {
        action, ...(label ? { label: { name: label } } : {}), installation: { id: 2468 },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
        sender: { id: 42, login: "octocat" }, pull_request: pull } }));
    const reviews = () => db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
    const deliveries = () => db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const filtered = async () => (await deliveries()).filter(row => row.state === "filtered")
      .map(row => (row.normalizedEvent as { filtering?: { reason?: string } }).filtering?.reason).sort();
    const admitted = async (delivery: string) => (await deliveries())
      .filter(row => (row.normalizedEvent.githubAutomatic as { context?: { deliveryId?: string } } | undefined)
        ?.context?.deliveryId === delivery);
    const actions = async (kind: string) => (await db.select().from(chatActions).where(eq(chatActions.endpointId, f.endpoint.id)))
      .filter(row => row.kind === kind);
    const assess = async (head: string, delivery: string) => {
      const receipt = (await reviews()).find(row => row.headSha === head)!;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id,
          issueId: receipt.issueId, provider: "github", providerMessageId: `pr-event:${delivery}` }) }).returning();
      const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: receipt.issueId, runId: run.id };
      const tools = githubChatReviewService(db, f.providerFetch);
      await tools.execute(session, "begin_review", { reviewedCommit: head });
      await tools.execute(session, "submit_review", { reviewedCommit: head, score: 5, complete: true,
        summary: "Ready", rationale: "Reviewed the file",
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] });
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run.id));
    };

    // The create call carries no labels: the opened notice is filtered.
    expect((await webhook("opened", randomUUID())).status).toBe(200);
    expect(await reviews()).toEqual([]);
    expect(await filtered()).toEqual(["required_label_missing"]);

    // A label that is not required starts nothing.
    pull.labels = [{ name: "docs" }];
    const docs = randomUUID();
    expect((await webhook("labeled", docs, "docs")).status).toBe(200);
    expect(await admitted(docs)).toEqual([]);
    expect(await filtered()).toEqual(["label_not_required", "required_label_missing"]);

    // The required label on an unassessed head is admitted, as opened.
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID();
    expect((await webhook("labeled", labeled, "native-sample")).status).toBe(202);
    expect(await admitted(labeled)).toEqual([expect.objectContaining({ normalizedEvent: expect.objectContaining({
      githubAutomatic: expect.objectContaining({ context: expect.objectContaining({ event: "opened", addedLabel: "native-sample" }) }) }) })]);
    await expect.poll(async () => (await reviews()).length, { timeout: 10_000 }).toBe(1);
    await expect.poll(async () => (await actions("inbound_wakeup")).length, { timeout: 10_000 }).toBe(1);

    // Reopened on the same head before any assessment: no second review, no second wake.
    const reopened = randomUUID();
    expect((await webhook("reopened", reopened)).status).toBe(200);
    expect(await admitted(reopened)).toEqual([]);
    expect(await filtered()).toEqual(["label_not_required", "required_label_missing", "review_already_pending"]);
    expect(await reviews()).toEqual([expect.objectContaining({ headSha: headA })]);
    expect(await actions("inbound_wakeup")).toHaveLength(1);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)).toHaveLength(1);

    // An assessed head: the label again starts no review.
    await assess(headA, labeled);
    const again = randomUUID();
    expect((await webhook("labeled", again, "native-sample")).status).toBe(200);
    expect(await admitted(again)).toEqual([]);
    expect(await filtered()).toEqual(["head_already_assessed", "label_not_required", "required_label_missing", "review_already_pending"]);
    expect(await reviews()).toHaveLength(1);

    // A new head after that is admitted.
    pull.head.sha = headB;
    const synchronized = randomUUID();
    expect((await webhook("synchronize", synchronized)).status).toBe(202);
    expect(await admitted(synchronized)).toHaveLength(1);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)
      .map(row => (row.payload as { event: { headSha: string } }).event.headSha).sort()).toEqual([headA, headB]);
  });
});

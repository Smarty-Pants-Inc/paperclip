import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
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

  it.each(["sequential", "concurrent"])("admits one review per head: %s label and reopen give one request and one wake", async timing => {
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
    const labeled = randomUUID(), reopened = randomUUID();
    const label = () => webhook("labeled", labeled, "native-sample");
    const reopen = () => webhook("reopened", reopened);
    if (timing === "concurrent") {
      // Stop only the check insert, not the webhook ingress rows in the same table.
      // The reopen reaches either its own insert (the race) or the label's head lock.
      const gate = `check_gate_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${gate}() returns trigger language plpgsql as $$ begin
        perform pg_advisory_xact_lock(hashtextextended('${gate}', 0)); return NEW; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${gate} before insert on chat_actions for each row
          when (NEW.kind = 'github_review_check' and NEW.endpoint_id = '${f.endpoint.id}') execute function ${gate}()`));
        const pair = await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${gate}, 0))`);
          const waiting = async () => (await tx.execute(sql`
            with writers as (select pid from pg_locks where locktype = 'advisory' and not granted
              and pg_backend_pid() = any(pg_blocking_pids(pid)))
            select distinct pid from pg_locks where not granted and
              (pid in (select pid from writers) or pg_blocking_pids(pid) && array(select pid from writers))`)).length;
          const first = label();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(1);
          const second = reopen();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(2);
          return { first, second };
        });
        const responses = await Promise.all([pair.first, pair.second]);
        expect(responses.map(response => response.status)).toEqual([202, 200]);
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${gate} on chat_actions`));
        await db.execute(sql.raw(`drop function ${gate}()`));
      }
    } else {
      expect((await label()).status).toBe(202);
    }
    expect(await admitted(labeled)).toEqual([expect.objectContaining({ normalizedEvent: expect.objectContaining({
      githubAutomatic: expect.objectContaining({ context: expect.objectContaining({ event: "opened", addedLabel: "native-sample" }) }) }) })]);
    await expect.poll(async () => (await reviews()).length, { timeout: 10_000 }).toBe(1);
    await expect.poll(async () => (await actions("inbound_wakeup")).length, { timeout: 10_000 }).toBe(1);

    // Reopened on the same head before any assessment: no second review, no second wake.
    if (timing === "sequential") expect((await reopen()).status).toBe(200);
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
    await expect.poll(async () => (await reviews()).map(review => review.headSha).sort(), { timeout: 10_000 })
      .toEqual([headA, headB]);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)
      .map(row => (row.payload as { event: { headSha: string } }).event.headSha).sort()).toEqual([headA, headB]);
  });
});

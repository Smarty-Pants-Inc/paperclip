import { createHash, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, asc, eq, inArray } from "drizzle-orm";
import { beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  changeAttempts,
  changeHandIns,
  changeRecords,
  changeWatchEpochs,
  chatDeliveries,
  heartbeatRuns,
  issueComments,
  issues,
  issueWorkProducts,
} from "@paperclipai/db";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { registerChangeAttemptsWork } from "../../services/change-attempts/worker.js";
import { modelPolicyDigest } from "../../services/model-policy.js";
import { issueRoutes } from "../../routes/issues.js";
import { issueService } from "../../services/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "../chat-channels/providers.js";
import { createChatChannelHarness } from "../chat-channels/harness.js";
import { createGitHubHarness } from "../chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../chat-channels/github-review-harness.js";

/**
 * The retry rule's WATCH pilot, through the real server: hand-ins through the real work-product route, verdicts
 * through PCR's real publication path (the fork's GitHub harness stands only at the network edge), the record
 * written by the real change-attempts worker on embedded Postgres. No test calls the choice or any helper of the
 * change-attempts module. Each scenario names the page line or design section it proves:
 * r4 = #25593 page r4; amend = org's amendment of 07:08Z; C3 = the final challenge's required fixes.
 */
describeEmbeddedPostgres("retry rule watch: the record of a change's attempts", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  const sha = (c: string) => c.repeat(40);
  const OPUS = { kind: "anthropic", model: "paperclip/claude-opus-5-5", piThinkingLevel: "high" };
  const LINK = "https://github.com/example/decisions/issues/1#issuecomment-1";

  function canonical(value: unknown): string {
    if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
    if (value && typeof value === "object") {
      const record = value as Record<string, unknown>;
      return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${canonical(record[key])}`).join(",")}}`;
    }
    return JSON.stringify(value);
  }

  /** Today's ladder as the page states it: no other provider is usable for any work (r4 "So today the rule would only hold"). */
  function todaysLadder(openai: "provisional" | "usable" = "provisional") {
    const anthropic = (rung: number, model: string, thinking: string) => ({ rung, provider_family: "anthropic", model, thinking,
      later_attempts_only: false, requires_concrete_finding: false, placement: LINK,
      eligible: { fleets: ["v2"], work: ["any"], private_code: true, permission: LINK, admission: LINK, route_evidence: LINK,
        reviewer_approved: LINK } });
    const astra = (rung: number, thinking: string) => openai === "usable"
      ? { rung, provider_family: "openai", model: "paperclip/gpt-6.3-astra", thinking, later_attempts_only: true,
          requires_concrete_finding: true, placement: LINK, eligible: { fleets: ["v2"], work: ["any"], private_code: true,
            permission: LINK, admission: LINK, route_evidence: LINK, reviewer_approved: LINK } }
      : { rung, provider_family: "openai", model: "paperclip/gpt-6.3-astra", thinking, later_attempts_only: true,
          requires_concrete_finding: true, placement: null, eligible: { fleets: ["v2"], work: ["any"], private_code: null,
            permission: LINK, admission: null, route_evidence: null, reviewer_approved: null } };
    return { format: "retry-ladder/2", top_rung: 3, max_workers: 4, top_failures_to_stop: 2, max_level: "xhigh", entries: [
      anthropic(1, "paperclip/claude-sonnet-5-5", "high"),
      anthropic(2, "paperclip/claude-opus-5-5", "high"),
      astra(2, "high"),
      { rung: 2, provider_family: "google", model: "paperclip/gemini-4-carbon", thinking: "high", later_attempts_only: true,
        requires_concrete_finding: false, placement: null, eligible: { fleets: [], work: ["any"], private_code: null,
          permission: null, admission: null, route_evidence: null, reviewer_approved: null } },
      anthropic(3, "paperclip/claude-opus-5-5", "xhigh"),
      astra(3, "xhigh"),
    ] };
  }

  /** A pinned model-policy copy on disk, digest-verified as the server reads it. */
  function writePolicy(ladder: Record<string, unknown> | null) {
    const dir = mkdtempSync(path.join(os.tmpdir(), "retry-watch-policy-"));
    onTestFinished(() => rmSync(dir, { recursive: true, force: true }));
    const table: Record<string, unknown> = { version: 1, exceptions: [], floors: { "paperclip/claude-*": "high" }, rows: [{
      class: "code-writer", v1_roles: ["code-writer"], v2_roles: ["engineer"], v2_agents: [],
      v2_points: ["hire", "task_create", "task_reassign"], reviewer_provider_differs_from_writer: true,
      workload: { id: "implementation", text: "Implementation work" },
      allowed: [{ model: "paperclip/claude-sonnet-5-5", thinking: "high", provider_family: "anthropic" },
        { model: "paperclip/claude-opus-5-5", thinking: "high", provider_family: "anthropic" }],
      ...(ladder ? { retry_ladder: ladder } : {}),
    }] };
    table.sha256 = modelPolicyDigest(table as never);
    const file = path.join(dir, "model-policy.json");
    writeFileSync(file, JSON.stringify(table));
    return { file, sha256: table.sha256 as string, ladderDigest: ladder ? createHash("sha256").update(canonical(ladder)).digest("hex") : null };
  }

  async function pilot(options: { ladder?: Record<string, unknown> | null; startWorker?: boolean } = {}) {
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: f.conversation.externalThreadId! }).thread;
    let head = sha("0");
    const providerRequests: string[] = [];
    let nextCheck = 7000;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      providerRequests.push(`${init?.method ?? "GET"} ${url}`);
      if (url.endsWith("/pulls/418")) {
        return Response.json({ number: 418, title: "Fix the math", body: null, state: "open", draft: false, head: { sha: head },
          base: { sha: sha("a"), ref: "master" }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
      }
      if (url.includes("/pulls/418/files?")) {
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      }
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method) {
        const id = ++nextCheck;
        return Response.json({ id, html_url: `https://github.com/paperclipai/paperclip/runs/${id}` });
      }
      return undefined;
    });
    // The global fetch is the network edge for the route's own commit lookup; nothing else may use it.
    const globalRequests: string[] = [];
    vi.stubGlobal("fetch", async (input: unknown) => {
      globalRequests.push(String(input));
      return new Response("{}", { status: 404 });
    });
    onTestFinished(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); });

    const policy = writePolicy(options.ladder === undefined ? todaysLadder() : options.ladder);
    const pin = { endpointId: f.endpoint.id, appId: f.endpoint.botExternalId, repositoryId: "97531",
      repository: "paperclipai/paperclip", base: "master", ratingThreshold: 5, privateCode: true };
    const configure = (mode: string, reviews: unknown[] = [pin]) => {
      vi.stubEnv("PAPERCLIP_RETRY_RULE_MODE", mode);
      vi.stubEnv("PAPERCLIP_RETRY_RULE_REVIEWS", JSON.stringify(reviews));
      vi.stubEnv("PAPERCLIP_RETRY_RULE_ROW", "code-writer");
      vi.stubEnv("PAPERCLIP_RETRY_RULE_FLEET", "v2");
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_FILE", policy.file);
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_SHA256", policy.sha256);
    };
    configure("watch");

    const errors: unknown[] = [];
    let coordinator: ReturnType<typeof createDeliveryWorkCoordinator> | null = null;
    const startWorker = async () => {
      coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      await registerChangeAttemptsWork(db, coordinator, () => true).ready;
      await expect.poll(() => coordinator!.nextWakeAt(), { timeout: 10_000 }).toBeNull();
    };
    const stopWorker = async () => { await coordinator?.stop(); coordinator = null; };
    onTestFinished(stopWorker);
    if (options.startWorker !== false) await startWorker();
    const epochs = () => db.select().from(changeWatchEpochs).where(eq(changeWatchEpochs.companyId, f.companyId))
      .orderBy(asc(changeWatchEpochs.startedAt));

    // A real writer seat: an engineer on the code-writer row, its task and the task's pull request.
    async function writer(name: string, input: { taskId?: string; parentId?: string | null; pair?: Record<string, unknown> } = {}) {
      const agentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId: f.companyId, name, role: "engineer", adapterType: "process",
        status: "active" });
      let taskId = input.taskId;
      if (!taskId) {
        const [task] = await db.insert(issues).values({ companyId: f.companyId, title: `Fix the math (${name})`,
          status: "in_progress", assigneeAgentId: agentId, parentId: input.parentId ?? null }).returning();
        taskId = task.id;
      } else {
        await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, taskId));
      }
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId, status: "running",
        runtimeMode: "native", issueId: taskId, nativeIssueId: taskId, contextSnapshot: { issueId: taskId },
        runnerProfileJson: { nativeExecutionInput: { provider: input.pair ?? OPUS } } }).returning();
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "agent", companyId: f.companyId, agentId, runId: run.id, source: "agent_jwt",
          onBehalfOfUserId: null, onBehalfOfMemberships: [] } as Express.Request["actor"];
        next();
      });
      app.use("/api", issueRoutes(db, {} as never));
      app.use(errorHandler);
      const handIn = (head: string, extra: Record<string, unknown> = {}, taskOverride?: string) =>
        request(app).post(`/api/issues/${taskOverride ?? taskId}/work-products`).send({
          type: "commit", provider: "github", title: `Hand in ${head.slice(0, 7)} for review`,
          url: `https://github.com/paperclipai/paperclip/commit/${head}`, metadata: { repo: "paperclipai/paperclip", sha: head },
          handIn: { pullRequestUrl: "https://github.com/paperclipai/paperclip/pull/418", branch: "fix/math", ...extra },
        });
      return { agentId, taskId: taskId!, runId: run.id, app, handIn };
    }
    async function openPullRequest(taskId: string) {
      await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: taskId, type: "pull_request", provider: "github",
        title: "Fix the math", url: "https://github.com/paperclipai/paperclip/pull/418", status: "active" });
    }

    // PCR's own review runs: each automatic review of a head is a run of PCR's agent on its conversation task.
    let session = f.session, messageId = 41801, firstReview = true;
    async function reviewRun(reviewedHead: string, automatic: boolean) {
      if (!firstReview) {
        await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, session.runId));
        messageId += 1;
        await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread, trigger: "mention",
          message: makeMessage({ id: String(messageId), text: "Review again", userId: "42", userName: "octocat", mentioned: true }) });
        const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running",
          runtimeMode: "native", contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id, issueId: f.conversation.issueId!,
            provider: "github", providerMessageId: String(messageId) }) }).returning();
        session = { ...f.session, runId: run.id };
      }
      firstReview = false;
      const [delivery] = await db.select().from(chatDeliveries).where(and(eq(chatDeliveries.endpointId, f.endpoint.id),
        eq(chatDeliveries.providerEventId, `${thread.id}:${messageId}`)));
      if (automatic) {
        const context = githubAutomaticReviewEvent({ action: "synchronize", repository: { id: 97531, full_name: "paperclipai/paperclip" },
          sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Fix the math", body: "", draft: false,
            base: { sha: sha("a"), ref: "master" }, head: { sha: reviewedHead }, user: { id: 42, login: "octocat" }, labels: [] } },
        randomUUID())!;
        await db.update(chatDeliveries).set({ normalizedEvent: { ...delivery.normalizedEvent, githubAutomatic: { context } } })
          .where(eq(chatDeliveries.id, delivery.id));
      }
      return session;
    }
    /** PCR reviews the PR's current head and publishes its assessment; below the threshold of 5 it is `failure`. */
    async function review(reviewedHead: string, score: number, options: { automatic?: boolean } = {}) {
      head = reviewedHead;
      const reviewSession = await reviewRun(reviewedHead, options.automatic !== false);
      const service = githubChatReviewService(db, f.providerFetch);
      await service.execute(reviewSession, "begin_review", { reviewedCommit: reviewedHead });
      const result = await service.execute(reviewSession, "submit_review", {
        reviewedCommit: reviewedHead, score, complete: true, summary: `Scored ${score}`, rationale: "Read the change",
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] },
        findings: score < 5 ? [{ key: `k-${reviewedHead.slice(0, 4)}-${messageId}`, path: "src/math.ts", line: 1, side: "RIGHT",
          severity: "error", category: "correctness", body: "This returns the wrong sum." }] : [],
      }, `review-${messageId}`) as { status: string; conclusion: string };
      expect(result).toMatchObject({ status: "processed" });
      return result;
    }

    const changes = () => db.select().from(changeRecords).where(eq(changeRecords.companyId, f.companyId));
    const handIns = () => db.select().from(changeHandIns).where(eq(changeHandIns.companyId, f.companyId))
      .orderBy(asc(changeHandIns.createdAt));
    const attempts = () => db.select().from(changeAttempts).where(eq(changeAttempts.companyId, f.companyId))
      .orderBy(asc(changeAttempts.attemptNo));
    const settled = async () => {
      if (coordinator) await expect.poll(() => coordinator!.nextWakeAt(), { timeout: 10_000 }).toBeNull();
      await new Promise(resolve => setTimeout(resolve, 50));
      if (coordinator) await expect.poll(() => coordinator!.nextWakeAt(), { timeout: 10_000 }).toBeNull();
    };
    return { f, policy, pin, configure, startWorker, stopWorker, epochs, writer, openPullRequest, review, changes, handIns,
      attempts, settled, errors, providerRequests, globalRequests, setHead: (value: string) => { head = value; } };
  }

  describe("capture of a hand-in", () => {
    it("records only an assignee's authenticated run, never a board actor, an unassigned agent or an edit (r4 'The record': the writer is the agent that made the change, never the pusher, the lead, the bot or the reviewer; design §4.3)", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).filter(epoch => !epoch.endedAt).length, { timeout: 10_000 }).toBe(1);
      const a = await p.writer("Engineer A");
      await p.openPullRequest(a.taskId);

      const bound = await a.handIn(sha("1"));
      expect(bound.status, JSON.stringify(bound.body)).toBe(201);
      expect(bound.body.handIn).toEqual({ state: "recorded", id: expect.any(String), generation: 1 });
      expect(bound.body.createdByRunId).toBe(a.runId);

      // The same claim again is idempotent; nothing new is inserted.
      const again = await a.handIn(sha("1"));
      expect(again.body.handIn).toEqual({ state: "duplicate", id: bound.body.handIn.id, generation: 1 });

      // A board actor cannot hand in, even naming the writer's run.
      const board = express();
      board.use(express.json());
      board.use((req, _res, next) => { req.actor = { type: "board", userId: "owner-user", source: "local_implicit",
        isInstanceAdmin: true } as Express.Request["actor"]; next(); });
      board.use("/api", issueRoutes(db, {} as never));
      board.use(errorHandler);
      const byBoard = await request(board).post(`/api/issues/${a.taskId}/work-products`).send({
        type: "commit", provider: "github", title: "Hand in", url: `https://github.com/paperclipai/paperclip/commit/${sha("2")}`,
        metadata: { repo: "paperclipai/paperclip", sha: sha("2") }, createdByRunId: a.runId,
        handIn: { pullRequestUrl: "https://github.com/paperclipai/paperclip/pull/418", branch: "fix/math" } });
      expect(byBoard.status).toBe(422);
      expect(byBoard.body.code).toBe("hand_in_requires_agent_run");

      // URL and metadata must name one repository and one SHA.
      const mismatch = await request(a.app).post(`/api/issues/${a.taskId}/work-products`).send({
        type: "commit", provider: "github", title: "Hand in", url: `https://github.com/paperclipai/paperclip/commit/${sha("2")}`,
        metadata: { repo: "paperclipai/paperclip", sha: sha("3") },
        handIn: { pullRequestUrl: "https://github.com/paperclipai/paperclip/pull/418", branch: "fix/math" } });
      expect(mismatch.status).toBe(422);
      expect(mismatch.body.code).toBe("hand_in_invalid");

      // Another agent's run on the writer's task: the route's own ownership guard refuses it before any capture.
      const intruder = await p.writer("Engineer B");
      await p.openPullRequest(intruder.taskId);
      const foreign = await intruder.handIn(sha("4"), {}, a.taskId);
      expect(foreign.status).toBe(409);

      // PATCH never captures: the field is create-only and stripped from edits.
      const patched = await request(a.app).patch(`/api/work-products/${bound.body.id}`).send({
        url: `https://github.com/paperclipai/paperclip/commit/${sha("5")}`, metadata: { repo: "paperclipai/paperclip", sha: sha("5") },
        handIn: { pullRequestUrl: "https://github.com/paperclipai/paperclip/pull/418", branch: "fix/math" } });
      expect(patched.status, JSON.stringify(patched.body)).toBe(200);
      expect(patched.body.handIn).toBeUndefined();

      const rows = await p.handIns();
      expect(rows.map(row => [row.disposition, row.headSha, row.generation])).toEqual([
        ["bound", sha("1"), 1],
      ]);
      expect(rows[0]).toMatchObject({ agentId: a.agentId, runId: a.runId, writerIssueRef: a.taskId, changeIssueRef: a.taskId,
        policyRow: "code-writer", policySha256: p.policy.sha256, authorship: "registration_only",
        requestedPair: { provider: "anthropic", model: "paperclip/claude-opus-5-5", thinking: "high" } });
      expect(p.errors).toEqual([]);
    });
  });

  describe("the would-line on a failed required review", () => {
    it.each(["provisional", "usable"] as const)(
      "closes the attempt once at its failing head and writes the choice (r4 rule 1 'It counts once, however many findings, jobs or notices report it'; rule 3; amend L2-4: %s OpenAI cell)",
      async openai => {
        const p = await pilot({ ladder: todaysLadder(openai) });
        await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
        const a = await p.writer("Engineer A");
        await p.openPullRequest(a.taskId);
        expect((await a.handIn(sha("1"))).body.handIn).toMatchObject({ state: "recorded", generation: 1 });
        // The hand-in's own hint folds first; the close below can then come only from PCR's processed commit.
        await expect.poll(async () => (await p.attempts()).map(row => [row.attemptNo, row.state]), { timeout: 10_000 })
          .toEqual([[1, "open"]]);
        await p.settled();
        const before = await Promise.all([
          db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, p.f.companyId)),
          db.select().from(issueComments).where(eq(issueComments.companyId, p.f.companyId)),
          db.select().from(activityLog).where(eq(activityLog.companyId, p.f.companyId)),
          db.select().from(issues).where(eq(issues.companyId, p.f.companyId)),
        ]);

        expect((await p.review(sha("1"), 2)).conclusion).toBe("failure");
        await expect.poll(async () => (await p.attempts())[0]?.state, { timeout: 10_000 }).toBe("closed");
        const requests = p.providerRequests.length;
        // A second required failure on the same head (another automatic review) is the same failed attempt.
        expect((await p.review(sha("1"), 1)).conclusion).toBe("failure");
        await p.settled();

        const [attempt, ...rest] = await p.attempts();
        expect(rest).toEqual([]);
        const expected = openai === "provisional"
          ? `would hold: no other provider usable at or above rung 2 (failed: anthropic paperclip/claude-opus-5-5 high at 1111111, attempt 1 of 4; skipped: openai paperclip/gpt-6.3-astra high r2: not_admitted, no_route_evidence, provisional_cell, no_approved_reviewer, private_code; google paperclip/gemini-4-carbon high r2: not_on_fleet, no_permission, not_admitted, no_route_evidence, provisional_cell, no_approved_reviewer, private_code; openai paperclip/gpt-6.3-astra xhigh r3: not_admitted, no_route_evidence, provisional_cell, no_approved_reviewer, private_code; ladder ${p.policy.ladderDigest!.slice(0, 12)}, policy ${p.policy.sha256.slice(0, 12)})`
          : `would start: openai paperclip/gpt-6.3-astra xhigh r3 (step_up; failed: anthropic paperclip/claude-opus-5-5 high at 1111111, attempt 1 of 4; ladder ${p.policy.ladderDigest!.slice(0, 12)}, policy ${p.policy.sha256.slice(0, 12)})`;
        expect(attempt).toMatchObject({ attemptNo: 1, state: "closed", outcome: "failed", writerAgentId: a.agentId,
          failedHead: sha("1"), rungAtClose: 2, failedPair: { provider: "anthropic", model: "paperclip/claude-opus-5-5", thinking: "high" } });
        expect(attempt.choice).toMatchObject({ decision: openai === "provisional" ? "hold" : "next", line: expected });
        expect(attempt.choiceInputs).toMatchObject({ job: { fleet: "v2", privateCode: true, workClass: "unknown",
          concreteFindings: 1, usedFamilies: ["anthropic"] }, history: [{ n: 1, outcome: "failed", rungAtClose: 2 }] });
        // The first processed failure closed it; the second is a duplicate and closed nothing else.
        const [first] = await db.select().from(changeAttempts).where(eq(changeAttempts.id, attempt.id));
        expect(first.failedActionId).not.toBeNull();

        // It starts nobody (r4 Order): no wake, comment, activity or task change from the record's worker.
        const after = await Promise.all([
          db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, p.f.companyId)),
          db.select().from(issueComments).where(eq(issueComments.companyId, p.f.companyId)),
          db.select().from(activityLog).where(and(eq(activityLog.companyId, p.f.companyId),
            inArray(activityLog.action, ["issue.updated", "issue.assigned", "issue.reassigned"]))),
          db.select().from(issues).where(eq(issues.companyId, p.f.companyId)),
        ]);
        expect(after[0].filter(row => !before[0].some(old => old.id === row.id)).every(row => row.agentId === p.f.assignedAgentId)).toBe(true);
        expect(after[0].some(row => row.agentId === a.agentId)).toBe(false);
        expect(after[3].map(row => [row.id, row.assigneeAgentId, row.status]))
          .toEqual(before[3].map(row => [row.id, row.assigneeAgentId, row.status]));
        expect(after[2]).toEqual([]);
        // The fold itself makes no GitHub request: a restart replays from PCR's rows only.
        await p.stopWorker();
        const replayed = p.providerRequests.length;
        await p.startWorker();
        await p.settled();
        expect(p.providerRequests.length).toBe(replayed);
        expect(replayed).toBeGreaterThanOrEqual(requests);
        expect(p.globalRequests.filter(url => !url.includes("/commits/"))).toEqual([]);
        expect(await p.attempts()).toEqual([attempt]);
        expect(p.errors).toEqual([]);
      }, 60_000);

    it("does not count a manual review, a passing review or a failure outside the pin (r4 rule 1 'a required review'; design §4.4)", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
      const a = await p.writer("Engineer A");
      await p.openPullRequest(a.taskId);
      await a.handIn(sha("1"));
      expect((await p.review(sha("1"), 2, { automatic: false })).conclusion).toBe("failure");
      expect((await p.review(sha("1"), 5)).conclusion).toBe("success");
      await p.settled();
      expect((await p.attempts()).map(row => [row.attemptNo, row.state])).toEqual([[1, "open"]]);
      expect(p.errors).toEqual([]);
    }, 60_000);
  });

  describe("a repair is named, never inferred (C3 fix 1)", () => {
    it("opens the next attempt only on a link to a processed failure of the latest attempt; a delayed or unlinked hand-in is not a repair", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
      const a = await p.writer("Engineer A");
      await p.openPullRequest(a.taskId);
      await a.handIn(sha("1"));
      // A link to a head with no processed failure is refused, never guessed.
      expect((await a.handIn(sha("2"), { repairsHeadSha: sha("1") })).body.handIn)
        .toMatchObject({ state: "quarantined", reason: "repair_link_invalid" });
      expect((await p.review(sha("1"), 2)).conclusion).toBe("failure");
      await expect.poll(async () => (await p.attempts())[0]?.state, { timeout: 10_000 }).toBe("closed");
      // Pushed before the failure but registered after it, with no link: the head was not a repair of it.
      expect((await a.handIn(sha("3"))).body.handIn).toMatchObject({ state: "recorded", generation: 2 });
      await p.settled();
      expect((await p.attempts()).length).toBe(1);
      // The writer names the failed head it repairs: attempt 2 opens.
      expect((await a.handIn(sha("4"), { repairsHeadSha: sha("1") })).body.handIn).toMatchObject({ state: "recorded", generation: 3 });
      await expect.poll(async () => (await p.attempts()).map(row => [row.attemptNo, row.state, row.firstGeneration]), { timeout: 10_000 })
        .toEqual([[1, "closed", 1], [2, "open", 3]]);
      const repair = (await p.handIns()).find(row => row.headSha === sha("4"))!;
      expect(repair.repairsActionId).toBe((await p.attempts())[0].failedActionId);
      // The repair's own failure closes attempt 2 once, counting both workers (r4 rule 4 "after four workers").
      p.setHead(sha("4"));
      expect((await p.review(sha("4"), 3)).conclusion).toBe("failure");
      await expect.poll(async () => (await p.attempts())[1]?.state, { timeout: 10_000 }).toBe("closed");
      const second = (await p.attempts())[1];
      expect(second.choice).toMatchObject({ decision: "hold", reasonCode: "no_other_provider_usable" });
      expect(second.choiceInputs).toMatchObject({ history: [{ n: 1, outcome: "failed" }, { n: 2, outcome: "failed" }] });
      expect(p.errors).toEqual([]);
    }, 90_000);
  });

  describe("one writer, owner and head per change (C3 fix 2)", () => {
    it("quarantines an unverified delegation and a competing writer task, and keeps a head's claim across task deletion", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
      const lead = await p.writer("Lead");
      await p.openPullRequest(lead.taskId);
      // parent_id alone is not a delegation receipt (no delivered create_delegated_issue effect).
      const child = await p.writer("Engineer C", { parentId: lead.taskId });
      expect((await child.handIn(sha("6"))).body.handIn).toMatchObject({ state: "quarantined", reason: "delegation_unverified" });

      // Direct owner A binds the change, its writer task and head H1; H1 fails.
      expect((await lead.handIn(sha("1"))).body.handIn).toMatchObject({ state: "recorded", generation: 1 });
      expect((await p.review(sha("1"), 2)).conclusion).toBe("failure");
      await expect.poll(async () => (await p.attempts())[0]?.state, { timeout: 10_000 }).toBe("closed");

      // Another task holding the same PR cannot join the change: quarantined, and the change is flagged contested.
      const other = await p.writer("Engineer D");
      await p.openPullRequest(other.taskId);
      expect((await other.handIn(sha("7"))).body.handIn).toMatchObject({ state: "quarantined" });
      // Deleting the writer's task keeps the change, its claim on H1 and the closed attempt (no re-binding).
      const [change] = await p.changes();
      // The task service's own delete: these tables never turn it into a 409 (design §4.2, issues.ts delete).
      for (const gone of [child, lead]) {
        await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, gone.runId));
        await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, gone.taskId));
        await expect(issueService(db).remove(gone.taskId)).resolves.toMatchObject({ id: gone.taskId });
      }
      expect((await p.handIns()).find(row => row.disposition === "delegation_unverified"))
        .toMatchObject({ writerIssueId: null, writerIssueRef: child.taskId });
      const [kept] = await p.changes();
      expect(kept).toMatchObject({ id: change.id, changeIssueId: null, changeIssueRef: lead.taskId });
      // The other task re-hands H1 on the same PR: it is not a new change and the failure is not charged again.
      expect((await other.handIn(sha("1"))).body.handIn).toMatchObject({ state: "quarantined", reason: "owner_deleted" });
      await p.stopWorker();
      await p.startWorker();
      await p.settled();
      const closes = (await p.attempts()).filter(row => row.state === "closed");
      expect(closes).toHaveLength(1);
      expect((await p.handIns()).filter(row => row.disposition === "bound").map(row => row.headSha)).toEqual([sha("1")]);
      expect(p.errors).toEqual([]);
    }, 90_000);
  });

  describe("epochs fence the record by configuration (C3 fix 3)", () => {
    it("rejects observation under another digest, freezes an ended epoch, and records nothing for a pre-epoch task", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
      const early = await p.writer("Engineer E");
      await p.stopWorker();
      // A task created before the epoch: restart with a new pin so a fresh epoch starts after the task.
      p.configure("watch", [{ ...p.pin, base: "master" }, { ...p.pin, repositoryId: "1", repository: "paperclipai/other" }]);
      const a = await p.writer("Engineer A");
      await p.openPullRequest(a.taskId);
      await p.openPullRequest(early.taskId);
      // This instance's digest is not the open epoch's: the product is written, the observation is not.
      const fenced = await a.handIn(sha("1"));
      expect(fenced.status).toBe(201);
      expect(fenced.body.handIn).toEqual({ state: "not_recorded", reason: "epoch_digest_mismatch" });
      expect(await db.select().from(issueWorkProducts).where(eq(issueWorkProducts.id, fenced.body.id))).toHaveLength(1);
      await p.startWorker();
      await expect.poll(async () => (await p.epochs()).map(epoch => [Boolean(epoch.endedAt), epoch.endReason]), { timeout: 10_000 })
        .toEqual([[true, "config_changed"], [false, null]]);
      expect((await early.handIn(sha("2"))).body.handIn).toMatchObject({ state: "quarantined", reason: "pre_epoch_task" });
      const b = await p.writer("Engineer B");
      await p.openPullRequest(b.taskId);
      expect((await b.handIn(sha("3"))).body.handIn).toMatchObject({ state: "recorded" });
      await expect.poll(async () => (await p.attempts()).map(row => row.state), { timeout: 10_000 }).toEqual(["open"]);
      // `act` is rejected as off: the epoch ends, its rows stay, and nothing more is recorded.
      await p.stopWorker();
      p.configure("act");
      await p.startWorker();
      await expect.poll(async () => (await p.epochs()).every(epoch => epoch.endedAt), { timeout: 10_000 }).toBe(true);
      expect((await p.epochs()).at(-1)?.endReason).toBe("mode_off");
      expect((await b.handIn(sha("4"))).body.handIn).toEqual({ state: "not_recorded", reason: "watch_off" });
      // A failure on the frozen epoch's head closes nothing.
      expect((await p.review(sha("3"), 2)).conclusion).toBe("failure");
      await p.settled();
      expect((await p.attempts()).map(row => row.state)).toEqual(["open"]);
      expect((await p.handIns()).map(row => row.disposition)).toEqual(["pre_epoch_task", "bound"]);
      expect(p.errors).toEqual([]);
    }, 90_000);
  });

  describe("durable replay (design §4.8; sleep rule: restart reconstruction)", () => {
    it("replays a failure processed while no worker ran, and a failure processed before its hand-in, exactly once", async () => {
      const p = await pilot();
      await expect.poll(async () => (await p.epochs()).length, { timeout: 10_000 }).toBe(1);
      const a = await p.writer("Engineer A");
      await p.openPullRequest(a.taskId);
      // The verdict is processed before the head is handed in: the hand-in's own hint closes the attempt live.
      expect((await p.review(sha("1"), 2)).conclusion).toBe("failure");
      await p.settled();
      expect(await p.attempts()).toEqual([]);
      await a.handIn(sha("1"));
      await expect.poll(async () => (await p.attempts())[0]?.state, { timeout: 10_000 }).toBe("closed");
      // No worker runs while the repair's failure is processed: its hint is lost, and startup replays it.
      expect((await a.handIn(sha("2"), { repairsHeadSha: sha("1") })).body.handIn).toMatchObject({ state: "recorded" });
      await expect.poll(async () => (await p.attempts()).length, { timeout: 10_000 }).toBe(2);
      await p.stopWorker();
      expect((await p.review(sha("2"), 2)).conclusion).toBe("failure");
      expect((await p.attempts())[1].state).toBe("open");
      await p.startWorker();
      await expect.poll(async () => (await p.attempts())[1]?.state, { timeout: 10_000 }).toBe("closed");
      const closed = await p.attempts();
      await p.stopWorker();
      await p.startWorker();
      await p.settled();
      expect(await p.attempts()).toEqual(closed);
      expect(p.errors).toEqual([]);
    }, 90_000);
  });
});

import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, heartbeatRunEvents, issueRecoveryActions, nativeRunFinalizations, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { boardAuthService } from "../services/board-auth.js";
import { deliverReconciledExecutions, markExecutionReconciliation } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";

// Each case writes only its own company, board accounts and work. Real signed board requests,
// admission, postgres and process adapter. The fixture owns the database through the final drain.
describe("a person writes on a task", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("person-start-");
    db = createDb(pg.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    vi.unstubAllEnvs();
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  // Admission is closed only while arranging the predecessor. The board, the
  // recovery pass, both slot checks and the receiving process are real.
  it.each(["before turn", "attach failed", "provider started", "unknown", "turn event"])(
    "a restored execution inherits the person's place only before a turn: %s", async proof => {
      const t = await setup();
      await t.fill();
      const { id } = await t.issue("in_progress");
      const { companyId, agentId, responsibleUserId } = t.work;
      const heartbeat = heartbeatService(db);
      closeProcessRunAdmission();
      try {
        await t.comment(id);
        await expect.poll(async () => (await t.runs(id)).length).toBe(1);
        await heartbeat.drainActiveRunExecutions();
        const [source] = await t.runs(id);
        expect(source?.status).toBe("queued");
        const runId = source!.id;
        await db.update(heartbeatRuns).set({ status: "failed", startedAt: new Date(), finishedAt: new Date(), errorCode: "setup_failed",
          resultJson: proof === "unknown" ? {} : { executionRecovery: { kind: "bootstrap", providerWorkStarted: proof === "provider started" } } })
          .where(eq(heartbeatRuns.id, runId));
        if (proof === "attach failed") {
          await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: id, errorCode: "runner_ingress_startup_failed",
            resultJson: {} }).where(eq(heartbeatRuns.id, runId));
          await db.insert(nativeRunFinalizations).values({ companyId, issueId: id, runId, phase: "terminal_failure",
            failureCode: "runner_ingress_startup_failed", failureDetail: { beforeFirstTurn: true, providerEventsExist: false } });
        }
        if (proof === "turn event") await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started" });
        const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: id, kind: "active_run_watchdog",
          status: "resolved", outcome: "restored", resolvedAt: new Date(), ownerType: "board", returnOwnerAgentId: agentId,
          cause: "legacy_execution_requires_reconciliation", fingerprint: "legacy-execution:" + runId, nextAction: "Continue", evidence: { runId } }).returning();
        await markExecutionReconciliation(db, hold!, { runId, providerStopped: true, actionOutcome: "not_performed",
          outcomeEvidence: "The server can continue the interrupted task." }, responsibleUserId);
      } finally {
        resetProcessRunAdmissionForTests();
      }
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.resumeQueuedRunsAfterDrain();
      await heartbeat.drainActiveRunExecutions();
      const replacements = (await t.runs(id)).filter(r => r.retryOfRunId);
      expect(replacements.map(r => r.contextSnapshot?.wakeReason)).toEqual(["issue_recovery_action_restored"]);
      expect(replacements[0]!.startedAt !== null).toBe(proof === "before turn" || proof === "attach failed");
    }, 30_000);

  it("lets a person restart a blocked task after a Claude Code version failure", async () => {
    const t = await setup();
    const { id } = await t.issue("blocked");
    await db.update(agents).set({ adapterType: "claude_local", adapterConfig: { model: "claude-fable-5-2", engine: "acp" } })
      .where(eq(agents.id, t.work.agentId));
    await db.insert(heartbeatRuns).values({ ...t.work, issueId: id, status: "failed", startedAt: new Date(), finishedAt: new Date(),
      errorCode: "claude_cli_version_incompatible", resultJson: { claudeCodeEngine: "acp" }, contextSnapshot: { issueId: id } });
    // Stop at queued so the test never sends the request to an outside model.
    closeProcessRunAdmission();
    try {
      await t.comment(id);
      await expect.poll(async () => (await t.runs(id)).map(run => run.status)).toContain("queued");
    } finally {
      // A later test can resume the whole server. Keep this queued fixture offline.
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.work.agentId));
      resetProcessRunAdmissionForTests();
    }
  });

  async function setup(count = 1, heartbeat = {}, adapterConfig: Record<string, unknown> = { command: "true" }) {
    const users = Array.from({ length: count }, () => randomUUID()), owner = users[0]!;
    await db.insert(authUsers).values(users.map(id => ({ id, name: id, email: id + "@example.test",
      createdAt: new Date(), updatedAt: new Date() })));
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Writing", issuePrefix: "W" + owner.slice(0, 6), defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values(users.map(principalId => ({ companyId, principalId, principalType: "user" as const,
      membershipRole: "operator" as const, status: "active" as const })));
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, ...heartbeat } } });
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const keys = await Promise.all(users.map(userId => boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Writer" })));
    const post = (path: string, n = 0) => request(app).post("/api/issues/" + path).set("Authorization", "Bearer " + keys[n]!.token);
    const comment = (id: string, n = 0) => post(id + "/comments", n).send({ body: "Check this " + n }).expect(201);
    const issue = async (status = "todo") => (await db.insert(issues).values({ companyId, title: "Check", status,
      assigneeAgentId: agentId, responsibleUserId: owner }).returning())[0]!;
    const runs = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, id));
    const work = { companyId, agentId, responsibleUserId: owner, invocationSource: "automation" as const };
    const fill = async () => {
      const busy = await issue("in_progress");
      await db.insert(heartbeatRuns).values({ ...work, status: "running", issueId: busy.id,
        startedAt: new Date(), contextSnapshot: { issueId: busy.id } });
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    };
    return { issue, post, comment, runs, work, fill };
  }

  it("starts one turn for forty writers on one task within ten seconds with both limits full", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    // Keep the real command at work until every comment has landed. No two commands may be started together.
    const release = Promise.withResolvers<void>();
    let commands = 0;
    const server = createServer(async (_, res) => { commands++; await release.promise; res.end(); }).listen(0, "127.0.0.1");
    try {
      await once(server, "listening");
      const port = (server.address() as { port: number }).port;
      const t = await setup(40, {}, { command: process.execPath, args: ["-e", `fetch("http://127.0.0.1:${port}/")`] });
      await t.fill();
      const { id } = await t.issue();
      const start = Date.now();
      await Promise.all(Array.from({ length: 40 }, (_, n) => t.comment(id, n)));
      console.info("40 saved; runs", (await t.runs(id)).map(r => [r.id, r.status]));
      await expect.poll(() => commands, { timeout: Math.max(1, 10_000 - (Date.now() - start)) }).toBe(1);
      const started = (await t.runs(id)).filter(run => run.startedAt);
      expect(started).toHaveLength(1);
      console.info("40 writers", started[0]!.id, "start ms", started[0]!.startedAt!.getTime() - start);
      expect(started[0]!.startedAt!.getTime() - start).toBeLessThan(10_000);
    } finally {
      release.resolve();
      await heartbeatService(db).drainActiveRunExecutions();
      server.close();
    }
  }, 60_000);

  it("admits a turn on each of two tasks of one full agent", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    const t = await setup();
    await t.fill();
    const tasks = await Promise.all([t.issue(), t.issue()]);
    await Promise.all(tasks.map(task => t.comment(task.id)));
    await expect.poll(async () => Promise.all(tasks.map(async task =>
      (await t.runs(task.id)).filter(run => run.startedAt).length)), { timeout: 10_000 }).toEqual([1, 1]);
  }, 30_000);

  it.each([false, true])("starts a card answer on a full server and agent (already queued: %s)", async queued => {
    const t = await setup();
    await t.fill();
    const item = await t.issue("in_progress");
    if (queued) {
      const [run] = await db.insert(heartbeatRuns).values({ ...t.work, issueId: item.id, scopeKind: "issue",
        status: "queued", contextSnapshot: { issueId: item.id, wakeReason: "issue_assigned" } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, item.id));
    }
    const card = await issueThreadInteractionService(db).create(item, { kind: "ask_user_questions", resolverPolicy: "anyone",
      continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "scope", prompt: "Which?",
        selectionMode: "single", required: true, options: [{ id: "one", label: "One" }, { id: "all", label: "All" }] }] } },
      { agentId: t.work.agentId });
    await t.post(item.id + "/interactions/" + card.id + "/respond").send({ answers: [{ questionId: "scope", optionIds: ["one"] }] }).expect(200);
    console.info("card", card.id, "runs", (await t.runs(item.id)).map(r => [r.id, r.status]));
    await expect.poll(async () => (await t.runs(item.id)).some(r => r.startedAt), { timeout: 10_000 }).toBe(true);
  }, 30_000);

  it("keeps a service account in line even when it posts through the board", async () => {
    const t = await setup();
    await t.fill();
    const { id } = await t.issue();
    await db.update(companies).set({ serviceAccountUserIds: [t.work.responsibleUserId] }).where(eq(companies.id, t.work.companyId));
    await t.comment(id);
    await expect.poll(async () => (await t.runs(id)).length).toBe(1);
    await heartbeatService(db).resumeQueuedRunsAfterDrain();
    expect((await t.runs(id)).map(r => r.status)).toEqual(["queued"]);
  });

  it.each(["todo", "in_review"])("brings the same scheduled retry forward on %s", async status => {
    const t = await setup();
    const { id } = await t.issue(status);
    const later = new Date(Date.now() + 3_600_000);
    const [retry] = await db.insert(heartbeatRuns).values({ ...t.work, issueId: id, status: "scheduled_retry",
      contextSnapshot: { issueId: id, scheduledRetryAt: later.toISOString() }, scheduledRetryReason: "transient_failure",
      scheduledRetryAttempt: 1, scheduledRetryAt: later }).returning();
    await db.update(issues).set({ executionRunId: retry!.id }).where(eq(issues.id, id));
    await t.comment(id);
    await expect.poll(async () => (await t.runs(id))[0]?.scheduledRetryAt?.getTime() ?? Infinity).toBeLessThan(later.getTime());
    const [now] = await t.runs(id);
    expect(now!.id).toBe(retry!.id);
    expect(now!.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    expect((await db.select().from(issues).where(eq(issues.id, id)))[0]!.status).toBe(status);
  });

  async function assistant(t: Awaited<ReturnType<typeof setup>>) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const { companyId, responsibleUserId: userId } = t.work;
    const config = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/paperclip" };
    const oauth = createPublicMcpOAuth(db, config);
    const redirect = "https://client.example/callback", verifier = randomBytes(32).toString("base64url");
    const client = await oauth.register({ client_name: "Test assistant", redirect_uris: [redirect] }, randomUUID());
    const connection = { client_id: client.client_id, redirect_uri: redirect, resource: config.resource };
    const url = await oauth.authorize({ ...connection, scope: "paperclip:read paperclip:write", response_type: "code",
      code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256" });
    const consent = await oauth.consent(url.split("/").at(-1)!, { type: "board", source: "session", userId },
      { decision: "approve", companyId, allowWrites: true });
    const token = await oauth.token({ ...connection, grant_type: "authorization_code", code_verifier: verifier,
      code: new URL(consent.redirectUrl).searchParams.get("code")! });
    const principal = await oauth.authenticate(token.access_token);
    expect(principal.actor.source).toBe("mcp_oauth");
    const api = createMcpApiDispatch(issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    const execute = createPublicMcpExecutor(db, oauth, api);
    return {
      comment: (taskId: string) => execute(token.access_token, "paperclip_add_comment",
        { companyId, taskId, requestId: randomUUID(), body: "From my assistant" }),
      // Exercise the same authenticated request boundary for routes not offered as named tools.
      dispatch: (method: "POST" | "GET" | "PATCH", path: string, body?: unknown) => api(principal, method, "/issues/" + path, body),
    };
  }

  it.each(["comment", "answer", "restore", "assign", "send now"])(
    "MCP %s keeps its place in line; the person's own words still start the task", async way => {
      const t = await setup();
      const mcp = await assistant(t);
      await t.fill();
      const item = await t.issue(way === "restore" ? "cancelled" : "todo");
      const { id } = item;
      if (way === "answer") {
        const card = await issueThreadInteractionService(db).create(item, { kind: "ask_user_questions", resolverPolicy: "anyone",
          continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "scope", prompt: "Which?",
            selectionMode: "single", required: true, options: [{ id: "one", label: "One" }, { id: "all", label: "All" }] }] } },
          { agentId: t.work.agentId });
        await mcp.dispatch("POST", id + "/interactions/" + card.id + "/respond", { answers: [{ questionId: "scope", optionIds: ["one"] }] });
      } else if (way === "send now") {
        const [busy] = await db.insert(heartbeatRuns).values({ ...t.work, issueId: id, status: "running", startedAt: new Date(),
          contextSnapshot: { issueId: id } }).returning();
        await db.update(issues).set({ executionRunId: busy!.id }).where(eq(issues.id, id));
        await mcp.comment(id);
        const queue = async () => mcp.dispatch("GET", id + "/queued-comments") as Promise<{ queueId: string; revision: string }>;
        await expect.poll(async () => (await queue()).queueId).toBeTruthy();
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, id));
        const { queueId, revision } = await queue();
        await mcp.dispatch("POST", id + "/queued-comments/interrupt", { queueId, revision, targetRunId: null });
      } else {
        if (way === "assign") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, id));
        await mcp.comment(id);
        if (way === "restore") await mcp.dispatch("PATCH", id, { status: "todo" });
        if (way === "assign") await mcp.dispatch("PATCH", id, { assigneeAgentId: t.work.agentId });
      }
      const turns = async () => (await t.runs(id)).filter(r => r.invocationSource !== "automation" || r.contextSnapshot?.wakeReason);
      await expect.poll(async () => (await turns()).length).toBeGreaterThan(0);
      const heartbeat = heartbeatService(db);
      await heartbeat.resumeQueuedRunsAfterDrain();
      await heartbeat.drainActiveRunExecutions();
      expect((await turns()).map(r => r.status)).toEqual(["queued"]);
      await t.comment(id);
      await expect.poll(async () => (await turns()).filter(r => r.startedAt).length, { timeout: 10_000 }).toBe(1);
    }, 30_000);

  it("does not let a sender set the assistant marker", async () => {
    const t = await setup();
    const { id } = await t.issue();
    const attempt = await t.post(id + "/comments").send({ body: "Test", metadata: { version: 1, sections: [], mcpAuthor: true } });
    expect([400, 422]).toContain(attempt.status);
    expect(await t.runs(id)).toHaveLength(0);
  });

  it("keeps the agent's daily cost stop", async () => {
    const t = await setup(1, { maxDailyCostCents: 0 });
    const { id } = await t.issue();
    await t.comment(id);
    await heartbeatService(db).drainActiveRunExecutions();
    expect(await t.runs(id)).toHaveLength(0);
  });

  it("does not cancel the person's message when today's run count is full", async () => {
    const t = await setup(1, { maxDailyRuns: 0 });
    const { id } = await t.issue();
    await t.comment(id);
    await expect.poll(async () => (await t.runs(id)).some(r => r.startedAt), { timeout: 10_000 }).toBe(true);
  }, 15_000);

  it("leaves today's one automatic run available after a person writes", async () => {
    const t = await setup(1, { maxDailyRuns: 1 });
    const { id } = await t.issue();
    await t.comment(id);
    await expect.poll(async () => (await t.runs(id)).some(r => r.status === "succeeded"), { timeout: 10_000 }).toBe(true);
    const second = await t.issue();
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(t.work.agentId, { source: "assignment", reason: "issue_assigned",
      requestedByActorType: "system", payload: { issueId: second.id }, contextSnapshot: { issueId: second.id } });
    await expect.poll(async () => (await t.runs(second.id)).some(r => r.startedAt), { timeout: 10_000 }).toBe(true);
  }, 30_000);
});

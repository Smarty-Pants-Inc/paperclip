import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { activityLog, agents, assets, companyMemberships, heartbeatRuns, issueAttachments, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres, type SeededCompany } from "./helpers/route-test-harness.js";

// Never-OK guard: an aggregate read must not broaden authorization or write/wake.
// This exercises the real route modules and real exported services against PG.
describeEmbeddedPostgres("Smarty selected-chat open (real routes)", () => {
  const ctx = useEmbeddedPostgres("smarty-chat-open-");
  const previousPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  beforeAll(() => { process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce"; });
  afterAll(() => {
    if (previousPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacy;
  });
  beforeEach(() => { vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-11-09T12:00:00Z") }); });
  afterEach(() => { vi.useRealTimers(); });
  function app(actor: Express.Request["actor"]) {
    const result = express();
    result.use(express.json());
    result.use((req, _res, next) => { req.actor = actor; next(); });
    // The production order in app.ts: agentRoutes before issueRoutes.
    result.use("/api", agentRoutes(ctx.db));
    result.use("/api", issueRoutes(ctx.db, {} as never));
    result.use(errorHandler);
    return result;
  }
  const chatUrl = (f: SeededCompany, agentRef: string) => `/api/companies/${f.companyId}/chats/${agentRef}`;
  async function fixture(options: { chat?: boolean; terminated?: boolean } = {}) {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Selected chat");
    const [agent] = await ctx.db.insert(agents).values({
      companyId: f.companyId, name: "Selected assistant", role: "engineer", adapterType: "process",
      status: options.terminated ? "terminated" : "idle",
      adapterConfig: { env: { SECRET: { type: "plain", value: "fixture-only-secret-marker" } } },
      runtimeConfig: { private: "fixture-only-runtime-marker" },
      metadata: { private: "fixture-only-metadata-marker" },
    }).returning();
    if (options.chat === false) return { f, agent: agent!, issueId: null, runId: null };
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId, companyId: f.companyId, title: "Existing personal conversation", status: "in_progress",
      description: "Existing description", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: f.userId, conversationState: "waiting",
    });
    await ctx.db.insert(heartbeatRuns).values({
      id: runId, companyId: f.companyId, agentId: agent!.id, issueId, status: "running", runtimeMode: "native",
      contextSnapshot: { issueId }, startedAt: new Date("2026-11-09T11:59:00Z"),
    });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const commentId = randomUUID();
    await ctx.db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId,
      authorType: "agent", authorAgentId: agent!.id, createdByRunId: runId, body: "Saved reply" });
    await ctx.db.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: f.userId,
      action: "issue.comment_added", entityType: "issue", entityId: issueId, details: { commentId } });
    await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId, sourceRunId: runId,
      kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only",
      payload: { version: 1, questions: [{ id: "q", prompt: "Proceed?", selectionMode: "single", options: [{ id: "y", label: "Yes" }] }] } });
    const [asset] = await ctx.db.insert(assets).values({ companyId: f.companyId, provider: "local_disk",
      objectKey: `assets/${randomUUID()}`, contentType: "text/plain", byteSize: 5, sha256: "abc", originalFilename: "note.txt" }).returning();
    await ctx.db.insert(issueAttachments).values({ companyId: f.companyId, issueId, assetId: asset!.id, issueCommentId: commentId });
    return { f, agent: agent!, issueId, runId };
  }
  const projection = (agent: Record<string, unknown>) => Object.fromEntries(
    ["id", "companyId", "name", "urlKey", "adapterType"].map(key => [key, agent[key]]),
  );

  it("cell a: equals the separate safe agent and existing bootstrap, field for field", async () => {
    const { f, agent, issueId } = await fixture();
    const server = app(f.actor as Express.Request["actor"]);
    const separateAgent = await request(server).get(`/api/agents/${agent.id}`).expect(200);
    const separateChat = await request(server).get(chatUrl(f, agent.id)).expect(200);
    const separateBootstrap = await request(server).get(`/api/issues/${issueId}/chat-bootstrap`).expect(200);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`).expect(200);
    expect(opened.headers["cache-control"]).toBe("private, no-store");
    const expected = { viewerUserId: f.userId, agent: projection(separateAgent.body), bootstrap: separateBootstrap.body };
    expect(opened.body).toEqual(expected);
    const evidenceDir = process.env.SMARTY_CHAT_OPEN_EVIDENCE_DIR;
    if (evidenceDir) {
      await writeFile(join(evidenceDir, "cell-a-separate.json"), JSON.stringify(expected, null, 2) + "\n");
      await writeFile(join(evidenceDir, "cell-a-open.json"), JSON.stringify(opened.body, null, 2) + "\n");
    }
    expect(opened.body.bootstrap.issue.id).toBe(separateChat.body.id);
    expect(opened.body.bootstrap.recentComments.comments).toHaveLength(1);
    expect(opened.body.bootstrap.attachments).toHaveLength(1);
    expect(opened.body.bootstrap.interactions).toHaveLength(1);
    expect(opened.body.bootstrap.liveRuns).toHaveLength(1);
    expect(Object.keys(opened.body.agent).sort()).toEqual(["adapterType", "companyId", "id", "name", "urlKey"]);
    expect(JSON.stringify(opened.body)).not.toMatch(/fixture-only-|adapterConfig|runtimeConfig|harnessVerifiedDigest/);
    // Slug resolution, uppercase UUID, and conditional headers preserve the same payload.
    for (const ref of [separateAgent.body.urlKey, agent.id.toUpperCase()]) {
      const byRef = await request(server).get(`${chatUrl(f, ref)}/open`).set("If-None-Match", '"not-an-etag"').expect(200);
      expect(byRef.body).toEqual(opened.body);
    }
    process.stdout.write(`${JSON.stringify({ cell: "a", result: "PASS", agentKeys: Object.keys(opened.body.agent), bootstrapKeys: Object.keys(opened.body.bootstrap), exactParity: true })}\n`);
  });

  it("cell b: same company refusal as the separate chat read for an outsider", async () => {
    const { f, agent } = await fixture();
    const outsider = await seedCompanyWithBoardAccess(ctx.db, "Outsider");
    const server = app(outsider.actor as Express.Request["actor"]);
    const separate = await request(server).get(chatUrl(f, agent.id)).expect(403);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`);
    expect({ status: opened.status, body: opened.body }).toEqual({ status: separate.status, body: separate.body });
    process.stdout.write(`${JSON.stringify({ cell: "b-company", result: "PASS", separate: separate.status, open: opened.status, exactRefusal: true })}\n`);
  });

  it("cell b: the existing agent visibility guard still rejects stale membership claims", async () => {
    const { f, agent } = await fixture();
    // Request claims have not refreshed, but the authoritative membership has.
    await ctx.db.delete(companyMemberships).where(eq(companyMemberships.companyId, f.companyId));
    const server = app(f.actor as Express.Request["actor"]);
    const separateAgent = await request(server).get(`/api/agents/${agent.id}`).expect(403);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`);
    expect({ status: opened.status, body: opened.body }).toEqual({ status: separateAgent.status, body: separateAgent.body });
    process.stdout.write(`${JSON.stringify({ cell: "b-agent", result: "PASS", separate: separateAgent.status, open: opened.status, exactRefusal: true })}\n`);
  });

  it("cell b: same issue refusal as both separate reads, without break-glass writes", async () => {
    const { f, agent, issueId } = await fixture();
    await ctx.db.update(issues).set({ visibility: "private", privacyRootIssueId: issueId,
      responsibleUserId: "someone-else", createdByUserId: "someone-else" }).where(eq(issues.id, issueId!));
    const server = app(f.actor as Express.Request["actor"]);
    const chat = await request(server).get(chatUrl(f, agent.id)).expect(404);
    const bootstrap = await request(server).get(`/api/issues/${issueId}/chat-bootstrap`).expect(404);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open?breakGlass=true`);
    expect({ status: opened.status, body: opened.body }).toEqual({ status: chat.status, body: chat.body });
    expect(opened.body).toEqual(bootstrap.body);
    process.stdout.write(`${JSON.stringify({ cell: "b-issue", result: "PASS", separateChat: chat.status, separateBootstrap: bootstrap.status, open: opened.status, exactRefusal: true })}\n`);
  });

  it("cell b: rejects non-board actors exactly as the separate chat read", async () => {
    const { f, agent } = await fixture();
    const server = app({ type: "agent", source: "agent_key", companyId: f.companyId, agentId: agent.id });
    const separate = await request(server).get(chatUrl(f, agent.id)).expect(403);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`);
    expect({ status: opened.status, body: opened.body }).toEqual({ status: separate.status, body: separate.body });
    process.stdout.write(`${JSON.stringify({ cell: "b-actor", result: "PASS", status: opened.status, exactRefusal: true })}\n`);
  });

  it("cell c: no existing chat stays a draft, just as the separate read", async () => {
    const { f, agent } = await fixture({ chat: false });
    const server = app(f.actor as Express.Request["actor"]);
    const separateAgent = await request(server).get(`/api/agents/${agent.id}`).expect(200);
    const separateChat = await request(server).get(chatUrl(f, agent.id)).expect(200);
    expect(separateChat.body).toBeNull();
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`).expect(200);
    expect(opened.body).toEqual({ viewerUserId: f.userId, agent: projection(separateAgent.body), bootstrap: null });
    expect(await ctx.db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(0);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(0);
    process.stdout.write(`${JSON.stringify({ cell: "c", result: "PASS", separateChat: null, bootstrap: opened.body.bootstrap, issuesAfter: 0, runsAfter: 0 })}\n`);
  });

  it("cell c: another member's conversation cannot be selected for the current viewer", async () => {
    const { f, agent, issueId } = await fixture();
    const otherUserId = `user-${randomUUID()}`;
    await ctx.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: otherUserId,
      status: "active", membershipRole: "member" });
    const server = app({ ...f.actor, userId: otherUserId } as Express.Request["actor"]);
    const separate = await request(server).get(chatUrl(f, agent.id)).expect(200);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`).expect(200);
    expect(separate.body).toBeNull();
    expect(opened.body.viewerUserId).toBe(otherUserId);
    expect(opened.body.bootstrap).toBeNull();
    expect(JSON.stringify(opened.body)).not.toContain(issueId!);
    process.stdout.write(`${JSON.stringify({ cell: "c-viewer", result: "PASS", separateChat: null, bootstrap: null, crossViewerLeak: false })}\n`);
  });

  it("cell d: no writes or wakes on open, draft, or denied reads (PG write barrier)", async () => {
    const existing = await fixture(), draft = await fixture({ chat: false });
    // A statement-level barrier catches even zero-row or no-op mutations, across
    // ALL public application tables, not just rows selected for count assertions.
    await ctx.db.execute(sql.raw(`create function smarty_chat_open_forbid_write() returns trigger language plpgsql as $$
      begin raise exception 'chat-open attempted mutation on %', TG_TABLE_NAME; end $$`));
    const tables = await ctx.db.execute<{ tablename: string }>(sql`select tablename from pg_tables where schemaname = 'public' order by tablename`);
    for (const { tablename } of tables) {
      await ctx.db.execute(sql.raw(`create trigger smarty_chat_open_readonly before insert or update or delete or truncate on "${tablename.replaceAll('"', '""')}" for each statement execute function smarty_chat_open_forbid_write()`));
    }
    try {
      await expect(ctx.db.execute(sql`update agents set name = name where id = ${randomUUID()}`)).rejects.toThrow();
      for (const row of [existing, draft]) {
        const server = app(row.f.actor as Express.Request["actor"]);
        await request(server).get(`${chatUrl(row.f, row.agent.id)}/open`).expect(200);
      }
      await request(app(draft.f.actor as Express.Request["actor"])).get(`${chatUrl(existing.f, existing.agent.id)}/open`).expect(403);
      const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, existing.runId!));
      expect(run!.status).toBe("running");
      expect(await ctx.db.select().from(issues).where(eq(issues.companyId, draft.f.companyId))).toHaveLength(0);
      expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, draft.f.companyId))).toHaveLength(0);
      process.stdout.write(`${JSON.stringify({ cell: "d", result: "PASS", guardedPublicTables: tables.length, negativeControlBlocked: true, writeOrWakeStatements: 0, existingRunStatus: run!.status, draftIssues: 0, draftRuns: 0 })}\n`);
    } finally {
      for (const { tablename } of tables) await ctx.db.execute(sql.raw(`drop trigger smarty_chat_open_readonly on "${tablename.replaceAll('"', '""')}"`));
      await ctx.db.execute(sql.raw("drop function smarty_chat_open_forbid_write()"));
    }
  }, 30000);

  it("keeps terminated history readable and missing references identical to the old read", async () => {
    const { f, agent, issueId } = await fixture({ terminated: true });
    const server = app(f.actor as Express.Request["actor"]);
    const opened = await request(server).get(`${chatUrl(f, agent.id)}/open`).expect(200);
    expect(opened.body.bootstrap.issue.id).toBe(issueId);
    // Duplicate names preserve the old ambiguous-reference conflict as well.
    await ctx.db.insert(agents).values([
      { companyId: f.companyId, name: "Ambiguous assistant", role: "engineer", adapterType: "process" },
      { companyId: f.companyId, name: "Ambiguous assistant", role: "engineer", adapterType: "process" },
    ]);
    const ambiguous = await request(server).get(chatUrl(f, "ambiguous-assistant")).expect(409);
    const ambiguousOpen = await request(server).get(`${chatUrl(f, "ambiguous-assistant")}/open`);
    expect({ status: ambiguousOpen.status, body: ambiguousOpen.body }).toEqual({ status: ambiguous.status, body: ambiguous.body });
    for (const ref of [randomUUID(), "missing-agent"]) {
      const old = await request(server).get(chatUrl(f, ref)).expect(404);
      const next = await request(server).get(`${chatUrl(f, ref)}/open`);
      expect({ status: next.status, body: next.body }).toEqual({ status: old.status, body: old.body });
    }
  });
});

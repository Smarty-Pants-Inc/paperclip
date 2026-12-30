import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { buildPaperclipWakePayload, heartbeatService } from "../services/heartbeat.js";
import { verifyBlockerStallWake, wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { setupWaitEvidence } from "../services/setup-wait.fork.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

/** Fork: when a task stops on a person, the person gets a card and the agent waiting for the task is woken. The agent was
 * then told to escalate to users in a comment, so the person heard of one stop twice. Here the server's own queue holds
 * the wake, and the person's attention feed says whether a card is up. */
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the agent waiting for a stopped task knows whether a person has its card", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stall-told-once-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  type Action = { status: string; ownerType: string };
  async function stalledChild(action: Action, readable = true) {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), parentId = randomUUID(), childId = randomUUID(), actionId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Told once", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Waiter", status: "idle", role: "engineer", adapterType: "process",
      adapterConfig: { command: "true" }, ...(readable ? {} : { permissions: { trustPreset: "low_trust_review" } }) });
    await db.insert(issues).values({ id: parentId, companyId, title: "Coordinate", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issues).values({ id: childId, companyId, parentId, title: "Ship the migration", status: "blocked", blockedTransitionAt: new Date(), responsibleUserId: userId });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: childId, kind: "run_recovery", status: action.status,
      ownerType: action.ownerType, ...(action.ownerType === "user" ? { ownerUserId: userId } : {}),
      cause: "native_session_retry_exhausted", fingerprint: "stall", nextAction: "Retry the run" });
    // The server is about to be replaced: it accepts the wake and starts no run.
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use(errorHandler);
    const settle = async (outcome: string, sourceIssueStatus: string) => {
      const response = await request(app).post(`/api/issues/${childId}/recovery-actions/resolve`)
        .send({ actionId, outcome, sourceIssueStatus, resolutionNote: "Not now." });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    };
    /** The person settles the action and leaves the task blocked, or finishes the task. */
    const leaveBlocked = () => settle("blocked", "blocked");
    const finish = () => settle("restored", "done");
    const wake = async () => {
      expect(await wakeWaitersOfStalledIssues(db, heartbeat.wakeup, { companyId })).toMatchObject({ woken: 1, failed: 0 });
    };
    /** What the woken agent is told, and the cards the person has for the stopped task, both now. `counts`: whether the wake would still be admitted. */
    const told = async (counts = true) => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      expect(run).toMatchObject({ status: "queued" });
      const contextSnapshot = run!.contextSnapshot!;
      expect(await verifyBlockerStallWake(db, { companyId, issueId: parentId, contextSnapshot, requestedByActorType: "system" })).toBe(counts);
      const payload = await buildPaperclipWakePayload({ db, companyId, agentId, runId: run!.id, contextSnapshot });
      const prompt = renderPaperclipWakePrompt(payload);
      const feed = await attentionService(db).list(companyId, { userId, view: "all" });
      const cards = feed.items.filter(item => [item.subject.id, item.subject.metadata?.sourceIssueId, item.relatedIssue?.id].includes(childId));
      expect(prompt).toContain("## Stalled dependency");
      return { prompt, payload, card: cards.length > 0, says: cards.map(card => card.sourceKind === "recovery_action" ? card.subject.title : card.whyNow) };
    };
    return { companyId, childId, heartbeat, leaveBlocked, finish, wake, told };
  }
  type Stalled = Awaited<ReturnType<typeof stalledChild>>;
  const ASKS_AGAIN = /so users see it here|Ask a user to act/;
  const KNOWS = /already has a card/;

  it.each<{ stop: string; action: Action; act: (stalled: Stalled) => Promise<void>; card: boolean }>([
    { stop: "is open for the board", action: { status: "active", ownerType: "board" }, act: f => f.wake(), card: true },
    { stop: "is escalated to the board", action: { status: "escalated", ownerType: "board" }, act: f => f.wake(), card: true },
    { stop: "is escalated to a user", action: { status: "escalated", ownerType: "user" }, act: f => f.wake(), card: true },
    { stop: "was left blocked before the wake", action: { status: "active", ownerType: "board" }, act: async f => { await f.leaveBlocked(); await f.wake(); }, card: true },
    { stop: "was left blocked while the wake waited", action: { status: "active", ownerType: "board" }, act: async f => { await f.wake(); await f.leaveBlocked(); }, card: true },
    { stop: "has a user named to unblock it", action: { status: "active", ownerType: "board" }, act: async f => {
      await f.wake();
      await f.leaveBlocked();
      await db.update(issues).set({ unblockDescriptor: { owner: "board", action: "Buy the domain" } }).where(eq(issues.id, f.childId));
    }, card: true },
    { stop: "is the server's own, and nothing moves the task", action: { status: "escalated", ownerType: "system" }, act: f => f.wake(), card: true },
    { stop: "is the server's own, and an agent works on what the task waits for", action: { status: "escalated", ownerType: "system" }, act: async f => {
      const blockerId = randomUUID(), workerId = randomUUID();
      await db.insert(agents).values({ id: workerId, companyId: f.companyId, name: "Builder", status: "running", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
      await db.insert(issues).values({ id: blockerId, companyId: f.companyId, title: "Build it", status: "in_progress", assigneeAgentId: workerId });
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: workerId, issueId: blockerId, status: "running", startedAt: new Date(), contextSnapshot: { issueId: blockerId } });
      await db.insert(issueRelations).values({ companyId: f.companyId, issueId: blockerId, relatedIssueId: f.childId, type: "blocks" });
      await f.wake();
    }, card: false },
  ])("tells the agent of the card that the person has now: the stop $stop", async ({ action, act, card }) => {
    const f = await stalledChild(action);
    await act(f);
    const told = await f.told();
    expect(told.card).toBe(card);
    expect(told.prompt).toContain("Ship the migration");
    expect(KNOWS.test(told.prompt)).toBe(card);
    expect(ASKS_AGAIN.test(told.prompt)).toBe(!card);
    // The card is quoted as the person sees it, never as it was when the wake was queued.
    expect(told.prompt.match(/the user's card says: (.*)/)?.[1]).toEqual(card ? expect.toBeOneOf(told.says) : undefined);
  });

  it.each([true, false])("tells of a stop that is over by the time of delivery as over, and of no card (the agent may read the task: %s)", async readable => {
    const f = await stalledChild({ status: "active", ownerType: "board" }, readable);
    await f.wake();
    await f.finish();
    const { prompt, card, payload } = await f.told(false);
    expect(card).toBe(false);
    expect(prompt).toContain("is over");
    expect(prompt).not.toMatch(KNOWS);
    expect(prompt).not.toMatch(ASKS_AGAIN);
    expect(prompt).not.toMatch(/Retry the run|needs user input|waits for a user/);
    // Nor does the wake's own data, which some prompt templates print, still hold the old instruction.
    expect(JSON.stringify(payload)).not.toMatch(/Retry the run/);
  });

  it("does not call a stop over while the task is still blocked and its card is up", async () => {
    const f = await stalledChild({ status: "active", ownerType: "board" });
    await f.wake();
    // The action is settled, not as "blocked", and the task stays blocked.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, f.childId));
    const { prompt, card, says, payload } = await f.told(false);
    expect(card).toBe(true);
    expect(prompt).not.toContain("is over");
    expect(prompt).toMatch(KNOWS);
    expect(prompt).toContain("Ship the migration");
    expect(prompt.match(/the user's card says: (.*)/)?.[1]).toEqual(expect.toBeOneOf(says));
    expect(JSON.stringify(payload)).not.toMatch(/Retry the run/);
  });

  it("wakes nobody while the server starts the stopped task again by itself, and tells of the card once it does not", async () => {
    const f = await stalledChild({ status: "active", ownerType: "board" });
    const failedAt = new Date(Date.now() - 5 * 60_000), workerId = randomUUID(), runId = randomUUID();
    await db.insert(agents).values({ id: workerId, companyId: f.companyId, name: "Worker", status: "idle", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: workerId, issueId: f.childId, status: "failed", errorCode: "setup_failed",
      error: "No machine of the requested size is available", contextSnapshot: { issueId: f.childId }, createdAt: failedAt, startedAt: failedAt, finishedAt: failedAt,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    await db.update(issues).set({ assigneeAgentId: workerId, blockedTransitionAt: failedAt }).where(eq(issues.id, f.childId));
    await db.update(issueRecoveryActions).set({ kind: "stranded_assigned_issue", cause: "stranded_assigned_issue", nextAction: "The agent starts automatically.",
      evidence: { latestRunId: runId, ...setupWaitEvidence({ missing: "computer", since: failedAt.toISOString(), personMessage: false }) } })
      .where(eq(issueRecoveryActions.sourceIssueId, f.childId));
    const pass = () => wakeWaitersOfStalledIssues(db, f.heartbeat.wakeup, { companyId: f.companyId });
    expect(await pass()).toMatchObject({ woken: 0, deferred: 1, failed: 0, retryAt: expect.any(Number) });
    // Its agent is paused: nobody tries again, the person has a card, and the waiting agent hears of it.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, workerId));
    expect(await pass()).toMatchObject({ woken: 1, failed: 0 });
    const { prompt, card, says } = await f.told();
    expect(card).toBe(true);
    expect(prompt.match(/the user's card says: (.*)/)?.[1]).toEqual(expect.toBeOneOf(says));
    // Back at work before the wake is delivered: nobody has to act any more.
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, workerId));
    const back = await f.told();
    expect(back.card).toBe(false);
    expect(back.prompt).toContain("nobody has to act on it");
    expect(back.prompt).not.toMatch(ASKS_AGAIN);
  });

  it.each([{ left: "open", leave: false }, { left: "blocked", leave: true }])("keeps to that for a task the agent may not read, left $left", async ({ leave }) => {
    const f = await stalledChild({ status: "active", ownerType: "board" }, false);
    await f.wake();
    if (leave) await f.leaveBlocked();
    const { prompt, card } = await f.told();
    expect(card).toBe(true);
    expect(prompt).toContain("A task you cannot read");
    expect(prompt).not.toMatch(/Ship the migration|Retry the run|Needs human attention/);
    expect(prompt).toMatch(KNOWS);
    expect(prompt).not.toMatch(ASKS_AGAIN);
  });
});

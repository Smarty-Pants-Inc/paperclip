import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentApiKeys, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issues, museAgentBindings, primaryAgentLinks, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { heartbeatService } from "../services/heartbeat.js";
import { refuseOwnComputerRun, refuseOwnComputerStart } from "../modules/external-agents/own-computer.js";

// The server starts much by itself: for a message from outside, a timer, a recovery, a plugin. On a person's own computer
// it carries on only what that person asked for last. Nobody can press these on a screen, so they go through the server's
// own way to start an agent. Her agent is paused: what is hers waits for Resume, and what isn't is refused before that.
describe("what the server starts by itself on a person's own computer", () => {
  let server: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  beforeAll(async () => {
    server = await startEmbeddedPostgresTestDatabase("own-computer-who-asks-");
    db = createDb(server.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableOwnComputer: true });
  }, 600_000);
  afterAll(async () => { await server?.cleanup(); });

  /** Anna's agent works on her computer, and she gave it this task a minute ago. Every step after that is a second later. */
  async function scene() {
    const anna = randomUUID(), bob = randomUUID(), bindingId = randomUUID(), now = new Date();
    await db.insert(authUsers).values([[anna, "Anna"], [bob, "Bob"]].map(([id, name]) => ({ id: id!, name: name!, email: id + "@example.test", createdAt: now, updatedAt: now })));
    const companyId = (await db.insert(companies).values({ name: "Bakery", issuePrefix: "BK" + anna.replaceAll("-", "") }).returning())[0]!.id;
    const agent = async (name: string, over: Partial<typeof agents.$inferInsert>) => (await db.insert(agents).values({ companyId, name, role: "general", status: "idle", adapterType: "process", ...over }).returning())[0]!.id;
    const hers = await agent("Anna's Smarty", { status: "paused", adapterType: "paperclip_runner", adapterConfig: { provider: "own_computer", museBindingId: bindingId, museBindingGeneration: 1 }, createdByUserId: anna });
    const second = await agent("Anna's second", { createdByUserId: anna });
    await db.insert(companyMemberships).values([
      ...[anna, bob].map(principalId => ({ companyId, principalType: "user" as const, principalId, membershipRole: "member" as const, status: "active" as const })),
      ...[hers, second].map(principalId => ({ companyId, principalType: "agent" as const, principalId, membershipRole: "member" as const, status: "active" as const })),
    ]);
    await db.insert(userCompanyPreferences).values({ companyId, userId: anna, primaryAgentId: hers, primaryAgentInitialized: true });
    const [key] = await db.insert(agentApiKeys).values({ companyId, agentId: hers, responsibleUserId: anna, name: "Computer", keyHash: randomUUID() }).returning();
    await db.insert(museAgentBindings).values({ id: bindingId, kind: "own_computer", companyId, agentId: hers, apiKeyId: key!.id, operatorId: anna,
      pairedAt: now, receiverContactAt: now, verifiedReplyAt: now, status: "ready" });
    const issueId = (await db.insert(issues).values({ companyId, title: "Bread", status: "todo", assigneeAgentId: hers, responsibleUserId: anna, createdByUserId: anna }).returning())[0]!.id;
    let seconds = 0;
    const next = () => new Date(now.getTime() - 60_000 + 1_000 * seconds++);
    const asks = async (userId: string, reason = "issue_assigned", status = "completed", agentId = hers) => (await db.insert(agentWakeupRequests).values({ companyId, agentId, payload: { issueId }, source: "assignment",
      reason, status, requestedByActorType: "user", requestedByActorId: userId, requestedAt: next() }).returning())[0]!;
    await asks(anna);
    const does = (actorType: string, actorId: string, action: string, details: Record<string, unknown> = {}) =>
      db.insert(activityLog).values({ companyId, actorType, actorId, entityType: "issue", entityId: issueId, action, details, createdAt: next() });
    const writes = async (by: Partial<typeof issueComments.$inferInsert>) => (await db.insert(issueComments).values({ companyId, issueId, body: "Now bake rye", ...by }).returning())[0]!.id;
    const turn = async (agentId: string, wakeupRequestId: string, contextSnapshot: Record<string, unknown> = {}, over: Partial<typeof heartbeatRuns.$inferInsert> = {}) => {
      const id = randomUUID(), contextId = randomUUID();
      await db.insert(runIdentityContexts).values({ id: contextId, companyId, runId: id, revision: 1, cause: "issue_assigned", responsibleUserId: anna, correlationId: randomUUID(), createdAt: over.startedAt ?? now });
      return (await db.insert(heartbeatRuns).values({ id, companyId, agentId, scopeKind: "issue", issueId, responsibleUserId: anna, wakeupRequestId, activeIdentityContextId: contextId,
        contextSnapshot: { issueId, ...contextSnapshot }, ...over }).returning())[0]!;
    };
    /** What the server says at its three fences: when it wakes the agent, when a run starts, and when the work reaches the computer. */
    const start = async (reason: string, over: { payload?: Record<string, unknown>; context?: Record<string, unknown>; by?: string; more?: Record<string, unknown> } = {}) => {
      const payload = { issueId, ...over.payload }, contextSnapshot = { issueId, taskId: issueId, wakeReason: reason, ...over.context }, requestedByActorId = over.by ?? null;
      let skipped = "", failed = "";
      await heartbeatService(db).wakeup(hers, { source: "automation", triggerDetail: "system", reason, payload, contextSnapshot, requestedByActorType: "system", requestedByActorId, onSkip: (why: string) => { skipped = why; }, ...over.more }).catch(error => { failed = String(error); });
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, hers))).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
      const why = skipped || saved!.reason || "", atTheDoor = why.startsWith("own_computer.") ? "refused" : why === "agent.not_invokable" ? "hers" : `${why} ${failed}`;
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: hers, source: "automation", reason, payload, requestedByActorType: "system", requestedByActorId, requestedAt: next() }).returning();
      const run = await turn(hers, wake!.id, contextSnapshot);
      return [atTheDoor, ...[await refuseOwnComputerStart(db, run), await refuseOwnComputerRun(db, { run, ownerId: anna })].map(refusal => refusal ? "refused" : "hers")];
    };
    return { anna, bob, companyId, hers, second, issueId, asks, does, writes, turn, start, next };
  }
  type Scene = Awaited<ReturnType<typeof scene>>;

  const carriedOn: Record<string, (s: Scene) => Promise<string[]>> = {
    "what she asked for last": s => s.start("issue_continuation_needed"),
    "her own message, once more": async s => { const commentId = await s.writes({ authorUserId: s.anna, authorType: "user" }); return s.start("issue_commented", { payload: { commentId }, context: { wakeCommentId: commentId } }); },
    "after somebody only looked, wrote, added a file or set a label": async s => {
      for (const action of ["issue.read_marked", "issue.comment_added", "issue.attachment_added", "issue.inbox_archived"]) await s.does("user", s.bob, action);
      await s.does("user", s.bob, "issue.updated", { changes: { labelIds: { from: [], to: ["x"] } } });
      return s.start("issue_continuation_needed");
    },
    "her own timer, set after his": async s => { await s.does("user", s.bob, "issue.monitor_scheduled"); await s.does("user", s.anna, "issue.monitor_scheduled"); return s.start("issue_monitor_due"); },
    "a part of the task that was stopped": async s => { const commentId = await s.writes({ authorType: "system" }); return s.start("issue_commented", { payload: { commentId }, context: { wakeCommentId: commentId }, by: "issue_stop_relay" }); },
    "what she asked for after an email": async s => { await s.start("email_received", { payload: { commentId: await s.writes({ authorType: "system" }) }, by: "agentmail" }); await new Promise(resolve => setTimeout(resolve, 5)); await s.does("user", s.anna, "issue.updated", { changes: { status: { from: "done", to: "todo" } } });
      await db.update(activityLog).set({ createdAt: new Date() }).where(and(eq(activityLog.companyId, s.companyId), eq(activityLog.actorId, s.anna))); return s.start("issue_assignment_recovery"); },
  };
  const refused: Record<string, (s: Scene) => Promise<string[]>> = {
    "a timer that a teammate set": async s => { await s.does("user", s.bob, "issue.monitor_scheduled"); return s.start("issue_monitor_due"); },
    "a recovery that a teammate decided": async s => { await s.does("user", s.bob, "issue.updated", { status: "todo", _previous: { status: "blocked" } }); await s.does("user", s.bob, "issue.recovery_action_resolved"); return s.start("issue_recovery_action_restored"); },
    "a pause that a teammate ended": async s => { await s.does("user", s.bob, "issue.tree_hold_released"); return s.start("issue_assignment_recovery"); },
    "a document that a teammate rewrote": async s => { await s.does("user", s.bob, "issue.document_updated"); return s.start("issue_continuation_needed"); },
    "a rule for the task that a teammate changed": async s => { await s.does("user", s.bob, "issue.updated", { changes: { executionPolicy: { from: null, to: {} } } }); return s.start("issue_assignment_recovery"); },
    "a step that the server learns only later": async s => { await s.does("user", s.bob, "issue.some_new_step"); return s.start("issue_assignment_recovery"); },
    "a teammate's message": async s => { const commentId = await s.writes({ authorUserId: s.bob, authorType: "user" }); return s.start("issue_commented", { payload: { commentId }, context: { wakeCommentId: commentId } }); },
    "an email": async s => { const commentId = await s.writes({ authorType: "system" }); return s.start("email_received", { payload: { commentId }, context: { wakeCommentId: commentId }, by: "agentmail" }); },
    "her own agent in another organization, whose turn nobody can check here": async s => {
      const commentId = await s.writes({ authorType: "agent" }), messageId = randomUUID(), idempotencyKey = randomUUID(), peerServer = "https://elsewhere.example.test";
      const [link] = await db.insert(primaryAgentLinks).values({ companyId: s.companyId, userId: s.anna, primaryAgentId: s.hers, peerServer, peerCompanyId: randomUUID(), peerUserId: s.anna, checkedAt: new Date(), localIssuer: peerServer }).returning();
      const { id: linkId } = link!, request = { id: randomUUID(), companyId: s.companyId, agentId: s.hers, issueId: s.issueId, linkId, messageId, responsibleUserId: s.anna, idempotencyKey, requestedAt: new Date() };
      return s.start("primary_agent_link_message", { payload: { commentId, linkId, messageId }, context: { responsibleUserId: s.anna }, by: "primary_agent_link", more: { idempotencyKey, durablePrimaryAgentLinkRequest: request } });
    },
    "a chat channel where nobody knows who writes": async s => { const commentId = await s.writes({ authorType: "system" }); return s.start("external_chat_message", { context: { wakeCommentIds: [commentId] }, by: randomUUID() }); },
    "a finished task that an email opened again": async s => { const commentId = await s.writes({ authorType: "system" }); await s.start("email_received", { payload: { commentId }, context: { wakeCommentId: commentId }, by: "agentmail" }); return s.start("issue_assignment_recovery"); },
    "a plugin": s => s.start("plugin_issue_wakeup_requested", { payload: { pluginId: randomUUID() }, by: randomUUID() }),
  };
  for (const [name, road] of Object.entries(carriedOn)) it(`carries on ${name}`, async () => { expect(await road(await scene())).toEqual(["hers", "hers", "hers"]); });
  for (const [name, road] of Object.entries(refused)) it(`doesn't start for ${name}`, async () => { expect(await road(await scene())).toEqual(["refused", "refused", "refused"]); });

  for (const who of ["anna", "bob"] as const) it(`${who === "anna" ? "counts" : "doesn't count"} what her second agent asks for after ${who === "anna" ? "she" : "a teammate"} wrote into its turn`, async () => {
    const s = await scene(), wake = await s.asks(s.anna, "issue_assigned", "completed", s.second), startedAt = s.next();
    const turn = await s.turn(s.second, wake.id, {}, { status: "running", startedAt });
    await db.insert(runIdentityContexts).values({ companyId: s.companyId, runId: turn.id, revision: 2, cause: "steering", responsibleUserId: s[who], correlationId: randomUUID(), createdAt: s.next(), acceptedAt: s.next() });
    await s.does("agent", s.second, "issue.updated", { changes: { status: { from: "backlog", to: "todo" } } });
    expect(await s.start("issue_assignment_recovery")).toEqual(Array(3).fill(who === "anna" ? "hers" : "refused"));
  });
});

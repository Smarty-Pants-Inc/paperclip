import { randomUUID } from "node:crypto";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentApiKeys, agents, agentWakeupRequests, authUsers, chatActions, chatDeliveries, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issueRelations, issueRequirementLinks, issues, museAgentBindings, museMailboxItems, museRunnerAssignments, primaryAgentLinks, recordRequirements, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { heartbeatService } from "../services/heartbeat.js";
import { OWNER_RULES, refuseOwnComputerRun, refuseOwnComputerStart } from "../modules/external-agents/own-computer.js";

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
    const start = async (reason: string, over: { payload?: Record<string, unknown>; context?: Record<string, unknown>; by?: string; as?: "user"; more?: Record<string, unknown> } = {}) => {
      const payload = { issueId, ...over.payload }, contextSnapshot = { issueId, taskId: issueId, wakeReason: reason, ...over.context }, requestedByActorId = over.by ?? null, requestedByActorType = over.as ?? "system";
      let skipped = "", failed = "";
      await heartbeatService(db).wakeup(hers, { source: "automation", triggerDetail: "system", reason, payload, contextSnapshot, requestedByActorType, requestedByActorId, onSkip: (why: string) => { skipped = why; }, ...over.more }).catch(error => { failed = String(error); });
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, hers))).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
      const why = skipped || saved!.reason || "", atTheDoor = why.startsWith("own_computer.") ? "refused" : why === "agent.not_invokable" || failed.includes("not invokable") ? "hers" : `${why} ${failed}`;
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: hers, source: "automation", reason, payload, requestedByActorType, requestedByActorId, requestedAt: next() }).returning();
      const run = await turn(hers, wake!.id, contextSnapshot);
      return [atTheDoor, ...[await refuseOwnComputerStart(db, run), await refuseOwnComputerRun(db, { run, ownerId: anna })].map(refusal => refusal ? "refused" : "hers")];
    };
    /** A part of the task was stopped, and the server puts a notice on the task and wakes its agent. */
    const stopped = async (stoppedBy?: { actorType: string; actorId: string | null }) => { const commentId = await writes({ authorType: "system" });
      return start("issue_commented", { payload: { commentId, ...(stoppedBy ? { stoppedBy } : {}) }, context: { wakeCommentId: commentId }, by: "issue_stop_relay" }); };
    /** The task waits for a record, and that is in order from this moment. The record itself doesn't matter here. */
    const recordMet = (by?: string) => db.transaction(async tx => {
      await tx.execute(sql`set local session_replication_role = replica`);
      const [needed] = await tx.insert(recordRequirements).values({ companyId, recordId: randomUUID(), requirementId: randomUUID(), cachedOutcome: "met", resolvedAt: next(), resolvedByUserId: by ?? null }).returning();
      await tx.insert(issueRequirementLinks).values({ companyId, issueId, recordRequirementId: needed!.id, role: "blocked_by" });
    });
    /** A part of the task, made now by this person or agent. The server saves that on the part and not on the task. */
    const part = async (by: { createdByUserId?: string; createdByAgentId?: string; originKind?: string; parentId?: null }) =>
      (await db.insert(issues).values({ companyId, title: "Rye", status: "done", parentId: issueId, createdAt: next(), ...by }).returning())[0]!.id;
    /** An agent on the server finishes a part. Then the server itself goes on with the task. */
    const partDone = (id: string) => start("issue_children_completed", { payload: { completedChildIssueId: id }, context: { completedChildIssueId: id }, by: "native-status-wake-dispatch:" + randomUUID() });
    const partStep = (id: string, userId: string, details: Record<string, unknown>) =>
      db.insert(activityLog).values({ companyId, actorType: "user", actorId: userId, entityType: "issue", entityId: id, action: "issue.updated", details, createdAt: next() });
    /** Her turn runs at this moment, for what she asked. */
    const herTurn = async (during: () => Promise<string>) => {
      const wake = await asks(anna), run = await turn(hers, wake.id, {}, { status: "running", startedAt: next() }), made = await during();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: next() }).where(eq(heartbeatRuns.id, run.id));
      return made;
    };
    /** A message from GitHub under her name: her own, or one that an event wrote by itself because she stands behind that connection. */
    const github = async (event: Record<string, unknown>) => {
      const commentId = await writes({ authorUserId: anna, authorType: "user" }), deliveryId = randomUUID(), endpointId = randomUUID();
      await db.transaction(async tx => {
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, providerEventId: deliveryId, deduplicationKey: deliveryId, eventKind: "message", normalizedEvent: { message: {}, ...event }, state: "processed" } as typeof chatDeliveries.$inferInsert);
        await tx.insert(chatActions).values({ companyId, endpointId, deliveryId, kind: "inbound_wakeup", providerActionId: "inbound_wakeup:" + deliveryId, status: "processed", payload: { issueId, agentId: hers, commentId, requestedByActorType: "user", requestedByActorId: anna } });
      });
      return start("external_chat_message", { payload: { mutation: "external_chat_message" }, context: { wakeCommentId: commentId }, as: "user", by: anna });
    };
    return { anna, bob, companyId, hers, second, bindingId, issueId, asks, does, writes, turn, start, stopped, recordMet, next, part, partDone, partStep, herTurn, github };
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
    "a record that was in order before she asked": async s => { await s.recordMet(); await s.asks(s.anna); return s.start("issue_assignment_recovery"); },
    "a record that she settled herself": async s => { await s.recordMet(s.anna); return s.start("issue_dependency_resolved", { payload: { mutation: "coordination.requirement_satisfied" } }); },
    "a part of the task that she stopped": s => s.stopped({ actorType: "user", actorId: s.anna }),
    "a part of the task that the server stopped": s => s.stopped({ actorType: "system", actorId: null }),
    "a part of hers that can't go on, with the server's notice as it really comes": async s => {
      const id = await s.part({ createdByUserId: s.anna }), commentId = await s.writes({ authorType: "system" });
      return s.start("issue_commented", { payload: { commentId, stoppedBy: { actorType: "system", actorId: null } }, context: { wakeCommentId: commentId, childIssueId: id }, by: "native-status-wake-dispatch:" + randomUUID() });
    },
    "a part that she made herself": async s => s.partDone(await s.part({ createdByUserId: s.anna })),
    "a part that her agent made while it worked for her": async s => s.partDone(await s.herTurn(() => s.part({ createdByAgentId: s.hers }))),
    "a teammate's part that was there when she asked": async s => { const id = await s.part({ createdByUserId: s.bob }); await s.asks(s.anna); return s.partDone(id); },
    "a teammate's part that she opened again": async s => { const id = await s.part({ createdByUserId: s.bob }); await s.partStep(id, s.anna, { reopened: true, reopenedFrom: "done" }); return s.partDone(id); },
    "the server's own look at whether the task still moves": async s => s.partDone(await s.part({ originKind: "task_watchdog" })),
    "her own message on GitHub": s => s.github({}),
    "what she asked for after an email": async s => { await s.start("email_received", { payload: { commentId: await s.writes({ authorType: "system" }) }, by: "agentmail" }); await new Promise(resolve => setTimeout(resolve, 5)); await s.does("user", s.anna, "issue.updated", { changes: { status: { from: "done", to: "todo" } } });
      await db.update(activityLog).set({ createdAt: new Date() }).where(and(eq(activityLog.companyId, s.companyId), eq(activityLog.actorId, s.anna))); return s.start("issue_assignment_recovery"); },
  };
  const refused: Record<string, (s: Scene) => Promise<string[]>> = {
    "a part of the task that a teammate stopped": s => s.stopped({ actorType: "user", actorId: s.bob }),
    "a part that was stopped, and nobody knows by whom": s => s.stopped(),
    "a part that a teammate put under her task": async s => s.partDone(await s.part({ createdByUserId: s.bob })),
    "a part that a teammate's agent put under her task": async s => {
      const [his] = await db.insert(agents).values({ companyId: s.companyId, name: "Bob's Smarty", role: "general", status: "idle", adapterType: "process", createdByUserId: s.bob }).returning();
      return s.partDone(await s.part({ createdByAgentId: his!.id }));
    },
    "a part that nobody knows who made": async s => s.partDone(await s.part({})),
    "a part of hers that a teammate opened again": async s => { const id = await s.part({ createdByUserId: s.anna }); await s.partStep(id, s.bob, { changes: { status: { from: "done", to: "todo" } } }); return s.partDone(id); },
    "a task that a teammate moved under hers": async s => { const id = await s.part({ createdByUserId: s.anna }); await s.partStep(id, s.bob, { changes: { parentId: { from: null, to: s.issueId } } }); return s.partDone(id); },
    "a teammate's part that the server had to stop": async s => {
      const id = await s.part({ createdByUserId: s.bob }), commentId = await s.writes({ authorType: "system" });
      return s.start("issue_commented", { payload: { commentId, stoppedBy: { actorType: "system", actorId: null } }, context: { wakeCommentId: commentId, childIssueId: id }, by: "native-status-wake-dispatch:" + randomUUID() });
    },
    "a task that a teammate made hers wait for": async s => {
      const id = await s.part({ createdByUserId: s.anna });
      await db.insert(issueRelations).values({ companyId: s.companyId, issueId: id, relatedIssueId: s.issueId, type: "blocks", createdByUserId: s.bob, createdAt: s.next() });
      return s.start("issue_blockers_resolved", { payload: { resolvedBlockerIssueId: id }, by: "native-status-wake-dispatch:" + randomUUID() });
    },
    "what the server carries on after a teammate made her task wait": async s => {
      const id = await s.part({ createdByUserId: s.bob });
      await db.insert(issueRelations).values({ companyId: s.companyId, issueId: id, relatedIssueId: s.issueId, type: "blocks", createdByUserId: s.bob, createdAt: s.next() });
      return s.start("issue_assignment_recovery");
    },
    "a pull request on GitHub that comes in her name": s => s.github({ githubAutomatic: { context: {} } }),
    "an issue on GitHub that comes in her name": s => s.github({ githubIssue: { context: {} } }),
    "what the server carries on after such an event": async s => { await s.github({ githubAutomatic: { context: {} } }); return s.start("issue_assignment_recovery"); },
    "a record that let the task go on": async s => { await s.recordMet(); return s.start("issue_dependency_resolved", { payload: { mutation: "coordination.requirement_satisfied" } }); },
    "a record that a teammate settled, without a word to the agent": async s => { await s.recordMet(s.bob); return s.start("issue_assignment_recovery"); },
    "a move to another project by a teammate": async s => { await s.does("user", s.bob, "issue.updated", { changes: { projectId: { from: null, to: randomUUID() } } }); return s.start("issue_assignment_recovery"); },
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

  // Whoever holds a key of an agent can act as that agent, also while it works for her.
  const holders: Array<[string, string, (s: Scene) => Partial<typeof agentApiKeys.$inferInsert>]> = [
    ["counts", "only she holds a key of it", s => ({ responsibleUserId: s.anna })],
    ["doesn't count", "a teammate holds a key of it", s => ({ responsibleUserId: s.bob })],
    ["doesn't count", "nobody knows whose key of it there is", () => ({ responsibleUserId: null })],
    ["counts", "a teammate's key of it had ended before", s => ({ responsibleUserId: s.bob, revokedAt: new Date(Date.now() - 3_600_000) })],
    ["counts", "a teammate's key of it had run out before", s => ({ responsibleUserId: s.bob, expiresAt: new Date(Date.now() - 3_600_000) })],
  ];
  for (const [counts, why, key] of holders) it(`${counts} what her second agent does while it works for her, if ${why}`, async () => {
    const s = await scene(), wake = await s.asks(s.anna, "issue_assigned", "completed", s.second), startedAt = s.next();
    await db.insert(agentApiKeys).values({ companyId: s.companyId, agentId: s.second, name: "Key", keyHash: randomUUID(), createdAt: new Date(Date.now() - 7_200_000), ...key(s) });
    await s.turn(s.second, wake.id, {}, { status: "running", startedAt });
    await s.does("agent", s.second, "issue.updated", { changes: { status: { from: "done", to: "todo" } } });
    expect(await s.start("issue_assignment_recovery")).toEqual(Array(3).fill(counts === "counts" ? "hers" : "refused"));
  });
  it("doesn't count what her second agent does while a teammate's own program works as that agent", async () => {
    const s = await scene(), wake = await s.asks(s.anna, "issue_assigned", "completed", s.second), startedAt = s.next(), now = new Date(Date.now() - 7_200_000);
    await db.insert(museAgentBindings).values({ kind: "muse", companyId: s.companyId, agentId: s.second, operatorId: s.bob, pairedAt: now, receiverContactAt: now, status: "ready", createdAt: now });
    await s.turn(s.second, wake.id, {}, { status: "running", startedAt });
    await s.does("agent", s.second, "issue.updated", { changes: { status: { from: "done", to: "todo" } } });
    expect(await s.start("issue_assignment_recovery")).toEqual(Array(3).fill("refused"));
  });

  // Only what passed the last check goes out to the computer, and the offer says which rules that were. Older offers say nothing, or another number.
  const long: Array<[string, "anna" | "bob", "hers" | "second", rules?: number]> = [["carries on her long work on her computer", "anna", "hers", OWNER_RULES],
    ["carries on her long work that her computer took before the rules had a number", "anna", "hers"], ["doesn't trust what her computer took before the rules had a number", "bob", "hers"],
    ["doesn't trust what her computer took under earlier rules", "bob", "hers", OWNER_RULES - 1],
    ["carries on her long work of an agent on the server", "anna", "second"], ["finds the teammate at the beginning of long work", "bob", "second"]];
  for (const [name, who, by, rules] of long) it(`${name}: the agent handed on to itself thirty times`, async () => {
    const s = await scene();
    let wake = await s.asks(s[who], "issue_assigned", "completed", s[by]);
    for (let part = 0; part < 30; part += 1) {
      const startedAt = s.next(), run = await s.turn(s[by], wake.id, {}, { status: "succeeded", startedAt, finishedAt: new Date(startedAt.getTime() + 1_500) });
      if (by === "hers") {
        const [work] = await db.insert(museRunnerAssignments).values({ companyId: s.companyId, bindingId: s.bindingId, bindingGeneration: 1, runId: run.id, agentId: s.hers, normalizedSessionId: "s", turnId: run.id,
          controllerGeneration: 1, catalogDigest: "d", status: "settled", projection: {}, acceptBy: startedAt, expiresAt: startedAt, claimedAt: startedAt }).returning();
        await db.insert(museMailboxItems).values({ companyId: s.companyId, bindingId: s.bindingId, bindingGeneration: 1, assignmentId: work!.id, kind: "assignment", sourceEventId: randomUUID(),
          references: { assignmentId: work!.id, runId: run.id, revision: 1, ...(rules === undefined ? {} : { ownerRules: rules }) } });
      }
      wake = (await db.insert(agentWakeupRequests).values({ companyId: s.companyId, agentId: part === 29 ? s.hers : s[by], payload: { issueId: s.issueId }, source: "assignment", reason: "issue_assigned", status: "completed",
        requestedByActorType: "agent", requestedByActorId: s[by], requestedAt: s.next() }).returning())[0]!;
    }
    expect(await s.start("issue_continuation_needed")).toEqual(Array(3).fill(who === "anna" ? "hers" : "refused"));
  });
});

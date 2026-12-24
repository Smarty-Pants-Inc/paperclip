// Fork: somebody writes on the task while a GitHub message is on its way into the running turn. Real queue, inbound worker,
// PostgreSQL, comment route, executor and Runner. Only the model, the sandbox provider and the check of GitHub's own access are
// stand-ins. Each moment is held open: nothing here depends on which side is faster.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals, companyMemberships,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, runIdentityContexts, toolApplications, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createInboundWakeups } from "../chat-channels/inbound/wakeups.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { instanceSettingsService } from "../instance-settings.js";

const GITHUB = "The pull request has a new commit.";
const WORDS = "And April, please.";

describeEmbeddedPostgres("a message written while a GitHub message is on its way into the turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>), leave: undefined | (() => Promise<void>), ben: string;
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    leave = undefined;
    t = await refusingSandboxTask(fixture);
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
    ben = randomUUID();
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "owner" });
  });
  afterEach(async () => { await t?.release("answer"); await t?.release("steer"); await leave?.(); await stopSignals?.(); await t?.close(); });

  const nameOf = (id: string | null) => id === t.owner ? "Anna" : id === ben ? "Ben" : id ? "other" : "nobody";

  /** Anna's turn runs on. */
  async function annasTurn() {
    await t.hold("answer");
    void t.say("Check March.", {}).then(() => t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const [run] = await t.runs();
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run!.id))).map(event => event.type), { timeout: 15_000 }).toContain("turn.started");
    return run!;
  }

  /** Anna's comment on GitHub, as the inbound worker gets it. The worker asks for GitHub's access before it chooses the turn and
   * again before it marks the message as on its way: `before` runs ahead of that question, while the worker holds no lock. */
  async function fromGitHub(run: { id: string }, before: (question: "choose" | "mark") => Promise<void>) {
    const { companyId, issueId, agentId, owner } = t;
    const [application] = await t.db.insert(toolApplications).values({ companyId, name: `GitHub ${randomUUID()}`, type: "mcp_http" }).returning();
    const [connection] = await t.db.insert(toolConnections).values({ companyId, applicationId: application!.id, uid: randomUUID(), name: "GitHub",
      transport: "rest_api", enabled: false } as never).returning();
    const [endpoint] = await t.db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "github", publicId: randomUUID(),
      assignedAgentId: agentId, status: "active" }).returning();
    const [principal] = await t.db.insert(chatExternalPrincipals).values({ companyId, provider: "github", providerAccountId: "installation",
      externalId: randomUUID(), kind: "user" }).returning();
    const [conversation] = await t.db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId, externalConversationId: "example/repository",
      externalThreadId: "github:example/repository:1", externalLabel: "PR #1", state: "active" }).returning();
    const [delivery] = await t.db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id, conversationId: conversation!.id, principalId: principal!.id,
      providerEventId: randomUUID(), deduplicationKey: randomUUID(), eventKind: "message", state: "processed", normalizedEvent: {} }).returning();
    await t.db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('chatConversationId', ${conversation!.id}::text) where id = ${run.id}`);
    const [comment] = await t.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: GITHUB }).returning();
    const [action] = await t.db.insert(chatActions).values({ companyId, endpointId: endpoint!.id, conversationId: conversation!.id, deliveryId: delivery!.id,
      principalId: principal!.id, kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${delivery!.id}`, status: "issued", updatedAt: new Date(),
      payload: { version: 1, agentId, issueId, commentId: comment!.id, sessionGeneration: conversation!.sessionGeneration,
        requestedByActorType: "user", requestedByActorId: owner } }).returning();
    const saved = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, action!.id)))[0];
    const asked = { choose: false, mark: false };
    const worker = createInboundWakeups(t.db, { authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx: any, source: any) => {
        // The admission asks too, before there is a saved wake. From then on the questions are the sender's.
        const reserved = async () => (await t.db.select({ id: runIdentityContexts.id }).from(runIdentityContexts).where(eq(runIdentityContexts.messageId, comment!.id))).length > 0;
        if ((await saved())?.status === "deferred_issue_execution") {
          const question = await reserved() ? "mark" as const : "choose" as const;
          if (!asked[question]) { asked[question] = true; await before(question); }
        }
        const [current] = await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
        const [now] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId));
        return { issue: current, endpoint, conversation, delivery: now, resource: null };
      }, attachmentOmissionDetail: () => null, isExternalActionAuthorizationChange: () => false,
      redactError: (error: any) => String(error), fetchImpl: async () => { throw new Error("unused"); }, heartbeat: t.heartbeat } as never);
    return { asked, saved, sent: worker.processInboundWakeup(delivery!.id).then(() => "ended", (error: any) => String(error?.stack ?? error)) };
  }

  /** Somebody writes on the task's page, and the server has saved the message for the agent. */
  async function writes(person: string) {
    const app = express();
    app.use(express.json(), (req, _res, next) => { (req as any).actor = { type: "board", userId: person, userName: null, userEmail: null, companyIds: [t.companyId],
      source: "session", isInstanceAdmin: false, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(`${fixture.current.runtimeRoot}/agent-api`)),
      { pluginWorkerManager: t.pluginWorkerManager }), errorHandler);
    const posted = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body: WORDS });
    expect(posted.status, JSON.stringify(posted.body)).toBe(201);
    await expect.poll(async () => (await t.db.execute(sql`select 1 from agent_wakeup_requests where payload::text like ${`%${posted.body.id}%`}`)).length,
      { timeout: 20_000 }).toBeGreaterThan(0);
  }

  /** The turn ends. Everything the server still has to do is done, and then what it does by itself from time to time. */
  async function finish() {
    await t.release("answer");
    let sweeps = 0;
    for (const end = Date.now() + 90_000; Date.now() < end && sweeps < 3;) {
      const runs = await t.drain();
      if (runs.every(run => !["queued", "running", "scheduled_retry"].includes(run.status))) {
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        sweeps++;
      }
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    return t.runs();
  }
  /** Another agent writes on the task. What it wrote has no saved request of its own once it has joined somebody else's. */
  async function agentWrites() {
    const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Cora", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: other!.id, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: other!.id,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  const places = async () => (await t.db.select({ person: runIdentityContexts.responsibleUserId, status: runIdentityContexts.status }).from(runIdentityContexts)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, runIdentityContexts.runId)).where(eq(heartbeatRuns.agentId, t.agentId)))
    .filter(place => place.status !== "rejected").map(place => nameOf(place.person));

  const moments = [["before GitHub's sender chooses the turn", "choose"], ["before GitHub's sender marks its message", "mark"], ["while the model has GitHub's message", "sent"]] as const;
  const requestOf = async (words: string) => (await t.db.select({ status: agentWakeupRequests.status, error: agentWakeupRequests.error, by: agentWakeupRequests.requestedByActorType })
    .from(agentWakeupRequests).innerJoin(issueComments, sql`${issueComments.id}::text = ${agentWakeupRequests.payload}->>'commentId'`)
    .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(issueComments.body, words))));
  const servers = [["on one server", false], ["on servers that share the work", true]] as const;
  describe.each(servers.flatMap(([where, shared]) => moments.map(([when, moment]) => [where, when, shared, moment] as const)))("%s, %s", (_where, _when, shared, moment) => {
    boxIt.each([["Ben", "takes", "the same turn"], ["Anna", "takes", "the same turn"], ["Ben", "takes", "the next turn"], ["Anna", "takes", "the next turn"],
      ["Another agent", "takes", "the same turn"], ["Ben", "refuses", "the next turn"]] as const)("%s's words, when the turn %s GitHub's message, go into %s", async (who, answer, into) => {
      if (shared) {
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
      }
      // With this setting a message on the task waits until somebody presses Steer, and nobody does. GitHub's message goes into the turn all the same.
      await instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: into === "the next turn" });
      const speaks = () => who === "Another agent" ? agentWrites() : writes(who === "Ben" ? ben : t.owner), run = await annasTurn(), refused = answer === "refuses";
      await t.hold("steer");
      if (refused) await t.refuseSteer();
      const github = await fromGitHub(run, async question => { if (question === moment) await speaks(); });
      if (moment === "sent") {
        await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
        await speaks();
      } else await expect.poll(() => github.asked[moment], { timeout: 30_000 }).toBe(true);
      await t.release("steer");
      expect(await github.sent).toBe("ended");
      const model = async () => (await t.model()).filter(e => e.event === "steer" || e.event === "turn")
        .map(e => `${e.event}: ${[GITHUB, WORDS].filter(words => e.text!.includes(words)).join(" + ")}`);
      if (into === "the same turn") await expect.poll(model, { timeout: 30_000 }).toEqual(["turn: ", `steer: ${GITHUB}`, `steer: ${WORDS}`]);
      const runs = await finish();
      const state = JSON.stringify({ runs: runs.map(row => [row.status, nameOf(row.responsibleUserId)]), places: await places(), model: await model(), request: await requestOf(WORDS) });
      process.stdout.write(`GM ${shared ? "shared" : "one"} ${moment} ${who} ${answer} ${into} ${state}\n`);
      expect(runs.every(row => row.status === "succeeded"), state).toBe(true);
      expect((await model()).filter(line => line.startsWith("steer") && line.includes(GITHUB)), state).toHaveLength(1);
      expect((await model()).filter(line => line.includes(WORDS)), state).toHaveLength(1);
      if (who !== "Another agent") expect(await places(), `the words go out in their writer's name: ${state}`).toContain(who);
      expect(runs.map(row => row.id === run.id), state).toEqual(into === "the same turn" ? [true] : [true, false]);
    }, 240_000);
  });
});

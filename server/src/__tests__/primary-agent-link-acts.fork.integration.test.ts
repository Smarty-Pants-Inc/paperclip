// test-budget:allow-standalone-db: two servers in one process, each with its own embedded database and 127.0.0.1 listener, talking real HTTP
//
// Acts over a link between one person's primary agents on two servers: a primary agent on server A reads and changes
// the model of the same person's primary agent on server B, and reads that agent's last run. Everything is driven
// through the servers' own entry points: instance admins sign in to make the links and turn the switches, people sign
// in to write in their chats and to stop their links, and each primary agent calls its own routes with the token of its
// live run. Server B is reached through a pass-through proxy at B's public address, which can drop one answer, so a
// lost answer happens on the real HTTP path. What each server stored is read back from its own routes and database.
import { fork } from "node:child_process";
import { createHash, generateKeyPairSync, randomBytes, randomUUID, sign, type KeyObject } from "node:crypto";
import { on, once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from "node:http";
import { createConnection, createServer as createTcpServer, type AddressInfo, type Server as TcpServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { and, desc, eq, gte, inArray, isNotNull, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it as everyCase, vi } from "vitest";
import {
  activityLog, activityPluginCallers, agentApiKeys, agentRuntimeState, agentSessionGoalActions, agentTaskSessions, agentWakeupRequests, agents, approvalComments, approvals, authUsers, builtInManagedResources, channels, companySecretBindings,
  chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals, chatMessageLinks,
  companies, companyMemberships, companySecretProposals, createDb, decisionEffectExecutions, decisions, heartbeatRunEvents, heartbeatRuns, instanceUserRoles, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, issues, primaryAgentLinkActs,
  primaryAgentLinkMessages, primaryAgentLinks, plugins, principalPermissionGrants, recordRequirements, responsibilityLinks, routines, routineTriggers, runIdentityContexts, toolActionRequests, toolApplications, toolConnections, toolInvocations, toolMcpAppViews, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { APPROVAL_STATUSES, ISSUE_THREAD_INTERACTION_KINDS, ISSUE_THREAD_INTERACTION_STATUSES } from "@paperclipai/shared";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createApp } from "../app.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { setCloudRuntimeConfigSnapshot } from "../services/cloud-runtime-config-snapshot.js";
import { issueService } from "../services/issues.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { finalizePublishedLowTrustPullRequest } from "../services/native-runtime/propose-pull-request-tool.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { withPluginInteractionOrigin } from "../services/plugin-interaction-context.js";
import { restoreHeldOnClosedCards } from "../services/steered-wake-release.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { inParts } from "./helpers/test-parts.fork.js";

const SESSION_HEADER = "x-test-session-user";
const EXCHANGE = "/api/primary-agent-link-exchange";
const M1 = "gpt-5.2";
const M2 = "gpt-5.4";
const M3 = "gpt-5.4-mini";
const env = {
  PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK: "true",
  PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
  PAPERCLIP_AGENT_JWT_SECRET: randomBytes(32).toString("hex"),
} as const;

type TestServer = {
  name: string; db: Db; app: Awaited<ReturnType<typeof createApp>>; origin: string; connectionString: string;
  directory: string; storage: ReturnType<typeof createStorageService>;
  /** While true, a read of this server's link keys gets no answer; everything else does. */
  keysAway: boolean;
  /** Starts another server process's app on the same database, as a restart does; returns how to stop it. */
  restart(): Promise<() => Promise<void>>;
  replica(connectionString?: string): Promise<{ app: TestServer["app"]; close(): Promise<void> }>;
  stop(): Promise<void>;
};

/**
 * A pass-through proxy at server B's public address; `dropNextActAnswer` lets B answer one act, then cuts the reply.
 * Both take the next run of an act, or its next status query only when the case says so.
 * `holdNextAct` keeps one act in transit, so A gets no answer and B sees it only when the test delivers it.
 * `beforeNextRun` takes a step while the next run of an act is on its way to B; its `copy` delivers that run a first time.
 * `statements` lists the signed statements that a company on A sent to B, as they went over the wire.
 * `holdNextStatusAnswer` keeps B's answer to the next status query until the returned `release` lets it go on to A.
 */
type Proxy = { origin: string; attempts(actId: string): string[]; statements(companyId: string): Array<Record<string, any>>; dropNextActAnswer(attempt?: "run" | "status"): void; dropNextHelloAnswer(): void; dropped(): number; holdNextAct(): void;
  deliverHeldAct(): Promise<{ status: number; body: any }>;
  /** Changes the answer to the next run of an act on its way back to A. */
  rewriteNextAnswer(change: (answer: Record<string, any>) => Record<string, any>): void;
  beforeNextRun(step: (copy: () => Promise<{ status: number; body: any }>) => Promise<unknown>): void;
  holdNextStatusAnswer(): Promise<{ result: string; release(): void }>; close(): Promise<void> };

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("acts over a link between a person's primary agents on two servers", () => {
  const previousEnv: Record<string, string | undefined> = {};
  // In 5 parts, or the file is too long for one CI job: the files with ".part-2" and so on in their names play the other cases.
  const it = inParts(everyCase, 5);
  let a: TestServer;
  let b: TestServer;
  let proxy: Proxy;
  let counter = 0;

  async function listen(server: TcpServer) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    return (server.address() as AddressInfo).port;
  }

  async function startProxy(): Promise<{ proxy: Proxy; setTarget(port: number): void }> {
    let target = 0;
    let dropNext: "run" | "status" | null = null;
    let dropHello = false;
    let droppedCount = 0;
    const attempts = new Map<string, string[]>();
    const statements: Array<Record<string, any>> = [];
    let holdNext = false;
    type SentAct = { assertion: string; body: Buffer };
    let held: SentAct | null = null;
    let beforeRun: Parameters<Proxy["beforeNextRun"]>[0] | null = null;
    let rewrite: Parameters<Proxy["rewriteNextAnswer"]>[0] | null = null;
    let statusAnswer: ((held: { result: string; release(): void }) => void) | null = null;
    const deliver = async (sent: SentAct) => {
      const res = await fetch(`http://127.0.0.1:${target}${EXCHANGE}`, { method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": sent.assertion }, body: new Uint8Array(sent.body) });
      return { status: res.status, body: await res.json() };
    };
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", async () => {
        const body = Buffer.concat(chunks);
        let isAct = false;
        let isHello = false;
        let isRun = false;
        if (req.url === EXCHANGE) {
          try {
            const envelope = JSON.parse(body.toString("utf8"));
            isAct = envelope.kind === "act";
            isHello = envelope.kind === "hello";
            isRun = isAct && envelope.attempt === "run";
            if (isAct) attempts.set(envelope.actId, [...(attempts.get(envelope.actId) ?? []), envelope.attempt]);
          } catch { isAct = false; }
        }
        const sent = { assertion: String(req.headers["paperclip-primary-agent-link-assertion"]), body };
        if (req.url === EXCHANGE) statements.push(JSON.parse(Buffer.from(sent.assertion.split(".")[1]!, "base64url").toString("utf8")));
        // Only a run: an earlier case's late status query would take the hook otherwise.
        if (isRun && holdNext) {
          holdNext = false;
          held = sent;
          res.socket?.destroy();
          return;
        }
        if (isRun && beforeRun) {
          const step = beforeRun;
          beforeRun = null;
          await step(() => deliver(sent));
        }
        const upstream = httpRequest({ host: "127.0.0.1", port: target, method: req.method, path: req.url, headers: req.headers }, (answer) => {
          const parts: Buffer[] = [];
          answer.on("data", (chunk: Buffer) => parts.push(chunk));
          answer.on("end", () => {
            if (isHello && dropHello) {
              dropHello = false;
              res.socket?.destroy();
              return;
            }
            if (isAct && dropNext === (isRun ? "run" : "status")) {
              // B ran the act and answered; the answer never reaches A.
              dropNext = null;
              droppedCount += 1;
              res.socket?.destroy();
              return;
            }
            if (isRun && rewrite) {
              const changed = Buffer.from(JSON.stringify(rewrite(JSON.parse(Buffer.concat(parts).toString("utf8")))));
              rewrite = null;
              res.writeHead(answer.statusCode ?? 502, { ...answer.headers, "content-length": String(changed.length) });
              res.end(changed);
              return;
            }
            const release = () => {
              res.writeHead(answer.statusCode ?? 502, answer.headers);
              res.end(Buffer.concat(parts));
            };
            if (isAct && !isRun && statusAnswer) {
              const held = statusAnswer;
              statusAnswer = null;
              held({ result: JSON.parse(Buffer.concat(parts).toString("utf8")).result, release });
              return;
            }
            release();
          });
        });
        upstream.on("error", () => { res.socket?.destroy(); });
        upstream.end(body);
      });
    });
    const port = await listen(server);
    return {
      setTarget: (value) => { target = value; },
      proxy: {
        origin: `http://127.0.0.1:${port}`,
        dropNextActAnswer: (attempt = "run") => { dropNext = attempt; },
        dropNextHelloAnswer: () => { dropHello = true; },
        dropped: () => droppedCount,
        attempts: (actId) => attempts.get(actId) ?? [],
        statements: (companyId) => statements.filter((claims) => claims.iss.includes(companyId)),
        holdNextAct: () => { holdNext = true; },
        deliverHeldAct: () => deliver(held!),
        beforeNextRun: (step) => { beforeRun = step; },
        rewriteNextAnswer: (change) => { rewrite = change; },
        holdNextStatusAnswer: () => new Promise((resolve) => { statusAnswer = resolve; }),
        close: async () => { server.closeAllConnections(); await new Promise<void>((resolve) => server.close(() => resolve())); },
      },
    };
  }

  async function startServer(name: string, publicOrigin?: string): Promise<TestServer & { port: number }> {
    const database = await startEmbeddedPostgresTestDatabase(`primary-agent-link-acts-${name}-`, { localOnly: true });
    const db = createDb(database.connectionString);
    const directory = await mkdtemp(join(tmpdir(), `primary-agent-link-acts-${name}-`));
    const http = createServer();
    const port = await listen(http);
    const origin = publicOrigin ?? `http://127.0.0.1:${port}`;
    const options = {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      // Exercise both server policies through real routes: B resets and A refuses.
      primaryAgentLinkSessionMode: name === "a" ? "refuse" : "reset",
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: names.get(userId) ?? "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    } as Parameters<typeof createApp>[1];
    const app = await createApp(db, options);
    await app.locals.bundledPluginsStartup;
    http.on("request", (req, res) => {
      if (server.keysAway && req.url?.endsWith("/jwks.json")) return void res.destroy();
      app(req, res);
    });
    const server: TestServer & { port: number } = {
      keysAway: false, name, db, app, origin, port, connectionString: database.connectionString, directory, storage: options.storageService,
      async restart(this: TestServer) {
        return (await this.replica()).close;
      },
      async replica(connectionString = database.connectionString) {
        const again = createDb(connectionString);
        const second = await createApp(again, options);
        await second.locals.bundledPluginsStartup;
        return {
          app: second,
          async close() {
            await second.locals.paperclipShutdown?.();
            await again.$client.end({ timeout: 5 });
          },
        };
      },
      async stop() {
        http.closeAllConnections();
        await new Promise<void>((resolve) => http.close(() => resolve()));
        await app.locals.paperclipShutdown?.();
        await db.$client.end({ timeout: 5 });
        await database.cleanup();
        await rm(directory, { recursive: true, force: true });
      },
    };
    return server;
  }

  // ---- Made-up people, companies and agents ----

  const names = new Map<string, string>();
  async function person(s: TestServer, label: string) {
    const id = `${label.toLowerCase()}-${randomUUID().slice(0, 8)}${label === "Token" ? "token" : ""}`;
    names.set(id, label);
    await s.db.insert(authUsers).values({ id, name: label, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    return id;
  }
  async function instanceAdmin(s: TestServer) {
    const id = await person(s, "Admin");
    await s.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    return id;
  }
  async function company(s: TestServer, name: string) {
    const id = randomUUID();
    await s.db.insert(companies).values({ id, name, issuePrefix: `X${id.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    return id;
  }
  async function member(s: TestServer, companyId: string, userId: string, role: "owner" | "operator" = "operator") {
    await s.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
  }
  /** An agent; when `primaryFor` names a person, it is that person's current primary agent in the company. */
  async function agent(s: TestServer, companyId: string, name: string, primaryFor?: string, runner = false) {
    const id = randomUUID();
    // No adapter runs here. An agent on server A takes wakes on demand but holds its one run slot with an earlier
    // run, so the heartbeat admits each wake and queues its run, and the test starts that run as the heartbeat would.
    await s.db.insert(agents).values({ id, companyId, name, role: "engineer", status: "idle",
      adapterType: runner ? "paperclip_runner" : "process", adapterConfig: runner ? { provider: "codex", model: M1 } : {},
      runtimeConfig: { heartbeat: runner ? { enabled: false, wakeOnDemand: false } : { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await s.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, membershipRole: "member", status: "active" })
      .onConflictDoNothing();
    if (!runner) {
      const slotTask = randomUUID();
      counter += 1;
      await s.db.insert(issues).values({ id: slotTask, companyId, issueNumber: 9000 + counter, identifier: `SLOT-${counter}`, title: "Earlier work",
        status: "in_progress", workMode: "standard", assigneeAgentId: id });
      const slotRun = randomUUID();
      await s.db.insert(heartbeatRuns).values({ id: slotRun, companyId, agentId: id, status: "running", invocationSource: "assignment",
        issueId: slotTask, startedAt: new Date(), contextSnapshot: { issueId: slotTask } });
      await s.db.update(issues).set({ executionRunId: slotRun, checkoutRunId: slotRun }).where(and(eq(issues.companyId, companyId), eq(issues.id, slotTask)));
    }
    if (primaryFor) {
      await s.db.insert(userCompanyPreferences).values({ companyId, userId: primaryFor, primaryAgentId: id, primaryAgentInitialized: true })
        .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    }
    return id;
  }
  /** The run's own token, as the server gives it to the adapter when the run starts. */
  async function runToken(s: TestServer, companyId: string, agentId: string, runId: string, responsibleUserId: string) {
    const [row] = await s.db.select({ adapterType: agents.adapterType }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    return createLocalAgentJwt(agentId, companyId, row!.adapterType, runId, responsibleUserId)!;
  }
  /** A stored key of the agent's, which names a run only in a header. */
  async function agentKey(s: TestServer, companyId: string, agentId: string, responsibleUserId: string) {
    const token = `agent-${randomUUID()}`;
    await s.db.insert(agentApiKeys).values({ companyId, agentId, name: "Run key", responsibleUserId,
      keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin: "http://localhost:3100" });

  /** An instance admin gives a member their role and the grant to configure agents, through the product's member route. */
  async function grantConfigure(s: TestServer, admin: string, companyId: string, userId: string, role: "owner" | "operator") {
    const members = await request(s.origin).get(`/api/companies/${companyId}/members`).set(asPerson(admin));
    expect(members.status, JSON.stringify(members.body)).toBe(200);
    const rows = (Array.isArray(members.body) ? members.body : members.body.members) as Array<{ id: string; principalId: string }>;
    const memberId = rows.find((row) => row.principalId === userId)!.id;
    const res = await request(s.origin).patch(`/api/companies/${companyId}/members/${memberId}/role-and-grants`).set(asPerson(admin))
      .send({ membershipRole: role, grants: [{ permissionKey: "agents:configure" }] });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  }

  /** The person's own chat with their primary agent, as the product keeps it. */
  async function chatOf(s: TestServer, companyId: string, agentId: string, userId: string) {
    const [existing] = await s.db.select().from(issues).where(and(eq(issues.companyId, companyId),
      eq(issues.conversationAgentId, agentId), eq(issues.conversationUserId, userId)));
    if (existing) return existing.id;
    const id = randomUUID();
    counter += 1;
    await s.db.insert(issues).values({ id, companyId, issueNumber: 5000 + counter, identifier: `CHAT-${counter}-${id.slice(0, 6)}`,
      title: "Chat", status: "todo", workMode: "standard", assigneeAgentId: agentId, visibility: "private",
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", responsibleUserId: userId });
    return id;
  }

  type Run = { runId: string; issueId: string; headers: Record<string, string> };

  /** Starts a run of the agent on the task, bound to the wake receipt, as the heartbeat leaves it when the run starts. */
  async function startRun(s: TestServer, input: { companyId: string; agentId: string; issueId: string; responsibleUserId: string | null;
    keyUserId: string; receiptId: string | null; context?: Record<string, unknown>; invocationSource?: string;
    sessionIdBefore?: string; acknowledged?: string; native?: boolean }): Promise<Run> {
    const runId = randomUUID();
    await s.db.insert(heartbeatRuns).values({ id: runId, companyId: input.companyId, agentId: input.agentId, status: "running",
      responsibleUserId: input.responsibleUserId, invocationSource: input.invocationSource ?? "on_demand", triggerDetail: "manual",
      issueId: input.issueId, wakeupRequestId: input.receiptId, startedAt: new Date(), sessionIdBefore: input.sessionIdBefore,
      ...(input.native && { runtimeMode: "native", nativeIssueId: input.issueId }),
      resultJson: input.acknowledged ? { queuedSteeringAcknowledgements: { [input.acknowledged]: {} } } : null,
      contextSnapshot: { issueId: input.issueId, taskKey: input.issueId, paperclipWake: { mcpAppContext: null }, ...input.context } });
    if (input.receiptId) {
      await s.db.update(agentWakeupRequests).set({ status: "claimed", runId, claimedAt: new Date() }).where(and(
        eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.receiptId)));
    }
    await s.db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(and(
      eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
    const token = await runToken(s, input.companyId, input.agentId, runId, input.keyUserId);
    return { runId, issueId: input.issueId, headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": runId } };
  }

  /** The wake receipt a delivered chat comment leaves, as the chat's delivery asks the heartbeat for it. */
  async function chatReceipt(s: TestServer, input: { companyId: string; agentId: string; issueId: string; commentId: string;
    byType?: string; byId: string | null; reason?: string; source?: string; key?: string }) {
    const key = input.key ?? `conversation-comment:${input.commentId}`;
    const [existing] = await s.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.idempotencyKey, key)));
    if (existing) return existing.id;
    const [row] = await s.db.insert(agentWakeupRequests).values({ companyId: input.companyId, agentId: input.agentId,
      source: input.source ?? "on_demand", triggerDetail: "manual", reason: input.reason ?? "issue_commented",
      payload: { issueId: input.issueId, commentId: input.commentId, _paperclipWakeContext: { source: "issue.comment" } }, status: "queued", idempotencyKey: key,
      requestedByActorType: input.byType ?? "user", requestedByActorId: input.byId }).returning();
    return row!.id;
  }

  // These histories must be present at admission. Seed them on a new run, never on top of a chat-created run.
  async function startChatWith(agentId: string, userId: string, issueId: string,
    history: { named?: string; acknowledged?: string; sessionIdBefore?: string }) {
    const commentId = randomUUID();
    await a.db.insert(issueComments).values({ companyId: w.oa, issueId, id: commentId, authorType: "user",
      authorUserId: userId, senderCredential: "session", body: "Check the other model." });
    const receiptId = await chatReceipt(a, { companyId: w.oa, agentId, issueId, commentId, byId: userId });
    return startRun(a, { companyId: w.oa, agentId, issueId, receiptId, responsibleUserId: userId, keyUserId: userId,
      context: { wakeCommentIds: history.named ? [commentId, history.named] : [commentId] },
      sessionIdBefore: history.sessionIdBefore, acknowledged: history.acknowledged });
  }

  async function evidence(run: Run) {
    const [record] = await a.db.select({ context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson,
      prior: heartbeatRuns.sessionIdBefore }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    const events = await a.db.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, w.oa), eq(heartbeatRunEvents.runId, run.runId))).orderBy(heartbeatRunEvents.seq);
    const identities = await a.db.select().from(runIdentityContexts).where(and(
      eq(runIdentityContexts.companyId, w.oa), eq(runIdentityContexts.runId, run.runId))).orderBy(runIdentityContexts.revision);
    return { record, events, identities };
  }

  /** A message sent through the server's comment route with the given sign-in. */
  async function writeAs(s: TestServer, headers: Record<string, string>, issueId: string) {
    const sent = await request(s.origin).post(`/api/issues/${issueId}/comments`).set(headers)
      .send({ body: "Please check the other company's agent.", clientRequestId: randomUUID() });
    expect(sent.status, JSON.stringify(sent.body)).toBe(201);
    return sent.body.id as string;
  }

  /**
   * The person writes in their own chat with their primary agent through the server's comment route; the run the
   * message starts is then the one that acts. `write` sends the message as the person in another way.
   */
  async function personMessageRun(s: TestServer, companyId: string, agentId: string, userId: string,
    write?: (issueId: string) => Promise<string>): Promise<Run & { commentId: string }> {
    const issueId = await chatOf(s, companyId, agentId, userId);
    // The chat's earlier turn has ended, as it has before a person writes again.
    await s.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "running")));
    await s.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const commentId = await (write ?? ((chat) => writeAs(s, asPerson(userId), chat)))(issueId);
    // The chat's delivery asked the heartbeat for a wake; the heartbeat admitted it and queued its run.
    const [receipt] = await s.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${commentId}`)));
    expect(receipt, "the chat delivery's wake receipt").toBeDefined();
    const [queued] = receipt?.runId ? await s.db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, receipt.runId))) : [];
    expect({ reason: receipt?.reason, by: receipt?.requestedByActorId, run: queued?.status, bound: queued?.wakeupRequestId })
      .toEqual({ reason: "issue_commented", by: userId, run: "queued", bound: receipt?.id });
    // It starts now, as the heartbeat starts a queued run when a slot frees.
    await s.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, queued!.id), eq(heartbeatRuns.status, "queued")));
    await s.db.update(issues).set({ status: "in_progress", executionRunId: queued!.id, checkoutRunId: queued!.id }).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const token = await runToken(s, companyId, agentId, queued!.id, userId);
    return { runId: queued!.id, issueId, commentId, headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": queued!.id } };
  }

  async function makeLink(s: TestServer, admin: string, companyId: string, userId: string, peer: { server: string; companyId: string; userId: string; companyName: string }) {
    const res = await request(s.origin).post(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin))
      .send({ userId, peer, checkedAt: new Date(Date.now() - 60_000).toISOString() });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    return res.body.link.id as string;
  }
  async function adminLink(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin));
    expect(res.status).toBe(200);
    return (res.body.links as Array<{ id: string; state: string }>).find((link) => link.id === linkId)!;
  }
  async function audit(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links/audit`).query({ linkId, limit: 500 }).set(asPerson(admin));
    expect(res.status).toBe(200);
    return { text: JSON.stringify(res.body), events: res.body.events as Array<Record<string, any>> };
  }
  async function configuration(s: TestServer, admin: string, agentId: string) {
    const res = await request(s.origin).get(`/api/agents/${agentId}/configuration`).set(asPerson(admin));
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    return res.body as { configurationRevision: string; adapterConfig: { model?: string }; status: string };
  }
  /**
   * The receiving half keeps each act statement's id for about 91 seconds and takes at most 20 at once. Before a test
   * that sends many acts on Pat's link, wait until the earlier tests' ids have expired from the receiving half's store.
   */
  async function quietLink(need: number, s: TestServer = b, half: string = w.pLinkB) {
    await vi.waitFor(async () => {
      const rows = await s.db.execute(sql`select count(*)::int as held from primary_agent_link_seen_statements
        where company_id in ${companiesOn(s)} and link_id = ${half} and kind = 'act' and expires_at > now()`) as unknown as Array<{ held: number }>;
      expect((rows[0]?.held ?? 0) + need).toBeLessThanOrEqual(18);
    }, { timeout: 120_000, interval: 1_000 });
  }
  const patOrigin = () => `Pat's Smarty on Acorn, over the link (${new URL(a.origin).host})`;
  const list = (s: TestServer, run: Run) => request(s.origin).get("/api/agents/me/primary-agent-links").set(run.headers);
  const act = (s: TestServer, run: Run, linkId: string, input: { operation: string; arguments?: Record<string, unknown>; idempotencyKey: string }) =>
    request(s.origin).post(`/api/agents/me/primary-agent-links/${linkId}/acts`).set(run.headers).send(input);
  /**
   * Fixture: while `step` runs, the database does `body` (PL/pgSQL) before each write of `table` that meets `when`, so that a step is held up,
   * goes missing or is an hour old in the first place. Nothing that was saved is changed afterwards.
   */
  async function whileDatabase<T>(s: TestServer, on: { table: string; write: string; when: string; body: string }, step: () => Promise<T>): Promise<T> {
    const name = `step_${randomUUID().replaceAll("-", "")}`;
    await s.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin ${on.body} return new; end $$`));
    await s.db.execute(sql.raw(`create trigger ${name} before ${on.write} on ${on.table} for each row when (${on.when}) execute function ${name}()`));
    try { return await step(); } finally { await s.db.execute(sql.raw(`drop trigger ${name} on ${on.table}; drop function ${name}()`)); }
  }
  /** The companies of a server that the cases share. A case with a company of its own names that. */
  const companiesOn = (s: TestServer) => s === a ? [w.oa, w.oa2] : [w.ob];
  async function inboundActs(linkId: string, companyId = w.ob) {
    expect(await b.db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.id, linkId)))).toHaveLength(1);
    return b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, companyId), eq(primaryAgentLinkActs.linkId, linkId), eq(primaryAgentLinkActs.direction, "inbound")));
  }
  /** B's own activity rows the acting primary agent wrote while an act ran, by act id. */
  async function activityOf(actId: string, companyId = w.ob) {
    return b.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), sql`${activityLog.details}->'viaPrimaryAgentLink'->>'actId' = ${actId}`));
  }

  // ---- The world ----
  const w = {} as {
    adminA: string; adminB: string;
    oa: string; ob: string;
    pA: string; qA: string; cyA: string; pB: string; qB: string;
    saP: string; saQ: string; saCy: string; worker: string;
    sbP: string; sbQ: string; unowned: string;
    pLinkA: string; pLinkB: string; qLinkA: string; qLinkB: string;
    oa2: string; sa2P: string; localLinkA: string; localLinkA2: string;
  };

  beforeAll(async () => {
    for (const [name, value] of Object.entries(env)) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    a = await startServer("a");
    const started = await startProxy();
    proxy = started.proxy;
    const serverB = await startServer("b", proxy.origin);
    started.setTarget(serverB.port);
    b = serverB;
    // These fixtures hold an artificial slot instead of running an adapter. Seed just
    // those queued turns at INSERT, never patch a stored snapshot. The process
    // case below has no slot and gets its wake only through real preparation.
    await a.db.execute(sql`create function seed_held_chat_turn() returns trigger language plpgsql as $$
      begin
        if exists (select 1 from heartbeat_runs r join issues i on i.id = r.issue_id and i.company_id = r.company_id
          where r.company_id = new.company_id and r.agent_id = new.agent_id and r.status = 'running'
            and i.title = 'Earlier work' and i.identifier like 'SLOT-%') then
          new.context_snapshot := jsonb_insert(new.context_snapshot, '{paperclipWake}', '{"mcpAppContext":null}'::jsonb);
        end if;
        return new;
      end $$`);
    await a.db.execute(sql`create trigger seed_held_chat_turn before insert on heartbeat_runs
      for each row when (new.status = 'queued' and not (new.context_snapshot ? 'paperclipWake'))
      execute function seed_held_chat_turn()`);
    w.adminA = await instanceAdmin(a);
    w.adminB = await instanceAdmin(b);
    for (const [s, admin] of [[a, w.adminA], [b, w.adminB]] as const) {
      const res = await request(s.origin).patch("/api/instance/settings/experimental").set(asPerson(admin)).send({ enablePrimaryAgentLinks: true });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
    }
    w.oa = await company(a, "Acorn");
    w.ob = await company(b, "Bluebird");
    w.pA = await person(a, "Pat");
    w.qA = await person(a, "Quinn");
    w.cyA = await person(a, "Cy");
    w.pB = await person(b, "Pat");
    w.qB = await person(b, "Quinn");
    await member(a, w.oa, w.pA, "owner");
    await member(a, w.oa, w.qA);
    await member(a, w.oa, w.cyA);
    // Pat joins Bluebird as an operator; an instance admin then makes Pat an owner with the grant to configure agents.
    await member(b, w.ob, w.pB);
    await member(b, w.ob, w.qB);
    w.saP = await agent(a, w.oa, "Pat's primary agent", w.pA);
    w.saQ = await agent(a, w.oa, "Quinn's primary agent", w.qA);
    w.saCy = await agent(a, w.oa, "Cy's primary agent", w.cyA);
    w.worker = await agent(a, w.oa, "Worker");
    w.sbP = await agent(b, w.ob, "Pat's primary agent in Bluebird", w.pB, true);
    w.sbQ = await agent(b, w.ob, "Quinn's primary agent in Bluebird", w.qB, true);
    w.unowned = await agent(b, w.ob, "Unowned test agent", undefined, true);
    // SB-Q holds an effective direct grant to configure agents, given through the product by an instance admin, since
    // what another person's primary agent may do is theirs or an instance admin's to change.
    await member(b, w.ob, w.adminB, "owner");
    // Pat and Quinn hold the grant to configure agents in Bluebird: the person's own ceiling then lets B's checks reach
    // the primary-agent rule.
    await grantConfigure(b, w.adminB, w.ob, w.pB, "owner");
    await grantConfigure(b, w.adminB, w.ob, w.qB, "operator");
    const granted = await request(b.origin).patch(`/api/agents/${w.sbQ}/permission-grants`).set(asPerson(w.adminB))
      .send({ permissionKey: "agents:configure", enabled: true });
    expect(granted.status, JSON.stringify(granted.body)).toBe(200);
    w.pLinkA = await makeLink(a, w.adminA, w.oa, w.pA, { server: b.origin, companyId: w.ob, userId: w.pB, companyName: "Bluebird" });
    w.pLinkB = await makeLink(b, w.adminB, w.ob, w.pB, { server: a.origin, companyId: w.oa, userId: w.pA, companyName: "Acorn" });
    w.qLinkA = await makeLink(a, w.adminA, w.oa, w.qA, { server: b.origin, companyId: w.ob, userId: w.qB, companyName: "Bluebird" });
    w.qLinkB = await makeLink(b, w.adminB, w.ob, w.qB, { server: a.origin, companyId: w.oa, userId: w.qA, companyName: "Acorn" });
    // Pat's link between two companies on server A: the same exchange, in process.
    w.oa2 = await company(a, "Aspen");
    await member(a, w.oa2, w.pA);
    await member(a, w.oa2, w.adminA, "owner");
    await grantConfigure(a, w.adminA, w.oa2, w.pA, "owner");
    w.sa2P = await agent(a, w.oa2, "Pat's primary agent in Aspen", w.pA, true);
    w.localLinkA = await makeLink(a, w.adminA, w.oa, w.pA, { server: a.origin, companyId: w.oa2, userId: w.pA, companyName: "Aspen" });
    w.localLinkA2 = await makeLink(a, w.adminA, w.oa2, w.pA, { server: a.origin, companyId: w.oa, userId: w.pA, companyName: "Acorn" });
    for (const [s, admin, companyId, linkId] of [
      [a, w.adminA, w.oa, w.pLinkA], [b, w.adminB, w.ob, w.pLinkB], [a, w.adminA, w.oa, w.qLinkA], [b, w.adminB, w.ob, w.qLinkB],
      [a, w.adminA, w.oa, w.localLinkA], [a, w.adminA, w.oa2, w.localLinkA2],
    ] as const) {
      expect((await adminLink(s, admin, companyId, linkId)).state).toBe("open");
    }
  }, 300_000);

  afterAll(async () => {
    await a?.stop();
    await b?.stop();
    await proxy?.close();
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  it("starts from two confirmed halves for each person, with the keys trusted at the make and the grants read back", async () => {
    const halves = [] as unknown[];
    for (const [s, admin, companyId, linkId] of [
      [a, w.adminA, w.oa, w.pLinkA], [b, w.adminB, w.ob, w.pLinkB], [a, w.adminA, w.oa, w.qLinkA], [b, w.adminB, w.ob, w.qLinkB],
    ] as const) {
      const half = await adminLink(s, admin, companyId, linkId) as any;
      halves.push([half.state, half.pairConfirmed, [...new Set((half.trustedKeys ?? []).map((key: any) => key.via))]]);
    }
    const grants = await b.db.execute(sql`select principal_type, principal_id from principal_permission_grants
      where company_id = ${w.ob} and permission_key = 'agents:configure'`) as unknown as Array<{ principal_type: string; principal_id: string }>;
    const holders = new Set(grants.map((row) => `${row.principal_type}:${row.principal_id}`));
    expect({
      halves,
      patGrant: holders.has(`user:${w.pB}`), quinnGrant: holders.has(`user:${w.qB}`), sbqGrant: holders.has(`agent:${w.sbQ}`),
      // The person's own ceiling is enforced on both test servers (no shadow mode set).
      ceilingMode: process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE ?? process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW ?? "enforce",
    }).toEqual({
      // The first half of each link got no confirmation at its make, since the other side had none yet, and read no key:
      // it recorded the key of the first statement it verified (the first pairing). The second half was confirmed at its
      // make and read the other company's keys then.
      halves: [["open", true, ["first_pairing"]], ["open", true, ["make"]], ["open", true, ["first_pairing"]], ["open", true, ["make"]]],
      patGrant: true, quinnGrant: true, sbqGrant: true, ceilingMode: "enforce",
    });
  }, 60_000);

  it("refuses both operations on another person's agent and an unowned agent before dispatch on B", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    for (const target of [w.sbP, w.unowned]) {
      const before = await configuration(b, w.adminB, target);
      for (const operation of ["agent.model.update", "agent.model.read"]) {
        const refused = await act(a, quinn, w.qLinkA, {
          operation, idempotencyKey: `other-${operation}-${target}`,
          arguments: operation === "agent.model.read" ? { agentId: target }
            : { agentId: target, model: M2, expectedConfigurationRevision: before.configurationRevision },
        });
        const refusal = { code: "act_target_not_mapped", reason: null };
        expect(refused.status).toBe(201);
        expect(refused.body).toMatchObject({ state: "settled", status: 403, result: null, refusal });
        const receipt = (await inboundActs(w.qLinkB)).find((row) => row.actId === refused.body.actId);
        expect(receipt).toMatchObject({ state: "settled", httpStatus: 403, agentId: w.sbQ, targetAgentId: target,
          projection: { refusal } });
        const record = (await audit(b, w.adminB, w.ob, w.qLinkB)).events.find((event) => event.actId === refused.body.actId);
        expect(record).toMatchObject({ event: "act_received", direction: "inbound", result: "refused", httpStatus: 403,
          reason: refusal.code, operation, primaryAgentId: w.sbQ });
        expect(await activityOf(refused.body.actId)).toEqual([]);
      }
      expect(await configuration(b, w.adminB, target)).toEqual(before);
      expect(before.adapterConfig.model).toBe(M1);
    }
    const own = await configuration(b, w.adminB, w.sbQ);
    const stale = await act(a, quinn, w.qLinkA, { operation: "agent.model.update", idempotencyKey: "stale-own",
      arguments: { agentId: w.sbQ, model: M2, expectedConfigurationRevision: "0".repeat(64) } });
    expect(stale.body).toMatchObject({ state: "settled", status: 409, result: null });
    expect(await configuration(b, w.adminB, w.sbQ)).toEqual(own);
  }, 120_000);

  it("refuses Quinn's own agent on server B the same change in its own run, on both builds", async () => {
    const issueId = randomUUID();
    counter += 1;
    await b.db.insert(issues).values({ id: issueId, companyId: w.ob, issueNumber: 7000 + counter, identifier: `BQ-${counter}`, title: "Change a model",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.sbQ, responsibleUserId: w.qB });
    const run = await startRun(b, { companyId: w.ob, agentId: w.sbQ, issueId, responsibleUserId: w.qB, keyUserId: w.qB, receiptId: null });
    const current = await configuration(b, w.adminB, w.sbP);
    const res = await request(b.origin).patch(`/api/agents/${w.sbP}`).set(run.headers)
      .send({ adapterConfig: { model: M2 }, expectedConfigurationRevision: current.configurationRevision });
    expect(res.status).toBe(403);
    expect(res.body).toMatchObject({ code: "RESPONSIBLE_USER_UNAUTHORIZED", details: { reason: "deny_primary_agent_owner" } });
  }, 60_000);

  it("reads Pat's agent on server B from Pat's own chat, and changes its model, recorded on both servers", async () => {
    await quietLink(6);
    // SB-P has a task session and runtime session state that a model change ends, and one earlier run on M1.
    const earlier = randomUUID();
    await b.db.insert(heartbeatRuns).values({ id: earlier, companyId: w.ob, agentId: w.sbP, status: "succeeded", invocationSource: "on_demand",
      startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000), usageJson: { model: M1 } });
    await b.db.insert(agentTaskSessions).values({ companyId: w.ob, agentId: w.sbP, adapterType: "paperclip_runner", taskKey: "earlier-task",
      sessionParamsJson: { sessionId: "made-up-session" }, lastRunId: earlier });
    await b.db.insert(agentRuntimeState).values({ agentId: w.sbP, companyId: w.ob, adapterType: "paperclip_runner", sessionId: "made-up-session",
      stateJson: { turn: 1 } }).onConflictDoNothing();
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const listed = await list(a, pat);
    expect(listed.status).toBe(200);
    expect(listed.body.links).toEqual([
      { linkId: w.pLinkA, peerCompanyLabel: "Bluebird", state: "open", threadIssueId: null },
      { linkId: w.localLinkA, peerCompanyLabel: "Aspen", state: "open", threadIssueId: null },
    ]);

    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-1" });
    expect(read.status, JSON.stringify(read.body)).toBe(201);
    expect(read.body, JSON.stringify(read.body)).toMatchObject({ state: "settled", status: 200, replayed: false,
      result: { agentId: w.sbP, model: M1, status: "idle" } });
    const revision = read.body.result.configurationRevision as string;
    expect(revision).toMatch(/^[0-9a-f]{64}$/);

    const changed = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-1",
      arguments: { model: M2, expectedConfigurationRevision: revision } });
    expect(changed.status, JSON.stringify(changed.body)).toBe(201);
    expect(changed.body).toMatchObject({ state: "settled", status: 200, replayed: false,
      result: { agentId: w.sbP, previousModel: M1, model: M2, unchanged: { provider: true, harness: true, binding: true } } });
    expect(changed.body.result.configurationRevision).not.toBe(revision);

    // Read back three ways: a fresh read over the link, B's own record and revision, and both audits.
    const again = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-2" });
    expect(again.body.result).toMatchObject({ agentId: w.sbP, model: M2, configurationRevision: changed.body.result.configurationRevision });
    expect((await configuration(b, w.adminB, w.sbP)).adapterConfig.model).toBe(M2);
    const revisions = await request(b.origin).get(`/api/agents/${w.sbP}/config-revisions`).set(asPerson(w.adminB));
    expect(revisions.body[0]).toMatchObject({ createdByAgentId: w.sbP, createdByUserId: null });
    const sent = (await audit(a, w.adminA, w.oa, w.pLinkA));
    const received = (await audit(b, w.adminB, w.ob, w.pLinkB));
    const rowA = sent.events.find((event) => event.actId === changed.body.actId);
    const rowB = received.events.find((event) => event.actId === changed.body.actId);
    expect(rowA).toMatchObject({ event: "act_sent", direction: "outbound", result: "settled", httpStatus: 200, operation: "agent.model.update",
      attempt: "run", userId: w.pA, primaryAgentId: w.saP, runId: pat.runId, taskId: pat.issueId, originCommentId: pat.commentId });
    expect(rowB).toMatchObject({ event: "act_received", direction: "inbound", result: "settled", httpStatus: 200, operation: "agent.model.update",
      attempt: "run", userId: w.pB, primaryAgentId: w.sbP, originLabel: patOrigin() });
    // The sending server gives no name of its own, and B shows none.
    expect(rowB).not.toHaveProperty("peerClaimedName");
    expect(rowA!.requestSha256).toBe(rowB!.requestSha256);
    expect(rowA!.localGeneration).toBe(rowB!.peerGeneration);
    // No body, model, statement or key in either audit.
    for (const text of [sent.text, received.text]) expect(text).not.toMatch(new RegExp(`${M2}|${M1}|eyJ|"kid"`));
    // B's own activity rows for the call name where it came from, from B's own half.
    const activity = await activityOf(changed.body.actId);
    expect(activity.map((row) => [row.action, row.actorType, row.actorId, (row.details as any).viaPrimaryAgentLink.origin]))
      .toEqual([["agent.updated", "agent", w.sbP, patOrigin()]]);
    // The model change ended SB-P's task sessions and runtime session state, as a change by hand does.
    expect(await b.db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, w.ob), eq(agentTaskSessions.agentId, w.sbP)))).toEqual([]);
    const [runtime] = await b.db.select().from(agentRuntimeState).where(and(eq(agentRuntimeState.companyId, w.ob), eq(agentRuntimeState.agentId, w.sbP)));
    expect(runtime?.sessionId ?? null).toBeNull();
    // The saved model is M2; the last run, from before the change, is still recorded as it ran, on M1.
    const [earlierRun] = await b.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.ob), eq(heartbeatRuns.id, earlier)));
    expect(earlierRun!.usageJson).toEqual({ model: M1 });
    // The answer went only into the calling run's record: nothing of it is in Pat's chat or any comment here.
    const comments = await a.db.select().from(issueComments).where(eq(issueComments.companyId, w.oa));
    expect(JSON.stringify(comments)).not.toContain(M2);
  }, 180_000);

  it("runs a repeated act once, settles a lost answer from B's receipt, and refuses another request under the same key", async () => {
    await quietLink(9);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-3" });
    const first = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-2",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(first.body).toMatchObject({ state: "settled", status: 200, replayed: false });
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-2",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(repeat.status).toBe(200);
    expect(repeat.body).toEqual({ ...first.body, replayed: true });
    expect((await activityOf(first.body.actId)).filter((row) => row.action === "agent.updated")).toHaveLength(1);

    // A lost answer: B runs the act, the reply is cut on the way back.
    const read2 = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-4" });
    proxy.dropNextActAnswer();
    const lost = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M2, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(proxy.dropped()).toBe(1);
    expect(lost.status, JSON.stringify(lost.body)).toBe(201);
    expect(lost.body).toMatchObject({ state: "outcome_unknown", status: null, result: null });
    const [onB] = (await inboundActs(w.pLinkB)).filter((row) => row.actId === lost.body.actId);
    expect(onB).toMatchObject({ state: "settled", httpStatus: 200 });
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M2, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(settled.body).toMatchObject({ actId: lost.body.actId, state: "settled", status: 200, result: { previousModel: M3, model: M2 } });
    expect((await activityOf(lost.body.actId)).filter((row) => row.action === "agent.updated")).toHaveLength(1);
    // The same key with another request.
    const conflict = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M1, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(conflict.status).toBe(409);
    expect(conflict.body.code).toBe("idempotency_conflict");
  }, 180_000);

  it("refuses an act on Pat's link from Quinn's run, before anything reaches B", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const res = await act(a, quinn, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "q-on-p" });
    expect(res.status).toBe(403);
    expect(res.body.code).toBe("not_link_person");
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
  }, 60_000);

  it("acts only from a run the person's own chat message started; each other start is refused with its own code", async () => {
    await quietLink(3);
    const cy = await personMessageRun(a, w.oa, w.saCy, w.cyA);
    expect((await list(a, cy)).body).toEqual({ links: [] });
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const read = (run: Run, key: string) => act(a, run, w.pLinkA, { operation: "agent.model.read", idempotencyKey: key });
    const outcomes: Record<string, unknown> = {};

    // A worker in a run for Pat.
    const workerTask = randomUUID();
    counter += 1;
    await a.db.insert(issues).values({ id: workerTask, companyId: w.oa, issueNumber: 8000 + counter, identifier: `W-${counter}`, title: "Work",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.worker, responsibleUserId: w.pA });
    const worker = await startRun(a, { companyId: w.oa, agentId: w.worker, issueId: workerTask, responsibleUserId: w.pA, keyUserId: w.pA, receiptId: null });
    outcomes.worker = (await read(worker, "w-1")).body.code;

    // Pat's agent on a task Quinn filed.
    const quinnsTask = randomUUID();
    counter += 1;
    await a.db.insert(issues).values({ id: quinnsTask, companyId: w.oa, issueNumber: 8000 + counter, identifier: `Q-${counter}`, title: "Quinn asks",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.saP, createdByUserId: w.qA, responsibleUserId: w.qA });
    const forQuinn = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: quinnsTask, responsibleUserId: w.qA, keyUserId: w.qA, receiptId: null });
    outcomes.taskQuinnFiled = (await read(forQuinn, "qf-1")).body.code;

    // Pat's chat, woken by Quinn's agent's comment.
    const chat = await chatOf(a, w.oa, w.saP, w.pA);
    const [peerComment] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: chat, body: "From Quinn's agent",
      authorType: "agent", authorAgentId: w.saQ }).returning();
    const peerReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: peerComment!.id, byType: "agent", byId: w.saQ });
    const peerWoken = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA, receiptId: peerReceipt,
      context: { wakeCommentIds: [peerComment!.id] } });
    outcomes.peerComment = (await read(peerWoken, "pc-1")).body.code;

    // A monitor wake, a continuation wake and a retry with no recorded origin, on Pat's chat.
    const monitorReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: randomUUID(), byType: "system", byId: null,
      reason: "issue_monitor_due", source: "automation", key: `monitor:${randomUUID()}` });
    outcomes.monitor = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: monitorReceipt }), "m-1")).body.code;
    const continuationReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: randomUUID(), byType: "system", byId: null,
      reason: "conversation_continuation", source: "automation", key: `continuation:${randomUUID()}` });
    outcomes.continuation = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: continuationReceipt }), "c-1")).body.code;
    outcomes.retry = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: null, context: { retryOfRunId: randomUUID() } }), "r-1")).body.code;

    // A run Pat's message started, into which Quinn's agent's comment was also delivered.
    const [late] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: chat, body: "Another message",
      authorType: "agent", authorAgentId: w.saQ }).returning();
    const mixed = await startChatWith(w.saP, w.pA, chat, { named: late!.id });
    outcomes.mixedInputs = (await read(mixed, "mx-1")).body.code;

    expect(outcomes).toEqual({
      worker: "not_a_primary_agent", taskQuinnFiled: "responsible_person_mismatch", peerComment: "origin_not_person",
      monitor: "origin_not_person", continuation: "origin_not_person", retry: "origin_unproven", mixedInputs: "origin_mixed",
    });
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
    // The control: Pat's fresh message starts a run that acts.
    const fresh = await personMessageRun(a, w.oa, w.saP, w.pA);
    expect((await read(fresh, "fresh-1")).body).toMatchObject({ state: "settled", status: 200, result: { agentId: w.sbP } });
    expect((await list(a, cy)).body).toEqual({ links: [] });
  }, 180_000);

  it("stops at every stop, tells A's own refusal from B's, and lets only a model change through while SB-P is paused", async () => {
    await quietLink(12);
    let n = 0;
    const readNow = async () => act(a, await personMessageRun(a, w.oa, w.saP, w.pA), w.pLinkA, { operation: "agent.model.read", idempotencyKey: `stop-${n += 1}` });
    // Where the refusal came from: A's own (a code on A's answer, nothing reaches B) or B's at the exchange (a settled refusal).
    const where = (res: { body: any }) => res.body.code ? ["A", res.body.code] : ["B", res.body.state, res.body.refusal?.code];
    const reconfirm = async () => {
      await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/${w.pLinkA}/reissue`).set(asPerson(w.adminA)).send({});
      expect((await adminLink(a, w.adminA, w.oa, w.pLinkA)).state).toBe("open");
    };
    const seen: Record<string, unknown> = {};
    // Pat's own Stop on A: A refuses at once, nothing reaches B.
    const countBefore = (await inboundActs(w.pLinkB)).length;
    expect((await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/me/${w.pLinkA}/stop`).set(asPerson(w.pA)).send({})).status).toBe(200);
    seen.patStopA = where(await readNow());
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
    expect((await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/me/${w.pLinkA}/restart`).set(asPerson(w.pA)).send({})).status).toBe(200);
    await reconfirm();
    // Pat's own Stop on B: B refuses the exchange call.
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/me/${w.pLinkB}/stop`).set(asPerson(w.pB)).send({})).status).toBe(200);
    // B tells A of the stop once, so A refuses at once and nothing reaches B.
    const bRowsBefore = (await inboundActs(w.pLinkB)).length;
    seen.patStopB = where(await readNow());
    expect((await inboundActs(w.pLinkB)).length).toBe(bRowsBefore);
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/me/${w.pLinkB}/restart`).set(asPerson(w.pB)).send({})).status).toBe(200);
    await reconfirm();
    // Bluebird's own setting off.
    expect((await request(b.app).put(`/api/companies/${w.ob}/primary-agents-cross-company`).set(asPerson(w.pB)).send({ enabled: false })).status).toBe(200);
    // With contact off B sends nothing: A learns only from B's refusal at the exchange.
    seen.settingOff = where(await readNow());
    expect((await request(b.app).put(`/api/companies/${w.ob}/primary-agents-cross-company`).set(asPerson(w.pB)).send({ enabled: true })).status).toBe(200);
    await reconfirm();
    // B's kill switch.
    expect((await request(b.origin).patch("/api/instance/settings/general").set(asPerson(w.adminB)).send({ primaryAgentLinksStopped: true })).status).toBe(200);
    seen.killSwitch = where(await readNow());
    expect((await request(b.origin).patch("/api/instance/settings/general").set(asPerson(w.adminB)).send({ primaryAgentLinksStopped: false })).status).toBe(200);
    await reconfirm();
    // An admin's stop of B's half.
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-stop`).set(asPerson(w.adminB)).send({})).status).toBe(200);
    seen.adminStop = where(await readNow());
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-restart`).set(asPerson(w.adminB)).send({})).status).toBe(200);
    await reconfirm();
    expect(seen).toEqual({
      patStopA: ["A", "link_stopped"],
      patStopB: ["A", "link_stopped"],
      settingOff: ["B", "settled", "paused"],
      killSwitch: ["B", "settled", "paused"],
      adminStop: ["A", "link_stopped"],
    });
    expect((await readNow()).body).toMatchObject({ state: "settled", status: 200 });

    // SB-P paused: a model change runs and wakes, resumes and re-budgets nothing; a read is refused as paused.
    // An instance admin on B pauses it, signed in (Pat's grants here are only the one this proof needs).
    const paused = await request(b.origin).post(`/api/agents/${w.sbP}/pause`).set(asPerson(w.adminB)).send({});
    expect(paused.status, JSON.stringify(paused.body)).toBe(200);
    const pausedBefore = await b.db.select().from(agents).where(and(eq(agents.companyId, w.ob), eq(agents.id, w.sbP)));
    const wakesBefore = (await b.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.ob), eq(agentWakeupRequests.agentId, w.sbP)))).length;
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const readPaused = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "paused-read" });
    const other = await configuration(b, w.adminB, w.unowned);
    const otherPaused = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "paused-other",
      arguments: { agentId: w.unowned, model: M3, expectedConfigurationRevision: other.configurationRevision } });
    const current = await configuration(b, w.adminB, w.sbP);
    const changePaused = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "paused-change",
      arguments: { model: M1, expectedConfigurationRevision: current.configurationRevision } });
    expect([readPaused.body.refusal?.code, otherPaused.body.refusal?.code]).toEqual(["receiver_agent_paused", "act_target_not_mapped"]);
    expect(changePaused.body).toMatchObject({ state: "settled", status: 200, result: { model: M1 } });
    const [pausedAfter] = await b.db.select().from(agents).where(and(eq(agents.companyId, w.ob), eq(agents.id, w.sbP)));
    expect({ status: pausedAfter!.status, budget: pausedAfter!.budgetMonthlyCents })
      .toEqual({ status: "paused", budget: pausedBefore[0]!.budgetMonthlyCents });
    expect((await b.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.ob), eq(agentWakeupRequests.agentId, w.sbP)))).length).toBe(wakesBefore);
    expect((await request(b.origin).post(`/api/agents/${w.sbP}/resume`).set(asPerson(w.adminB)).send({})).status).toBe(200);
  }, 300_000);

  it("lets a steer the person sent into the run their message started count as theirs", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    // Quinn writes again while the run is running, steering the message into that run.
    const steer = await request(a.origin).post(`/api/issues/${quinn.issueId}/comments`).set(asPerson(w.qA))
      .send({ body: "And read its model first.", clientRequestId: randomUUID(), chatDelivery: { mode: "steer", runId: quinn.runId } });
    expect(steer.status, JSON.stringify(steer.body)).toBe(201);
    // The server keeps the steered message's own request, asked for by Quinn.
    const [joined] = await a.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.agentId, w.saQ),
      eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${steer.body.id}`)));
    // No agent runs here to take it, so it still waits. This is the record the server writes once the agent has it.
    await steers(quinn, steer.body.id);
    const res = await act(a, quinn, w.qLinkA, { operation: "agent.model.read", idempotencyKey: "steered-read" });
    expect({ joined: [joined?.requestedByActorType, joined?.requestedByActorId === w.qA], state: res.body.state, status: res.body.status,
      agent: res.body.result?.agentId === w.sbQ })
      .toEqual({ joined: ["user", true], state: "settled", status: 200, agent: true });
  }, 60_000);

  it("answers the same on both paths: two servers over HTTP, and two companies on one server in process", async () => {
    await quietLink(7);
    type Path = { name: string; link: string; target: string; receiving: TestServer; receivingCompany: string; receivingHalf: string };
    const paths: Path[] = [
      { name: "http", link: w.pLinkA, target: w.sbP, receiving: b, receivingCompany: w.ob, receivingHalf: w.pLinkB },
      { name: "in_process", link: w.localLinkA, target: w.sa2P, receiving: a, receivingCompany: w.oa2, receivingHalf: w.localLinkA2 },
    ];
    const outcomes: Record<string, unknown> = {};
    for (const path of paths) {
      const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
      const key = (name: string) => `both-${path.name}-${name}`;
      const read = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("read") });
      // A refusal by the receiving route itself: a configuration revision that is no longer the saved one.
      const stale = await act(a, pat, path.link, { operation: "agent.model.update", idempotencyKey: key("stale"),
        arguments: { model: M3, expectedConfigurationRevision: "0".repeat(64) } });
      // A receiving handler that runs out of time: the receiving half is held for longer than the exchange waits.
      let release!: () => void;
      const released = new Promise<void>((resolve) => { release = resolve; });
      let held!: () => void;
      const holding = new Promise<void>((resolve) => { held = resolve; });
      const holder = path.receiving.db.transaction(async (tx) => {
        await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, path.receivingCompany), eq(primaryAgentLinks.id, path.receivingHalf))).for("update");
        held();
        await released;
      });
      await holding;
      const started = Date.now();
      const slow = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("slow") });
      const waited = Date.now() - started;
      release();
      await holder;
      // Once the half is free the receiving side runs and settles it; the sender learns it from a status query.
      await vi.waitFor(async () => {
        const [row] = await path.receiving.db.select().from(primaryAgentLinkActs).where(and(
          eq(primaryAgentLinkActs.companyId, path.receivingCompany), eq(primaryAgentLinkActs.actId, slow.body.actId), eq(primaryAgentLinkActs.direction, "inbound")));
        expect(row?.state).toBe("settled");
      }, { timeout: 30_000, interval: 250 });
      const settled = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("slow") });
      outcomes[path.name] = {
        read: [read.status, read.body.state, read.body.status, Object.keys(read.body.result ?? {}).sort(), read.body.result?.agentId === path.target],
        routeRefusal: [stale.status, stale.body.state, stale.body.status, stale.body.result],
        outOfTime: [slow.status, slow.body.state, slow.body.status, waited >= 14_000 && waited < 30_000],
        afterStatusQuery: [settled.status, settled.body.state, settled.body.status, settled.body.actId === slow.body.actId],
      };
    }
    expect(outcomes.in_process).toEqual(outcomes.http);
    expect(outcomes.http).toEqual({
      read: [201, "settled", 200, ["agentId", "configurationRevision", "model", "status", "updatedAt"], true],
      routeRefusal: [201, "settled", 409, null],
      outOfTime: [201, "outcome_unknown", null, true],
      afterStatusQuery: [200, "settled", 200, true],
    });
  }, 180_000);

  it("refuses oversized model projections before changing the saved model, over HTTP and in process", async () => {
    // Exercise both links before the emergency rotation retires the in-process link's trust.
    const outcomes = [];
    for (const [receiving, admin, link, half, target] of [
      [b, w.adminB, w.pLinkA, w.pLinkB, w.sbP],
      [a, w.adminA, w.localLinkA, w.localLinkA2, w.sa2P],
    ] as const) {
      await quietLink(2, receiving, half);
      const original = await configuration(receiving, admin, target);
      const saved = "large-model-" + "x".repeat(16_384);
      const set = await request(receiving.origin).patch(`/api/agents/${target}`).set(asPerson(admin))
        .send({ adapterConfig: { model: saved } });
      expect(set.status).toBe(200);
      const local = await configuration(receiving, admin, target);
      expect(local.adapterConfig.model).toBe(saved);
      const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
      const read = await act(a, pat, link, { operation: "agent.model.read", idempotencyKey: "large-read" });
      const change = await act(a, pat, link, { operation: "agent.model.update", idempotencyKey: "large-change",
        arguments: { model: M1, expectedConfigurationRevision: local.configurationRevision } });
      for (const answer of [read, change]) {
        const rows = (await receiptsOf(receiving, answer.body.actId)).filter((row) => row.direction === "inbound");
        outcomes.push([answer.body.state, answer.body.status, answer.body.refusal?.code, answer.body.result,
          rows.length, Buffer.byteLength(JSON.stringify(rows[0]?.projection ?? null))]);
      }
      outcomes.push((await configuration(receiving, admin, target)).adapterConfig.model === saved);
      const restored = await request(receiving.origin).patch(`/api/agents/${target}`).set(asPerson(admin))
        .send({ adapterConfig: { model: original.adapterConfig.model } });
      expect(restored.status).toBe(200);
    }
    const size = Buffer.byteLength(JSON.stringify({ refusal: { code: "act_projection_too_large", reason: null } }));
    const refusal = ["settled", 422, "act_projection_too_large", null, 1, size];
    expect(outcomes).toEqual([refusal, refusal, true, refusal, refusal, true]);
  }, 180_000);

  it("omits a result that fits the exchange but not the complete agent receipt", async () => {
    await quietLink(1, a, w.localLinkA2);
    const original = await configuration(a, w.adminA, w.sa2P);
    // This model is 15,972 bytes in UTF-8. Counting characters would miss the overflow.
    const model = "large-model-" + "é".repeat(7_980);
    const save = (value: string | undefined) => request(a.origin).patch(`/api/agents/${w.sa2P}`).set(asPerson(w.adminA))
      .send({ adapterConfig: { model: value } });
    expect((await save(model)).status).toBe(200);
    try {
      const run = await personMessageRun(a, w.oa, w.saP, w.pA);
      const input = { operation: "agent.model.read", idempotencyKey: "agent-reply-size" };
      const first = await act(a, run, w.localLinkA, input);
      expect(first.status).toBe(201);
      const { actId } = first.body;
      const rows = await receiptsOf(a, actId);
      const received = rows.find((row) => row.direction === "inbound");
      const sent = rows.find((row) => row.direction === "outbound");
      expect(received?.projection).toMatchObject({ result: { model } });
      expect(sent?.answerBytes).toBeLessThanOrEqual(16_384);
      const get = await readAct(run, w.localLinkA, actId);
      const repeat = await act(a, run, w.localLinkA, input);
      expect([get.status, repeat.status]).toEqual([200, 200]);
      for (const answer of [first, get, repeat]) {
        expect(Buffer.byteLength(answer.text)).toBeLessThanOrEqual(16_384);
        expect(answer.body).toMatchObject({ actId, state: "settled", status: 200, result: null, refusal: null,
          projectionOmitted: true, replayed: answer !== first });
      }
      expect(sent?.projection).toEqual({ result: null, projectionOmitted: true });
      expect(await auditRowsOf(a, actId)).toEqual([["act_received", "settled", 200], ["act_sent", "settled", 200]]);
    } finally {
      expect((await save(original.adapterConfig.model)).status).toBe(200);
    }
  }, 180_000);

  it("leaves B's act outcome_unknown when B stopped between the change and the settlement, and never applies it twice", async () => {
    await quietLink(12);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const crashed = async (key: string, model: string) => {
      const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: `${key}-read` });
      expect(read.body.state, JSON.stringify(read.body)).toBe("settled");
      proxy.dropNextActAnswer();
      // B's process stops after the change committed and before the act settled: its settlement never reaches the database.
      const sent = await whileDatabase(b, { table: "primary_agent_link_acts", write: "update", when: `old.company_id = '${w.ob}' and old.direction = 'inbound' and old.state = 'in_progress'`, body: "return null;" },
        () => act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: key, arguments: { model, expectedConfigurationRevision: read.body.result.configurationRevision } }));
      expect(sent.body.state).toBe("outcome_unknown");
      // Two minutes pass.
      const [left] = await b.db.update(primaryAgentLinkActs).set({ lastAttemptAt: new Date(Date.now() - 2 * 60_000) })
        .where(and(eq(primaryAgentLinkActs.companyId, w.ob), eq(primaryAgentLinkActs.actId, sent.body.actId), eq(primaryAgentLinkActs.direction, "inbound"))).returning();
      expect([left!.state, left!.projection]).toEqual(["in_progress", null]);
      return { sent, args: { model, expectedConfigurationRevision: read.body.result.configurationRevision } };
    };
    // At the next repeat: past the bound, B reads it as outcome_unknown and runs nothing.
    const first = await crashed("crash-1", M3);
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "crash-1", arguments: first.args });
    const [onB] = await b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, w.ob), eq(primaryAgentLinkActs.actId, first.sent.body.actId),
      eq(primaryAgentLinkActs.direction, "inbound")));
    const recordB = (await audit(b, w.adminB, w.ob, w.pLinkB)).events.find((event) => event.actId === first.sent.body.actId);
    // At server start: a restarted process finds the second one past its bound and records it as outcome_unknown.
    const second = await crashed("crash-2", M1);
    const stopRestarted = await b.restart();
    try {
      await vi.waitFor(async () => {
        const [row] = await b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, w.ob), eq(primaryAgentLinkActs.actId, second.sent.body.actId),
          eq(primaryAgentLinkActs.direction, "inbound")));
        expect(row?.state).toBe("outcome_unknown");
      }, { timeout: 30_000, interval: 250 });
    } finally {
      await stopRestarted();
    }
    const repeatSecond = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "crash-2", arguments: second.args });
    // The agent shows where it stands: each change applied once.
    const now = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "crash-read-after" });
    expect({
      repeat: [repeat.status, repeat.body.state, repeat.body.status],
      onB: onB!.state, recordB: recordB?.result,
      repeatSecond: [repeatSecond.body.state, repeatSecond.body.status],
      changes: [(await activityOf(first.sent.body.actId)).filter((row) => row.action === "agent.updated").length,
        (await activityOf(second.sent.body.actId)).filter((row) => row.action === "agent.updated").length],
      model: now.body.result.model,
    }).toEqual({
      repeat: [200, "outcome_unknown", null], onB: "outcome_unknown", recordB: "outcome_unknown",
      repeatSecond: ["outcome_unknown", null], changes: [1, 1], model: M1,
    });
  }, 180_000);

  // Exercise the in-process receiver before the emergency rotation below invalidates its trusted key.
  it("keeps a resume pointer on a receiver that refuses resets, and protects a goal without actions", async () => {
    await quietLink(2, a, w.localLinkA2);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const cfg = await configuration(a, w.adminA, w.sa2P);
    const sessions = () => a.db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, w.oa2), eq(agentTaskSessions.agentId, w.sa2P),
    )).orderBy(agentTaskSessions.id);
    for (const code of ["act_session_present", "act_goal_history_present"]) {
      const withGoal = code === "act_goal_history_present";
      const taskKey = withGoal ? "goal" : "resume";
      await a.db.insert(agentTaskSessions).values({
        companyId: w.oa2, agentId: w.sa2P, adapterType: "paperclip_runner", taskKey,
        sessionParamsJson: { sessionId: taskKey }, goalStatus: withGoal ? "active" : null,
      });
      const before = await sessions();
      const answer = await act(a, pat, w.localLinkA, { operation: "agent.model.update", idempotencyKey: code,
        arguments: { model: cfg.adapterConfig.model === M1 ? M2 : M1, expectedConfigurationRevision: cfg.configurationRevision } });
      expect(answer.body).toMatchObject({ status: 409, result: null, refusal: { code } });
      expect(await sessions()).toEqual(before);
      expect(await configuration(a, w.adminA, w.sa2P)).toEqual(cfg);
    }
  }, 180_000);

  it("keeps acts going across a planned rotation of A's link keys with no admin, and needs a re-issue after an emergency one", async () => {
    await quietLink(5);
    const trustedOnB = async () => (await b.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, w.pLinkB))))[0]!.trustedKeys ?? [];
    const rotate = (step: string) => request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/key-rotation`).set(asPerson(w.adminA)).send({ step });
    const readNow = async (key: string) => act(a, await personMessageRun(a, w.oa, w.saP, w.pA), w.pLinkA, { operation: "agent.model.read", idempotencyKey: key });
    const before = (await trustedOnB()).map((key) => key.kid);
    // Begin: the next key is published, and A says hello on the link at once, naming it.
    const begun = await rotate("begin");
    expect(begun.status, JSON.stringify(begun.body)).toBe(200);
    const vouched = (await trustedOnB()).find((key) => key.kid === begun.body.keyId);
    // The next key may sign only after 24 hours: refused now. The test then dates the next key's publication a day back.
    const early = await rotate("complete");
    await a.db.execute(sql`update primary_agent_link_signing_keys set created_at = now() - interval '25 hours'
      where company_id = ${w.oa} and status = 'next'`);
    const completed = await rotate("complete");
    const afterPlanned = await readNow("rotation-planned");
    // An emergency rotation: no trusted key vouched for the new one. Acts wait for a re-issue on B; then they pass.
    const emergency = await rotate("emergency");
    // B's admin stops and restarts its half, which drops B's cached copy of A's key set at once.
    await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-stop`).set(asPerson(w.adminB)).send({});
    await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-restart`).set(asPerson(w.adminB)).send({});
    const refusedAct = await readNow("rotation-emergency");
    const halfB = await adminLink(b, w.adminB, w.ob, w.pLinkB) as any;
    const reissued = await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/reissue`).set(asPerson(w.adminB)).send({});
    // A confirms again with B after the re-issue, then acts.
    await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/${w.pLinkA}/reissue`).set(asPerson(w.adminA)).send({});
    const afterReissue = await readNow("rotation-reissued");
    expect({
      vouched: vouched ? [vouched.via, before.includes(vouched.vouchedBy ?? "")] : null,
      early: [early.status, early.body.code],
      completed: [completed.status, completed.body.keyId === begun.body.keyId],
      afterPlanned: [afterPlanned.body.state, afterPlanned.body.status],
      emergency: emergency.status,
      refused: [refusedAct.body.state, refusedAct.body.refusal?.code, halfB.actsNeedReissue],
      reissued: [reissued.status, [...new Set((await trustedOnB()).map((key) => key.via))]],
      afterReissue: [afterReissue.body.state, afterReissue.body.status],
    }).toEqual({
      vouched: ["succession", true],
      early: [409, "workload_identity_rotation_not_ready"],
      completed: [200, true],
      afterPlanned: ["settled", 200],
      emergency: 200,
      refused: ["settled", "acts_need_reissue", true],
      reissued: [200, ["reissue"]],
      afterReissue: ["settled", 200],
    });
  }, 180_000);

  it("does not answer a card or an approval on B in this cut: such an act is refused by the act list, and B's state is unchanged", async () => {
    await quietLink(2);
    const [approval] = await b.db.insert(approvals).values({ companyId: w.ob, type: "hire_agent", requestedByAgentId: w.sbP, status: "pending",
      payload: { name: "Made-up hire" } }).returning();
    const issueId = await chatOf(b, w.ob, w.sbP, w.pB);
    const cards = `/api/issues/${issueId}/interactions`;
    const created = await request(b.origin).post(cards).set(asPerson(w.pB)).send({
      kind: "ask_user_questions", payload: { version: 1, questions: [{
        id: "scope", prompt: "Which changes?", selectionMode: "single",
        options: [{ id: "all", label: "All changes" }, { id: "selected", label: "Selected changes" }],
      }] },
    });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    expect(created.body).toMatchObject({ companyId: w.ob, issueId, status: "pending", result: null });
    const interactionId = created.body.id;
    const run = await personMessageRun(a, w.oa, w.saP, w.pA);
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const outcomes = [];
    for (const operation of ["approval.approve", "interaction.respond", "agent.key.create", "primary_agent_link.stop"]) {
      const args = operation === "interaction.respond" ? { issueId, interactionId, answer: "all" } : { approvalId: approval!.id };
      const res = await act(a, run, w.pLinkA, { operation, arguments: args, idempotencyKey: `not-listed-${operation}` });
      outcomes.push([operation, res.status, res.body.code]);
    }
    expect(outcomes).toEqual([
      ["approval.approve", 422, "operation_not_allowed"], ["interaction.respond", 422, "operation_not_allowed"],
      ["agent.key.create", 422, "operation_not_allowed"], ["primary_agent_link.stop", 422, "operation_not_allowed"],
    ]);
    const afterCards = await request(b.origin).get(cards).set(asPerson(w.pB)).expect(200);
    expect(afterCards.body).toContainEqual(expect.objectContaining({
      id: interactionId, companyId: w.ob, issueId, kind: "ask_user_questions", status: "pending", result: null,
    }));
    const [after] = await b.db.select().from(approvals).where(and(eq(approvals.companyId, w.ob), eq(approvals.id, approval!.id)));
    expect(after!.status).toBe("pending");
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
  }, 120_000);

  // ---- In this box only, where the test can sign: a made-up other server with keys of its own ----

  type Signer = { kid: string; privateKey: KeyObject; jwk: { x: string; y: string }; thumbprint: string };
  function newKey(): Signer {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const jwk = publicKey.export({ format: "jwk" }) as { x: string; y: string };
    const thumbprint = createHash("sha256").update(JSON.stringify({ crv: "P-256", kty: "EC", x: jwk.x, y: jwk.y })).digest("base64url");
    return { kid: `made-up-${randomUUID()}`, privateKey, jwk, thumbprint };
  }
  const requestHash = (operation: string, args: Record<string, unknown> = {}) =>
    createHash("sha256").update(`{"arguments":${JSON.stringify(args)},"operation":${JSON.stringify(operation)}}`).digest("hex");

  async function madeUpPeer() {
    let published: Signer[] = [newKey()];
    const companyId = randomUUID();
    const server = createServer((req, res) => {
      if (req.method === "GET" && req.url === `/oidc/companies/${companyId}/primary-agent-links/jwks.json`) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ keys: published.map((key) => ({ kty: "EC", crv: "P-256", x: key.jwk.x, y: key.jwk.y, kid: key.kid, alg: "ES256", use: "sig" })) }));
        return;
      }
      req.resume();
      req.on("end", () => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, state: "open", generation: 0, kinds: ["act", "hello", "stop"] }));
      });
    });
    const port = await listen(server);
    const base = `http://127.0.0.1:${port}`;
    const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
    function statement(key: Signer, input: { toUser: string; fromUser: string; kind: string; body: string; vouchFor?: Signer[] }) {
      const now = Math.floor(Date.now() / 1000);
      const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid: key.kid });
      const claims = part({
        iss: `${base}/oidc/companies/${companyId}/primary-agent-links`, sub: `primary-agent-link-user:${input.fromUser}`,
        aud: `${b.origin}${EXCHANGE}`, to_company: w.ob, to_user: input.toUser, kind: input.kind,
        body_sha256: createHash("sha256").update(input.body).digest("hex"), iat: now, nbf: now, exp: now + 60, jti: randomUUID(),
        ...(input.vouchFor ? { link_keys: input.vouchFor.map((next) => ({ kid: next.kid, thumbprint: next.thumbprint })) } : {}),
      });
      const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: key.privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
      return `${header}.${claims}.${signature}`;
    }
    async function post(assertion: string, body: string) {
      const res = await fetch(`${b.origin}${EXCHANGE}`, { method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": assertion }, body });
      return { status: res.status, body: await res.json().catch(() => null) as any };
    }
    return {
      base, companyId,
      keys: () => published,
      publish: (keys: Signer[]) => { published = keys; },
      statement, post,
      close: async () => { server.closeAllConnections(); await new Promise<void>((resolve) => server.close(() => resolve())); },
    };
  }

  it("checks an act's statement in stages, and trusts a key for acts only at the make, a re-issue or by a trusted key's signature", async () => {
    const peer = await madeUpPeer();
    try {
      const rae = await person(b, "Rae");
      await member(b, w.ob, rae);
      await grantConfigure(b, w.adminB, w.ob, rae, "operator");
      const raeAgent = await agent(b, w.ob, "Rae's primary agent", rae, true);
      const remoteRae = `remote-${randomUUID()}`;
      const linkId = await makeLink(b, w.adminB, w.ob, rae, { server: peer.base, companyId: peer.companyId, userId: remoteRae, companyName: "Juniper" });
      const half = async () => (await b.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, linkId))))[0]!;
      const k1 = peer.keys()[0]!;
      const results: Record<string, unknown> = {};
      // First pairing: the make recorded the key set at the half's address.
      results.firstPairing = (await half()).trustedKeys?.map((key) => [key.kid === k1.kid, key.via, key.thumbprint === k1.thumbprint]);
      const hello = () => JSON.stringify({ kind: "hello", generation: 0 });
      const sendHello = (key: Signer, vouchFor?: Signer[]) => { const body = hello(); return peer.post(peer.statement(key, { toUser: rae, fromUser: remoteRae, kind: "hello", body, vouchFor }), body); };
      expect((await sendHello(k1)).status).toBe(200);
      expect((await adminLink(b, w.adminB, w.ob, linkId)).state).toBe("open");
      const envelope = async (operation: string, extra: Record<string, unknown> = {}) => JSON.stringify({ kind: "act", generation: 0,
        peerGeneration: (await half()).stopGeneration, actId: randomUUID(), requestSha256: requestHash(operation), attempt: "run",
        operation, arguments: {}, ...extra });
      const sendAct = async (key: Signer, body: string) => peer.post(peer.statement(key, { toUser: rae, fromUser: remoteRae, kind: "act", body }), body);

      // A first act, signed with the trusted key: it runs, and B names where it came from from its own half.
      const body1 = await envelope("agent.model.read");
      const signed1 = peer.statement(k1, { toUser: rae, fromUser: remoteRae, kind: "act", body: body1 });
      const first = await peer.post(signed1, body1);
      results.trusted = [first.status, first.body?.result, first.body?.status, first.body?.projection?.agentId === raeAgent];
      // A status query for it runs nothing and answers its settlement; one for an act B never saw answers not_found.
      const actId1 = JSON.parse(body1).actId;
      const status = async (actId: string) => {
        const body = JSON.stringify({ kind: "act", generation: 0, peerGeneration: (await half()).stopGeneration, actId,
          requestSha256: requestHash("agent.model.read"), attempt: "status" });
        return (await sendAct(k1, body)).body?.result;
      };
      results.statusQueries = [await status(actId1), await status(randomUUID())];
      // The same statement again: refused as used. A body changed after signing: refused as not bound to it.
      results.usedTwice = [(await peer.post(signed1, body1)).status, (await peer.post(signed1, body1)).body?.code];
      const altered = body1.replace(`"actId":"${actId1}"`, `"actId":"${randomUUID()}"`);
      const changedBody = await peer.post(peer.statement(k1, { toUser: rae, fromUser: remoteRae, kind: "act", body: body1 }), altered);
      results.bodyChanged = [changedBody.status, changedBody.body?.code];
      // An envelope that claims another name for the sender: the envelope's rule for fields it does not list refuses
      // it, the name B shows stays built from its half, and the claimed name (with a marker in it) is stored nowhere.
      const marker = `claimed-name-marker-${randomUUID()}`;
      const named = await sendAct(k1, await envelope("agent.model.read", { senderName: `Someone else's agent ${marker}` }));
      results.named = [named.status, named.body?.code];
      // An operation that is not on the act list (answering an approval, in this cut): refused by the list, and recorded.
      const notListed = await sendAct(k1, await envelope("approval.approve"));
      results.notListed = [notListed.status, notListed.body?.status, notListed.body?.refusal?.code];
      // A model name that this server's own sender would not let out: one that is masked, or that changes when it is trimmed.
      results.modelNames = [];
      for (const model of [`sk-proj-${randomBytes(24).toString("hex")}`, " gpt-5.4 "]) {
        const args = { expectedConfigurationRevision: "0".repeat(64), model };
        const sent = await sendAct(k1, await envelope("agent.model.update", { arguments: args, requestSha256: requestHash("agent.model.update", args) }));
        (results.modelNames as unknown[]).push([sent.status, sent.body?.status, sent.body?.refusal?.code]);
      }
      // An operation off the list that carries the marker: refused by the list as before, and kept only as `unlisted`. The
      // same envelope again is answered from the receipt, and no receipt or audit row is added.
      const markedBody = await envelope(marker);
      const markedActId = JSON.parse(markedBody).actId as string;
      const marked = await sendAct(k1, markedBody);
      const kept = async () => {
        const receipts = await inboundActs(linkId);
        const events = (await audit(b, w.adminB, w.ob, linkId)).events;
        return {
          receipt: receipts.filter((row) => row.actId === markedActId).map((row) => row.operation),
          audit: events.filter((event) => event.actId === markedActId).map((event) => [event.event, event.operation]),
          counts: [receipts.length, events.length],
        };
      };
      const keptFirst = await kept();
      const markedAgain = await sendAct(k1, markedBody);
      const keptAgain = await kept();
      results.unlistedOperation = {
        first: [marked.status, marked.body?.result, marked.body?.status, marked.body?.refusal?.code, marked.body?.operation],
        stored: { receipt: keptFirst.receipt, audit: keptFirst.audit },
        again: [markedAgain.status, markedAgain.body?.result, markedAgain.body?.status, markedAgain.body?.refusal?.code,
          markedAgain.body?.operation, markedAgain.body?.replayed],
        nothingAdded: JSON.stringify(keptAgain) === JSON.stringify(keptFirst),
      };

      // A planned rotation, on a quiet link: the next key is published, the active key vouches for it by signature in a
      // hello, and acts continue on it after the switch with no admin.
      const k3 = newKey();
      peer.publish([k1, k3]);
      expect((await sendHello(k1, [k1, k3])).status).toBe(200);
      peer.publish([k3]);
      const rotated = await sendAct(k3, await envelope("agent.model.read"));
      results.plannedRotation = [rotated.status, rotated.body?.result];
      results.vouched = (await half()).trustedKeys?.find((key) => key.kid === k3.kid)?.vouchedBy === k1.kid;

      // An emergency rotation there: a key nobody trusted vouched for. A hello still verifies (by the address); an act
      // does not, the half's acts then wait for a re-issue, and the trusted key is refused too until then.
      const k2 = newKey();
      peer.publish([k2]);
      // An admin's stop and restart drop the cached key set, as after an emergency rotation.
      await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/admin-stop`).set(asPerson(w.adminB)).send({});
      await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/admin-restart`).set(asPerson(w.adminB)).send({});
      results.helloNewKey = (await sendHello(k2, [k2])).status;
      const untrusted = await sendAct(k2, await envelope("agent.model.read"));
      results.untrustedKey = [untrusted.status, untrusted.body?.code, (await adminLink(b, w.adminB, w.ob, linkId) as any).actsNeedReissue];
      peer.publish([k2, k3]);
      results.waitsForReissue = (await sendAct(k3, await envelope("agent.model.read"))).body?.code;

      // A re-issue records a new trust decision from the key set at the address; the old key is no longer trusted.
      peer.publish([k2]);
      expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/reissue`).set(asPerson(w.adminB)).send({})).status).toBe(200);
      results.reissuedTrust = (await half()).trustedKeys?.map((key) => [key.kid === k2.kid, key.via]);
      expect((await sendHello(k2)).status).toBe(200);
      const afterReissue = await sendAct(k2, await envelope("agent.model.read"));
      peer.publish([k2, k3]);
      const oldKey = await sendAct(k3, await envelope("agent.model.read"));
      results.afterReissue = [afterReissue.status, afterReissue.body?.result, oldKey.status, oldKey.body?.code];

      // Every table of B's database, every row read as text: the marker is in none of them.
      const tables = await b.db.execute(sql`select table_schema, table_name from information_schema.tables
        where table_type = 'BASE TABLE' and table_schema not in ('pg_catalog', 'information_schema')`) as unknown as
        Array<{ table_schema: string; table_name: string }>;
      expect(tables.length).toBeGreaterThan(100);
      const holding: string[] = [];
      for (const table of tables) {
        const rows = await b.db.execute(sql`select count(*)::int as n from ${sql.identifier(table.table_schema)}.${sql.identifier(table.table_name)} t
          where strpos(t::text, ${marker}) > 0`) as unknown as Array<{ n: number }>;
        if ((rows[0]?.n ?? 0) > 0) holding.push(`${table.table_schema}.${table.table_name}`);
      }
      results.markerHeldIn = holding;
      expect(results).toEqual({
        firstPairing: [[true, "make", true]],
        trusted: [200, "settled", 200, true],
        statusQueries: ["settled", "not_found"],
        usedTwice: [409, "statement_replayed"],
        bodyChanged: [401, "assertion_invalid"],
        named: [422, "envelope_invalid"],
        notListed: [200, 422, "operation_not_allowed"],
        modelNames: [[200, 422, "act_arguments_invalid"], [200, 422, "act_arguments_invalid"]],
        unlistedOperation: {
          first: [200, "settled", 422, "operation_not_allowed", "unlisted"],
          stored: { receipt: ["unlisted"], audit: [["act_received", "unlisted"]] },
          again: [200, "settled", 422, "operation_not_allowed", "unlisted", true],
          nothingAdded: true,
        },
        plannedRotation: [200, "settled"],
        vouched: true,
        helloNewKey: 200,
        untrustedKey: [401, "acts_need_reissue", true],
        waitsForReissue: "acts_need_reissue",
        reissuedTrust: [[true, "reissue"]],
        afterReissue: [200, "settled", 401, "acts_need_reissue"],
        markerHeldIn: [],
      });
      const recorded = await audit(b, w.adminB, w.ob, linkId);
      const acts = recorded.events.filter((event) => event.event === "act_received");
      const raeOrigin = `Rae's Smarty on Juniper, over the link (${new URL(peer.base).host})`;
      expect(acts.every((event) => event.originLabel === raeOrigin)).toBe(true);
      expect(acts.some((event) => "peerClaimedName" in event)).toBe(false);
      expect(acts.map((event) => event.result).sort()).toEqual(["refused", "refused", "refused", "refused", "settled", "settled", "settled"]);
      // One row when the emergency key was refused, and one when the old key was refused after the re-issue.
      expect(recorded.events.filter((event) => event.event === "acts_reissue_needed")).toHaveLength(2);

      // A burst: act statements beyond 20 current ones in the window are refused before anything is written, and a
      // stop sent then is still accepted.
      const burst: number[] = [];
      for (let index = 0; index < 21; index += 1) {
        const body = JSON.stringify({ kind: "act", generation: 0, peerGeneration: (await half()).stopGeneration, actId: randomUUID(),
          requestSha256: requestHash("agent.model.read"), attempt: "status" });
        burst.push((await sendAct(k2, body)).status);
      }
      const stop = JSON.stringify({ kind: "stop", generation: 0, refusal: "stopped" });
      const stopped = await peer.post(peer.statement(k2, { toUser: rae, fromUser: remoteRae, kind: "stop", body: stop }), stop);
      expect({ last: burst[burst.length - 1], limited: burst.filter((code) => code === 429).length >= 1, stop: stopped.status })
        .toEqual({ last: 429, limited: true, stop: 200 });
    } finally {
      await peer.close();
    }
  }, 180_000);

  // ---- Receipts past their retention ----

  const readAct = (run: Run, linkId: string, actId: string) =>
    request(a.origin).get(`/api/agents/me/primary-agent-links/${linkId}/acts/${actId}`).set(run.headers);
  async function receiptsOf(s: TestServer, actId: string) {
    return s.db.select().from(primaryAgentLinkActs).where(and(inArray(primaryAgentLinkActs.companyId, companiesOn(s)), eq(primaryAgentLinkActs.actId, actId)));
  }
  async function auditRowsOf(s: TestServer, actId: string, companies = companiesOn(s)) {
    const rows = await s.db.execute(sql`select event, result, http_status from primary_agent_link_audit_events
      where company_id in ${companies} and act_id = ${actId} order by event`) as unknown as Array<{ event: string; result: string; http_status: number | null }>;
    return rows.map((row) => [row.event, row.result, row.http_status]);
  }

  it("refuses a read and a repeat of an act past its receipt's retention, before and after the receipt is purged, and runs nothing", async () => {
    await quietLink(4);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" });
    expect(read.body, JSON.stringify(read.body)).toMatchObject({ state: "settled", status: 200, result: { agentId: w.sbP } });
    const actId = read.body.actId as string;
    const fresh = await readAct(pat, w.pLinkA, actId);
    // The receipt's stored expiry passes on both servers (dated back here; the clock-move run moves the servers' clock instead).
    await a.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 24 * 60 * 60_000) }).where(and(eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.actId, actId)));
    await b.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 24 * 60 * 60_000) }).where(and(eq(primaryAgentLinkActs.companyId, w.ob), eq(primaryAgentLinkActs.actId, actId)));
    const received = async () => (await b.db.execute(sql`select count(*)::int as n from primary_agent_link_audit_events
      where company_id = ${w.ob} and link_id = ${w.pLinkB} and event = 'act_received'`) as unknown as Array<{ n: number }>)[0]!.n;
    const receivedBefore = await received();
    const auditBefore = [await auditRowsOf(a, actId), await auditRowsOf(b, actId)];
    const shape = (res: { status: number; body: any }) => [res.status, res.body.code ?? null, res.body.details?.state ?? res.body.state ?? null,
      res.body.details?.status ?? res.body.status ?? null, "result" in res.body ? res.body.result : "no result"];
    const expired = { read: shape(await readAct(pat, w.pLinkA, actId)),
      repeat: shape(await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" })) };
    // A new act on the half purges what is past its retention, on each server; the audit rows stay.
    const next = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-next" });
    const purged = { receipts: [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length],
      audit: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)],
      read: shape(await readAct(pat, w.pLinkA, actId)),
      repeat: shape(await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" })) };
    expect({
      fresh: [fresh.status, fresh.body.result?.agentId === w.sbP], expired, next: [next.body.state, next.body.status], purged,
      // Nothing ran again: B took only the next act, and neither audit gained a row for this one.
      receivedAdded: (await received()) - receivedBefore,
      auditUnchanged: JSON.stringify(purged.audit) === JSON.stringify(auditBefore),
    }).toEqual({
      fresh: [200, true],
      expired: { read: [410, "act_receipt_expired", "settled", 200, "no result"], repeat: [410, "act_receipt_expired", "settled", 200, "no result"] },
      next: ["settled", 200],
      purged: {
        receipts: [0, 0],
        audit: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]],
        read: [410, "act_receipt_expired", "settled", 200, "no result"],
        repeat: [410, "act_receipt_expired", "settled", 200, "no result"],
      },
      receivedAdded: 1,
      auditUnchanged: true,
    });
  }, 120_000);

  it("stores the first status query's time with an unknown outcome, so a reader at server start finds the act", async () => {
    await quietLink(6);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "due-read" });
    proxy.dropNextActAnswer();
    const sentAt = Date.now();
    const lost = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "due-change",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(lost.body.state, JSON.stringify(lost.body)).toBe("outcome_unknown");
    // At once, before the first status query is due: the start-up reader's own query, on a new database handle.
    const fresh = createDb(a.connectionString);
    let found: Array<{ actId: string; nextStatusAt: Date | null }>;
    try {
      found = await fresh.select({ actId: primaryAgentLinkActs.actId, nextStatusAt: primaryAgentLinkActs.nextStatusAt })
        .from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.direction, "outbound"),
          eq(primaryAgentLinkActs.state, "outcome_unknown"), isNotNull(primaryAgentLinkActs.nextStatusAt),
          eq(primaryAgentLinkActs.actId, lost.body.actId)));
    } finally {
      await fresh.$client.end({ timeout: 5 });
    }
    const due = found[0]?.nextStatusAt?.getTime() ?? null;
    const [unknown] = await receiptsOf(a, lost.body.actId);
    expect(due! - unknown!.updatedAt.getTime()).toBe(5_000);
    // The status query then settles it from B's receipt, and the change ran once.
    await vi.waitFor(async () => {
      const [row] = await a.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.actId, lost.body.actId),
        eq(primaryAgentLinkActs.direction, "outbound")));
      expect(row?.state).toBe("settled");
    }, { timeout: 60_000, interval: 250 });
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "due-change",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect({
      dropped: proxy.dropped() >= 1,
      foundByStartReader: found.length,
      dueWithinFirstStep: due !== null && due > sentAt && due <= Date.now() + 5_000,
      settled: [settled.body.state, settled.body.status, settled.body.result?.model],
      changes: (await activityOf(lost.body.actId)).filter((row) => row.action === "agent.updated").length,
    }).toEqual({ dropped: true, foundByStartReader: 1, dueWithinFirstStep: true, settled: ["settled", 200, M3], changes: 1 });
  }, 120_000);

  /** Every table of the server's database, every row read as text: how many rows of each hold the text. */
  async function heldIn(s: TestServer, text: string) {
    const tables = await s.db.execute(sql`select table_schema, table_name from information_schema.tables
      where table_type = 'BASE TABLE' and table_schema not in ('pg_catalog', 'information_schema')`) as unknown as
      Array<{ table_schema: string; table_name: string }>;
    expect(tables.length).toBeGreaterThan(100);
    const holding: Record<string, number> = {};
    for (const table of tables) {
      const rows = await s.db.execute(sql`select count(*)::int as n from ${sql.identifier(table.table_schema)}.${sql.identifier(table.table_name)} t
        where strpos(t::text, ${text}) > 0`) as unknown as Array<{ n: number }>;
      if ((rows[0]?.n ?? 0) > 0) holding[`${table.table_schema}.${table.table_name}`] = rows[0]!.n;
    }
    return holding;
  }

  it("redacts the model an act changed from, in its answer and before any receipt is written, as the agent routes do", async () => {
    await quietLink(4);
    // A made-up secret-shaped value in SB-P's model, set by an instance admin through B's own route.
    const marker = `sk-proj-R3${randomUUID().replaceAll("-", "")}`;
    const planted = await request(b.origin).patch(`/api/agents/${w.sbP}`).set(asPerson(w.adminB)).send({ adapterConfig: { model: marker } });
    expect(planted.status, JSON.stringify(planted.body)).toBe(200);
    const before = await configuration(b, w.adminB, w.sbP);
    const heldBefore = [await heldIn(a, marker), await heldIn(b, marker)];
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const args = { model: M2, expectedConfigurationRevision: before.configurationRevision };
    const changed = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "marker-change", arguments: args });
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "marker-change", arguments: args });
    const read = await readAct(pat, w.pLinkA, changed.body.actId);
    const receipts = [...await receiptsOf(a, changed.body.actId), ...await receiptsOf(b, changed.body.actId)];
    const heldAfter = [await heldIn(a, marker), await heldIn(b, marker)];
    expect({
      routeRead: before.adapterConfig.model,
      changed: [changed.status, changed.body.state, changed.body.status, changed.body.result?.previousModel, changed.body.result?.model],
      repeat: [repeat.body.replayed, repeat.body.result?.previousModel],
      read: [read.status, read.body.result?.previousModel],
      stored: receipts.map((row) => [row.direction, (row.projection as any)?.result?.previousModel]).sort(),
      answersHold: [changed.text, repeat.text, read.text].some((text) => text.includes(marker)),
      heldBefore,
      heldAfter,
      nowSaved: (await configuration(b, w.adminB, w.sbP)).adapterConfig.model,
    }).toEqual({
      routeRead: "***REDACTED***",
      changed: [201, "settled", 200, "***REDACTED***", M2],
      repeat: [true, "***REDACTED***"],
      read: [200, "***REDACTED***"],
      stored: [["inbound", "***REDACTED***"], ["outbound", "***REDACTED***"]],
      answersHold: false,
      // Before the act only the agent's own saved configuration on B holds it; after the change no table on either
      // server does.
      heldBefore: [{}, { "public.agents": 1 }],
      heldAfter: [{}, {}],
      nowSaved: M2,
    });
  }, 120_000);

  it("keeps acts to their own company: a colliding act id, another company's comment and an unmapped person find nothing and write nothing", async () => {
    await quietLink(2);
    // Every company's on purpose: nothing may have been written anywhere.
    const counts = async () => Promise.all([a, b].map(async (s) => (await s.db.execute(sql`select
      (select count(*)::int from primary_agent_link_acts) as receipts,
      (select count(*)::int from primary_agent_link_audit_events where act_id is not null) as audit`) as unknown as Array<Record<string, number>>)[0]));
    const results: Record<string, unknown> = {};

    // An act settled on Bluebird's half, and a second company on B whose own half is asked about the same act id.
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "collide-read" });
    expect(settled.body.state).toBe("settled");
    const bluebirdReceipt = JSON.stringify(await receiptsOf(b, settled.body.actId));
    const peer = await madeUpPeer();
    try {
      const cedar = await company(b, "Cedar");
      await member(b, cedar, w.adminB, "owner");
      const sam = await person(b, "Sam");
      await member(b, cedar, sam);
      await grantConfigure(b, w.adminB, cedar, sam, "operator");
      await agent(b, cedar, "Sam's primary agent", sam, true);
      const remoteSam = `remote-${randomUUID()}`;
      const cedarHalf = await makeLink(b, w.adminB, cedar, sam, { server: peer.base, companyId: peer.companyId, userId: remoteSam, companyName: "Juniper" });
      const k1 = peer.keys()[0]!;
      // The made-up server's statement to Cedar's half, signed with its key, in the link's statement form.
      const toCedar = (kind: string, body: string) => {
        const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
        const now = Math.floor(Date.now() / 1000);
        const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid: k1.kid });
        const claims = part({ iss: `${peer.base}/oidc/companies/${peer.companyId}/primary-agent-links`, sub: `primary-agent-link-user:${remoteSam}`,
          aud: `${b.origin}${EXCHANGE}`, to_company: cedar, to_user: sam, kind, body_sha256: createHash("sha256").update(body).digest("hex"),
          iat: now, nbf: now, exp: now + 60, jti: randomUUID() });
        const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: k1.privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
        return peer.post(`${header}.${claims}.${signature}`, body);
      };
      const hello = JSON.stringify({ kind: "hello", generation: 0 });
      expect((await toCedar("hello", hello)).status).toBe(200);
      const [half] = await b.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, cedar), eq(primaryAgentLinks.id, cedarHalf)));
      const before = await counts();
      const status = JSON.stringify({ kind: "act", generation: 0, peerGeneration: half!.stopGeneration, actId: settled.body.actId,
        requestSha256: requestHash("agent.model.read"), attempt: "status" });
      const asked = await toCedar("act", status);
      results.collidingActId = [asked.status, asked.body?.result, JSON.stringify(await counts()) === JSON.stringify(before),
        JSON.stringify(await receiptsOf(b, settled.body.actId)) === bluebirdReceipt];
    } finally {
      await peer.close();
    }

    // A comment Pat wrote in another company on A (his chat in Aspen), named by a run of his chat in Acorn.
    const aspenChat = await chatOf(a, w.oa2, w.sa2P, w.pA);
    const aspenComment = await request(a.origin).post(`/api/issues/${aspenChat}/comments`).set(asPerson(w.pA))
      .send({ body: "A message in Aspen.", clientRequestId: randomUUID() });
    expect(aspenComment.status, JSON.stringify(aspenComment.body)).toBe(201);
    const before = await counts();
    const localChat = await chatOf(a, w.oa, w.saP, w.pA);
    const joined = await startChatWith(w.saP, w.pA, localChat, { named: aspenComment.body.id });
    results.joinedOtherCompanyComment = (await act(a, joined, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "other-company-joined" })).body.code;
    const acornChat = await chatOf(a, w.oa, w.saP, w.pA);
    const started = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: acornChat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: acornChat, commentId: aspenComment.body.id, byId: w.pA }) });
    results.startedByOtherCompanyComment = (await act(a, started, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "other-company-start" })).body.code;
    // A person with no link (Cy) names Pat's link.
    const cy = await personMessageRun(a, w.oa, w.saCy, w.cyA);
    results.unmapped = (await act(a, cy, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "unmapped" })).body.code;
    results.nothingWritten = JSON.stringify(await counts()) === JSON.stringify(before);
    expect(results).toEqual({
      collidingActId: [200, "not_found", true, true],
      joinedOtherCompanyComment: "origin_mixed",
      startedByOtherCompanyComment: "origin_not_person",
      unmapped: "not_link_person",
      nothingWritten: true,
    });
  }, 180_000);

  it("purges a receipt past its seven days at server start, with no act on its half, and keeps its audit row", async () => {
    await quietLink(2);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "purge-read" });
    expect(read.body.state).toBe("settled");
    const actId = read.body.actId as string;
    const kept = [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length];
    // Seven days pass for this receipt on both servers (its stored expiry dated back; the clock-move run moves the
    // servers' clocks instead). Then each server starts again on its database, and no act is sent on the half.
    for (const s of [a, b]) {
      await s.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 60_000) }).where(and(eq(primaryAgentLinkActs.companyId, s === a ? w.oa : w.ob), eq(primaryAgentLinkActs.actId, actId)));
    }
    const stops: Array<() => Promise<void>> = [];
    try {
      for (const s of [a, b]) stops.push(await s.restart());
      await vi.waitFor(async () => {
        expect([(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length]).toEqual([0, 0]);
      }, { timeout: 30_000, interval: 250 });
    } finally {
      for (const stop of stops) await stop();
    }
    expect({ kept, gone: [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length],
      audit: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)],
      read: (await readAct(pat, w.pLinkA, actId)).body.code,
    }).toEqual({ kept: [1, 1], gone: [0, 0],
      audit: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]],
      read: "act_receipt_expired" });
  }, 120_000);

  it("ends the half when SB-P is replaced as Pat's primary agent, and refuses an act after", async () => {
    await quietLink(3);
    const next = await agent(b, w.ob, "Pat's next primary agent", undefined, true);
    const set = await request(b.origin).put(`/api/companies/${w.ob}/primary-agents/${w.pB}`).set(asPerson(w.adminB)).send({ primaryAgentId: next });
    expect(set.status, JSON.stringify(set.body)).toBe(200);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const res = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "after-replace" });
    expect(res.body).toMatchObject({ state: "settled", refusal: { code: "stopped" } });
    const half = await adminLink(b, w.adminB, w.ob, w.pLinkB);
    expect(half.state).toBe("stopped");
  }, 120_000);

  // ---- An attempt that is lost, late or overtaken ----

  /** One more person with a link of their own, so these acts share no statement slots or hourly count with the others. */
  let linkedThere = { companyId: "", people: 0 };
  async function linkedPerson(name: string) {
    // One company keeps at most 256 links with any one other, so the people here are spread over several companies on B.
    if (linkedThere.people === 0) linkedThere.companyId = w.ob;
    if (linkedThere.people >= 200) {
      linkedThere = { companyId: await company(b, "Bluebird"), people: 0 };
      await member(b, linkedThere.companyId, w.adminB, "owner");
    }
    linkedThere.people += 1;
    const ob = linkedThere.companyId;
    const [userA, userB] = [await person(a, name), await person(b, name)];
    await member(a, w.oa, userA);
    await member(b, ob, userB);
    await grantConfigure(b, w.adminB, ob, userB, "owner");
    const agentA = await agent(a, w.oa, `${name}'s primary agent`, userA);
    const target = await agent(b, ob, `${name}'s primary agent there`, userB, true);
    const linkA = await makeLink(a, w.adminA, w.oa, userA, { server: b.origin, companyId: ob, userId: userB, companyName: "Bluebird" });
    const linkB = await makeLink(b, w.adminB, ob, userB, { server: a.origin, companyId: w.oa, userId: userA, companyName: "Acorn" });
    /** A change of the model, bound to the revision it was asked at; each call sends it from the given run. */
    const change = async (idempotencyKey: string) => {
      const { adapterConfig, configurationRevision } = await configuration(b, w.adminB, target);
      const model = adapterConfig.model === M2 ? M3 : M2;
      return { model, send: (run: Run, sender = a) => act(sender, run, linkA, { operation: "agent.model.update", idempotencyKey,
        arguments: { model, expectedConfigurationRevision: configurationRevision } }) };
    };
    return {
      userA, agentA, linkA, linkB, change,
      message: (write?: (issueId: string) => Promise<string>) => personMessageRun(a, w.oa, agentA, userA, write),
      saved: async () => (await configuration(b, w.adminB, target)).adapterConfig.model,
      onB: async (verb: "admin-stop" | "admin-restart") => {
        const res = await request(b.origin).post(`/api/companies/${ob}/primary-agent-links/${linkB}/${verb}`).set(asPerson(w.adminB)).send({});
        expect(res.status, JSON.stringify(res.body)).toBe(200);
      },
      /** A's receipt once A's own status query has settled it. */
      settled: (run: Run, actId: string) => vi.waitFor(async () => {
        const res = await request(a.origin).get(`/api/agents/me/primary-agent-links/${linkA}/acts/${actId}`).set(run.headers);
        expect(res.body.state).not.toBe("outcome_unknown");
        return res;
      }, { timeout: 60_000, interval: 250 }),
    };
  }
  const shapeOf = (res: { body: any }) => [res.body.state, res.body.status, res.body.refusal?.code ?? null];
  const changesOf = async (actId: string) => (await activityOf(actId)).filter((row) => row.action === "agent.updated").length;
  /** Moves the act's last attempt back in A's database, past the time in which B could still accept it. */
  const age = (actId: string) => a.db.execute(sql`update primary_agent_link_acts set last_attempt_at = last_attempt_at - interval '125 seconds'
    where company_id = ${w.oa} and act_id = ${actId} and direction = 'outbound'`);
  /** The run and the person's message that each server's receipt and audit row name. B's rows name neither. */
  async function originsOf(s: TestServer, actId: string) {
    return await s.db.execute(sql`select r.source_run_id as receipt_run, e.run_id as audit_run, e.origin_comment_id as message
      from primary_agent_link_acts r join primary_agent_link_audit_events e on e.company_id = r.company_id and e.act_id = r.act_id and e.link_id = r.link_id
      where r.company_id in ${companiesOn(s)} and r.act_id = ${actId}`) as unknown as Array<Record<string, string | null>>;
  }
  const from = (run: Run & { commentId: string }) => [{ receipt_run: run.runId, audit_run: run.runId, message: run.commentId }];
  const unnamed = [{ receipt_run: null, audit_run: null, message: null }];
  const settledOnce = [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]];

  it("recovers after a different server process turned the guard on in the same database", async () => {
    const who = await linkedPerson("Split");
    const guard = (origin: string, enablePrimaryAgentLinks: boolean) => request(origin)
      .patch("/api/instance/settings/experimental").set(asPerson(w.adminA)).send({ enablePrimaryAgentLinks }).expect(200);
    const home = await mkdtemp(join(tmpdir(), "link-process-"));
    await guard(a.origin, false);
    const child = fork(new URL("./helpers/link-act-process.ts", import.meta.url), {
      execArgv: ["--import", import.meta.resolve("tsx")],
      env: { ...env, PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, NODE_ENV: "test",
        PAPERCLIP_INSTANCE_ID: process.env.PAPERCLIP_INSTANCE_ID,
        DATABASE_URL: a.connectionString, PAPERCLIP_PUBLIC_URL: a.origin },
    });
    const exited = once(child, "exit");
    try {
      const [origin] = await Promise.race([once(child, "message"), exited]);
      expect(typeof origin).toBe("string");
      // The child started with links off. On the second pass it saved "off" itself.
      for (const start of ["startup", "saved"]) {
        if (start === "saved") await guard(origin, false);
        await guard(a.origin, true);
        await vi.waitFor(async () => {
          const settings = await request(origin).get("/api/instance/settings/experimental").set(asPerson(w.adminA)).expect(200);
          expect(settings.body.enablePrimaryAgentLinks).toBe(true);
        }, { timeout: 30_000, interval: 100 });
        const run = await who.message();
        const change = await who.change(start);
        proxy.dropNextActAnswer();
        const lost = await change.send(run, { ...a, origin });
        expect(lost.body.state, `${lost.status}: ${lost.body.code}`).toBe("outcome_unknown");
        const { actId } = lost.body;
        expect((await who.settled(run, actId)).body).toMatchObject({ status: 200, result: { model: change.model } });
        expect(proxy.attempts(actId)).toEqual(["run", "status"]);
        expect(await changesOf(actId)).toBe(1);
      }
    } finally {
      if (child.connected) child.disconnect();
      await exited;
      await guard(a.origin, true);
      await rm(home, { recursive: true, force: true });
    }
  }, 240_000);

  /** Another process of server A that reaches the disposable PostgreSQL server over a route of its own, which `cut` takes away. */
  async function cutOffReplica() {
    const dbUrl = new URL(a.connectionString);
    const target = { host: dbUrl.hostname, port: Number(dbUrl.port) };
    const sockets = new Set<Socket>();
    const route = createTcpServer((client) => {
      const upstream = createConnection(target);
      for (const socket of [client, upstream]) {
        sockets.add(socket);
        socket.once("close", () => sockets.delete(socket));
        socket.on("error", () => { client.destroy(); upstream.destroy(); });
      }
      client.pipe(upstream).pipe(client);
    });
    dbUrl.hostname = "127.0.0.1";
    dbUrl.port = String(await listen(route));
    const replica = await a.replica(dbUrl.toString());
    const restore = async () => {
      route.listen(Number(dbUrl.port), "127.0.0.1");
      await once(route, "listening");
    };
    return {
      read: (run: Run, linkId: string, idempotencyKey: string) => request(replica.app).post(`/api/agents/me/primary-agent-links/${linkId}/acts`)
        .set(run.headers).send({ operation: "agent.model.read", idempotencyKey }),
      async cut() {
        route.close();
        for (const socket of sockets) socket.destroy();
        await once(route, "close");
      },
      restore,
      async close() {
        if (!route.listening) await restore();
        await replica.close();
        for (const socket of sockets) socket.destroy();
        route.close();
      },
    };
  }

  it("resumes status after a database outage across the due time", async () => {
    const who = await linkedPerson("Outage");
    const run = await who.message();
    // Only this replica loses its route to the database.
    const replica = await cutOffReplica();
    try {
      proxy.dropNextActAnswer();
      const lost = await replica.read(run, who.linkA, "outage");
      expect(lost.body.state).toBe("outcome_unknown");
      const { actId } = lost.body;
      const [row] = await a.db.select().from(primaryAgentLinkActs).where(and(
        eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
        eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
      ));
      await replica.cut();
      // A healthy process receives the answers to two later questions during
      // this outage. Neither asks about the affected receipt.
      for (const idempotencyKey of ["control-one", "control-two"]) {
        proxy.dropNextActAnswer();
        const control = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey });
        expect(control.body.state).toBe("outcome_unknown");
        expect((await who.settled(run, control.body.actId)).body.status).toBe(200);
      }
      expect(Date.now()).toBeGreaterThan(row!.nextStatusAt!.getTime());
      expect(proxy.attempts(actId)).toEqual(["run"]);
      await replica.restore();
      expect((await who.settled(run, actId)).body.status).toBe(200);
      expect(proxy.attempts(actId)).toEqual(["run", "status"]);
    } finally {
      await replica.close();
    }
  }, 210_000);

  it("asks what became of an act whose answer arrived while the database was away", async () => {
    const who = await linkedPerson("Unsaved");
    const run = await who.message();
    const replica = await cutOffReplica();
    try {
      // The database goes while the act is on its way: B runs it and its answer arrives, but A cannot save it.
      proxy.beforeNextRun(() => replica.cut());
      const unsaved = await replica.read(run, who.linkA, "unsaved");
      expect(unsaved.status).toBeGreaterThanOrEqual(500);
      await replica.restore();
      const receipt = () => a.db.select().from(primaryAgentLinkActs).where(and(
        eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA), eq(primaryAgentLinkActs.direction, "outbound")));
      const [left] = await receipt();
      expect([left!.state, (await inboundActs(who.linkB)).map((row) => row.state)]).toEqual(["in_progress", ["settled"]]);
      // Nobody repeats the call and no server starts: past the bound of an unanswered attempt this process asks by itself.
      await vi.waitFor(async () => expect((await receipt())[0]!.state).toBe("settled"), { timeout: 120_000, interval: 1_000 });
      const [settled] = await receipt();
      expect([settled!.httpStatus, proxy.attempts(settled!.actId), (await inboundActs(who.linkB)).length]).toEqual([200, ["run", "status"], 1]);
    } finally {
      await replica.close();
    }
  }, 240_000);

  it("counts unanswered status queries with two processes even when the peer stays silent", async () => {
    const who = await linkedPerson("Silent");
    const run = await who.message();
    const change = await who.change("silent");
    proxy.dropNextActAnswer();
    const lost = await change.send(run);
    expect(lost.body.state).toBe("outcome_unknown");
    const { actId } = lost.body;
    const first = proxy.holdNextStatusAnswer();
    const stop = await a.restart();
    const held: Array<{ release(): void }> = [];
    try {
      // Wait for actual requests. Hold each response past the transport timeout
      // until the next request arrives, so the other server process sees the claim.
      held.push(await first);
      held.push(await proxy.holdNextStatusAnswer());
      held.push(await proxy.holdNextStatusAnswer());
      const [receipt] = await a.db.select().from(primaryAgentLinkActs).where(and(
        eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
        eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
      ));
      expect(receipt!.statusQueries).toBe(2);
      expect(proxy.attempts(actId)).toEqual(["run", "status", "status", "status"]);
      held.pop()!.release();
      expect((await who.settled(run, actId)).body.status).toBe(200);
    } finally {
      for (const reply of held) reply.release();
      await stop();
    }
    expect(await changesOf(actId)).toBe(1);
  }, 240_000);

  it("keeps the next status deadline when the process that won the claim shuts down", async () => {
    const who = await linkedPerson("Handover");
    const run = await who.message();
    const first = await a.replica();
    let stopSuccessor: (() => Promise<void>) | undefined;
    try {
      proxy.dropNextActAnswer();
      const lost = await request(first.app).post(`/api/agents/me/primary-agent-links/${who.linkA}/acts`).set(run.headers)
        .send({ operation: "agent.model.read", idempotencyKey: "handover" });
      expect(lost.body.state).toBe("outcome_unknown");
      const { actId } = lost.body;
      const key = and(eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
        eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId));
      await a.db.transaction(async (tx) => {
        const [lock] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinkActs).where(key).for("update");
        // Both readers see the same due time. Queue the old process's claim first.
        const waiting = (behind: number) => vi.waitFor(async () => {
          const [row] = await a.db.execute(sql`select activity.pid from primary_agent_link_acts r
            join pg_stat_activity activity on activity.datname = current_database()
            where r.company_id = ${w.oa} and r.link_id = ${who.linkA} and r.act_id = ${actId}
              and ${behind}::int = any(pg_blocking_pids(activity.pid))`);
          expect(row).toBeDefined();
          return Number(row!.pid);
        }, { timeout: 60_000, interval: 50 });
        const winner = await waiting(lock!.pid);
        stopSuccessor = await a.restart();
        await waiting(winner);
        proxy.dropNextActAnswer("status");
      });
      await vi.waitFor(async () => {
        const [row] = await a.db.select().from(primaryAgentLinkActs).where(key);
        expect(row?.statusQueries).toBe(1);
      }, { timeout: 60_000, interval: 100 });
      await first.app.locals.paperclipShutdown();
      expect((await who.settled(run, actId)).body.status).toBe(200);
      expect(proxy.attempts(actId)).toEqual(["run", "status", "status"]);
      expect(await inboundActs(who.linkB)).toHaveLength(1);
    } finally {
      await first.close();
      await stopSuccessor?.();
    }
  }, 180_000);

  it("interrupts a pending status exchange on shutdown without consuming its deadline", async () => {
    const who = await linkedPerson("Drain");
    const run = await who.message();
    const replica = await a.replica();
    try {
      const pending = proxy.holdNextStatusAnswer();
      proxy.dropNextActAnswer();
      const lost = await request(replica.app).post(`/api/agents/me/primary-agent-links/${who.linkA}/acts`).set(run.headers)
        .send({ operation: "agent.model.read", idempotencyKey: "interrupt-status" });
      expect(lost.body.state).toBe("outcome_unknown");
      const { actId } = lost.body;
      const held = await pending;
      try {
        expect(held.result).toBe("settled");
        const receipt = async () => (await a.db.select().from(primaryAgentLinkActs).where(and(
          eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
          eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
        )))[0]!;
        const due = (await receipt()).nextStatusAt;
        expect(due).not.toBeNull();
        await replica.app.locals.paperclipShutdown();
        expect(await receipt()).toMatchObject({ state: "outcome_unknown", statusQueries: 0, nextStatusAt: due });
      } finally {
        held.release();
      }
      const stop = await a.restart();
      try {
        expect((await who.settled(run, actId)).body.status).toBe(200);
        expect(proxy.attempts(actId)).toEqual(["run", "status", "status"]);
      } finally {
        await stop();
      }
    } finally {
      await replica.close();
    }
  }, 120_000);

  it("leaves status to a running server after shutdown, even while the database is open", async () => {
    const who = await linkedPerson("Shutdown");
    const run = await who.message();
    const replica = await a.replica();
    try {
      proxy.dropNextActAnswer();
      const lost = await request(replica.app).post(`/api/agents/me/primary-agent-links/${who.linkA}/acts`).set(run.headers)
        .send({ operation: "agent.model.read", idempotencyKey: "before-shutdown" });
      expect(lost.body.state).toBe("outcome_unknown");
      const { actId } = lost.body;
      await replica.app.locals.paperclipShutdown();
      // A second, later deadline on the live server acts as the clock.
      proxy.dropNextActAnswer();
      const live = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "still-running" });
      expect(live.body.state).toBe("outcome_unknown");
      expect((await who.settled(run, live.body.actId)).body.status).toBe(200);
      expect(proxy.attempts(actId)).toEqual(["run"]);
      const stop = await a.restart();
      try {
        expect((await who.settled(run, actId)).body.status).toBe(200);
        expect(proxy.attempts(actId)).toEqual(["run", "status"]);
      } finally {
        await stop();
      }
    } finally {
      await replica.close();
    }
  }, 150_000);

  it("refuses a start with no app note evidence", async () => {
    const who = await linkedPerson("Unrecorded");
    const issueId = await chatOf(a, w.oa, who.agentA, who.userA);
    const commentId = randomUUID();
    await a.db.insert(issueComments).values({ companyId: w.oa, issueId, id: commentId,
      authorType: "user", authorUserId: who.userA, senderCredential: "session", body: "Check the model." });
    const receiptId = await chatReceipt(a, { companyId: w.oa, agentId: who.agentA, issueId, commentId, byId: who.userA });
    const run = await startRun(a, { companyId: w.oa, agentId: who.agentA, issueId, receiptId,
      responsibleUserId: who.userA, keyUserId: who.userA, context: { wakeCommentIds: [commentId], paperclipWake: {} } });
    const read = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "missing-note-evidence" });
    expect([read.status, read.body.code]).toEqual([403, "origin_unproven"]);
    expect(await inboundActs(who.linkB)).toEqual([]);
  });

  it("uses the app note at real turn preparation, not the note when the act is sent", async () => {
    const barrier = createServer();
    const port = await listen(barrier);
    try {
      const userA = await person(a, "Window");
      const userB = await person(b, "Window");
      await member(a, w.oa, userA);
      await member(b, w.ob, userB);
      await grantConfigure(b, w.adminB, w.ob, userB, "owner");
      await agent(b, w.ob, "Recipient", userB, true);
      // No occupied slot: the real heartbeat prepares and launches this process for each chat message.
      const [sender] = await a.db.insert(agents).values({
        companyId: w.oa, name: "Window", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, cwd: process.cwd(), timeoutSec: 90,
          args: [fileURLToPath(new URL("./helpers/link-act.cjs", import.meta.url)), `http://127.0.0.1:${port}`, a.origin] },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
      }).returning();
      const agentId = sender!.id;
      await a.db.insert(companyMemberships).values({ companyId: w.oa, principalType: "agent", principalId: agentId,
        membershipRole: "member", status: "active" }).onConflictDoNothing();
      await a.db.insert(userCompanyPreferences).values({ companyId: w.oa, userId: userA, primaryAgentId: agentId, primaryAgentInitialized: true });
      const linkA = await makeLink(a, w.adminA, w.oa, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
      const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: w.oa, userId: userA, companyName: "Acorn" });
      const issueId = await chatOf(a, w.oa, agentId, userA);
      const [app] = await a.db.insert(toolApplications).values({ companyId: w.oa, name: "Map", type: "mcp_http" }).returning();
      const [connection] = await a.db.insert(toolConnections).values({ companyId: w.oa, applicationId: app!.id,
        name: "Map", uid: "map", transport: "mcp_remote" }).returning();
      const [view] = await a.db.insert(toolMcpAppViews).values({ companyId: w.oa, issueId, connectionId: connection!.id,
        applicationName: "Map", toolName: "show", upstreamToolName: "show", resourceUri: "ui://map", toolResult: { content: [] } }).returning();
      const note = (on: boolean) => request(a.origin).put(`/api/issues/${issueId}/mcp-app-views/${view!.id}/model-context`)
        .set(asPerson(userA)).send({ content: on ? [{ type: "text", text: "Selected mountain" }] : [] }).expect(200);
      const turn = async (during?: boolean) => {
        const ready = once(barrier, "request", { signal: AbortSignal.timeout(60_000) });
        const comment = await writeAs(a, asPerson(userA), issueId);
        const [start, proceed] = await ready;
        const runId = start.url.slice(1);
        const key = and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId));
        const [run] = await a.db.select().from(heartbeatRuns).where(key);
        expect(run?.contextSnapshot?.wakeCommentId).toBe(comment);
        const wake = run!.contextSnapshot!.paperclipWake as { mcpAppContext: string | null };
        const before = wake.mcpAppContext;
        if (during !== undefined) await note(during);
        const done = once(barrier, "request", { signal: AbortSignal.timeout(60_000) });
        proceed.end(linkA);
        const [answer, finish] = await done;
        const chunks = [];
        for await (const chunk of answer) chunks.push(chunk);
        finish.end();
        const result = JSON.parse(Buffer.concat(chunks).toString("utf8"));
        await vi.waitFor(async () => {
          const [row] = await a.db.select().from(heartbeatRuns).where(key);
          expect(row!.status).toBe("succeeded");
          const [chat] = await a.db.select().from(issues).where(and(eq(issues.companyId, w.oa), eq(issues.id, issueId)));
          expect(chat!.executionRunId).toBeNull();
        }, { timeout: 60_000, interval: 100 });
        if (result.status === 403) expect(result.error).toContain("once the app has cleared it");
        return [typeof before === "string" ? "note" : before, result.status, result.code, (await inboundActs(linkB)).length];
      };
      await note(true);
      const turns = [await turn(), await turn(false), await turn(), await turn(true), await turn()];
      expect(turns).toEqual([
        ["note", 403, "origin_mixed", 0], ["note", 403, "origin_mixed", 0], [null, 201, null, 1],
        [null, 201, null, 2], ["note", 403, "origin_mixed", 2],
      ]);
    } finally {
      barrier.closeAllConnections();
      barrier.close();
    }
  }, 300_000);

  it("resumes only status after the guard was off past the stored due time", async () => {
    const who = await linkedPerson("Recovery");
    const run = await who.message();
    const change = await who.change("guard-change");
    proxy.dropNextActAnswer();
    const lost = await change.send(run);
    expect(lost.body.state).toBe("outcome_unknown");
    const { actId } = lost.body;
    const receipt = async () => (await a.db.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
      eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
    )))[0]!;
    const due = (await receipt()).nextStatusAt!;
    const guard = (enablePrimaryAgentLinks: boolean) => request(a.origin)
      .patch("/api/instance/settings/experimental").set(asPerson(w.adminA)).send({ enablePrimaryAgentLinks }).expect(200);
    await guard(false);
    try {
      await vi.waitFor(() => expect(Date.now()).toBeGreaterThan(due.getTime()), { timeout: 30_000, interval: 100 });
      expect(await receipt()).toMatchObject({ state: "outcome_unknown", nextStatusAt: due, statusQueries: 0 });
      expect(proxy.attempts(actId)).toEqual(["run"]);
    } finally {
      await guard(true);
    }
    // No repeat or restart: watch the stored result, then read the agent's receipt.
    await vi.waitFor(async () => expect((await receipt()).state).toBe("settled"), { timeout: 60_000, interval: 250 });
    expect((await who.settled(run, actId)).body).toMatchObject({ status: 200, result: { model: change.model } });
    expect(proxy.attempts(actId)).toEqual(["run", "status"]);
    expect(await changesOf(actId)).toBe(1);
    expect(await who.saved()).toBe(change.model);
  }, 120_000);

  it("asks again by itself when the process that turned links on is gone", async () => {
    const who = await linkedPerson("Alone");
    const run = await who.message();
    const change = await who.change("alone");
    proxy.dropNextActAnswer();
    const lost = await change.send(run);
    expect(lost.body.state).toBe("outcome_unknown");
    // Fixture: another process saves both changes and stops right after each, so only the database says it.
    const links = (on: boolean) => a.db.execute(sql`update instance_settings set primary_agent_links_enabled = ${on}`);
    await links(false);
    try {
      await new Promise((resolve) => setTimeout(resolve, 9_000));
      expect(proxy.attempts(lost.body.actId)).toEqual(["run"]);
    } finally {
      await links(true);
    }
    expect(shapeOf(await who.settled(run, lost.body.actId))).toEqual(["settled", 200, null]);
    expect([proxy.attempts(lost.body.actId), await changesOf(lost.body.actId)]).toEqual([["run", "status"], 1]);
  }, 120_000);

  it.each([["a server error", (answer: Record<string, any>) => ({ ...answer, status: 500, projection: undefined, refusal: { code: "act_failed", reason: null } })],
    ["a no without its refusal", (answer: Record<string, any>) => ({ ...answer, status: 409, projection: undefined })],
    ["a success without its result", (answer: Record<string, any>) => ({ ...answer, projection: undefined })],
    ["a success that is refused", (answer: Record<string, any>) => ({ ...answer, refusal: { code: "act_failed", reason: null } })]] as const)(
    "does not take an answer that proves nothing as the outcome of a change: %s", async (_what, change) => {
      const who = await linkedPerson("Proof");
      const run = await who.message();
      const sent = await who.change("no-proof");
      proxy.rewriteNextAnswer(change);
      const first = await sent.send(run);
      expect(shapeOf(first)).toEqual(["outcome_unknown", null, null]);
      // The change was made. The next question gets the real answer.
      expect([shapeOf(await who.settled(run, first.body.actId)), await who.saved(), await changesOf(first.body.actId)]).toEqual([["settled", 200, null], sent.model, 1]);
    }, 120_000);

  it.each(["kill", "person", "company", "peer", "unconfirmed"] as const)(
    "keeps the last status question through a short pause: %s", async (reason) => {
      const who = await linkedPerson("Paused");
      const run = await who.message();
      const change = await who.change("lost-on-pause");
      const personStop = (stop: boolean) => request(a.origin)
        .post(`/api/companies/${w.oa}/primary-agent-links/me/${who.linkA}/${stop ? "stop" : "restart"}`)
        .set(asPerson(who.userA)).send({}).expect(200);
      const pause = async (stop: boolean) => {
        switch (reason) {
          case "kill":
            await request(a.origin).patch("/api/instance/settings/general")
              .set(asPerson(w.adminA)).send({ primaryAgentLinksStopped: stop }).expect(200);
            break;
          case "company":
            await request(a.origin).put(`/api/companies/${w.oa}/primary-agents-cross-company`)
              .set(asPerson(w.pA)).send({ enabled: !stop }).expect(200);
            break;
          case "peer": await who.onB(stop ? "admin-stop" : "admin-restart"); break;
          case "person": await personStop(stop); break;
          case "unconfirmed":
            if (stop) {
              await personStop(true);
              proxy.dropNextHelloAnswer();
              await personStop(false);
              expect((await adminLink(a, w.adminA, w.oa, who.linkA)).state).toBe("waiting_for_peer");
            }
        }
      };
      proxy.dropNextActAnswer();
      const lost = await change.send(run);
      expect(lost.body.state).toBe("outcome_unknown");
      const { actId } = lost.body;
      const key = and(eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA),
        eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId));
      // Put this receipt at the last scheduled question without waiting seven minutes.
      const [last] = await a.db.update(primaryAgentLinkActs).set({
        statusQueries: 4, lastAttemptAt: sql`now() - interval '420 seconds'`,
        // A PostgreSQL deadline may have finer precision than a JavaScript Date.
        nextStatusAt: sql`date_trunc('milliseconds', ${primaryAgentLinkActs.nextStatusAt}) + interval '1 microsecond'`,
      }).where(key).returning();
      await pause(true);
      try {
        await vi.waitFor(async () => {
          const [after] = await a.db.select().from(primaryAgentLinkActs).where(key);
          expect(after!.state === "settled" || after!.nextStatusAt!.getTime() > last!.nextStatusAt!.getTime()).toBe(true);
        }, { timeout: 60_000, interval: 100 });
        const [after] = await a.db.select().from(primaryAgentLinkActs).where(key);
        expect(after!.statusQueries).toBe(4);
        if (reason !== "unconfirmed") {
          expect(after!.state).toBe("outcome_unknown");
          expect(proxy.attempts(actId)).toEqual(["run"]);
        }
      } finally {
        await pause(false);
      }
      expect((await who.settled(run, actId)).body).toMatchObject({ status: 200, result: { model: change.model } });
      expect(proxy.attempts(actId)).toEqual(["run", "status"]);
      expect(await changesOf(actId)).toBe(1);
    }, 120_000,
  );

  const waitBehind = (linkB: string, pid: number) => vi.waitFor(async () => {
    const [waiting] = await b.db.execute(sql`select activity.pid from primary_agent_links as half
      join pg_stat_activity as activity on activity.datname = current_database()
      where half.company_id = ${w.ob} and half.id = ${linkB} and ${pid}::int = any(pg_blocking_pids(activity.pid))`);
    expect(waiting).toBeDefined();
    return Number(waiting!.pid);
  }, { timeout: 30_000, interval: 25 });

  it("confirms the first key when the first hello waited behind a restart", async () => {
    const sender = await company(a, "Restart");
    const userA = await person(a, "Restart");
    const userB = await person(b, "Restart");
    await member(a, sender, userA, "owner");
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const source = await agent(a, sender, "Sender", userA);
    await agent(b, w.ob, "Recipient", userB, true);
    // Make B first, while A has yet to publish its first key.
    const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: sender, userId: userA, companyName: "Restart" });
    const admin = (verb: string) => request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkB}/${verb}`)
      .set(asPerson(w.adminB)).send({}).expect(200);
    await admin("admin-stop");
    const half = and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, linkB));
    const { restarting, making } = await b.db.transaction(async (tx) => {
      const [locked] = await tx.select({ pid: sql<number>`pg_backend_pid()`, keys: primaryAgentLinks.trustedKeys })
        .from(primaryAgentLinks).where(half).for("update");
      expect(locked!.keys).toBeNull();
      const restarting = admin("admin-restart").then((res) => res.status);
      const ahead = await waitBehind(linkB, locked!.pid);
      const making = makeLink(a, w.adminA, sender, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
      await waitBehind(linkB, ahead);
      return { restarting, making };
    });
    await restarting;
    const linkA = await making;
    const run = await personMessageRun(a, sender, source, userA);
    const read = (idempotencyKey: string) => act(a, run, linkA, { operation: "agent.model.read", idempotencyKey });
    expect([shapeOf(await read("first")), shapeOf(await read("second"))])
      .toEqual([["settled", 200, null], ["settled", 200, null]]);
    const [accepted] = await b.db.select().from(primaryAgentLinks).where(half);
    expect(accepted!.trustedKeys?.map((key) => key.via)).toEqual(["first_pairing"]);
  }, 120_000);

  it.each([["trusted", "hello"], ["unpaired", "hello"], ["trusted", "message"], ["unpaired", "message"]])(
    "lets nothing that waited replace the keys of a re-issue after emergency rotation: %s half, a %s", async (initial, kind) => {
    // A company of its own: replacing its key cannot disturb another case's link.
    const sender = await company(a, "New key");
    const userA = await person(a, "Rotate");
    const userB = await person(b, "Rotate");
    await member(a, sender, userA, "owner");
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const source = await agent(a, sender, "Sender", userA);
    await agent(b, w.ob, "Recipient", userB, true);
    const linkA = await makeLink(a, w.adminA, sender, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
    const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: sender, userId: userA, companyName: "New key" });
    const run = await personMessageRun(a, sender, source, userA);
    const read = (idempotencyKey: string) => act(a, run, linkA, { operation: "agent.model.read", idempotencyKey });
    expect(shapeOf(await read("before-rotation"))).toEqual(["settled", 200, null]);
    const half = and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, linkB));
    // Also exercise a half for which the bind could not read any key yet.
    if (initial === "unpaired") {
      await b.db.update(primaryAgentLinks).set({ trustedKeys: null, trustRecordedAt: null }).where(half);
    }
    const { reissue, hello, newKey } = await b.db.transaction(async (tx) => {
      const [locked] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinks).where(half).for("update");
      // Queue B's re-issue first. Then A sends a hello with its current key and waits behind it.
      const reissue = request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkB}/reissue`)
        .set(asPerson(w.adminB)).send({}).then((res) => res.status);
      const reissuing = await waitBehind(linkB, locked!.pid);
      const hello = kind === "hello" ? request(a.origin).post(`/api/companies/${sender}/primary-agent-links/${linkA}/reissue`)
        .set(asPerson(w.adminA)).send({}).then((res) => res.status)
        : request(a.origin).post(`/api/agents/me/primary-agent-links/${linkA}/messages`).set(run.headers).send({ body: "Are you there?", idempotencyKey: "waited" }).then((res) => res.status);
      await waitBehind(linkB, reissuing);
      const rotated = await request(a.origin).post(`/api/companies/${sender}/primary-agent-links/key-rotation`)
        .set(asPerson(w.adminA)).send({ step: "emergency" }).expect(200);
      return { reissue, hello, newKey: rotated.body.keyId };
    });
    expect(await Promise.all([reissue, hello])).toEqual([200, kind === "hello" ? 200 : expect.any(Number)]);
    const [after] = await b.db.select().from(primaryAgentLinks).where(half);
    if (kind === "message") {
      // It was signed for the half as it was before, so it isn't delivered and its key isn't kept. What the re-issue read counts.
      expect(await b.db.select({ state: primaryAgentLinkMessages.state }).from(primaryAgentLinkMessages)
        .where(and(eq(primaryAgentLinkMessages.companyId, w.ob), eq(primaryAgentLinkMessages.linkId, linkB), eq(primaryAgentLinkMessages.direction, "inbound")))).toEqual([]);
    }
    expect(shapeOf(await read("after-rotation"))).toEqual(["settled", 200, null]);
    expect(after!.trustedKeys?.map(({ kid, via }) => [kid === newKey, via])).toEqual([[true, "reissue"]]);
  }, 120_000);

  it("honours an acts re-issue mark committed while admission waits for the half lock", async () => {
    const who = await linkedPerson("Rotation");
    const run = await who.message();
    // The initial read ensures it is the act, not a hello, that waits.
    const read = (idempotencyKey: string) => act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey });
    expect(shapeOf(await read("before-lock"))).toEqual(["settled", 200, null]);
    const change = await who.change("while-locked");
    const { pending } = await b.db.transaction(async (tx) => {
      const half = and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, who.linkB));
      const [locked] = await tx.select({ mark: primaryAgentLinks.actsReissueNeededAt, pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinks)
        .where(half).for("update");
      expect(locked!.mark).toBeNull();
      const pending = change.send(run).then((answer) => answer);
      await vi.waitFor(async () => {
        const [waiting] = await b.db.execute(sql`select 1 from primary_agent_links as half
          where half.company_id = ${w.ob} and half.id = ${who.linkB}
            and exists (select 1 from pg_stat_activity where datname = current_database()
              and ${locked!.pid}::int = any(pg_blocking_pids(pid)))`);
        expect(waiting).toBeDefined();
      }, { timeout: 10_000, interval: 50 });
      await tx.update(primaryAgentLinks).set({ actsReissueNeededAt: new Date() }).where(half);
      return { pending };
    });
    expect((await pending).body.refusal?.code).toBe("acts_need_reissue");
    expect((await read("after-lock")).body.refusal?.code).toBe("acts_need_reissue");
    expect(await who.saved()).toBe(M1);
    expect(await inboundActs(who.linkB)).toHaveLength(1);
  }, 120_000);

  it("keeps an act unknown while an attempt can still arrive, settles it when it does, and sends it again only after that", async () => {
    const noor = await linkedPerson("Noor");
    // The first attempt is held in transit. A asks, and B has no record of it: it can still arrive, so nothing is settled.
    const late = await noor.change("late");
    const first = await noor.message();
    proxy.holdNextAct();
    const sent = await late.send(first);
    const later = await noor.message();
    const missed = await late.send(later);
    // It arrives and B makes the change. Nobody sends it again; A's own next query learns of it.
    const delivered = await proxy.deliverHeldAct();
    const learned = await noor.settled(later, sent.body.actId);
    expect({
      answers: [shapeOf(sent), shapeOf(missed)], delivered: [delivered.status, delivered.body.status], learned: shapeOf(learned),
      changes: await changesOf(sent.body.actId), saved: await noor.saved() === late.model,
      audits: [await auditRowsOf(a, sent.body.actId), await auditRowsOf(b, sent.body.actId)],
      // The run and message that sent the attempt that ran, not the ones that asked about it.
      origins: [await originsOf(a, sent.body.actId), await originsOf(b, sent.body.actId)],
    }).toEqual({
      answers: [["outcome_unknown", null, null], ["outcome_unknown", null, null]], delivered: [200, 200], learned: ["settled", 200, null],
      changes: 1, saved: true, audits: settledOnce, origins: [from(first), unnamed],
    });

    // An attempt that never arrives: not executed once B could no longer accept it, and then it may be sent again.
    const lost = await noor.change("lost");
    const one = await noor.message();
    proxy.holdNextAct();
    const gone = await lost.send(one);
    const early = await lost.send(one);
    const none = (await inboundActs(noor.linkB)).filter((row) => row.actId === gone.body.actId).length;
    await age(gone.body.actId);
    const over = await lost.send(one);
    const two = await noor.message();
    const again = await lost.send(two);
    expect({
      answers: [gone, early, over, again].map(shapeOf), none, changes: await changesOf(gone.body.actId), saved: await noor.saved() === lost.model,
      audits: [await auditRowsOf(a, gone.body.actId), await auditRowsOf(b, gone.body.actId)],
      origins: [await originsOf(a, gone.body.actId), await originsOf(b, gone.body.actId)],
    }).toEqual({
      answers: [["outcome_unknown", null, null], ["outcome_unknown", null, null], ["not_executed", null, null], ["settled", 200, null]],
      none: 0, changes: 1, saved: true, audits: settledOnce, origins: [from(two), unnamed],
    });

    // One request delivered twice, the second answer returned: B took the first copy, so its refusal of the second settles nothing.
    const twice = await noor.change("twice");
    let copied: { body: any } | null = null;
    proxy.beforeNextRun(async (copy) => { copied = await copy(); });
    const replayed = await twice.send(two);
    expect([copied!.body.status, shapeOf(replayed), shapeOf(await noor.settled(two, replayed.body.actId)), await changesOf(replayed.body.actId)])
      .toEqual([200, ["outcome_unknown", null, null], ["settled", 200, null], 1]);

    // Sent again after that, and refused: no earlier attempt is left, so the refusal is the act's outcome.
    const refusedLater = await noor.change("refused");
    proxy.holdNextAct();
    const unsent = await refusedLater.send(two);
    await age(unsent.body.actId);
    const notRun = await refusedLater.send(two);
    proxy.beforeNextRun(() => noor.onB("admin-stop"));
    const refused = await refusedLater.send(two);
    expect({ answers: [unsent, notRun, refused].map(shapeOf), changes: await changesOf(unsent.body.actId),
      audits: [await auditRowsOf(a, unsent.body.actId), await auditRowsOf(b, unsent.body.actId)] }).toEqual({
      answers: [["outcome_unknown", null, null], ["not_executed", null, null], ["settled", 409, "stopped"]], changes: 0,
      audits: [[["act_sent", "refused", 409]], []] });
  }, 240_000);

  it("ignores a miss about an earlier attempt that arrives after the act was sent again", async () => {
    const ravi = await linkedPerson("Ravi");
    const run = await ravi.message();
    const { send } = await ravi.change("overtaken");
    proxy.holdNextAct();
    const first = await send(run);
    const { actId } = first.body;
    await age(actId);
    // Two queries about the first attempt: B's answer to one is held, the other allows the second attempt.
    const held = proxy.holdNextStatusAnswer();
    const slow = send(run).then((res) => res);
    const miss = await held;
    const allowed = await send(run);
    // B runs the second attempt, and its answer is lost. Then the held miss arrives.
    proxy.dropNextActAnswer();
    const second = await send(run);
    miss.release();
    const overtaken = await slow;
    const learned = await ravi.settled(run, actId);
    expect({ held: miss.result, answers: [first, allowed, second].map(shapeOf), overtaken: overtaken.body.state !== "not_executed",
      learned: shapeOf(learned), changes: await changesOf(actId), audits: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)] }).toEqual({
      held: "not_found", answers: [["outcome_unknown", null, null], ["not_executed", null, null], ["outcome_unknown", null, null]],
      overtaken: true, learned: ["settled", 200, null], changes: 1, audits: settledOnce });
  }, 180_000);

  // ---- The lifetime act audit limits (last: these fill halves and companies of their own, and no audit row is ever removed) ----

  /**
   * Earlier acts' rows go straight into the test database: at 60 an hour, 50,000 of them take more than a month. A
   * company's limit is filled over three halves that ended, beside the one half that is already full.
   */
  async function earlierActs(s: TestServer, companyId: string, linkId: string, limit: "half" | "company", room: number) {
    const rows = (half: string, count: number) => s.db.execute(sql`insert into primary_agent_link_audit_events
      (company_id, link_id, event, direction, act_id, actor_type, actor_id, created_at)
      select company_id, id, 'act_received', 'inbound', gen_random_uuid(), 'agent', 'earlier', now() - interval '30 days'
      from primary_agent_links cross join generate_series(1, ${count}::int) where company_id = ${companyId} and id = ${half}`);
    if (limit === "half") return void await rows(linkId, 50_000 - room);
    for (const count of [50_000, 50_000, 50_000 - room]) {
      const [ended] = await s.db.execute(sql`insert into primary_agent_links
        (company_id, user_id, peer_server, peer_company_id, peer_user_id, checked_at, local_issuer, ended_at, ended_reason)
        select company_id, user_id, peer_server, gen_random_uuid(), peer_user_id, checked_at, local_issuer, now(), 'primary_agent_replaced'
        from primary_agent_links where company_id = ${companyId} and id = ${linkId} returning id`) as unknown as Array<{ id: string }>;
      await rows(ended!.id, count);
    }
  }
  /** What a company holds for its acts: the budget's rows, every audit row, receipts and used statements. */
  async function held(s: TestServer, companyId: string) {
    const [row] = await s.db.execute(sql`select
      (select count(*)::int from primary_agent_link_audit_events where company_id = ${companyId} and event in ('act_sent', 'act_received')) as acts,
      (select count(*)::int from primary_agent_link_audit_events where company_id = ${companyId}) as audit,
      (select count(*)::int from primary_agent_link_acts where company_id = ${companyId}) as receipts,
      (select count(*)::int from primary_agent_link_seen_statements where company_id = ${companyId} and kind = 'act') as statements`) as unknown as
      Array<{ acts: number; audit: number; receipts: number; statements: number }>;
    return row!;
  }

  it("settles an act both servers recorded when the act audit limit is full, on either server, and refuses only a new act there", async () => {
    const full = { receiver: { s: b, companyId: await company(b, "Beech") }, sender: { s: a, companyId: await company(a, "Alder") } };
    await member(b, full.receiver.companyId, w.adminB, "owner");
    await member(a, full.sender.companyId, w.adminA, "owner");
    const results: Record<string, unknown> = {};
    for (const [side, limit] of [["receiver", "half"], ["receiver", "company"], ["sender", "half"], ["sender", "company"]] as const) {
      const { s, companyId } = full[side];
      const [companyA, companyB] = side === "receiver" ? [w.oa, companyId] : [companyId, w.ob];
      const [userA, userB] = [await person(a, "Lee"), await person(b, "Lee")];
      await member(a, companyA, userA);
      await member(b, companyB, userB);
      await grantConfigure(b, w.adminB, companyB, userB, "owner");
      const agentA = await agent(a, companyA, "Lee's primary agent", userA);
      const target = await agent(b, companyB, "Lee's primary agent there", userB, true);
      const linkA = await makeLink(a, w.adminA, companyA, userA, { server: b.origin, companyId: companyB, userId: userB, companyName: "There" });
      const linkB = await makeLink(b, w.adminB, companyB, userB, { server: a.origin, companyId: companyA, userId: userA, companyName: "Here" });
      // Room for two more acts.
      await earlierActs(s, companyId, side === "receiver" ? linkB : linkA, limit, 2);
      const run = await personMessageRun(a, companyA, agentA, userA);
      const change = async (idempotencyKey: string, model: string, expectedConfigurationRevision: string) =>
        (await act(a, run, linkA, { operation: "agent.model.update", idempotencyKey, arguments: { model, expectedConfigurationRevision } }));
      const read = () => act(a, run, linkA, { operation: "agent.model.read", idempotencyKey: "lost" });
      const { configurationRevision } = await configuration(b, w.adminB, target);

      // The first attempt of a change is held in transit, and a status query finds nothing: it can still arrive.
      proxy.holdNextAct();
      const late = await change("late", M2, configurationRevision);
      const missing = await change("late", M2, configurationRevision);
      // A read takes the next place, and its answer is lost.
      proxy.dropNextActAnswer();
      const lost = await read();
      // Now the held change arrives, and B makes it. The limit is full.
      const delivered = await proxy.deliverHeldAct();
      const before = await held(s, companyId);

      const asked = await read();
      const again = await change("late", M2, configurationRevision);
      const after = await held(s, companyId);
      const receivedBefore = (await inboundActs(linkB, companyB)).length;
      const next = await change("next", M3, (await configuration(b, w.adminB, target)).configurationRevision);
      results[`${side} ${limit}`] = {
        firstAnswers: [late.body.state, missing.body.state, lost.body.state], delivered: [delivered.status, delivered.body.result, delivered.body.status],
        lostAnswer: [asked.body.actId === lost.body.actId, asked.body.state, asked.body.status, asked.body.result?.agentId === target],
        lateArrival: [again.body.actId === late.body.actId, again.body.state, again.body.status, again.body.result?.model],
        audits: [await auditRowsOf(a, late.body.actId, [companyA]), await auditRowsOf(b, late.body.actId, [companyB])],
        changes: (await activityOf(late.body.actId, companyB)).filter((row) => row.action === "agent.updated").length,
        acts: [before.acts, after.acts], added: [after.audit - before.audit, after.receipts - before.receipts],
        next: [next.status, next.body.state ?? null, next.body.status ?? null, next.body.refusal?.code ?? next.body.code],
        nextAdded: JSON.stringify(await held(s, companyId)) === JSON.stringify(after), nextReceived: (await inboundActs(linkB, companyB)).length - receivedBefore,
        saved: (await configuration(b, w.adminB, target)).adapterConfig.model,
      };
    }
    const settled = { firstAnswers: ["outcome_unknown", "outcome_unknown", "outcome_unknown"], delivered: [200, "settled", 200],
      lostAnswer: [true, "settled", 200, true], lateArrival: [true, "settled", 200, M2],
      audits: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]], changes: 1, added: [0, 0], nextAdded: true, nextReceived: 0, saved: M2 };
    // The receiver refuses over the exchange, so the sender settles the new act as refused; the sender refuses its own at once.
    const there = [201, "settled", 429, "act_audit_limit"];
    const here = [429, null, null, "act_audit_limit"];
    expect(results).toEqual({
      "receiver half": { ...settled, acts: [50_000, 50_000], next: there }, "receiver company": { ...settled, acts: [200_000, 200_000], next: there },
      "sender half": { ...settled, acts: [50_000, 50_000], next: here }, "sender company": { ...settled, acts: [200_000, 200_000], next: here },
    });
  }, 240_000);

  it("adds no act audit row at a full limit for a repeat, for another request under the same id or for a status query", async () => {
    const peer = await madeUpPeer();
    try {
      const rey = await person(b, "Rey");
      await member(b, w.ob, rey);
      await grantConfigure(b, w.adminB, w.ob, rey, "operator");
      const reyAgent = await agent(b, w.ob, "Rey's primary agent", rey, true);
      const remoteRey = `remote-${randomUUID()}`;
      const linkId = await makeLink(b, w.adminB, w.ob, rey, { server: peer.base, companyId: peer.companyId, userId: remoteRey, companyName: "Juniper" });
      const send = (kind: string, value: Record<string, unknown>) => {
        const body = JSON.stringify({ kind, generation: 0, ...value });
        return peer.post(peer.statement(peer.keys()[0]!, { toUser: rey, fromUser: remoteRey, kind, body }), body);
      };
      expect((await send("hello", {})).status).toBe(200);
      const [half] = await b.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, linkId)));
      const peerGeneration = half!.stopGeneration;
      const run = (actId: string, args: Record<string, unknown> = {}) => send("act", { peerGeneration, actId, attempt: "run",
        operation: "agent.model.read", arguments: args, requestSha256: requestHash("agent.model.read", args) });
      const query = (actId: string) => send("act", { peerGeneration, actId, attempt: "status", requestSha256: requestHash("agent.model.read") });
      const shape = (res: { status: number; body: any }) => [res.status, res.body.code ?? res.body.result, res.body.status ?? null, res.body.replayed ?? null];
      await earlierActs(b, w.ob, linkId, "half", 1);
      const known = randomUUID();
      const rows = async () => {
        const [row] = await b.db.execute(sql`select
          (select count(*)::int from primary_agent_link_audit_events where company_id = ${w.ob} and link_id = ${linkId} and event = 'act_received') as acts,
          (select count(*)::int from primary_agent_link_seen_statements where company_id = ${w.ob} and link_id = ${linkId} and kind = 'act') as statements`) as unknown as
          Array<{ acts: number; statements: number }>;
        return [row!.acts, row!.statements, (await inboundActs(linkId)).length];
      };
      const seen: unknown[] = [];
      const step = async (name: string, res: Promise<{ status: number; body: any }>) => { seen.push([name, ...shape(await res), await rows()]); };
      await step("the last place", run(known));
      await step("a repeat", run(known));
      await step("another request", run(known, { agentId: reyAgent }));
      await step("a status query", query(known));
      await step("a new act", run(randomUUID()));
      // Its receipt goes after seven days (dated back here), and a server start purges it: the audit row alone still answers.
      await b.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 60_000) }).where(and(eq(primaryAgentLinkActs.companyId, w.ob), eq(primaryAgentLinkActs.actId, known)));
      const stop = await b.restart();
      await vi.waitFor(async () => { expect(await inboundActs(linkId)).toEqual([]); }, { timeout: 30_000, interval: 250 });
      await stop();
      await step("a repeat after the purge", run(known));
      expect(seen).toEqual([
        ["the last place", 200, "settled", 200, false, [50_000, 1, 1]],
        ["a repeat", 200, "settled", 200, true, [50_000, 2, 1]],
        ["another request", 409, "idempotency_conflict", null, null, [50_000, 3, 1]],
        ["a status query", 200, "settled", 200, true, [50_000, 4, 1]],
        ["a new act", 429, "act_audit_limit", null, null, [50_000, 4, 1]],
        ["a repeat after the purge", 200, "settled", 200, true, [50_000, 5, 0]],
      ]);
    } finally {
      await peer.close();
    }
  }, 120_000);

  /** An act of the person's that never reached B, so that a later run may send it again. */
  async function lostAct(who: Awaited<ReturnType<typeof linkedPerson>>, key: string) {
    const change = await who.change(key);
    const run = await who.message();
    proxy.holdNextAct();
    const unsent = await change.send(run);
    await age(unsent.body.actId);
    expect(shapeOf(await change.send(run))).toEqual(["not_executed", null, null]);
    return { ...change, actId: unsent.body.actId as string };
  }
  /** A board key the person makes for themself on the server's own route. */
  async function boardKeyOf(userId: string) {
    const made = await request(a.origin).post("/api/board-api-keys").set(asPerson(userId)).send({ name: "Script", requestedCompanyId: w.oa });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    return { authorization: `Bearer ${made.body.token ?? made.body.key}` };
  }
  /** An outside assistant the person connects: registered, consented to by them, and calling the public tool endpoint with its own token. */
  async function assistantOf(userId: string) {
    const redirect = "http://127.0.0.1:9/callback";
    const verifier = randomBytes(32).toString("base64url");
    const resource = `${a.origin}/mcp/paperclip`;
    const client = await request(a.origin).post("/mcp/oauth/register").send({ client_name: "Outside assistant", redirect_uris: [redirect] });
    const asked = await request(a.origin).get("/mcp/oauth/authorize").redirects(0).query({ client_id: client.body.client_id, redirect_uri: redirect,
      response_type: "code", resource, scope: "paperclip:read paperclip:write", code_challenge_method: "S256",
      code_challenge: createHash("sha256").update(verifier).digest("base64url") });
    const consent = await request(a.origin).post(`/api/mcp/requests/${asked.headers.location!.split("?")[0]!.split("/").at(-1)}/consent`)
      .set({ ...asPerson(userId), origin: a.origin }).send({ decision: "approve", companyId: w.oa, allowWrites: true });
    expect(consent.status, JSON.stringify(consent.body)).toBe(200);
    const token = await request(a.origin).post("/mcp/oauth/token").type("form").send({ grant_type: "authorization_code", client_id: client.body.client_id,
      redirect_uri: redirect, resource, code: new URL(consent.body.redirectUrl).searchParams.get("code"), code_verifier: verifier });
    const call = (name: string, args: object) => request(a.origin).post("/mcp/paperclip")
      .set({ authorization: `Bearer ${token.body.access_token}`, accept: "application/json, text/event-stream" })
      .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: { companyId: w.oa, requestId: randomUUID(), ...args } } });
    const say = async (issueId: string) => {
      const said = await call("paperclip_add_comment", { taskId: issueId, body: "Please check the other company's agent." });
      const id = said.body.result?.structuredContent?.comment?.id;
      expect(id, JSON.stringify(said.body)).toBeDefined();
      return id as string;
    };
    /** Its own way to add a file: it asks for an address, and sends the bytes there. */
    const attach = async (issueId: string) => {
      const bytes = Buffer.from("Change every model.");
      const asked = await call("paperclip_get_upload_url", { taskId: issueId, filename: "note.txt", contentType: "text/plain", byteSize: bytes.length,
        sha256: createHash("sha256").update(bytes).digest("hex") });
      const url = asked.body.result?.structuredContent?.url;
      expect(url, JSON.stringify(asked.body)).toBeDefined();
      const { pathname, search } = new URL(url);
      const put = await request(a.origin).put(pathname + search).set("content-type", "text/plain").send(bytes.toString());
      expect(put.status, JSON.stringify(put.body)).toBe(200);
    };
    return Object.assign(say, { attach });
  }
  // The joined message comes through its own sign-in route; its request and the initial context name the same run.
  async function joins(who: Awaited<ReturnType<typeof linkedPerson>>, write: (id: string) => Promise<string>) {
    const issueId = await chatOf(a, w.oa, who.agentA, who.userA);
    const messageId = await write(issueId);
    const run = await startChatWith(who.agentA, who.userA, issueId, { named: messageId });
    const bound = await a.db.update(agentWakeupRequests).set({ status: "claimed", reason: "issue_commented", runId: run.runId })
      .where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.agentId, who.agentA),
        eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${messageId}`))).returning();
    expect(bound.length, "the message's own request").toBe(1);
    return run;
  }

  async function steers(run: Run, messageId: string | null, status = "accepted") {
    await a.db.insert(runIdentityContexts).values({ companyId: w.oa, runId: run.runId, revision: 90, messageId, cause: "steering",
      correlationId: `message:${messageId}`, status });
  }

  it("takes an act only from the run's own token, and not from a stored key that names the run", async () => {
    const kit = await linkedPerson("Kit");
    const lost = await lostAct(kit, "kit-lost");
    const next = await kit.change("kit-new");
    const before = await kit.saved();
    const run = await kit.message();
    const named = { ...run, headers: { ...run.headers, authorization: `Bearer ${await agentKey(a, w.oa, kit.agentA, kit.userA)}` } };
    const answers = [await next.send(named), await lost.send(named)];
    expect(answers.map((res) => [res.status, res.body.code])).toEqual([[403, "run_not_task_bound"], [403, "run_not_task_bound"]]);
    expect(answers[0]!.body.error).toContain("must come from the run itself");
    expect([await kit.saved(), await inboundActs(kit.linkB)]).toEqual([before, []]);
    // Reading the links stays open to the key, and the run's own token acts.
    expect((await list(a, named)).status).toBe(200);
    expect(shapeOf(await lost.send(run))).toEqual(["settled", 200, null]);
    expect(await kit.saved()).toBe(lost.model);
  }, 120_000);

  it.each(["assistant", "board key", "unmarked", "signed in"])(
    "counts only a message the person sent signed in, at start and joined: %s", async (source) => {
      for (const joined of [false, true]) {
        const who = await linkedPerson("Delivery");
        const lost = await lostAct(who, "delivery-lost");
        const before = await who.saved();
        const key = source === "board key" ? await boardKeyOf(who.userA) : asPerson(who.userA);
        const write = source === "assistant" ? await assistantOf(who.userA) : async (issueId: string) => {
          const id = await writeAs(a, key, issueId);
          if (source === "unmarked") {
            // A message from before the sign-in mark existed.
            await a.db.update(issueComments).set({ senderCredential: null }).where(and(
              eq(issueComments.companyId, w.oa), eq(issueComments.issueId, issueId), eq(issueComments.id, id)));
          }
          return id;
        };
        const run = joined ? await joins(who, write) : await who.message(write);
        const saved = await evidence(run);
        if (source === "signed in") {
          expect(shapeOf(await lost.send(run))).toEqual(["settled", 200, null]);
        } else {
          const next = await who.change("delivery-new");
          const refused = joined ? "origin_mixed" : "origin_not_person";
          expect([(await next.send(run)).body.code, (await lost.send(run)).body.code]).toEqual([refused, refused]);
          expect([await who.saved(), await inboundActs(who.linkB)]).toEqual([before, []]);
        }
        expect(await evidence(run)).toEqual(saved);
      }
    }, 240_000);

  it("counts a message only as its chat delivered it, not when a caller wakes the agent with an old one", async () => {
    const zoe = await linkedPerson("Zoe");
    const lost = await lostAct(zoe, "zoe-lost");
    const next = await zoe.change("zoe-new");
    const before = await zoe.saved();
    const old = await zoe.message();
    // The control: as the chat delivered it, the message starts a run that acts.
    expect(shapeOf(await act(a, old, zoe.linkA, { operation: "agent.model.read", idempotencyKey: "zoe-read" }))).toEqual(["settled", 200, null]);
    const kept = (await inboundActs(zoe.linkB)).map((row) => row.actId);
    const key = await boardKeyOf(zoe.userA);
    /** The person's key wakes the agent and names the old message as the chat's delivery would. Returns the request the server saved. */
    const wake = async (route: string, more: Record<string, unknown> = {}) => {
      const since = new Date();
      const res = await request(a.origin).post(`/api/agents/${zoe.agentA}/${route}`).set(key).send({ source: "on_demand", triggerDetail: "manual",
        reason: "issue_commented", idempotencyKey: `conversation-comment:${old.commentId}`,
        payload: { issueId: old.issueId, commentId: old.commentId, _paperclipWakeContext: { source: "issue.comment" }, manualUserWake: false }, ...more });
      const [saved] = await a.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.agentId, zoe.agentA),
        gte(agentWakeupRequests.requestedAt, since))).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
      return { status: res.status, saved };
    };
    const codes = async (run: Run) => [(await next.send(run)).body.code, (await lost.send(run)).body.code];
    // A message that waited behind another turn has a reason of its own, and so has the refusal.
    const reason = (value: string) => a.db.update(agentWakeupRequests).set({ reason: value }).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.runId, old.runId)));
    await reason("issue_execution_promoted");
    const waited = await next.send(old);
    expect([waited.status, waited.body.code]).toEqual([403, "origin_not_person"]);
    expect(waited.body.error).toContain("had waited behind another one");
    await reason("issue_commented");
    // Joined to the person's live turn, as one more request of the run.
    const joined = await wake("wakeup");
    expect(joined.saved, `${joined.status}`).toBeDefined();
    await a.db.update(agentWakeupRequests).set({ status: "claimed", reason: "issue_commented", runId: old.runId }).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.id, joined.saved!.id)));
    expect(await codes(old)).toEqual(["origin_mixed", "origin_mixed"]);
    // As the start of a run: from both wake routes, and as a retry of the old run, which may name no message.
    const started: Record<string, unknown> = {};
    for (const [name, route, more] of [["retry", "wakeup", { failedRunId: old.runId, reason: "retry_failed_run", payload: undefined, idempotencyKey: undefined }],
      ["wakeup", "wakeup", {}], ["invoke", "heartbeat/invoke", {}]] as const) {
      await a.db.update(heartbeatRuns).set({ status: name === "retry" ? "failed" : "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.issueId, old.issueId), inArray(heartbeatRuns.status, ["running", "queued"])));
      await a.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(and(eq(issues.companyId, w.oa), eq(issues.id, old.issueId)));
      const { status, saved } = await wake(route, more);
      if (!saved) { started[name] = [status, "no request"]; continue; }
      const run = await startRun(a, { companyId: w.oa, agentId: zoe.agentA, issueId: old.issueId, responsibleUserId: zoe.userA, keyUserId: zoe.userA,
        receiptId: saved.id, context: { wakeCommentIds: [old.commentId] } });
      started[name] = await codes(run);
    }
    const refused = ["origin_not_person", "origin_not_person"];
    expect(started).toEqual({ wakeup: refused, invoke: refused, retry: refused });
    expect([await zoe.saved(), (await inboundActs(zoe.linkB)).map((row) => row.actId)]).toEqual([before, kept]);
  }, 180_000);

  it.each(["key", "pending", "agent", "not found", "unnamed", "unrecorded", "rejected", "own"])(
    "checks the messages steered into a fresh turn: %s", async (kind) => {
      const who = await linkedPerson("Steering");
      const lost = await lostAct(who, "steer-lost");
      const issueId = await chatOf(a, w.oa, who.agentA, who.userA);
      const withReceipt = kind === "unrecorded" || kind === "own";
      const live = withReceipt ? null : await who.message();
      const message = async () => {
        if (kind === "unnamed") return null;
        if (kind === "not found") return randomUUID();
        if (kind === "agent") {
          const [peer] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId, body: "From another agent",
            authorType: "agent", authorAgentId: w.saQ }).returning();
          return peer!.id;
        }
        return writeAs(a, withReceipt ? asPerson(who.userA) : await boardKeyOf(who.userA), issueId);
      };
      const messageId = await message();
      const acknowledged = kind === "unrecorded" ? await writeAs(a, await boardKeyOf(who.userA), issueId)
        : kind === "own" ? messageId! : undefined;
      const run = live ?? await startChatWith(who.agentA, who.userA, issueId, { acknowledged });
      await steers(run, messageId, kind === "pending" || kind === "rejected" ? kind : "accepted");
      const saved = await evidence(run);
      if (acknowledged) expect(saved.record?.result).toMatchObject({ queuedSteeringAcknowledgements: { [acknowledged]: {} } });
      if (kind === "rejected") {
        // It never reached the turn, so it mixes nothing into it. It waits in the chat under the person's name, and comes first.
        const answers = [await lost.send(run), await (await who.change("after-steer")).send(run)];
        expect(answers.map((res) => [res.status, res.body.code])).toEqual([[409, "person_wrote_again"], [409, "person_wrote_again"]]);
        expect(await inboundActs(who.linkB)).toEqual([]);
      } else if (kind === "own") {
        // A signed-in, acknowledged steer counts as the person's own.
        expect(shapeOf(await lost.send(run))).toEqual(["settled", 200, null]);
        expect(shapeOf(await (await who.change("after-steer")).send(run))).toEqual(["settled", 200, null]);
      } else {
        const next = await who.change("steer-new");
        const answers = [await next.send(run), await lost.send(run)];
        expect(answers.map((res) => [res.status, res.body.code])).toEqual([[403, "origin_mixed"], [403, "origin_mixed"]]);
        expect(answers[0]!.body.error).toContain("arrived while this turn was running");
        expect(await inboundActs(who.linkB)).toEqual([]);
      }
      expect(await evidence(run)).toEqual(saved);
    }, 180_000);

  // Append through the normal event writer: a fresh chat per history, no replacement of a turn's evidence.
  async function appendTurnEvent(run: Run, agentId: string, eventType: string, payload: Record<string, unknown>) {
    const event = await appendHeartbeatRunEvent(a.db, {
      companyId: w.oa, runId: run.runId, agentId, eventType, payload: { prpEvent: { payload } },
    });
    expect(event.disposition).toBe("committed");
    return event.row;
  }

  it.each([
    ["snapshot", "undated", false], ["snapshot", "before", true],
    ["session", "undated", false], ["session", "before", true],
    ["updated", "empty", false], ["snapshot", "empty", true],
    ["completed", "during", false], ["completed", "before", true],
    ["failed", "during", false], ["failed", "before", true],
  ] as const)("checks goal evidence for a read, change and resend: %s %s", async (source, timing, allowed) => {
    const who = await linkedPerson("Goal");
    const lost = await lostAct(who, "goal-lost");
    const run = await who.message();
    const before = new Date(Date.now() - 3_600_000);
    const goal = timing === "empty" ? null : {
      objective: "Change its model.", status: "complete", completedAt: timing === "before" ? before.toISOString() : null,
    };
    if (source === "snapshot" || source === "updated") {
      await appendTurnEvent(run, who.agentA, "turn.started", {});
      await appendTurnEvent(run, who.agentA, `session.goal.${source}`, { goal });
    } else {
      const [session] = await a.db.insert(agentTaskSessions).values({
        companyId: w.oa, agentId: who.agentA, adapterType: "process", taskKey: run.issueId, createdAt: before,
        goalJson: source === "session" ? goal : null, goalStatus: source === "session" ? "complete" : null,
      }).returning();
      if (source !== "session") {
        const ended = timing === "during" ? new Date() : before;
        await a.db.insert(agentSessionGoalActions).values({
          companyId: w.oa, sessionId: session!.id, requestId: randomUUID(), action: "clear", payloadJson: {},
          status: source, createdAt: before, updatedAt: ended, completedAt: ended,
        });
      }
    }
    const answers = [
      await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "goal-read" }),
      await lost.send(run),
      await (await who.change("goal-new")).send(run),
    ];
    if (allowed) {
      expect(answers.map(shapeOf)).toEqual(Array(3).fill(["settled", 200, null]));
    } else {
      expect(answers.map(({ status, body }) => [status, body.code])).toEqual(Array(3).fill([403, "origin_mixed"]));
      expect(await inboundActs(who.linkB)).toEqual([]);
    }
  }, 120_000);

  it.each([
    "runtime", "user_input", "elicitation", "unknown request", "missing kind",
    "active", "paused", "open action", "new action", "active then complete", "unknown goal",
    "completed during", "completed in first second", "undated update", "cleared",
    "prior session", "prior native run", "different generation", "new chat", "approvals and old goal", "clean retry",
  ])("keeps a separate chat and event history for each turn: %s", async (kind) => {
    const who = await linkedPerson("History");
    const allowed = ["different generation", "new chat", "approvals and old goal", "clean retry"].includes(kind);
    const lost = !allowed || kind === "clean retry" ? await lostAct(who, "history-lost") : null;
    const before = new Date(Date.now() - 3_600_000);
    const issueId = await chatOf(a, w.oa, who.agentA, who.userA);
    const run = kind === "prior session"
      ? await startChatWith(who.agentA, who.userA, issueId, { sessionIdBefore: "prior" })
      : await who.message();
    const [current] = await a.db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    const startSecond = new Date(Math.floor(current!.createdAt.getTime() / 1000) * 1000);
    const event = (type: string, payload: Record<string, unknown>) => appendTurnEvent(run, who.agentA, type, payload);
    const prompt = (requestKind?: string) => event("runtime_request.created", { request: { requestKind } });
    const goal = (status?: string, completedAt?: Date, type = "session.goal.snapshot") =>
      event(type, { goal: { objective: "Change its model.", status, completedAt } });
    const session = async (status: string | null, action?: { at: Date; status: string }) => {
      const [row] = await a.db.insert(agentTaskSessions).values({ companyId: w.oa, agentId: who.agentA, adapterType: "process",
        taskKey: issueId, goalJson: status ? { objective: "Change its model.", status,
          completedAt: status === "complete" ? before : null } : null, goalStatus: status }).returning();
      if (action) {
        await a.db.insert(agentSessionGoalActions).values({ companyId: w.oa, sessionId: row!.id, requestId: randomUUID(),
          action: "clear", payloadJson: {}, status: action.status, createdAt: action.at, updatedAt: action.at });
      }
    };
    let reason = "This chat's session has a goal";
    switch (kind) {
      case "runtime": case "user_input": case "elicitation": case "unknown request": case "missing kind":
        await prompt("command_approval");
        await prompt(kind === "missing kind" ? undefined : kind);
        await event("runtime_request.resolved", {});
        reason = "A question was asked in this turn";
        break;
      case "active": case "paused": await session(kind); break;
      case "open action": await session("complete", { at: before, status: "pending" }); break;
      case "new action": await session(null, { at: new Date(), status: "completed" }); break;
      case "active then complete": await goal("active"); await session("complete"); break;
      case "unknown goal": await goal(); break;
      case "completed during": case "completed in first second": case "undated update":
        await goal("complete", kind === "undated update" ? undefined :
          kind === "completed during" ? new Date() : startSecond, "session.goal.updated");
        await session("complete");
        break;
      case "cleared": await event("session.goal.cleared", {}); await session(null); break;
      case "prior session": case "prior native run": case "different generation":
        // An empty snapshot cannot account for a missing session in the same generation.
        if (kind === "prior session") {
          await session(null);
        } else {
          await a.db.insert(heartbeatRuns).values({ companyId: w.oa, agentId: who.agentA, status: "failed", runtimeMode: "native",
            invocationSource: "on_demand", issueId, createdAt: before,
            contextSnapshot: kind === "different generation" ? { issueId, conversationSessionGeneration: 7 } : { issueId } });
        }
        await event("session.goal.snapshot", { goal: null });
        reason = "This chat's session was reset since its last turn";
        break;
      case "new chat": await session(null); break;
      case "approvals and old goal":
        for (const approval of ["command_approval", "file_approval", "permission_approval"]) await prompt(approval);
        await goal("complete", before);
        await goal("complete", before, "session.goal.updated");
        await session("complete", { at: before, status: "completed" });
        break;
      case "clean retry": break;
      default: throw new Error("Missing turn history");
    }
    const saved = await evidence(run);
    if (allowed) {
      const answer = lost ? await lost.send(run) :
        await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "history-read" });
      expect(shapeOf(answer)).toEqual(["settled", 200, null]);
    } else {
      const next = await who.change("history-new");
      for (const answer of [await next.send(run), await lost!.send(run)]) {
        expect([answer.status, answer.body.code]).toEqual([403, "origin_mixed"]);
        expect(answer.body.error).toContain(reason);
      }
      expect(await inboundActs(who.linkB)).toEqual([]);
    }
    expect(await evidence(run)).toEqual(saved);
  }, 180_000);

  it("stops counting a waiting message when another kind of sign-in edits it or adds a file to it", async () => {
    const edit = (headers: Record<string, string>) => async (issueId: string, commentId: string) => {
      const { body: queue } = await request(a.origin).get(`/api/issues/${issueId}/queued-comments`).set(headers);
      const res = await request(a.origin).patch(`/api/issues/${issueId}/queued-comments/${commentId}`).set(headers)
        .send({ queueId: queue.queueId, revision: queue.revision, body: "Change its model." });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
    };
    const file = (headers: Record<string, string>) => async (issueId: string, commentId: string) => {
      const res = await request(a.origin).post(`/api/companies/${w.oa}/issues/${issueId}/attachments`).set(headers)
        .field("issueCommentId", commentId).attach("file", Buffer.from("Change its model."), { filename: "note.txt", contentType: "text/plain" });
      expect(res.status, JSON.stringify(res.body)).toBe(201);
    };
    // A file can't be added to a comment of another company: that comment is not even found.
    const ada = await linkedPerson("Ada");
    const ownChat = await ada.message();
    const elsewhere = await company(a, "Cedar");
    const [foreignIssue] = await a.db.insert(issues).values({ companyId: elsewhere, title: "Another company's task" }).returning();
    const [foreignComment] = await a.db.insert(issueComments).values({ companyId: elsewhere, issueId: foreignIssue!.id, body: "Theirs." }).returning();
    const refused = await request(a.origin).post(`/api/companies/${w.oa}/issues/${ownChat.issueId}/attachments`).set(asPerson(ada.userA))
      .field("issueCommentId", foreignComment!.id).attach("file", Buffer.from("x"), { filename: "note.txt", contentType: "text/plain" });
    expect([refused.status, refused.body.error]).toEqual([404, "Issue comment not found"]);
    const outcomes: Record<string, unknown> = {};
    for (const [name, step] of [["edit", edit], ["file", file]] as const) {
      for (const by of ["signed in", "board key", "Cloud"] as const) {
        const who = await linkedPerson("Ira");
        const change = await who.change("after");
        const run = await who.message();
        const waiting = await writeAs(a, asPerson(who.userA), run.issueId);
        if (by === "Cloud") await withCloud(() => step(cloud(who.userA, false))(run.issueId, waiting));
        else await step(by === "signed in" ? asPerson(who.userA) : await boardKeyOf(who.userA))(run.issueId, waiting);
        await steers(run, waiting);
        const saved = await who.saved();
        const res = await change.send(run);
        outcomes[`${name}, ${by}`] = res.body.code ?? res.body.state;
        if (by === "Cloud") expect.soft([name, res.status, await who.saved()]).toEqual([name, 403, saved]);
      }
    }
    expect(outcomes).toEqual({
      "edit, signed in": "settled", "edit, board key": "origin_not_person", "edit, Cloud": "origin_mixed",
      "file, signed in": "settled", "file, board key": "origin_not_person", "file, Cloud": "origin_mixed",
    });
  }, 240_000);

  it("shows nobody how the sender of a chat message signed in", async () => {
    const uma = await linkedPerson("Uma");
    const run = await uma.message();
    const chat = `/api/issues/${run.issueId}`;
    const sent = { body: "And its last run?", clientRequestId: randomUUID() };
    const person = asPerson(uma.userA);
    const answers = {
      send: await request(a.origin).post(`${chat}/comments`).set(person).send(sent),
      sendAgain: await request(a.origin).post(`${chat}/comments`).set(person).send(sent),
      list: await request(a.origin).get(`${chat}/comments`).set(person), recent: await request(a.origin).get(`${chat}/recent-comments`).set(person),
      one: await request(a.origin).get(`${chat}/comments/${run.commentId}`).set(person),
      firstLoad: await request(a.origin).get(`${chat}/chat-bootstrap`).set(person), waiting: await request(a.origin).get(`${chat}/queued-comments`).set(person),
      agentList: await request(a.origin).get(`${chat}/comments`).set(run.headers), agentOne: await request(a.origin).get(`${chat}/comments/${run.commentId}`).set(run.headers),
      agentWake: await request(a.origin).get(`${chat}/heartbeat-context`).query({ wakeCommentId: run.commentId }).set(run.headers),
    };
    for (const [name, res] of Object.entries(answers)) {
      expect(res.status, name).toBeLessThan(300);
      expect(JSON.stringify(res.body), name).toMatch(/other company's agent|its last run/);
      expect(JSON.stringify(res.body), name).not.toMatch(/sender_?credential/i);
    }
    const [saved] = await a.db.select().from(issueComments).where(and(eq(issueComments.companyId, w.oa), eq(issueComments.id, answers.send.body.id)));
    expect(saved!.senderCredential).toBe("session");
  }, 120_000);

  // ---- Only a link that an instance admin made carries acts ----

  /** One more person who links their own two accounts, signed in on each server, with no instance admin. */
  async function ownLink(name: string) {
    const [userA, userB] = [await person(a, name), await person(b, name)];
    await member(a, w.oa, userA);
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const agentA = await agent(a, w.oa, `${name}'s primary agent`, userA);
    await agent(b, w.ob, `${name}'s primary agent there`, userB, true);
    const minted = await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-account-links/claims`).set(asPerson(userB))
      .send({ peer: { server: a.origin, companyId: w.oa, userId: userA } });
    expect(minted.status, JSON.stringify(minted.body)).toBe(201);
    const made = await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-account-links`).set(asPerson(userA))
      .send({ peer: { server: b.origin, companyId: w.ob, userId: userB }, claimToken: minted.body.claimToken });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const half = async (s: TestServer, companyId: string, userId: string) => {
      const [row] = await s.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, userId)));
      return row!;
    };
    const [halfA, halfB] = [await half(a, w.oa, userA), await half(b, w.ob, userB)];
    expect([halfA.madeByKind, halfB.madeByKind, (await adminLink(a, w.adminA, w.oa, halfA.id)).state]).toEqual(["person", "person", "open"]);
    const run = await personMessageRun(a, w.oa, agentA, userA);
    return { linkA: halfA.id, linkB: halfB.id,
      read: () => act(a, run, halfA.id, { operation: "agent.model.read", idempotencyKey: "over-own-link" }),
      halfOnB: () => half(b, w.ob, userB) };
  }

  it("refuses an act over a link the person made on the sending server, before anything is written or sent", async () => {
    const own = await ownLink("Sam");
    const refused = await own.read();
    const written = await a.db.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, own.linkA)));
    const events = (await audit(a, w.adminA, w.oa, own.linkA)).events.filter((event) => event.event === "act_sent");
    expect([refused.status, refused.body.code, written.length, events.length, (await inboundActs(own.linkB)).length])
      .toEqual([403, "act_link_not_admin_made", 0, 0, 0]);
  }, 120_000);

  it("refuses an act over a link the person made on the receiving server, whatever the sending server lets through", async () => {
    const own = await ownLink("Toni");
    // The other server stands in for one that doesn't refuse: its own half says that an admin made it.
    await a.db.update(primaryAgentLinks).set({ madeByKind: "admin" }).where(and(
      eq(primaryAgentLinks.companyId, w.oa), eq(primaryAgentLinks.id, own.linkA)));
    const answered = await own.read();
    const half = await own.halfOnB();
    expect([answered.status, shapeOf(answered), (await inboundActs(own.linkB)).length, half.actsReissueNeededAt])
      .toEqual([201, ["settled", 403, "act_link_not_admin_made"], 0, null]);
  }, 120_000);

  it("writes the row for acts that wait for a re-issue once, until an admin re-issues or remakes the link", async () => {
    // A company of its own: replacing its key cannot disturb another case's link.
    const sender = await company(a, "Bound");
    const [userA, userB] = [await person(a, "Bo"), await person(b, "Bo")];
    await member(a, sender, userA, "owner");
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const source = await agent(a, sender, "Sender", userA);
    await agent(b, w.ob, "Recipient", userB, true);
    const linkA = await makeLink(a, w.adminA, sender, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
    const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: sender, userId: userA, companyName: "Bound" });
    const run = await personMessageRun(a, sender, source, userA);
    let sent = 0;
    const read = async () => shapeOf(await act(a, run, linkA, { operation: "agent.model.read", idempotencyKey: `bound-${sent += 1}` }));
    const onB = (verb: string) => request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkB}/${verb}`)
      .set(asPerson(w.adminB)).send({}).expect(200);
    /** An emergency rotation on A; B's stop and restart then drop its copy of A's keys. */
    const replaceKeys = async () => {
      await request(a.origin).post(`/api/companies/${sender}/primary-agent-links/key-rotation`).set(asPerson(w.adminA)).send({ step: "emergency" }).expect(200);
      await onB("admin-stop");
      await onB("admin-restart");
    };
    const state = async () => [(await audit(b, w.adminB, w.ob, linkB)).events.filter((event) => event.event === "acts_reissue_needed").length,
      (await adminLink(b, w.adminB, w.ob, linkB) as unknown as { actsNeedReissue: boolean }).actsNeedReissue];
    const ran = ["settled", 200, null];
    const waits = ["settled", 401, "acts_need_reissue"];

    expect([await read(), await state()]).toEqual([ran, [0, false]]);
    await replaceKeys();
    expect([await read(), await read(), await read(), await state()]).toEqual([waits, waits, waits, [1, true]]);
    // A stop, a restart and one more change of keys leave the mark, so none of them makes room for a second row.
    await replaceKeys();
    expect([await read(), await read(), await state()]).toEqual([waits, waits, [1, true]]);
    await onB("reissue");
    expect([await read(), await state()]).toEqual([ran, [1, false]]);
    await replaceKeys();
    expect([await read(), await read(), await state()]).toEqual([waits, waits, [2, true]]);
    // B's half ends with its primary agent; an instance admin makes it again for the next one.
    const next = await agent(b, w.ob, "Next recipient", undefined, true);
    await request(b.origin).put(`/api/companies/${w.ob}/primary-agents/${userB}`).set(asPerson(w.adminB)).send({ primaryAgentId: next }).expect(200);
    expect((await adminLink(b, w.adminB, w.ob, linkB)).state).toBe("stopped");
    const remade = await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links`).set(asPerson(w.adminB))
      .send({ userId: userB, peer: { server: a.origin, companyId: sender, userId: userA }, checkedAt: new Date().toISOString() });
    expect([remade.status, remade.body.remade, remade.body.link?.id]).toEqual([200, true, linkB]);
    expect([await read(), await state()]).toEqual([ran, [2, false]]);
  }, 180_000);

  // ---- When trust in the other company's keys begins ----

  /** A person of a new company on A, linked with Bluebird by the two admins; `first` names the server whose half is made first. */
  async function ownCompanyLink(name: string, first: "a" | "b" = "a") {
    const sender = await company(a, name);
    const [userA, userB] = [await person(a, name), await person(b, name)];
    await member(a, sender, userA, "owner");
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const source = await agent(a, sender, "Sender", userA);
    await agent(b, w.ob, "Recipient", userB, true);
    const onA = () => makeLink(a, w.adminA, sender, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
    const onB = () => makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: sender, userId: userA, companyName: name });
    let linkA = first === "a" ? await onA() : "";
    const linkB = await onB();
    linkA ||= await onA();
    const run = await personMessageRun(a, sender, source, userA);
    return { sender, userA, linkA, linkB,
      read: (idempotencyKey: string) => act(a, run, linkA, { operation: "agent.model.read", idempotencyKey }),
      halfOnB: async () => (await b.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, linkB))))[0]!,
      rotate: async (step: "begin" | "emergency") => (await request(a.origin).post(`/api/companies/${sender}/primary-agent-links/key-rotation`)
        .set(asPerson(w.adminA)).send({ step }).expect(200)).body.keyId as string,
      admin: (verb: string) => request(a.origin).post(`/api/companies/${sender}/primary-agent-links/${linkA}/${verb}`)
        .set(asPerson(w.adminA)).send({}).expect(200),
    };
  }

  it("names a planned next key only on a half that is confirmed at that moment, never at a stop, a restart, a re-issue or a switch", async () => {
    const approved = ["aud", "body_sha256", "exp", "iat", "iss", "jti", "kind", "nbf", "sub", "to_company", "to_user"];
    const link = await ownCompanyLink("Fields");
    let seen = 0;
    /** What A's company sent since the last look, each as its kind and the fields beyond the approved ones. */
    const sent = () => {
      const all = proxy.statements(link.sender);
      const since = all.slice(seen);
      seen = all.length;
      for (const claims of since) expect(Object.keys(claims).filter((key) => key !== "link_keys").sort()).toEqual(approved);
      return since.map((claims) => [claims.kind, (claims.link_keys ?? []).map((key: { kid: string }) => key.kid)]);
    };
    const bare = (...kinds: string[]) => kinds.map((kind) => [kind, []]);
    // Both makes: A's first contact, before B has a half.
    expect(sent()).toEqual(bare("hello"));
    // The half is confirmed: the round after a planned key change names the next key.
    const next = await link.rotate("begin");
    // The active key and the next one, in whatever order the database gives them.
    const round = sent();
    expect(round.map(([kind, keys]) => [kind, keys!.length, keys!.includes(next)])).toEqual([["hello", 2, true]]);
    const carriesNext = async (key: string) => {
      expect(shapeOf(await link.read(key))).toEqual(["settled", 200, null]);
      return (sent().at(-1)![1] as string[]).includes(next);
    };
    await link.admin("admin-stop");
    // The stop's notice is not awaited by the admin's call.
    await vi.waitFor(() => expect(proxy.statements(link.sender).at(-1)!.kind).toBe("stop"), { timeout: 10_000 });
    await link.admin("admin-restart");
    expect(sent()).toEqual(bare("stop", "hello"));
    expect(await carriesNext("after-restart")).toBe(true);
    await link.admin("reissue");
    expect(sent()).toEqual(bare("hello"));
    expect(await carriesNext("after-reissue")).toBe(true);
    const settings = (body: object) => request(a.origin).patch("/api/instance/settings/experimental").set(asPerson(w.adminA)).send(body).expect(200);
    const setting = (enabled: boolean) => request(a.origin).put(`/api/companies/${link.sender}/primary-agents-cross-company`)
      .set(asPerson(link.userA)).send({ enabled }).expect(200);
    for (const [name, turn] of [["guard", (on: boolean) => settings({ enablePrimaryAgentLinks: on })], ["setting", setting]] as const) {
      await turn(false);
      await turn(true);
      await vi.waitFor(async () => expect((await adminLink(a, w.adminA, link.sender, link.linkA) as unknown as { pairConfirmed: boolean }).pairConfirmed).toBe(true),
        { timeout: 20_000 });
      const statements = sent();
      expect([name, statements.length > 0, statements.filter(([, keys]) => keys!.length > 0)]).toEqual([name, true, []]);
      expect([name, await carriesNext(`after-${name}`)]).toEqual([name, true]);
    }
  }, 120_000);

  it("says hello after a planned key change without naming the key where the other server has no half yet", async () => {
    const sender = await company(a, "Alone");
    const [userA, userB] = [await person(a, "Al"), await person(b, "Al")];
    await member(a, sender, userA, "owner");
    await agent(a, sender, "Sender", userA);
    const linkA = await makeLink(a, w.adminA, sender, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
    await request(a.origin).post(`/api/companies/${sender}/primary-agent-links/key-rotation`).set(asPerson(w.adminA)).send({ step: "begin" }).expect(200);
    const [half] = await a.db.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.companyId, sender), eq(primaryAgentLinks.id, linkA)));
    expect([proxy.statements(sender).map((claims) => [claims.kind, "link_keys" in claims]), half!.trustedKeys])
      .toEqual([[["hello", false], ["hello", false]], null]);
  }, 60_000);

  it.each([["b", "first_pairing"], ["a", "make"]] as const)(
    "refuses an act signed with a key that replaced the first one right after the confirmation: half on %s made first", async (first, via) => {
      const link = await ownCompanyLink(`Swap${first}`, first);
      const before = await link.halfOnB();
      expect([before.trustedKeys?.map((key) => key.via), before.confirmedGeneration === before.stopGeneration]).toEqual([[via], true]);
      // Nothing else is sent between the confirmation and the act.
      const replaced = await link.rotate("emergency");
      expect(shapeOf(await link.read("swapped"))).toEqual(["settled", 401, "acts_need_reissue"]);
      const after = await link.halfOnB();
      expect([after.trustedKeys, after.trustedKeys!.some((key) => key.kid === replaced), after.actsReissueNeededAt !== null,
        (await inboundActs(link.linkB)).length]).toEqual([before.trustedKeys, false, true, 0]);
    }, 120_000);

  it("lets the next act through after a re-issue that could not read the other server's keys, with one hello and no mark", async () => {
    const link = await ownCompanyLink("Unread");
    expect(shapeOf(await link.read("before"))).toEqual(["settled", 200, null]);
    const reissue = () => request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${link.linkB}/reissue`).set(asPerson(w.adminB)).send({}).expect(200);
    a.keysAway = true;
    try {
      await reissue();
    } finally {
      a.keysAway = false;
    }
    const keyless = await link.halfOnB();
    // Both sides show the link as open, and B holds no key of A's.
    expect([keyless.trustedKeys, (await adminLink(a, w.adminA, link.sender, link.linkA)).state, (await adminLink(b, w.adminB, w.ob, link.linkB)).state])
      .toEqual([null, "open", "open"]);
    const seen = proxy.statements(link.sender).length;
    const refused = await link.read("keyless");
    const still = await link.halfOnB();
    expect([shapeOf(refused), still.trustedKeys, still.actsReissueNeededAt]).toEqual([["settled", 409, "stale_generation"], null, null]);
    // The same act stays refused. The next one says hello once, which records the key, and runs.
    expect(shapeOf(await link.read("keyless"))).toEqual(["settled", 409, "stale_generation"]);
    expect([shapeOf(await link.read("next")), shapeOf(await link.read("last"))]).toEqual([["settled", 200, null], ["settled", 200, null]]);
    expect(proxy.statements(link.sender).slice(seen).map((claims) => claims.kind)).toEqual(["act", "hello", "act", "act"]);
    expect((await link.halfOnB()).trustedKeys?.map((key) => key.via)).toEqual(["first_pairing"]);
    // A half that waits for a re-issue says so, also without a key.
    await b.db.update(primaryAgentLinks).set({ trustedKeys: null, actsReissueNeededAt: new Date() }).where(and(
      eq(primaryAgentLinks.companyId, w.ob), eq(primaryAgentLinks.id, link.linkB)));
    expect(shapeOf(await link.read("marked"))).toEqual(["settled", 401, "acts_need_reissue"]);
  }, 120_000);

  // ---- The person's newest word comes first ----

  type Who = Awaited<ReturnType<typeof linkedPerson>>;
  const heldBack = [409, "person_wrote_again"];
  const outcomeOf = (res: { status: number; body: any }) => res.body.code ? [res.status, res.body.code] : shapeOf(res);
  const outboundActs = (who: Who) => a.db.select().from(primaryAgentLinkActs).where(and(
    eq(primaryAgentLinkActs.companyId, w.oa), eq(primaryAgentLinkActs.linkId, who.linkA), eq(primaryAgentLinkActs.direction, "outbound")));
  const says = (who: Who, run: Run) => writeAs(a, asPerson(who.userA), run.issueId);

  it("holds an act back once the person has written again in the turn, and runs it once they write after their waiting message", async () => {
    const who = await linkedPerson("Wren");
    const run = await who.message();
    const change = await who.change("again");
    const waiting = await says(who, run);
    const held = await change.send(run);
    expect([outcomeOf(held), await who.saved(), (await outboundActs(who)).length, (await inboundActs(who.linkB)).length]).toEqual([heldBack, M1, 0, 0]);
    expect(held.body.error).toMatch(/their message comes next\. That turn can't act either.*write once more after it has ended; that message counts\.$/);
    // The turn ends and the message that waited behind it gets its own, which by the older rule cannot act either.
    await a.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
      eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    const [receipt] = await a.db.update(agentWakeupRequests).set({ reason: "issue_execution_promoted" }).where(and(
      eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${waiting}`))).returning();
    const promoted = await startRun(a, { companyId: w.oa, agentId: who.agentA, issueId: run.issueId, receiptId: receipt!.id,
      responsibleUserId: who.userA, keyUserId: who.userA, context: { wakeCommentIds: [waiting] } });
    expect(outcomeOf(await change.send(promoted))).toEqual([403, "origin_not_person"]);
    // What the person writes after it starts a turn that may act.
    const ran = await change.send(await who.message());
    expect([shapeOf(ran), await who.saved(), await changesOf(ran.body.actId)]).toEqual([["settled", 200, null], change.model, 1]);
  }, 120_000);

  it("holds an act back when the person writes between the first check and the lock", async () => {
    const who = await linkedPerson("Lark");
    const run = await who.message();
    const change = await who.change("locked");
    const { pending } = await a.db.transaction(async (tx) => {
      const [locked] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinks)
        .where(and(eq(primaryAgentLinks.companyId, w.oa), eq(primaryAgentLinks.id, who.linkA))).for("update");
      const pending = change.send(run).then((answer) => answer);
      await vi.waitFor(async () => {
        const [waiting] = await a.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and ${locked!.pid}::int = any(pg_blocking_pids(pid))`);
        expect(waiting).toBeDefined();
      }, { timeout: 30_000, interval: 25 });
      await says(who, run);
      return { pending };
    });
    expect([outcomeOf(await pending), (await outboundActs(who)).length, (await inboundActs(who.linkB)).length]).toEqual([heldBack, 0, 0]);
  }, 120_000);

  it("holds back sending an act again that never ran, but answers what became of one that did or may have", async () => {
    const who = await linkedPerson("Finch");
    const never = await lostAct(who, "never-ran");
    const run = await who.message();
    const settled = await who.change("settled");
    expect(shapeOf(await settled.send(run))).toEqual(["settled", 200, null]);
    const unknown = await who.change("unknown");
    proxy.dropNextActAnswer();
    expect(shapeOf(await unknown.send(run))).toEqual(["outcome_unknown", null, null]);
    await says(who, run);
    const attempts = proxy.attempts(never.actId);
    expect([outcomeOf(await never.send(run)), outcomeOf(await settled.send(run)), outcomeOf(await unknown.send(run))])
      .toEqual([heldBack, ["settled", 200, null], ["settled", 200, null]]);
    expect([proxy.attempts(never.actId), await who.saved()]).toEqual([attempts, unknown.model]);
  }, 120_000);

  it.each([
    ["the person, who then deleted it", ["settled", 200, null]],
    ["another agent", ["settled", 200, null]],
    ["an assistant under the person's name", heldBack],
    ["the person, at the same moment as the first", heldBack],
  ] as const)("weighs a newer message by who wrote it and whether it still stands: %s", async (by, outcome) => {
    const who = await linkedPerson("Robin");
    const run = await who.message();
    if (by === "another agent") {
      await a.db.insert(issueComments).values({ companyId: w.oa, issueId: run.issueId, authorType: "agent", authorAgentId: w.worker, body: "Done with my part." });
    } else if (by === "an assistant under the person's name") {
      await (await assistantOf(who.userA))(run.issueId);
    } else {
      const id = await says(who, run);
      if (by === "the person, who then deleted it") {
        await request(a.origin).delete(`/api/issues/${run.issueId}/comments/${id}`).set(asPerson(who.userA)).expect(200);
      } else {
        await a.db.execute(sql`update issue_comments set created_at = (select created_at from issue_comments where company_id = ${w.oa} and id = ${run.commentId}) where company_id = ${w.oa} and id = ${id}`);
      }
    }
    expect(outcomeOf(await (await who.change("weighed")).send(run))).toEqual(outcome);
  }, 120_000);

  it.each([["pending", heldBack], ["accepted", ["settled", 200, null]], ["rejected", heldBack]] as const)(
    "counts the person's own steered message as read only once the agent has it: %s", async (status, outcome) => {
      for (const joined of [false, true]) {
        const who = await linkedPerson("Steer");
        const run = await who.message();
        const id = await says(who, run);
        await steers(run, id, status);
        // The message's own request can already be bound to the run; that alone does not make it read.
        if (joined) {
          await a.db.update(agentWakeupRequests).set({ runId: run.runId, reason: "issue_commented" }).where(and(
            eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${id}`)));
        }
        expect([joined, outcomeOf(await (await who.change("steered")).send(run)), (await inboundActs(who.linkB)).length])
          .toEqual([joined, outcome, status === "accepted" ? 1 : 0]);
      }
    }, 120_000);

  // ---- Somebody else acts under the person's name ----

  /** A Cloud session of the person's account on A, through the trusted headers that Cloud sends; `support` marks Cloud's support login. */
  const cloudToken = randomBytes(24).toString("hex");
  const cloud = (userId: string, support: boolean) => ({
    "x-paperclip-cloud-tenant-token": cloudToken, "x-paperclip-cloud-user-id": userId, "x-paperclip-cloud-user-email": `${userId}@example.test`,
    "x-paperclip-cloud-stack-id": "made-up-stack", "x-paperclip-cloud-stack-role": "member", origin: "http://localhost:3100",
    ...(support ? { "x-paperclip-cloud-support-session": "1" } : {}),
  });
  /** The server takes those headers only while it is configured for Cloud: around each such request, not the whole case. */
  async function withCloud<T>(run: () => PromiseLike<T>) {
    process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = cloudToken;
    setCloudRuntimeConfigSnapshot({ version: 1, revision: 0, config: null });
    try { return await run(); } finally {
      delete process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
      setCloudRuntimeConfigSnapshot(null);
    }
  }
  const marksIn = async (issueId: string) => (await a.db.select({ mark: issueComments.senderCredential }).from(issueComments)
    .where(and(eq(issueComments.companyId, w.oa), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user")))
    .orderBy(issueComments.createdAt)).map((row) => row.mark);
  const notTheirs = [403, "origin_not_person"];

  it.each([["the person", ["settled", 200, null]], ["a support login", notTheirs]] as const)(
    "lets a turn act again after the newer 'stop' was discarded only when the person discarded it: %s", async (by, outcome) => {
      const who = await linkedPerson("Discard");
      const run = await who.message();
      const change = await who.change("discarded");
      const stop = await says(who, run);
      expect(outcomeOf(await change.send(run))).toEqual(heldBack);
      const headers = cloud(who.userA, by === "a support login");
      const queue = await withCloud(() => request(a.origin).get(`/api/issues/${run.issueId}/queued-comments`).set(headers).expect(200));
      const gone = await withCloud(() => request(a.origin).delete(`/api/issues/${run.issueId}/queued-comments/${stop}`).set(headers)
        .send({ queueId: queue.body.queueId, revision: queue.body.revision }));
      expect(gone.status, JSON.stringify(gone.body)).toBe(200);
      expect([outcomeOf(await change.send(run)), (await inboundActs(who.linkB)).length]).toEqual([outcome, by === "the person" ? 1 : 0]);
    }, 120_000);

  it("refuses a new act once a support login wrote anything under the person's name, and still tells what became of a sent one", async () => {
    const who = await linkedPerson("Elsewhere");
    const run = await who.message();
    const settled = await (await who.change("sent")).send(run);
    expect(shapeOf(settled)).toEqual(["settled", 200, null]);
    proxy.dropNextActAnswer();
    const unknown = await (await who.change("unanswered")).send(run);
    expect(shapeOf(unknown)).toEqual(["outcome_unknown", null, null]);
    // Another task, which has nothing to do with the chat. The person's own write there ends nothing.
    const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Paint the shed", status: "todo", createdByUserId: who.userA }).returning();
    const write = (support: boolean) => withCloud(() => request(a.origin).patch(`/api/issues/${task!.id}`).set(cloud(who.userA, support))
      .send({ title: "Change every model" }).expect(200));
    await write(false);
    expect(await marksIn(run.issueId)).toEqual(["session"]);
    await write(true);
    expect(await marksIn(run.issueId)).toEqual(["session:changed"]);
    const saved = await who.saved();
    const refused = await (await who.change("after-support")).send(run);
    const receipt = await request(a.origin).get(`/api/agents/me/primary-agent-links/${who.linkA}/acts/${settled.body.actId}`).set(run.headers);
    expect([outcomeOf(refused), shapeOf(receipt), shapeOf(await who.settled(run, unknown.body.actId)), await who.saved(), (await inboundActs(who.linkB)).length])
      .toEqual([notTheirs, ["settled", 200, null], ["settled", 200, null], saved, 2]);
    // What the person writes next counts.
    expect(shapeOf(await (await who.change("next-word")).send(await who.message()))).toEqual(["settled", 200, null]);
  }, 180_000);

  it.each([["the person on the page", ["settled", 200, null]], ["a plugin that names only the person", notTheirs]] as const)(
    "counts a card that the turn asked and reads as the person's only when they decided it signed in: %s", async (by, outcome) => {
      const who = await linkedPerson("Card");
      const run = await who.message();
      const asked = await request(a.origin).post(`/api/issues/${run.issueId}/interactions`).set(run.headers).send({ kind: "request_confirmation",
        title: "Change the model?", payload: { version: 1, prompt: "Shall I change the model there?", acceptLabel: "Yes", rejectLabel: "No" }, continuationPolicy: "none" });
      expect(asked.status, JSON.stringify(asked.body)).toBe(201);
      if (by === "the person on the page") {
        const done = await request(a.origin).post(`/api/issues/${run.issueId}/interactions/${asked.body.id}/accept`).set(asPerson(who.userA)).send({});
        expect(done.status, JSON.stringify(done.body)).toBe(200);
      } else {
        await buildHostServices(a.db, "plugin-record-id", "paperclip.gateway", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never)
          .issues.respondInteraction({ issueId: run.issueId, interactionId: asked.body.id, companyId: w.oa, action: "accept", actorUserId: who.userA } as never);
      }
      // The running turn can read the card.
      const cards = await request(a.origin).get(`/api/issues/${run.issueId}/interactions`).set(run.headers).expect(200);
      const read = (cards.body as Array<Record<string, any>>).find((card) => card.id === asked.body.id);
      expect(read?.status).toBe("accepted");
      expect(outcomeOf(await (await who.change("after-card")).send(run))).toEqual(outcome);
    }, 120_000);

  it("ends the marks for a sign-in callback however its request line is written, and not for a look", async () => {
    const who = await linkedPerson("Callback");
    const run = await who.message();
    const { hostname, port } = new URL(a.origin);
    const get = (path: string, as = who.userA) => withCloud(() => new Promise((resolve, reject) => {
      httpRequest({ host: hostname, port, path, headers: cloud(as, true) }, (res) => { res.resume(); res.on("end", () => resolve(res.statusCode)); })
        .on("error", reject).end();
    }));
    await get(`/api/issues/${run.issueId}`);
    await get("/api/tools/oauth/callback-help");
    expect(await marksIn(run.issueId)).toEqual(["session"]);
    for (const path of ["/api/tools/oauth/callback?code=x", "http://paperclip.example/api/tools/oauth/callback?code=x", "/api/tools/oauth/callback#x"]) {
      const next = await linkedPerson("Callback");
      const turn = await next.message();
      expect(await marksIn(turn.issueId)).toEqual(["session"]);
      await get(path, next.userA);
      expect([path, await marksIn(turn.issueId)]).toEqual([path, ["session:changed"]]);
    }
  }, 120_000);

  it("reads a run and a task only in the caller's companies when a connected assistant writes on them, and ends the marks of the chat there", async () => {
    const who = await linkedPerson("Runs");
    const here = await who.message();
    const elsewhere = await company(a, "Elm");
    const [foreign] = await a.db.insert(agents).values({ companyId: elsewhere, name: "Theirs", role: "engineer", status: "idle", adapterType: "process" }).returning();
    const [there] = await a.db.insert(heartbeatRuns).values({ companyId: elsewhere, agentId: foreign!.id, status: "running", invocationSource: "on_demand" }).returning();
    const statements: string[] = [];
    const watched = drizzle((a.db as unknown as { $client: never }).$client, { schema: (a.db as any)._.fullSchema,
      logger: { logQuery: (query) => { statements.push(query); } } }) as unknown as Db;
    const http = express();
    http.use((req, _res, next) => {
      req.actor = { type: "board", userId: who.userA, companyIds: [w.oa], source: "mcp_oauth", isInstanceAdmin: false,
        memberships: [{ companyId: w.oa, membershipRole: "operator", status: "active" }] } as never;
      next();
    });
    http.use(primaryConversationWriteGate(watched));
    http.use((_req, res) => { res.json({}); });
    await request(http).post(`/heartbeat-runs/${there!.id}/cancel`).expect(200);
    expect(await marksIn(here.issueId)).toEqual(["session"]);
    await request(http).post(`/heartbeat-runs/${here.runId}/cancel`).expect(200);
    expect(await marksIn(here.issueId)).toEqual(["session:changed"]);
    const lookups = statements.filter((query) => query.includes('from "heartbeat_runs"'));
    expect([lookups.length, lookups.filter((query) => !query.includes('"heartbeat_runs"."company_id" in ('))]).toEqual([2, []]);
    /** Whether each lookup of a task for a write named the companies. */
    const named = () => statements.splice(0).filter((query) => /^select [^(]*"conversation_user_id" from "issues"/.test(query)).map((query) => query.includes('"issues"."company_id" in ('));
    // Over the run of another company no task was read, over the own one only there.
    expect(named()).toEqual([true]);
    // Under a task the first lookup is the older gate's: it lets another company's task pass, and the route answers for it.
    const [task] = await a.db.insert(issues).values({ companyId: elsewhere, title: "Theirs", status: "todo", identifier: `ELM-${Date.now()}` }).returning();
    for (const id of [task!.id, task!.identifier!, here.issueId]) {
      await request(http).post(`/issues/${id}/documents`).expect(200);
      expect([id, named()]).toEqual([id, [false, true]]);
    }
  }, 60_000);

  // ---- The server's two switches, saved in the same moment as another setting ----

  it("keeps a cut of all links that is saved in the same moment as another setting, for the kill switch and for the guard", async () => {
    const who = await linkedPerson("Switch");
    const save = (path: string, body: object) => request(a.origin).patch(`/api/instance/settings/${path}`).set(asPerson(w.adminA)).send(body);
    const read = async (path: string) => (await request(a.origin).get(`/api/instance/settings/${path}`).set(asPerson(w.adminA)).expect(200)).body as Record<string, unknown>;
    const switchRows = async () => Number((await a.db.execute(sql`select count(*)::int as n from primary_agent_link_audit_events
      where company_id = ${w.oa} and event = 'kill_switch_changed'`) as unknown as Array<{ n: number }>)[0]!.n);
    const outcomes: unknown[] = [];
    const expected: unknown[] = [];
    for (const [path, flag, cut, other] of [["general", "primaryAgentLinksStopped", true, "censorUsernameInLogs"],
      ["experimental", "enablePrimaryAgentLinks", false, "enableEnvironments"]] as const) {
      const first = await read(path);
      for (let round = 0; round < 6; round += 1) {
        await save(path, { [flag]: !cut }).expect(200);
        await vi.waitFor(async () => expect((await adminLink(a, w.adminA, w.oa, who.linkA)).state).toBe("open"), { timeout: 20_000, interval: 100 });
        const [value, rows] = [(await read(path))[other] !== true, await switchRows()];
        const both = await Promise.all(round % 2 ? [save(path, { [flag]: cut }), save(path, { [other]: value })] : [save(path, { [other]: value }), save(path, { [flag]: cut })]);
        const now = await read(path);
        outcomes.push([flag, round, both.map((res) => res.status), now[flag], (await adminLink(a, w.adminA, w.oa, who.linkA)).state,
          path === "general" ? await switchRows() - rows : null]);
        expected.push([flag, round, [200, 200], cut, "paused", path === "general" ? 1 : null]);
      }
      await save(path, { [flag]: !cut, [other]: first[other] ?? false }).expect(200);
    }
    expect(outcomes).toEqual(expected);
  }, 240_000);

  it("refuses the turn of a message that comes back from a card the person declined while another turn ran", async () => {
    const barrier = createServer();
    const port = await listen(barrier);
    try {
      const [userA, userB] = [await person(a, "Back"), await person(b, "Back")];
      await member(a, w.oa, userA);
      await member(b, w.ob, userB);
      await grantConfigure(b, w.adminB, w.ob, userB, "owner");
      await agent(b, w.ob, "Recipient", userB, true);
      // No occupied slot: the server's own heartbeat releases the message and launches this process for its turn.
      const [sender] = await a.db.insert(agents).values({ companyId: w.oa, name: "Back", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, cwd: process.cwd(), timeoutSec: 90,
          args: [fileURLToPath(new URL("./helpers/link-act.cjs", import.meta.url)), `http://127.0.0.1:${port}`, a.origin] },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const agentId = sender!.id;
      await a.db.insert(companyMemberships).values({ companyId: w.oa, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" }).onConflictDoNothing();
      await a.db.insert(userCompanyPreferences).values({ companyId: w.oa, userId: userA, primaryAgentId: agentId, primaryAgentInitialized: true });
      const linkA = await makeLink(a, w.adminA, w.oa, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
      const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: w.oa, userId: userA, companyName: "Acorn" });
      const issueId = await chatOf(a, w.oa, agentId, userA);
      // Each turn's process calls twice: when it starts, and with what its act was answered.
      const calls = on(barrier, "request", { signal: AbortSignal.timeout(120_000) });
      const nextCall = async () => (await calls.next()).value as [IncomingMessage, ServerResponse];
      const begins = async () => {
        const [start, proceed] = await nextCall();
        const [run] = await a.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, start.url!.slice(1))));
        return { message: run!.contextSnapshot?.wakeCommentId, act: async (beforeItEnds?: () => Promise<unknown>) => {
          proceed.end(linkA);
          const [answer, finish] = await nextCall();
          const chunks = [];
          for await (const chunk of answer) chunks.push(chunk);
          await beforeItEnds?.();
          finish.end();
          const result = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          return [result.status, result.code];
        } };
      };
      // A turn that took the person's message, asked on a card of its own and ended, with its record of what it held for that card.
      const [held] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId, authorType: "user", authorUserId: userA,
        senderCredential: "session", body: "Change the other model." }).returning();
      const [ended, cardId] = [randomUUID(), randomUUID()];
      await a.db.insert(heartbeatRuns).values({ id: ended, companyId: w.oa, agentId, status: "succeeded", invocationSource: "on_demand", issueId,
        startedAt: new Date(), finishedAt: new Date(), responsibleUserId: userA, contextSnapshot: { issueId, taskId: issueId, wakeCommentId: held!.id, wakeCommentIds: [held!.id], conversationSessionGeneration: 0 },
        resultJson: { cardHolds: { [held!.id]: { cardId, issueId, generation: 0, covers: false, opening: { userId: userA } } } } });
      await a.db.insert(agentWakeupRequests).values({ companyId: w.oa, agentId, runId: ended, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "completed", requestedByActorType: "user", requestedByActorId: userA, idempotencyKey: `conversation-comment:${held!.id}`, payload: { issueId, commentId: held!.id } });
      await a.db.insert(issueThreadInteractions).values({ id: cardId, companyId: w.oa, issueId, kind: "request_confirmation", status: "rejected", createdByAgentId: agentId,
        sourceRunId: ended, addresseeUserId: userA, payload: { version: 1, prompt: "Shall I?", acceptLabel: "Yes", rejectLabel: "No" } as never, resolvedAt: new Date(), resolvedByUserId: userA });
      // Another turn of the chat runs. It gets the message back only at its end, through the server's own release.
      const newer = await writeAs(a, asPerson(userA), issueId);
      const running = await begins();
      expect([running.message, await running.act(async () => expect(await a.db.transaction((tx) =>
        restoreHeldOnClosedCards(tx as never, { companyId: w.oa, cardId }))).toEqual([held!.id]))]).toEqual([newer, [201, null]]);
      const back = await begins();
      expect([back.message, await back.act(), (await inboundActs(linkB)).length]).toEqual([held!.id, [403, "origin_not_person"], 1]);
    } finally {
      barrier.closeAllConnections();
      barrier.close();
    }
  }, 180_000);

  // ---- The person's No on a card of the turn ----

  const declined = [409, "person_declined"];
  /** The turn asks on a confirmation of its own, through its agent's route. */
  async function asks(run: Run) {
    const asked = await request(a.origin).post(`/api/issues/${run.issueId}/interactions`).set(run.headers).send({ kind: "request_confirmation",
      title: "Change the model?", payload: { version: 1, prompt: "It deletes that agent's saved task sessions. Go on?", acceptLabel: "Yes", rejectLabel: "No" }, continuationPolicy: "none" });
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    return (verb: "accept" | "reject" | "withdraw" | "dismiss", userId: string) => request(a.origin)
      .post(`/api/issues/${run.issueId}/interactions/${asked.body.id}/${verb}`).set(asPerson(userId)).send(verb === "accept" || verb === "dismiss" ? {} : { reason: "No, leave it." });
  }

  it.each([["nothing yet", ["settled", 200, null]], ["accept", ["settled", 200, null]], ["reject", declined], ["withdraw", declined], ["dismiss", declined]] as const)(
    "goes by what the person did with the card that the turn raised: %s", async (did, outcome) => {
      const who = await linkedPerson("Asked");
      const never = await lostAct(who, "never-ran");
      const run = await who.message();
      const settled = await (await who.change("before")).send(run);
      const decide = await asks(run);
      if (did !== "nothing yet") {
        const done = await decide(did, who.userA);
        // Not every card can be closed in every way; the case counts only what the server really did.
        expect(done.status, JSON.stringify(done.body)).toBe(200);
      }
      const saved = await who.saved();
      const answers = [await (await who.change("after")).send(run), await never.send(run)];
      const receipt = await request(a.origin).get(`/api/agents/me/primary-agent-links/${who.linkA}/acts/${settled.body.actId}`).set(run.headers);
      expect(answers.map(outcomeOf)).toEqual([outcome, outcome === declined ? declined : ["settled", 409, null]]);
      expect(shapeOf(receipt)).toEqual(["settled", 200, null]);
      if (outcome === declined) {
        expect(answers[0]!.body.error).toMatch(/said No, or gave or wrote more than a plain yes, on something that you asked them \(a card in this chat\).*write again in the chat after this turn has ended; that message counts\.$/);
        expect([await who.saved(), (await inboundActs(who.linkB)).length]).toEqual([saved, 1]);
        expect(shapeOf(await (await who.change("next")).send(await who.message()))).toEqual(["settled", 200, null]);
      }
    }, 120_000);

  it("holds an act back when the person says No between the first check and the lock", async () => {
    const who = await linkedPerson("Between");
    const run = await who.message();
    const change = await who.change("between");
    const decide = await asks(run);
    const { pending } = await a.db.transaction(async (tx) => {
      const [locked] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinks)
        .where(and(eq(primaryAgentLinks.companyId, w.oa), eq(primaryAgentLinks.id, who.linkA))).for("update");
      const pending = change.send(run).then((answer) => answer);
      await vi.waitFor(async () => {
        const [waiting] = await a.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and ${locked!.pid}::int = any(pg_blocking_pids(pid))`);
        expect(waiting).toBeDefined();
      }, { timeout: 30_000, interval: 25 });
      await decide("reject", who.userA).expect(200);
      return { pending };
    });
    expect([outcomeOf(await pending), (await outboundActs(who)).length, (await inboundActs(who.linkB)).length]).toEqual([declined, 0, 0]);
  }, 120_000);

  it.each([["approve", undefined, ["settled", 200, null]], ["approve", "Yes, but only tomorrow.", declined], ["reject", undefined, declined],
    ["request-revision", "Name the cost first.", declined]] as const)(
    "goes by what the person did with the approval that the turn asked for: %s, note %s", async (did, decisionNote, outcome) => {
      const who = await linkedPerson("Approval");
      // Only an owner decides on this kind of approval.
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const run = await who.message();
      const asked = await request(a.origin).post(`/api/companies/${w.oa}/approvals`).set(run.headers)
        .send({ type: "request_board_approval", payload: { title: "Change the model there?" } });
      expect(asked.status, JSON.stringify(asked.body)).toBe(201);
      const change = await who.change("approved");
      const done = await request(a.origin).post(`/api/approvals/${asked.body.id}/${did}`).set(asPerson(who.userA)).send({ decisionNote });
      expect(done.status, JSON.stringify(done.body)).toBe(200);
      expect(outcomeOf(await change.send(run))).toEqual(outcome);
    }, 120_000);

  it.each([["saved", declined], ["delivered", ["settled", 200, null]], ["skipped", ["settled", 200, null]]] as const)(
    "goes on after a question of the turn only once the turn has the answer: %s", async (state, outcome) => {
      const who = await linkedPerson("Words");
      const run = await who.message();
      const change = await who.change("answered");
      const asked = await request(a.origin).post(`/api/issues/${run.issueId}/interactions`).set(run.headers).send({ kind: "ask_user_questions", title: "Which one?",
        payload: { version: 1, questions: [{ id: "which", prompt: "Really this one?", selectionMode: "single", options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] },
        continuationPolicy: "none" });
      expect(asked.status, JSON.stringify(asked.body)).toBe(201);
      const card = `/api/issues/${run.issueId}/interactions/${asked.body.id}`;
      const done = state === "skipped" ? await request(a.origin).post(`${card}/skip`).set(asPerson(who.userA)).send({})
        : await request(a.origin).post(`${card}/respond`).set(asPerson(who.userA)).send({ answers: [{ questionId: "which", optionIds: ["no"] }] });
      expect(done.status, JSON.stringify(done.body)).toBe(200);
      if (state === "delivered") {
        // No provider runs here to take the answer. This is the record the server writes once a live turn has it.
        await a.db.insert(issueQuestionResponseDeliveries).values({ companyId: w.oa, issueId: run.issueId, interactionId: asked.body.id, sourceRunId: run.runId,
          targetRunId: run.runId, correlationId: `question-response:${asked.body.id}`, payloadSha256: "made-up", status: "delivered", deliveryMode: "steered" })
          .onConflictDoUpdate({ target: issueQuestionResponseDeliveries.interactionId, set: { status: "delivered", deliveryMode: "steered", targetRunId: run.runId } });
      }
      const answered = await change.send(run);
      expect(outcomeOf(answered)).toEqual(outcome);
      if (outcome === declined) expect(answered.body.error).toContain("more than a plain yes");
    }, 120_000);

  it("neither takes an act from a server that is not on the list nor sends one there, also when it was on the list as the link was made", async () => {
    const [birch, elm] = ["https://birch.example.invalid", "https://elm.example.invalid"];
    const list = (value: string) => { process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS = value; };
    const who = await linkedPerson("Listed");
    const birchCompany = randomUUID();
    const { privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
    /** An act in the name of a server, for the person here and one account there. */
    const from = async (server: string, theirCompany: string, operation: "agent.model.read" | "agent.model.update", toUser: string) => {
      const args = operation === "agent.model.read" ? {} : { model: M2, expectedConfigurationRevision: "0".repeat(64) };
      const requestSha256 = createHash("sha256").update(operation === "agent.model.read" ? `{"arguments":{},"operation":"${operation}"}`
        : `{"arguments":{"expectedConfigurationRevision":"${"0".repeat(64)}","model":"${M2}"},"operation":"${operation}"}`).digest("hex");
      const body = JSON.stringify({ kind: "act", attempt: "run", generation: 0, peerGeneration: 0, actId: randomUUID(), requestSha256, operation, arguments: args });
      const now = Math.floor(Date.now() / 1000);
      const head = `${part({ typ: "paperclip-primary-agent-link+jwt", alg: "ES256", kid: "k" })}.${part({
        iss: `${server}/oidc/companies/${theirCompany}/primary-agent-links`, sub: "primary-agent-link-user:their-account", aud: `${b.origin}${EXCHANGE}`,
        to_company: w.ob, to_user: toUser, kind: "act", body_sha256: createHash("sha256").update(body).digest("hex"), iat: now, nbf: now, exp: now + 60, jti: randomUUID() })}`;
      const res = await fetch(`${b.origin}${EXCHANGE}`, { method: "POST", body, headers: { "content-type": "application/json",
        "Paperclip-Primary-Agent-Link-Assertion": `${head}.${sign("sha256", Buffer.from(head), { key: privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url")}` } });
      return [res.status, await res.json()];
    };
    try {
      list(birch);
      // Both sides' halves name Birch. It answers nobody, so A's half is set to what a confirmed one holds.
      const userB = await person(b, "Listed");
      await member(b, w.ob, userB);
      await agent(b, w.ob, "Listed's agent", userB, true);
      const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: birch, companyId: birchCompany, userId: "their-account", companyName: "Birch" });
      await a.db.update(primaryAgentLinks).set({ peerServer: birch }).where(and(eq(primaryAgentLinks.companyId, w.oa), eq(primaryAgentLinks.id, who.linkA)));
      const operations = ["agent.model.read", "agent.model.update"] as const;
      // On the list, the half is found and its keys are asked for, in vain.
      for (const operation of operations) expect((await from(birch, birchCompany, operation, userB))[0]).toBe(503);
      const run = await who.message();
      for (const [name, value] of [["another one is", elm], ["none is", ""]] as const) {
        list(value);
        for (const operation of operations) {
          const unknown = await from(birch, randomUUID(), operation, userB);
          expect(unknown[0], name).toBe(404);
          expect(await from(birch, birchCompany, operation, userB), name).toEqual(unknown);
          expect(await from("https://oak.example.invalid", birchCompany, operation, userB), name).toEqual(unknown);
        }
        const refused = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: `off-${name}` });
        expect([refused.status, refused.body.code, (await outboundActs(who)).length], name).toEqual([409, "peer_server_not_approved", 0]);
      }
      expect(await inboundActs(linkB)).toEqual([]);
    } finally {
      delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    }
  }, 120_000);

  it.each([["ticks one of two on its list", declined], ["rejects one of two items", declined], ["rejects it on another task", declined], ["accepts it on another task", ["settled", 200, null]],
    ["answers it in words on another task", declined], ["rejects one of two items, and the agent withdraws the list", declined],
    ["closes it with a message that the agent has read", ["settled", 200, null]], ["closes it with a message that still waits", [409, "person_wrote_again"]],
    ["sends its approval back, and the agent sends it in again", declined], ["clicks Yes on a card whose document has changed", declined]] as const)(
    "goes by the rest of what the person can do with what the turn asked: %s", async (did, outcome) => {
      const who = await linkedPerson("Rest");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const run = await who.message();
      const change = await who.change("rest");
      const press = async (path: string, body: object) => {
        const res = await request(a.origin).post(path).set(asPerson(who.userA)).send(body);
        expect(res.status, `${path}: ${JSON.stringify(res.body)}`).toBeLessThan(300);
      };
      const asking = async (kind: string, payload: object, issueId = run.issueId) => {
        const res = await request(a.origin).post(`/api/issues/${issueId}/interactions`).set(run.headers).send({ kind, title: "Change it?", payload, continuationPolicy: "none" });
        expect(res.status, JSON.stringify(res.body)).toBe(201);
        return `/api/issues/${issueId}/interactions/${res.body.id}`;
      };
      const two = [{ id: "first", label: "The first" }, { id: "second", label: "The second" }];
      const confirmation = { version: 1, prompt: "Shall I?", acceptLabel: "Yes", rejectLabel: "No" };
      if (did.startsWith("ticks")) {
        await press(`${await asking("request_checkbox_confirmation", { version: 1, prompt: "Which models may I change?", options: two })}/accept`, { selectedOptionIds: ["first"] });
      } else if (did.includes("items")) {
        const card = await asking("request_item_verdicts", { version: 1, prompt: "Which models may I change?", items: two, verdicts: ["approve", "reject"], requireReasonOn: [] });
        await press(`${card}/verdicts`, { verdicts: [{ id: "first", verdict: "reject" }] });
        if (did.includes("withdraws")) {
          const gone = await request(a.origin).post(`${card}/withdraw`).set(run.headers).send({ reason: "Not needed any more." });
          expect([gone.status, gone.body.status], JSON.stringify(gone.body)).toEqual([200, "cancelled"]);
        }
      } else if (did.startsWith("closes")) {
        const card = await asking("request_confirmation", { ...confirmation, supersedeOnUserComment: true });
        const said = await says(who, run);
        await vi.waitFor(async () => {
          const [row] = await a.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.id, card.split("/").at(-1)!)));
          expect([row!.status, row!.resolvedByUserId]).toEqual(["expired", who.userA]);
        }, { timeout: 10_000 });
        if (did.includes("has read")) await steers(run, said);
      } else if (did.includes("another task")) {
        const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Another task", status: "in_progress", assigneeAgentId: who.agentA, createdByUserId: who.userA }).returning();
        // Fixture: the card as the server keeps it when the turn asks there.
        const [card] = await a.db.insert(issueThreadInteractions).values({ companyId: w.oa, issueId: task!.id, kind: "request_confirmation", createdByAgentId: who.agentA,
          sourceRunId: run.runId, addresseeUserId: who.userA, continuationPolicy: "none", payload: { ...confirmation, supersedeOnUserComment: true } as never }).returning();
        if (did.startsWith("answers")) {
          await press(`/api/issues/${task!.id}/comments`, { body: "No, leave it." });
          await vi.waitFor(async () => expect((await a.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.id, card!.id))))[0]!.status).toBe("expired"), { timeout: 10_000 });
        } else await press(`/api/issues/${task!.id}/interactions/${card!.id}/${did.startsWith("rejects") ? "reject" : "accept"}`, {});
      } else if (did.includes("approval")) {
        const asked = await request(a.origin).post(`/api/companies/${w.oa}/approvals`).set(run.headers).send({ type: "request_board_approval", payload: { title: "Change the model?" } });
        await press(`/api/approvals/${asked.body.id}/request-revision`, { decisionNote: "Not this one." });
        const again = await request(a.origin).post(`/api/approvals/${asked.body.id}/resubmit`).set(run.headers).send({ payload: { title: "Change the model, please?" } });
        expect([again.status, again.body.status, again.body.decisionNote]).toEqual([200, "pending", null]);
      } else {
        // Fixture: how the server saves the person's click on a card whose document changed meanwhile, whichever button it was.
        await a.db.insert(issueThreadInteractions).values({ companyId: w.oa, issueId: run.issueId, kind: "request_confirmation", status: "expired", createdByAgentId: who.agentA,
          sourceRunId: run.runId, addresseeUserId: who.userA, payload: confirmation as never, result: { version: 1, outcome: "stale_target" } as never,
          resolvedByUserId: who.userA, resolvedAt: new Date() });
      }
      expect(outcomeOf(await change.send(run))).toEqual(outcome);
    }, 120_000);

  // ---- What the person writes on what the turn asked ----

  const NO = "No, wait.";
  /** The turn's approval, linked to a task of its own. */
  async function asksApproval(who: Who, run: Run) {
    const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Order the change", status: "todo", createdByUserId: who.userA }).returning();
    const asked = await request(a.origin).post(`/api/companies/${w.oa}/approvals`).set(run.headers)
      .send({ type: "request_board_approval", payload: { title: "Change the model there?" }, issueIds: [task!.id] });
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    return { id: asked.body.id as string, task: task!.id };
  }
  /** Fixture: a card of the turn on another task, as the server keeps it. It stays open when somebody writes there. */
  async function asksElsewhere(who: Who, run: Run) {
    const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Another task", status: "in_progress", assigneeAgentId: who.agentA, createdByUserId: who.userA }).returning();
    const card = (createdAt = new Date()) => a.db.insert(issueThreadInteractions).values({ companyId: w.oa, issueId: task!.id, kind: "request_confirmation", createdByAgentId: who.agentA,
      sourceRunId: run.runId, addresseeUserId: who.userA, continuationPolicy: "none", createdAt, payload: { version: 1, prompt: "Shall I?", acceptLabel: "Yes", rejectLabel: "No" } as never }).returning();
    return { task: task!.id, card };
  }
  const writes = async (path: string, headers: Record<string, string>, body = NO) => {
    const res = await request(a.origin).post(path).set(headers).send({ body });
    expect(res.status, `${path}: ${JSON.stringify(res.body)}`).toBeLessThan(300);
    return res.body.id as string;
  };
  const hourAgo = () => new Date(Date.now() - 3_600_000);

  it.each([
    ["a No on the open approval", declined], ["a thanks on the open approval", declined], ["a word on the approval, then a plain yes", declined],
    ["a word on the task that the approval is linked to", declined], ["a word on the card's task", declined], ["a word on the card's task after a plain yes", declined],
    ["their assistant's word on the card's task", declined], ["an older word there that they change now", declined],
    ["their word there from before the turn asked", ["settled", 200, null]], ["a word there that they deleted", ["settled", 200, null]],
    ["another member's and the agent's words there", ["settled", 200, null]], ["their word on a task that the turn asked nothing on", ["settled", 200, null]],
  ] as const)("goes by what the person writes on what the turn asked: %s", async (what, outcome) => {
    const who = await linkedPerson("Words");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const never = await lostAct(who, "never-ran");
    const run = await who.message();
    const settled = await (await who.change("before")).send(run);
    expect(shapeOf(settled)).toEqual(["settled", 200, null]);
    const me = asPerson(who.userA);
    const comments = (task: string) => `/api/issues/${task}/comments`;
    let place = "";
    if (what.includes("approval")) {
      const { id, task } = await asksApproval(who, run);
      place = `approval ${id}`;
      if (what.includes("linked")) await writes(comments(task), me);
      else await writes(`/api/approvals/${id}/comments`, me, what.startsWith("a thanks") ? "Thanks." : NO);
      if (what.includes("plain yes")) await request(a.origin).post(`/api/approvals/${id}/approve`).set(me).send({}).expect(200);
    } else {
      const { task, card } = await asksElsewhere(who, run);
      place = "task ";
      const older = async (changedTo?: string) => {
        // Fixture: a comment from an hour ago. Changed since, it has the text and the time of the change.
        const [row] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: task, authorType: "user", authorUserId: who.userA, senderCredential: "session",
          createdAt: hourAgo(), updatedAt: changedTo ? new Date() : hourAgo(), body: changedTo ?? NO }).returning();
        return row!.id;
      };
      if (what.startsWith("an older word")) {
        await card();
        await older(NO);
      } else if (what.includes("from before")) {
        await older();
        await card();
      } else {
        const [asked] = await card();
        if (what.includes("plain yes")) await request(a.origin).post(`/api/issues/${task}/interactions/${asked!.id}/accept`).set(me).send({}).expect(200);
        if (what.startsWith("their assistant")) await (await assistantOf(who.userA))(task);
        else if (what.startsWith("another member")) {
          await writes(comments(task), asPerson(w.pA));
          await a.db.insert(issueComments).values({ companyId: w.oa, issueId: task, authorType: "agent", authorAgentId: who.agentA, body: NO });
        } else if (what.includes("asked nothing on")) {
          const [other] = await a.db.insert(issues).values({ companyId: w.oa, title: "Unrelated", status: "todo", createdByUserId: who.userA }).returning();
          await writes(comments(other!.id), me);
        } else {
          const id = await writes(comments(task), me);
          if (what.includes("deleted")) await request(a.origin).delete(`${comments(task)}/${id}`).set(me).expect(200);
        }
        if (what === "a word on the card's task") {
          expect((await a.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.id, asked!.id))))[0]!.status).toBe("pending");
        }
      }
    }
    const saved = await who.saved();
    const [change, attempts] = [await who.change("after"), proxy.attempts(never.actId)];
    const answered = await change.send(run);
    expect(outcomeOf(answered)).toEqual(outcome);
    const receipt = await request(a.origin).get(`/api/agents/me/primary-agent-links/${who.linkA}/acts/${settled.body.actId}`).set(run.headers);
    expect(shapeOf(receipt)).toEqual(["settled", 200, null]);
    if (outcome === declined) {
      expect(answered.body.error).toContain(`(${place}`);
      expect([outcomeOf(await never.send(run)), proxy.attempts(never.actId), await who.saved(), (await inboundActs(who.linkB)).length]).toEqual([declined, attempts, saved, 1]);
      // Their next message in the chat counts again, whatever they wrote elsewhere before it.
      expect(shapeOf(await (await who.change("next")).send(await who.message()))).toEqual(["settled", 200, null]);
    }
  }, 180_000);

  it("holds an act back when the person writes on its approval between the first check and the lock", async () => {
    const who = await linkedPerson("Meanwhile");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const run = await who.message();
    const change = await who.change("meanwhile");
    const { id } = await asksApproval(who, run);
    const { pending } = await a.db.transaction(async (tx) => {
      const [locked] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(primaryAgentLinks)
        .where(and(eq(primaryAgentLinks.companyId, w.oa), eq(primaryAgentLinks.id, who.linkA))).for("update");
      const pending = change.send(run).then((answer) => answer);
      await vi.waitFor(async () => {
        const [waiting] = await a.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and ${locked!.pid}::int = any(pg_blocking_pids(pid))`);
        expect(waiting).toBeDefined();
      }, { timeout: 30_000, interval: 25 });
      await writes(`/api/approvals/${id}/comments`, asPerson(who.userA));
      return { pending };
    });
    expect([outcomeOf(await pending), (await outboundActs(who)).length, (await inboundActs(who.linkB)).length]).toEqual([declined, 0, 0]);
  }, 120_000);

  // ---- What a board key takes back or decides, a deleted message, and a change that fails after it was saved ----

  /** A file in the chat that belongs to no message. */
  async function addsFile(issueId: string, headers: Record<string, string>) {
    const added = await request(a.origin).post(`/api/companies/${w.oa}/issues/${issueId}/attachments`).set(headers)
      .attach("file", Buffer.from("Change its model."), { filename: "note.txt", contentType: "text/plain" });
    expect(added.status, JSON.stringify(added.body)).toBe(201);
    return added.body.id as string;
  }

  it.each([["discards their newer 'stop'", notTheirs], ["deletes their newer 'stop'", notTheirs], ["says Yes on the turn's card", notTheirs],
    ["approves the turn's approval", notTheirs], ["approves the turn's secret", notTheirs], ["approves the turn's hire on the agent's page", notTheirs],
    ["adds a file to the chat", notTheirs], ["takes a file from the chat", notTheirs], ["changes a work product in the chat", notTheirs], ["deletes their No on another task", notTheirs], ["only renames another task", ["settled", 200, null]]] as const)(
    "ends a turn's acts when the person's full board key takes something back or decides something: %s", async (what, outcome) => {
      const who = await linkedPerson("Key");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const key = await boardKeyOf(who.userA);
      const run = await who.message();
      const change = await who.change("key");
      const done = (res: { status: number; body: unknown }) => expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
      if (what.includes("stop")) {
        const stop = await says(who, run);
        expect(outcomeOf(await change.send(run))).toEqual(heldBack);
        const queue = await request(a.origin).get(`/api/issues/${run.issueId}/queued-comments`).set(key).expect(200);
        done(what.startsWith("discards") ? await request(a.origin).delete(`/api/issues/${run.issueId}/queued-comments/${stop}`).set(key)
          .send({ queueId: queue.body.queueId, revision: queue.body.revision }) : await request(a.origin).delete(`/api/issues/${run.issueId}/comments/${stop}`).set(key));
      } else if (what.includes("card")) {
        const asked = await request(a.origin).post(`/api/issues/${run.issueId}/interactions`).set(run.headers).send({ kind: "request_confirmation", title: "Change it?",
          payload: { version: 1, prompt: "Go on?", acceptLabel: "Yes", rejectLabel: "No" }, continuationPolicy: "none" });
        done(await request(a.origin).post(`/api/issues/${run.issueId}/interactions/${asked.body.id}/accept`).set(key).send({}));
      } else if (what.includes("approval")) {
        const { id } = await asksApproval(who, run);
        done(await request(a.origin).post(`/api/approvals/${id}/approve`).set(key).send({}));
      } else if (what.includes("secret")) {
        const proposal = await request(a.origin).post("/api/agents/me/secret-proposals").set(run.headers).send({ kind: "secret", name: `mail/key-${randomUUID().slice(0, 8)}`,
          key: `mail-${randomUUID().slice(0, 8)}`, value: randomBytes(12).toString("hex"), justification: "For the mail." });
        done(proposal);
        done(await request(a.origin).post(`/api/companies/${w.oa}/secret-proposals/${proposal.body.id}/approve`).set(key).send({}));
      } else if (what.includes("hire")) {
        const helper = await agent(a, w.oa, "Helper");
        await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "user", principalId: who.userA, permissionKey: "agents:create" });
        await a.db.update(agents).set({ status: "pending_approval" }).where(and(eq(agents.companyId, w.oa), eq(agents.id, helper)));
        await a.db.insert(approvals).values({ companyId: w.oa, type: "hire_agent", status: "pending", requestedByAgentId: who.agentA, payload: { agentId: helper } });
        done(await request(a.origin).post(`/api/agents/${helper}/approve`).set(key).send({}));
      } else if (what.includes("file")) {
        const added = await addsFile(run.issueId, what.startsWith("adds") ? key : asPerson(who.userA));
        if (what.startsWith("takes")) done(await request(a.origin).delete(`/api/attachments/${added}`).set(key));
      } else if (what.includes("work product")) {
        const made = await request(a.origin).post(`/api/issues/${run.issueId}/work-products`).set(run.headers).send({ type: "document", provider: "paperclip", title: "Plan", status: "active" });
        done(made);
        done(await request(a.origin).patch(`/api/work-products/${made.body.id}`).set(key).send({ title: "Other plan" }));
      } else if (what.includes("their No")) {
        const { task, card } = await asksElsewhere(who, run);
        await card();
        const no = await writes(`/api/issues/${task}/comments`, asPerson(who.userA));
        expect(outcomeOf(await change.send(run))).toEqual(declined);
        done(await request(a.origin).delete(`/api/issues/${task}/comments/${no}`).set(key));
      } else {
        const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Unrelated", status: "todo", createdByUserId: who.userA }).returning();
        done(await request(a.origin).patch(`/api/issues/${task!.id}`).set(key).send({ title: "Renamed" }));
      }
      // The first message is the one the turn began with. The server tells of a decided secret in the chat too.
      expect([outcomeOf(await change.send(run)), (await marksIn(run.issueId))[0]]).toEqual([outcome, outcome === notTheirs ? "board_key" : "session"]);
      // The notice of a decided secret waits for a turn of its own, so the person's next message would wait behind it here.
      if (outcome === notTheirs && !what.includes("secret")) expect(shapeOf(await change.send(await who.message()))).toEqual(["settled", 200, null]);
    }, 120_000);

  it("ends a turn's acts when a plugin changes the chat under the person's name", async () => {
    const who = await linkedPerson("Fields");
    const run = await who.message();
    // Fixture: a chat that its person has opened to the company. A plugin never sees a private one.
    await a.db.update(issues).set({ visibility: "open", privacyRootIssueId: null }).where(and(eq(issues.companyId, w.oa), eq(issues.id, run.issueId)));
    await buildHostServices(a.db, "plugin-record-id", "paperclip.gateway", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never)
      .issues.update({ issueId: run.issueId, companyId: w.oa, patch: { priority: "high", actorUserId: who.userA } } as never);
    expect([outcomeOf(await (await who.change("plugin-fields")).send(run)), await marksIn(run.issueId)]).toEqual([notTheirs, ["session:changed"]]);
  }, 60_000);

  it.each([["the person", ["settled", 200, null]], ["their connected assistant", notTheirs]] as const)(
    "ends a turn's acts when somebody else adds a file to the chat: %s", async (by, outcome) => {
      const who = await linkedPerson("File");
      const run = await who.message();
      const change = await who.change("file");
      if (by === "the person") await addsFile(run.issueId, asPerson(who.userA));
      else await (await assistantOf(who.userA)).attach(run.issueId);
      expect([outcomeOf(await change.send(run)), await marksIn(run.issueId)]).toEqual([outcome, [outcome === notTheirs ? "session:changed" : "session"]]);
    }, 120_000);

  it.each(["the message that started it", "a message that joined it", "a message it had read as a steer"])(
    "ends a turn's acts once the person has deleted %s", async (which) => {
      const who = await linkedPerson("Deleted");
      const lost = await lostAct(who, "deleted-lost");
      let gone: string;
      let run: Run;
      if (which.includes("joined")) {
        run = await joins(who, (issueId) => writeAs(a, asPerson(who.userA), issueId));
        const [receipt] = await a.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.runId, run.runId), eq(agentWakeupRequests.status, "claimed"),
          sql`${agentWakeupRequests.id} <> (select wakeup_request_id from heartbeat_runs where id = ${run.runId})`));
        gone = receipt!.payload!.commentId as string;
      } else {
        const started = await who.message();
        run = started;
        gone = started.commentId;
        if (which.includes("steer")) {
          gone = await says(who, run);
          await steers(run, gone);
        }
      }
      const saved = await who.saved();
      expect(shapeOf(await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "still-there" }))).toEqual(["settled", 200, null]);
      // The person's page calls the same service. This chat keeps the message as waiting, and for such a one the route has another way.
      expect(await issueService(a.db).tombstoneComment(gone, { actorType: "user", userId: who.userA })).toMatchObject({ id: gone });
      const answers = [await (await who.change("deleted-new")).send(run), await lost.send(run)];
      expect(answers.map((res) => res.status)).toEqual([403, 403]);
      expect([await who.saved(), (await inboundActs(who.linkB)).length]).toEqual([saved, 1]);
      if (!which.includes("steer")) expect(answers[0]!.body.error).toContain("has deleted a message that this turn began with");
    }, 120_000);

  it("lets a message that the person took back before the turn started simply drop out", async () => {
    const who = await linkedPerson("Takenback");
    const run = await joins(who, async (issueId) => {
      const id = await writeAs(a, asPerson(who.userA), issueId);
      await issueService(a.db).tombstoneComment(id, { actorType: "user", userId: who.userA });
      return id;
    });
    expect(shapeOf(await (await who.change("taken-back")).send(run))).toEqual(["settled", 200, null]);
  }, 60_000);

  // ---- A Stop or a Pause of the turn ----

  /** Fixture: the run is a live turn of the Pi runner that no process of this suite runs, in a session that the chat has. */
  async function piTurn(run: Run, events: string[]) {
    await a.db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, w.oa), eq(agentWakeupRequests.runId, run.runId)));
    const [row] = await a.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: run.issueId, runtimeModeResolvedAt: new Date(),
      // Beside what the run's profile holds already.
      runnerProfileJson: sql`coalesce(nullif(${heartbeatRuns.runnerProfileJson}, 'null'::jsonb), '{}'::jsonb) || '{"nativeExecutionInput":{"provider":{"kind":"pi_rpc"}}}'::jsonb` }).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId))).returning();
    await a.db.insert(agentTaskSessions).values({ companyId: w.oa, agentId: row!.agentId, adapterType: "process", taskKey: run.issueId, createdAt: row!.createdAt });
    for (const eventType of events) {
      await appendHeartbeatRunEvent(a.db, { companyId: w.oa, runId: run.runId, agentId: row!.agentId, eventType, payload: { prpEvent: { turnId: "turn-1", eventType, payload: {} } } });
    }
  }
  const stopKeys = async (run: Run) => {
    const [row] = await a.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    return { status: row!.status, marks: Object.keys(row!.resultJson ?? {}).filter((key) => key.startsWith("personStop")).length > 0 };
  };
  const over = (run: Run) => a.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));

  it.each([["one process", ["turn.started"], false, true], ["a worker of its own runs the turn", ["turn.started"], true, true],
    ["the interrupt finds no turn, so the run's mark goes away again", ["turn.started", "turn.completed"], false, false]] as const)(
    "ends a turn's acts at the person's Stop, whatever becomes of it: %s", async (_name, events, cross, stays) => {
      const who = await linkedPerson("Pressed");
      const lost = await lostAct(who, "stop-lost");
      const run = await who.message();
      await piTurn(run, [...events]);
      expect(shapeOf(await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "before-stop" }))).toEqual(["settled", 200, null]);
      const change = await who.change("after-stop");
      const saved = await who.saved();
      if (cross) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      try {
        let answered = false;
        const press = request(a.origin).post(`/api/heartbeat-runs/${run.runId}/cancel`).set(asPerson(who.userA)).send({}).then((res) => { answered = true; return res; });
        await vi.waitFor(async () => expect(answered || (await stopKeys(run)).marks).toBe(true), { timeout: 30_000, interval: 25 });
        // A worker answers the press only later, so only the other two have their answer by now.
        if (!cross) expect((await press).status).toBeLessThan(300);
        const answers = [await change.send(run), await lost.send(run)];
        expect([await stopKeys(run), ...answers.map(outcomeOf)]).toEqual([{ status: "running", marks: stays }, notTheirs, notTheirs]);
        expect(answers[0]!.body.error).toContain("was stopped or paused");
        // The message of the turn before this one keeps its mark.
        expect([await who.saved(), await marksIn(run.issueId)]).toEqual([saved, ["session", "session:stopped"]]);
        await over(run);
        await press;
      } finally {
        vi.unstubAllEnvs();
      }
      expect(shapeOf(await change.send(await who.message()))).toEqual(["settled", 200, null]);
    }, 180_000);

  it.each(["the chat", "the agent, and resumes it"])("ends a turn's acts when the person pauses %s while the turn still runs", async (what) => {
    const who = await linkedPerson("Pressed");
    await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "user", principalId: who.userA, permissionKey: "agents:create" });
    const run = await who.message();
    await piTurn(run, ["turn.started"]);
    const change = await who.change("after-pause");
    const saved = await who.saved();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    try {
      const press = async (path: string, body: object = {}) => {
        const res = await request(a.origin).post(path).set(asPerson(who.userA)).send(body);
        expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
      };
      const pressed = what === "the chat" ? press(`/api/issues/${run.issueId}/tree-holds`, { mode: "pause" }) : (async () => {
        await press(`/api/agents/${who.agentA}/pause`);
        await press(`/api/agents/${who.agentA}/resume`);
        await a.db.update(agents).set({ status: "idle" }).where(and(eq(agents.companyId, w.oa), eq(agents.id, who.agentA)));
      })();
      // The chat's own pause waits for that worker, so only its press is awaited here.
      if (what === "the chat") await Promise.race([pressed, vi.waitFor(async () => expect(await marksIn(run.issueId)).toEqual(["session:stopped"]), { timeout: 60_000, interval: 25 })]);
      else await pressed;
      expect([(await stopKeys(run)).status, outcomeOf(await change.send(run)), await who.saved()]).toEqual(["running", notTheirs, saved]);
      await over(run);
      await pressed;
    } finally {
      vi.unstubAllEnvs();
    }
  }, 180_000);

  it("ends a turn's acts by each mark of a Stop or a Pause on the run, and not by one that says that a later run took its input over", async () => {
    const stops = ["personStop", "personStopHeld", "pauseTurnStop", "pauseStop", "treeHoldTurnStop"], later = ["personStopReadmitted", "pauseReturnedReadmitted"];
    const who = await linkedPerson("Marked");
    const outcomes: Record<string, unknown> = {};
    for (const mark of [...stops, ...later]) {
      const run = await who.message();
      // Beside what the run's record holds already, as the server adds a mark.
      await a.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ [mark]: { requestedAt: new Date().toISOString() } })}::jsonb` })
        .where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
      outcomes[mark] = outcomeOf(await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: `mark-${mark}` }));
    }
    expect(outcomes).toEqual(Object.fromEntries([...stops.map((mark) => [mark, notTheirs]), ...later.map((mark) => [mark, ["settled", 200, null]])]));
  }, 120_000);

  it.each([["their agent's card", true, "", notTheirs], ["another agent's card", false, "", ["settled", 200, null]],
    ["their agent's card, under another member's name", true, "other", ["settled", 200, null]]] as const)(
    "ends a turn's acts when a plugin says Yes under the person's name on another task: %s", async (_name, own, name, outcome) => {
      const who = await linkedPerson("Plugin");
      const run = await who.message();
      const [task] = await a.db.insert(issues).values({ companyId: w.oa, title: "Another task", status: "todo", assigneeAgentId: who.agentA, createdByUserId: who.userA }).returning();
      const [card] = await a.db.insert(issueThreadInteractions).values({ companyId: w.oa, issueId: task!.id, kind: "request_confirmation", status: "pending",
        createdByAgentId: own ? who.agentA : (await a.db.insert(agents).values({ companyId: w.oa, name: "Other", role: "engineer", adapterType: "process" }).returning())[0]!.id,
        sourceRunId: own ? run.runId : null, payload: { version: 1, prompt: "Shall I?", acceptLabel: "Yes", rejectLabel: "No" } as never,
        resolverPolicy: "anyone", requestedResolverPolicy: "anyone", effectiveResolverPolicy: "anyone" } as never).returning();
      await buildHostServices(a.db, "plugin-record-id", "paperclip.gateway", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never)
        .issues.respondInteraction({ issueId: task!.id, interactionId: card!.id, companyId: w.oa, action: "accept", actorUserId: name ? w.pA : who.userA } as never);
      const [after] = await a.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.id, card!.id)));
      expect(after!.status).toBe("accepted");
      expect(outcomeOf(await (await who.change("after-plugin")).send(run))).toEqual(outcome);
    }, 120_000);

  it("reports a change as unknown, not as refused, when the other server saved it and then failed", async () => {
    const who = await linkedPerson("Half");
    const run = await who.message();
    const change = await who.change("half");
    await b.db.execute(sql`create function fail_agent_updated() returns trigger language plpgsql as $$ begin
      if new.action = 'agent.updated' then raise exception 'made-up outage'; end if; return new; end $$`);
    await b.db.execute(sql`create trigger fail_agent_updated before insert on activity_log for each row execute function fail_agent_updated()`);
    try {
      const sent = await change.send(run);
      expect([shapeOf(sent), await who.saved(), (await inboundActs(who.linkB)).map((row) => row.state)]).toEqual([["outcome_unknown", null, null], change.model, ["outcome_unknown"]]);
      // Asked again it says the same and runs nothing. Reading the model tells where it stands.
      expect(shapeOf(await change.send(run))).toEqual(["outcome_unknown", null, null]);
      const read = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "where-it-stands" });
      expect([read.body.status, read.body.result?.model, proxy.attempts(sent.body.actId).filter((attempt) => attempt === "run").length]).toEqual([200, change.model, 1]);
    } finally {
      await b.db.execute(sql`drop trigger fail_agent_updated on activity_log`);
      await b.db.execute(sql`drop function fail_agent_updated()`);
    }
  }, 120_000);

  // ---- Whatever the person's own agent has asked them, in any form and from any turn ----

  type Way = (who: Who, run: Run) => Promise<unknown>;
  const CONFIRMATION = { version: 1, prompt: "Shall I?", acceptLabel: "Yes", rejectLabel: "No" };
  const sends = async (method: "get" | "post" | "patch" | "put" | "delete", path: string, headers: Record<string, string>, body: object = {}) => {
    const res = await request(a.origin)[method](path).set(headers).send(body);
    expect(res.status, `${path}: ${JSON.stringify(res.body)}`).toBeLessThan(300);
    return res.body;
  };
  const me = (who: Who) => asPerson(who.userA);
  const taskOf = async (who: Who, values: Record<string, unknown> = {}) => (await a.db.insert(issues).values({ companyId: w.oa, title: "Another task", status: "in_progress",
    assigneeAgentId: who.agentA, createdByUserId: who.userA, ...values } as never).returning())[0]!.id;
  const minutesAgo = (minutes: number) => new Date(Date.now() - minutes * 60_000);
  /** Fixture: a turn of the agent that was over before the person wrote the message of this one. */
  const earlierTurn = async (who: Who) => (await a.db.insert(heartbeatRuns).values({ companyId: w.oa, agentId: who.agentA, status: "succeeded", invocationSource: "on_demand",
    issueId: await chatOf(a, w.oa, who.agentA, who.userA), startedAt: minutesAgo(20), finishedAt: minutesAgo(10), createdAt: minutesAgo(20) }).returning())[0]!.id;
  /** Fixture: a card on another task, as the server keeps it when a turn asks there. */
  const cardOf = async (who: Who, sourceRunId: string, values: Record<string, unknown> = {}) => (await a.db.insert(issueThreadInteractions).values({ companyId: w.oa, issueId: await taskOf(who),
    kind: "request_confirmation", createdByAgentId: who.agentA, sourceRunId, addresseeUserId: who.userA, continuationPolicy: "none", payload: CONFIRMATION, ...values } as never).returning())[0]!;
  const oldCard = async (who: Who, values: Record<string, unknown> = {}) => cardOf(who, await earlierTurn(who), { createdAt: minutesAgo(15), ...values });
  const press = (who: Who, card: { issueId: string; id: string }, verb: string, body: object = {}) => sends("post", `/api/issues/${card.issueId}/interactions/${card.id}/${verb}`, me(who), body);
  const oldApproval = async (who: Who, values: Record<string, unknown> = {}) => (await a.db.insert(approvals).values({ companyId: w.oa, type: "request_board_approval", status: "pending",
    requestedByAgentId: who.agentA, payload: { title: "May I?" }, createdAt: minutesAgo(15), ...values } as never).returning())[0]!.id;
  const decision = async (who: Who, run: Run) => (await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Change the model there?", body: "To the larger one.",
    options: [{ id: "yes", label: "Do it", effects: [] }, { id: "no", label: "Leave it", effects: [] }] })).id as string;
  /** A card of the headless route, which keeps no run. */
  const confirm = async (who: Who, run: Run) => {
    const issueId = await taskOf(who);
    await sends("post", `/api/issues/${issueId}/confirm`, run.headers, { prompt: "Shall I change the model there?" });
    const [card] = await a.db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.issueId, issueId)));
    expect([card!.sourceRunId, card!.createdByAgentId]).toEqual([null, who.agentA]);
    return card!;
  };
  const question = (who: Who, run: Run) => cardOf(who, run.runId, { kind: "ask_user_questions",
    payload: { version: 1, questions: [{ id: "which", prompt: "Which one?", selectionMode: "single", options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } });
  const review = async (who: Who, run: Run) => {
    const issueId = await taskOf(who, { executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: randomUUID(), type: "approval", approvalsNeeded: 1,
      participants: [{ id: randomUUID(), type: "user", userId: who.userA, agentId: null }] }] } });
    await sends("patch", `/api/issues/${issueId}`, run.headers, { status: "in_review", comment: "Shall I change the model there?" });
    return issueId;
  };
  /** The runner's record of the answer to its own prompt, and the server's record of the person's press. */
  const prompt = (who: Who, runId: string, action: string, requestKind = "command_approval") => appendHeartbeatRunEvent(a.db, { companyId: w.oa, runId, agentId: who.agentA,
    eventType: "runtime_request.resolved", payload: { prpEvent: { payload: { requestId: `prompt-${randomUUID()}`, requestKind, turnId: "turn-1", action } } } });
  const pressed = (who: Who, runId: string, action: string) => a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: who.userA,
    action: "heartbeat.runtime_request_resolution_queued", entityType: "heartbeat_run", entityId: runId, details: { requestId: "prompt-1", requestKind: "command_approval", action } });
  const toolRequest = async (who: Who, run: Run, status: "approved" | "rejected") => {
    const [invocation] = await a.db.insert(toolInvocations).values({ companyId: w.oa, agentId: who.agentA, runId: run.runId, toolName: "send_mail", actorType: "agent", actorId: who.agentA, status: "pending" } as never).returning();
    await a.db.insert(toolActionRequests).values({ companyId: w.oa, invocationId: invocation!.id, status, canonicalArgumentsHash: "hash", canonicalArgumentsSummary: {}, requestedByAgentId: who.agentA,
      resolvedByUserId: who.userA, decidedByUserId: who.userA, decidedAt: new Date(), resolvedAt: new Date() } as never);
  };

  // A question that stands in a task's own text or in a document.
  const ASK = "Shall I change the model there? Say No here if not.";
  /** Its title is its own: the server answers the same one again with the task that is there. */
  const askedTask = async (who: Who, run: Run) => (await sends("post", `/api/companies/${w.oa}/issues`, run.headers,
    { title: `Change the model there? ${randomUUID().slice(0, 8)}`, description: ASK, assigneeUserId: who.userA, status: "todo" })).id as string;
  /** Fixture: such a task of an earlier turn, still open. */
  const oldTask = (who: Who) => taskOf(who, { status: "todo", description: ASK, createdByAgentId: who.agentA, createdByUserId: null, assigneeAgentId: null,
    assigneeUserId: who.userA, createdAt: minutesAgo(15) });
  const changes = (who: Who, issueId: string, body: object) => sends("patch", `/api/issues/${issueId}`, me(who), body);
  const plan = (headers: Record<string, string>, issueId: string, body: string, base?: { latestRevisionId: string }) => sends("put", `/api/issues/${issueId}/documents/plan`, headers,
    { title: "Plan", format: "markdown", body, ...(base ? { baseRevisionId: base.latestRevisionId } : {}) });
  const notes = (who: Who, issueId: string, on: { latestRevisionId: string; latestRevisionNumber: number }) => sends("post", `/api/issues/${issueId}/documents/plan/annotations`, me(who), {
    baseRevisionId: on.latestRevisionId, baseRevisionNumber: on.latestRevisionNumber, body: NO,
    selector: { quote: { exact: "Shall I", prefix: "", suffix: "" }, position: { normalizedStart: 0, normalizedEnd: 7, markdownStart: 0, markdownEnd: 7 } } });
  const votes = async (who: Who, run: Run, body: object) => {
    const [said] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: run.issueId, authorAgentId: who.agentA, authorType: "agent", body: ASK }).returning();
    return sends("post", `/api/issues/${run.issueId}/feedback-votes`, me(who), { targetType: "issue_comment", targetId: said!.id, ...body });
  };

  /**
   * A record whose review by a person the turn asks for, over the records' own routes; or a worker before it; or only that one.
   * Returns the path of the decision. The approval behind it names whoever asked first.
   */
  const recordReview = async (who: Who, run: Run, by: "turn" | "worker, then the turn" | "worker" = "turn", reviewerAgentId?: string) => {
    const mark = randomUUID().slice(0, 8);
    const at = `/api/companies/${w.oa}`;
    // Both parts of the product are off until an instance admin turns them on.
    await sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true, enableRecords: true });
    const responsibility = (await sends("post", `${at}/responsibilities`, me(who), { title: `Launches ${mark}`, status: "active" })).id;
    const database = (await sends("post", `${at}/record-databases`, me(who), { path: `launches/${mark}`, name: `Launches ${mark}`, singularName: "Launch",
      columns: [{ key: "status", name: "Status", kind: "status", config: { options: [{ key: "open", label: "Open", group: "not_started" }, { key: "live", label: "Live", group: "done" }] } }] })).id;
    await sends("put", `/api/responsibilities/${responsibility}/databases/${database}`, me(who));
    await sends("post", `${at}/requirements`, me(who), { ownerResponsibilityId: responsibility, ownerDatabaseId: database, key: "approved", title: "Approved", description: ASK, kind: "quality",
      strength: "required", blocksWhenCel: "r.props.status in ['live']", reviewConfig: { ...(reviewerAgentId ? { reviewerKind: "agent", reviewerAgentId } : { reviewerKind: "human" }), invalidateOnChange: { body: true, columns: ["status"] } },
      autoAttach: { databaseId: database, appliesWhenCel: "true", position: 0 } });
    const { record } = await sends("post", `${at}/record-databases/${database}/records/upsert`, me(who), { recordKey: `launch-${mark}`, title: "Launch", properties: { status: "open" }, body: ASK });
    const requirement = (await request(a.origin).get(`${at}/records/${record.id}/requirements`).set(me(who)).expect(200)).body.requirements[0].id;
    const asksFor = (headers: Record<string, string>) => sends("post", `${at}/records/${record.id}/reviews/request`, headers, { recordRequirementIds: [requirement], note: ASK });
    if (by !== "turn") {
      const worker = await agent(a, w.oa, `Worker ${mark}`);
      await asksFor({ authorization: `Bearer ${await agentKey(a, w.oa, worker, who.userA)}` });
    }
    if (by !== "worker") await asksFor(run.headers);
    return `${at}/record-requirements/${requirement}/review-decision`;
  };
  /** The approval behind such a review, which stands in the Inbox like any other. */
  const reviewRow = async (decision: string) => (await a.db.select().from(recordRequirements).where(and(eq(recordRequirements.companyId, w.oa), eq(recordRequirements.id, decision.split("/").at(-2)!))))[0]!;
  const reviewApproval = async (decision: string) => (await reviewRow(decision)).approvalId!;
  /** What the record's page sends for the requirement behind a review. */
  const setsRequirement = async (who: Who, decision: string, item: object) => {
    const row = await reviewRow(decision);
    return sends("put", `/api/companies/${w.oa}/records/${row.recordId}/requirements`, me(who), { items: [{ requirementId: row.requirementId, ...item }] });
  };
  const closesInInbox = (who: Who, card: { id: string }, body: object) => sends("post", `/api/companies/${w.oa}/attention/issue_thread_interaction/${card.id}/close`, me(who), { mode: "archive", ...body });
  const cardAsked = async (who: Who, run: Run) => cardOf(who, run.runId, { issueId: await askedTask(who, run) });
  /** An approval of the turn that is linked to a task of the person's own. */
  const linked = async (who: Who, run: Run, answered = true) => {
    const issueId = await taskOf(who, { assigneeAgentId: null });
    const { id } = await sends("post", `/api/companies/${w.oa}/approvals`, run.headers,
      { type: "request_board_approval", payload: { title: ASK, summary: ASK, recommendedAction: "Approve." }, issueIds: [issueId] });
    if (answered) await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
    return { issueId, id };
  };

  /** The turn asks in a comment on a task of the person's own. */
  const inComment = async (who: Who, run: Run) => {
    const issueId = await taskOf(who);
    return { issueId, id: (await sends("post", `/api/issues/${issueId}/comments`, run.headers, { body: ASK })).id as string };
  };

  /** A task of the person's own that stands in a channel. The server keeps no run with a comment there. */
  const inChannel = async (who: Who, run?: Run) => {
    const [channel] = await a.db.insert(channels).values({ companyId: w.oa, path: `made-up/${randomUUID().slice(0, 8)}` }).returning();
    const issueId = await taskOf(who, { channelId: channel!.id });
    if (run) await sends("post", `/api/issues/${issueId}/comments`, run.headers, { body: ASK });
    return issueId;
  };

  /** The person puts a request of the turn on a queue's page and leaves it out there again. The page asks for a reason. */
  const excludes = async (who: Who, approvalId: string, body: object) => {
    const [key, at] = [`q-${randomUUID().slice(0, 8)}`, `/api/companies/${w.oa}/decision-queues`];
    await sends("post", at, me(who), { key, title: "Mine" });
    await sends("post", `${at}/${key}/items`, me(who), { sourceKind: "approval", sourceId: approvalId });
    return sends("delete", `${at}/${key}/items/approval/${approvalId}`, me(who), body);
  };
  const theirTask = (who: Who) => taskOf(who, { status: "todo", assigneeAgentId: null, assigneeUserId: who.userA });
  /** A piece of work in the chat, handed in by the turn or by the person. */
  const product = async (run: Run, headers: Record<string, string>) => (await sends("post", `/api/issues/${run.issueId}/work-products`, headers, { type: "preview_url", provider: "custom",
    title: ASK, url: "http://127.0.0.1:9/x", status: "ready_for_review", reviewState: "needs_board_review" })).id as string;
  /** A decision of the turn about a task of the person's own. */
  const about = async (who: Who, run: Run) => {
    const issueId = await taskOf(who, { assigneeAgentId: null });
    const { id } = await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Change the model there?", body: ASK,
      options: [{ id: "yes", label: "Do it", effects: [{ type: "update_issue_status", staleness: "lenient", targetIssueId: issueId, status: "done" }] }, { id: "no", label: "Leave it", effects: [] }] });
    return { issueId, id: id as string };
  };
  /** Fixture: a record's review that was asked for and approved long before this message. Another requirement stands on the same record. */
  const oldReview = async (who: Who, run: Run) => {
    const at = `'${minutesAgo(60).toISOString()}'::timestamptz`, ours = `new.company_id = '${w.oa}'`;
    const row = await whileDatabase(a, { table: "activity_log", write: "insert", when: ours, body: `new.created_at := ${at};` }, () =>
      whileDatabase(a, { table: "approvals", write: "insert or update", when: ours, body: `new.created_at := ${at}; if new.decided_at is not null then new.decided_at := ${at}; end if;` }, async () => {
        const decision = await recordReview(who, run);
        await sends("post", decision, me(who), { decision: "approved" });
        return reviewRow(decision);
      }));
    const [requirement] = await a.db.execute(sql`insert into requirements (company_id, owner_responsibility_id, owner_database_id, key, title, description, kind, strength, review_config)
      select company_id, owner_responsibility_id, owner_database_id, 'second', 'Second', 'Another one.', kind, 'optional', review_config from requirements where company_id = ${w.oa} and id = ${row.requirementId} returning id`) as unknown as { id: string }[];
    return { recordId: row.recordId, other: requirement!.id, asked: row.requirementId };
  };
  const setsOn = (who: Who, recordId: string, item: object) => sends("put", `/api/companies/${w.oa}/records/${recordId}/requirements`, me(who), { items: [item] });

  const plugin = () => buildHostServices(a.db, "plugin-record-id", "paperclip.gateway", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never).issues;
  /** A plugin changes a task, under the name of whoever it says it works for. */
  const byPlugin = (issueId: string, patch: object, actorUserId?: string, actorAgentId?: string) => plugin().update({ issueId, companyId: w.oa, patch: { ...patch, actorUserId, actorAgentId } } as never);

  /** The turn makes a task for another agent, which has its one run slot taken: the server puts that agent's run on the task in line. */
  const waitingRun = async (who: Who, run: Run) => {
    const { id } = await sends("post", `/api/companies/${w.oa}/issues`, run.headers, { title: `Look at the models ${randomUUID().slice(0, 8)}`, assigneeAgentId: await agent(a, w.oa, "Worker"), status: "todo" });
    return vi.waitFor(async () => { const [waiting] = await a.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.oa), sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${id}`)); expect(waiting?.status).toBe("queued"); return waiting!.id; }, { timeout: 30_000 });
  };
  /** Fixture: another agent's run on this task, as the heartbeat leaves it. Nothing runs behind it. */
  const runOn = async (issueId: string, values: Record<string, unknown> = {}) => (await a.db.insert(heartbeatRuns).values({ companyId: w.oa, agentId: await agent(a, w.oa, "Worker"), status: "running",
    invocationSource: "assignment", issueId, startedAt: new Date(), contextSnapshot: { issueId }, ...values } as never).returning())[0]!.id;
  /** The Stop button of a run. */
  const stops = async (runId: string, headers: Record<string, string>) => {
    await sends("post", `/api/heartbeat-runs/${runId}/cancel`, headers);
    expect(await a.db.select().from(activityLog).where(and(eq(activityLog.companyId, w.oa), eq(activityLog.entityId, runId), eq(activityLog.action, "heartbeat.cancelled")))).toHaveLength(1);
  };
  /** Fixture: the entry of a Stop, as the server writes it at the press or from a connected chat. */
  const stopEntry = (who: Who, action: string, on: { entityType: string; entityId: string; details: object }) => a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: who.userA, action, ...on } as never);
  const chatStop = async (who: Who, run: Run, action: string) => { const { issueId } = await inComment(who, run); return stopEntry(who, action, { entityType: "chat_action", entityId: randomUUID(), details: { issueId, runId: await runOn(issueId) } }); };

  const endsTheTurn: Record<string, Way> = {
    "stops another agent's run, which waits in line, on a task that the turn made": async (who, run) => stops(await waitingRun(who, run), me(who)),
    "stops another agent's run on the task under a comment of the turn": async (who, run) => stops(await runOn((await inComment(who, run)).issueId), me(who)),
    "stops a run of which only its context names such a task": async (who, run) => stops(await runOn((await inComment(who, run)).issueId, { issueId: null }), me(who)),
    "stops another agent's run on a task that an earlier turn made for them": async (who) => stops(await runOn(await oldTask(who)), me(who)),
    "presses Stop on a run on such a task, which has not ended yet": async (who, run) => stopEntry(who, "heartbeat.stop_requested", { entityType: "heartbeat_run", entityId: await runOn((await inComment(who, run)).issueId), details: {} }),
    "asks in a connected chat to stop the work on such a task": async (who, run) => chatStop(who, run, "chat.stop_requested"),
    "ends the Slack session on such a task": async (who, run) => chatStop(who, run, "chat.slack_session_stopped"),
    "ends the Slack session on such a task when its run was over already": async (who, run) => chatStop(who, run, "chat.slack_session_stop_filtered"),
    "has a plugin write No into the text of a card's task in their name": async (who, run) => byPlugin((await cardOf(who, run.runId)).issueId, { description: NO }, who.userA),
    "has a plugin write No into the text of a card's task of an earlier turn in their name": async (who) => byPlugin((await oldCard(who)).issueId, { description: NO }, who.userA),
    "has a plugin cancel the task under a comment of the turn in their name": async (who, run) => byPlugin((await inComment(who, run)).issueId, { status: "cancelled" }, who.userA),
    "has a plugin hand back their task in their name, on which the turn wrote": async (who, run) => { const issueId = await theirTask(who); await sends("patch", `/api/issues/${issueId}`, run.headers, { description: ASK });
      return byPlugin(issueId, { assigneeUserId: null }, who.userA); },
    "has a plugin send back a task in their name that the turn gave to review": async (who, run) => byPlugin(await review(who, run), { status: "in_progress" }, who.userA),
    "has a plugin comment on a card's task in their name": async (who, run) => plugin().createComment({ issueId: (await cardOf(who, run.runId)).issueId, companyId: w.oa, body: NO, actorUserId: who.userA } as never),
    "writes on a task of an earlier turn, and their agent checks it out": async (who, run) => { const issueId = await oldTask(who);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
      return sends("post", `/api/issues/${issueId}/checkout`, run.headers, { agentId: who.agentA, expectedStatuses: ["todo"] }); },
    "writes on a task of an earlier turn, and an instance admin's yes to a decision hands it to their agent": async (who, run) => { const issueId = await oldTask(who);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
      const { id } = await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Take the task?", body: "It is still open.",
        options: [{ id: "yes", label: "Take it", effects: [{ type: "assign_issue", staleness: "lenient", targetIssueId: issueId, assigneeAgentId: who.agentA }] }, { id: "no", label: "Leave it", effects: [] }] });
      const admin = await instanceAdmin(a);
      await member(a, w.oa, admin, "owner");
      return sends("post", `/api/decisions/${id}/decide`, asPerson(admin), { optionId: "yes" }); },
    "leaves an approval of the turn out of a queue, with a No as the reason": async (who, run) => excludes(who, (await linked(who, run, false)).id, { reason: NO }),
    "answers what the turn wrote into their task by command line together with a status": async (who, run) => { const issueId = await theirTask(who);
      await sends("patch", `/api/issues/${issueId}`, run.headers, { labels: {}, description: ASK, status: "in_progress" });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    // Fixture: the entry that a plugin's change of a task leaves when it works for the agent.
    "answers what a plugin wrote into their task for their agent": async (who, run) => { const issueId = await theirTask(who);
      await a.db.insert(activityLog).values({ companyId: w.oa, actorType: "plugin", actorId: randomUUID(), agentId: who.agentA, runId: run.runId, action: "issue.updated", entityType: "issue", entityId: issueId,
        details: { patch: { description: ASK }, _previous: { status: "todo", assigneeAgentId: null, assigneeUserId: who.userA } } });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    "answers under a comment of the turn on a task in a channel": async (who, run) => sends("post", `/api/issues/${await inChannel(who, run)}/comments`, me(who), { body: NO }),
    "cancels the task in a channel under a comment of the turn": async (who, run) => changes(who, await inChannel(who, run), { status: "cancelled" }),
    "sends back a record's review that the turn asked for": async (who, run) => sends("post", await recordReview(who, run), me(who), { decision: "changes_requested", note: NO }),
    "sends back a record's review that the turn asked for after a worker": async (who, run) =>
      sends("post", await recordReview(who, run, "worker, then the turn"), me(who), { decision: "changes_requested", note: NO }),
    "rejects in the Inbox a record's review that the turn asked for after a worker": async (who, run) =>
      sends("post", `/api/approvals/${await reviewApproval(await recordReview(who, run, "worker, then the turn"))}/reject`, me(who), { decisionNote: NO }),
    "comments on the approval of a record's review that the turn asked for after a worker": async (who, run) =>
      sends("post", `/api/approvals/${await reviewApproval(await recordReview(who, run, "worker, then the turn"))}/comments`, me(who), { body: NO }),
    "writes on a task that they linked to an approval of the turn, and deletes the task": async (who, run) => {
      const issueId = await taskOf(who, { assigneeAgentId: null });
      const { id } = await sends("post", `/api/companies/${w.oa}/approvals`, run.headers, { type: "request_board_approval", payload: { title: ASK, summary: ASK, recommendedAction: "Approve." } });
      await sends("post", `/api/issues/${issueId}/approvals`, me(who), { approvalId: id });
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
      return sends("delete", `/api/issues/${issueId}`, me(who)); },
    "writes on the task that a hire names, and deletes the task": async (who, run) => {
      await a.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, w.oa));
      await a.db.insert(principalPermissionGrants).values([["agent", who.agentA], ["user", who.userA]].map(([principalType, principalId]) =>
        ({ companyId: w.oa, principalType: principalType!, principalId: principalId!, permissionKey: "agents:create" })));
      const issueId = await taskOf(who, { assigneeAgentId: null });
      await sends("post", `/api/companies/${w.oa}/agent-hires`, run.headers, { name: `Helper ${randomUUID().slice(0, 6)}`, role: "general", adapterType: "process", adapterConfig: {}, sourceIssueIds: [issueId] });
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
      return sends("delete", `/api/issues/${issueId}`, me(who)); },
    "approves a record's review with a note, and the turn asks for it again": async (who, run) => {
      const decision = await recordReview(who, run);
      await sends("post", decision, me(who), { decision: "approved", note: NO });
      const row = await reviewRow(decision);
      return sends("post", `/api/companies/${w.oa}/records/${row.recordId}/reviews/request`, run.headers, { recordRequirementIds: [row.id], note: ASK }); },
    "sends back a review that the turn asked of another agent": async (who, run) =>
      sends("post", await recordReview(who, run, "turn", await agent(a, w.oa, "Reviewer")), me(who), { decision: "changes_requested", note: NO }),
    "rejects a review, and its requirement is taken off the record": async (who, run) => { const decision = await recordReview(who, run, "worker, then the turn");
      await sends("post", `/api/approvals/${await reviewApproval(decision)}/reject`, me(who), { decisionNote: NO }); return setsRequirement(who, decision, { detach: true }); },
    "says with words that a review isn't needed": async (who, run) => setsRequirement(who, await recordReview(who, run), { overrideOutcome: "not_applicable", resolutionReason: NO }),
    "writes under another agent's approval where the turn asked": async (who, run) => {
      const id = await oldApproval(who, { requestedByAgentId: await agent(a, w.oa, "Other"), payload: { title: "Something else" } });
      await sends("post", `/api/approvals/${id}/comments`, run.headers, { body: ASK });
      return sends("post", `/api/approvals/${id}/comments`, me(who), { body: NO }); },
    "archives a card in the Inbox with a No as the reason": async (who, run) => closesInInbox(who, await cardOf(who, run.runId), { reason: NO }),
    "sends back a work product of the turn in the chat": async (who, run) => {
      const { id } = await sends("post", `/api/issues/${run.issueId}/work-products`, run.headers, { type: "preview_url", provider: "custom", title: ASK, url: "http://127.0.0.1:9/x",
        status: "ready_for_review", reviewState: "needs_board_review" });
      return sends("patch", `/api/work-products/${id}`, me(who), { reviewState: "changes_requested" }); },
    "takes away a piece of work that the turn handed in in the chat": async (who, run) => sends("delete", `/api/work-products/${await product(run, run.headers)}`, me(who)),
    "takes the requirement whose review the turn asked for off the record": async (who, run) => setsRequirement(who, await recordReview(who, run), { detach: true }),
    "writes on the task of a decision that their agent then takes back": async (who, run) => { const { issueId, id } = await about(who, run);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); return sends("post", `/api/decisions/${id}/cancel`, run.headers); },
    "pauses the task above with a No as the reason, and the card's task stood still already": async (who, run) => { const parent = await taskOf(who, { assigneeAgentId: null });
      const issueId = await taskOf(who, { parentId: parent, assigneeAgentId: null });
      await sends("post", `/api/issues/${issueId}/tree-holds`, me(who), { mode: "pause" });
      await cardOf(who, run.runId, { issueId });
      return sends("post", `/api/issues/${parent}/tree-holds`, me(who), { mode: "pause", reason: NO }); },
    "cancels the task above one that the turn made for them": async (who, run) => { const parent = await taskOf(who, { assigneeAgentId: null });
      await sends("post", `/api/issues/${parent}/children`, run.headers, { title: `Change it? ${randomUUID().slice(0, 8)}`, description: ASK, assigneeUserId: who.userA, status: "todo" });
      return sends("post", `/api/issues/${parent}/tree-holds`, me(who), { mode: "cancel" }); },
    "writes No into the text of an approval's task, and the link is taken away": async (who, run) => { const { issueId, id } = await linked(who, run, false);
      await changes(who, issueId, { description: NO }); return sends("delete", `/api/issues/${issueId}/approvals/${id}`, asPerson(w.pA)); },
    "cancels the task under a comment of the turn": async (who, run) => changes(who, (await inComment(who, run)).issueId, { status: "cancelled" }),
    "renames the task under a comment of the turn to No": async (who, run) => changes(who, (await inComment(who, run)).issueId, { title: NO }),
    "votes against a comment of the turn on another task": async (who, run) => { const { issueId, id } = await inComment(who, run);
      return sends("post", `/api/issues/${issueId}/feedback-votes`, me(who), { targetType: "issue_comment", targetId: id, vote: "down", reason: NO }); },
    "writes No into the text of a card's task": async (who, run) => changes(who, (await cardOf(who, run.runId)).issueId, { description: NO }),
    "writes No into the text of an approval's task": async (who, run) => changes(who, (await linked(who, run, false)).issueId, { description: NO }),
    // A deleted task takes the person's No with it, whoever deletes it.
    "writes on the task of a card and deletes the whole task": async (who, run) => { const { issueId } = await cardAsked(who, run);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); return sends("delete", `/api/issues/${issueId}`, me(who)); },
    "rejects a card and deletes its task": async (who, run) => { const card = await cardAsked(who, run); await press(who, card, "reject");
      return sends("delete", `/api/issues/${card.issueId}`, me(who)); },
    "writes on a task that the turn made for them and deletes it": async (who, run) => { const issueId = await askedTask(who, run);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); return sends("delete", `/api/issues/${issueId}`, me(who)); },
    "writes on the task of an approval, and another member deletes the task": async (who, run) => sends("delete", `/api/issues/${(await linked(who, run)).issueId}`, asPerson(w.pA)),
    "writes on the task of an approval, and the link is taken away": async (who, run) => { const { issueId, id } = await linked(who, run);
      return sends("delete", `/api/issues/${issueId}/approvals/${id}`, asPerson(w.pA)); },
    "writes on a task of an earlier turn and hands it back by command line": async (who) => { const issueId = await oldTask(who);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); return sends("post", `/api/issues/${issueId}/assign`, me(who), { assignee: null }); },
    "writes on a task that the turn made for them": async (who, run) => sends("post", `/api/issues/${await askedTask(who, run)}/comments`, me(who), { body: NO }),
    "cancels a task that the turn made for them": async (who, run) => changes(who, await askedTask(who, run), { status: "cancelled" }),
    "changes the text of a task that the turn made for them": async (who, run) => changes(who, await askedTask(who, run), { description: NO }),
    "hands back a task that the turn made for them": async (who, run) => changes(who, await askedTask(who, run), { assigneeUserId: null, assigneeAgentId: who.agentA }),
    "writes on a task of an earlier turn and hands it back": async (who) => {
      const issueId = await oldTask(who);
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO });
      return changes(who, issueId, { assigneeUserId: null, assigneeAgentId: who.agentA }); },
    "notes No on a document of the turn": async (who, run) => { const issueId = await taskOf(who); return notes(who, issueId, await plan(run.headers, issueId, ASK)); },
    "changes a document of the turn": async (who, run) => { const issueId = await taskOf(who); return plan(me(who), issueId, NO, await plan(run.headers, issueId, ASK)); },
    "changes a document in the chat": async (who, run) => plan(me(who), run.issueId, NO, await plan(run.headers, run.issueId, ASK)),
    "votes against a message in the chat": async (who, run) => votes(who, run, { vote: "down" }),
    "writes on the task that a decision of the turn is about": async (who, run) => { const issueId = await taskOf(who, { assigneeAgentId: null });
      await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Change the model there?", body: ASK,
        options: [{ id: "yes", label: "Do it", effects: [{ type: "update_issue_status", staleness: "lenient", targetIssueId: issueId, status: "done" }] }, { id: "no", label: "Leave it", effects: [] }] });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    "picks No on a decision": async (who, run) => sends("post", `/api/decisions/${await decision(who, run)}/decide`, me(who), { optionId: "no" }),
    "dismisses a decision with words": async (who, run) => sends("post", `/api/decisions/${await decision(who, run)}/dismiss`, me(who), { reason: NO }),
    "dismisses a decision without a word": async (who, run) => sends("post", `/api/decisions/${await decision(who, run)}/dismiss`, me(who)),
    "withdraws a decision": async (who, run) => sends("post", `/api/decisions/${await decision(who, run)}/cancel`, me(who)),
    "withdraws a confirmation of an earlier turn without a word": async (who) => press(who, await oldCard(who), "withdraw"),
    "declines a permission prompt of the turn": async (who, run) => prompt(who, run.runId, "decline"),
    "has pressed decline, and the runner has not said so yet": async (who, run) => pressed(who, run.runId, "decline"),
    "answers under a comment of the turn": async (who, run) => {
      const issueId = await taskOf(who);
      await sends("post", `/api/issues/${issueId}/comments`, run.headers, { body: "Shall I change the model there?" });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    // Fixtures: the rows that the review queue and the secrets page leave when no card is linked.
    "declines a tool call that has no card": async (who, run) => toolRequest(who, run, "rejected"),
    "rejects a secret that has no card": async (who, run) => a.db.insert(companySecretProposals).values({ companyId: w.oa, kind: "secret", status: "rejected", proposedName: "Mail key",
      proposedKey: `MAIL_KEY_${randomUUID().slice(0, 8)}`, justification: "For the mail.", proposedByAgentId: who.agentA, originRunId: run.runId, resolvedByUserId: who.userA, resolvedAt: new Date(),
      expiresAt: new Date(Date.now() + 60_000) } as never),
    "rejects a card that keeps no run": async (who, run) => press(who, await confirm(who, run), "reject"),
    "writes on the task of a card that keeps no run": async (who, run) => sends("post", `/api/issues/${(await confirm(who, run)).issueId}/comments`, me(who), { body: NO }),
    "withdraws a question with words": async (who, run) => press(who, await question(who, run), "withdraw", { reason: NO }),
    "skips a question with words": async (who, run) => press(who, await question(who, run), "skip", { reason: NO }),
    "cancels a question with words": async (who, run) => press(who, await question(who, run), "cancel", { reason: NO }),
    "rejects a card of an earlier turn": async (who) => press(who, await oldCard(who), "reject"),
    // Fixture: the card to connect an app, open again because the turn called the app again after their No. It still has their name.
    "refuses to connect an app, and the turn calls it again": async (who, run) => cardOf(who, run.runId, { status: "pending", resolvedByUserId: who.userA }),
    "rejects an approval of an earlier turn": async (who) => sends("post", `/api/approvals/${await oldApproval(who)}/reject`, me(who)),
    "writes on an open approval of an earlier turn": async (who) => sends("post", `/api/approvals/${await oldApproval(who)}/comments`, me(who), { body: NO }),
    // Fixture: what a record review leaves that is asked for again: an open approval, and their answer only in the log.
    "rejects an approval that is then asked for again without a record": async (who) => {
      const id = await oldApproval(who);
      return a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: who.userA, action: "approval.rejected", entityType: "approval", entityId: id, details: { type: "request_board_approval" } }); },
    "sends back a task that it gave to review": async (who, run) => sends("patch", `/api/issues/${await review(who, run)}`, me(who), { status: "in_progress", comment: NO }),
    "approves a task that it gave to review, which always takes a note": async (who, run) => sends("patch", `/api/issues/${await review(who, run)}`, me(who), { status: "done", comment: "Looks good." }),
    "writes on a task that it gave to review": async (who, run) => sends("post", `/api/issues/${await review(who, run)}/comments`, me(who), { body: NO }),
    ...Object.fromEntries((["done", "cancelled"] as const).map((status) => [`closes a card's task as ${status} with a No in the same request`, async (who: Who, run: Run) =>
      sends("patch", `/api/issues/${(await cardOf(who, run.runId)).issueId}`, me(who), { status, comment: NO })])),
  };
  const leavesTheTurn: Record<string, Way> = {
    "stops another agent's run on a task where the agent did not ask": async (who, run) => { await inComment(who, run); return stops(await runOn(await taskOf(who, { assigneeAgentId: null })), me(who)); },
    "stops a run on a card's task without a word": async (who, run) => stops(await runOn((await cardOf(who, run.runId)).issueId), me(who)),
    "sees another member stop another agent's run on the task under a comment of the turn": async (who, run) => stops(await runOn((await inComment(who, run)).issueId), asPerson(w.pA)),
    // Fixture: the entry of a retry that the server gives up because they wrote a comment, which they have deleted since.
    "had a retry given up by a comment that they deleted": async (who, run) => { const { issueId } = await inComment(who, run); return stopEntry(who, "heartbeat.cancelled", { entityType: "heartbeat_run", entityId: await runOn(issueId, { status: "cancelled" }),
      details: { source: "issue_comment_scheduled_retry_superseded", issueId } }); },
    "has a plugin change only the priority of a card's task in their name": async (who, run) => byPlugin((await cardOf(who, run.runId)).issueId, { priority: "high" }, who.userA),
    "has a plugin close the task under a comment of the turn in their name, without a word": async (who, run) => byPlugin((await inComment(who, run)).issueId, { status: "done" }, who.userA),
    "sees a plugin that names nobody change a card's task": async (who, run) => byPlugin((await cardOf(who, run.runId)).issueId, { title: NO, description: NO, status: "cancelled" }),
    "sees a plugin change a card's task in another member's name": async (who, run) => byPlugin((await cardOf(who, run.runId)).issueId, { title: NO, description: NO, status: "cancelled" }, w.pA),
    "sees a plugin change a card's task for their agent, which names them too": async (who, run) => byPlugin((await cardOf(who, run.runId)).issueId, { title: ASK, description: ASK }, who.userA, who.agentA),
    "has a plugin change and cancel a task in their name where the agent did not ask": async (who) => byPlugin(await taskOf(who, { assigneeAgentId: null }), { title: NO, description: NO, status: "cancelled" }, who.userA),
    "has a plugin wake the agent in their name on the task under a comment of the turn": async (who, run) => plugin().requestWakeup({ issueId: (await inComment(who, run)).issueId, companyId: w.oa, actorUserId: who.userA } as never),
    // Fixture: the entry of a plugin that reports a number. No plugin can do that yet.
    "has a plugin report a number in their name on a responsibility that the turn made": async (who, run) => { await sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true });
      const { id } = await sends("post", `/api/companies/${w.oa}/responsibilities`, run.headers, { title: `Watch the models ${randomUUID().slice(0, 8)}`, standard: "Someone looks every week.", metricName: "Looks", metricTarget: 1 });
      return a.db.insert(activityLog).values({ companyId: w.oa, actorType: "plugin", actorId: randomUUID(), action: "responsibility.metric_updated", entityType: "responsibility", entityId: id, details: { metricName: "Looks", from: null, to: 0, initiatingUserId: who.userA } }); },
    "approves a piece of work of the turn in the chat": async (who, run) => sends("patch", `/api/work-products/${await product(run, run.headers)}`, me(who), { reviewState: "approved" }),
    "changes and takes away their own piece of work in the chat": async (who, run) => { const id = await product(run, me(who));
      await sends("patch", `/api/work-products/${id}`, me(who), { title: "My own" }); return sends("delete", `/api/work-products/${id}`, me(who)); },
    "writes on the task of a decision that had expired before the message": async (who, run) => { const { issueId, id } = await about(who, run);
      await a.db.execute(sql`update decisions set status = 'expired', created_at = ${minutesAgo(60).toISOString()}::timestamptz, updated_at = ${minutesAgo(30).toISOString()}::timestamptz where company_id = ${w.oa} and id = ${id}`);
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: "How far is this?" }); },
    "moves and waives another requirement of a record whose review was over before the message": async (who, run) => { const { recordId, other } = await oldReview(who, run);
      await setsOn(who, recordId, { requirementId: other, position: 3 }); return setsOn(who, recordId, { requirementId: other, overrideOutcome: "waived", resolutionReason: "Not needed." }); },
    "leaves an approval of the turn out of a queue without a word": async (who, run) => excludes(who, (await linked(who, run, false)).id, {}),
    "writes on their task of which the turn changed only the status by command line": async (who, run) => { const issueId = await theirTask(who);
      await sends("patch", `/api/issues/${issueId}`, run.headers, { labels: {}, status: "in_progress" });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    "writes on a task in a channel where their agent wrote nothing": async (who) => sends("post", `/api/issues/${await inChannel(who)}/comments`, me(who), { body: NO }),
    "approves a record's review that the turn asked for without a word": async (who, run) => sends("post", await recordReview(who, run), me(who), { decision: "approved" }),
    "approves in the Inbox a record's review that the turn asked for after a worker": async (who, run) =>
      sends("post", `/api/approvals/${await reviewApproval(await recordReview(who, run, "worker, then the turn"))}/approve`, me(who)),
    "sends back a record's review that only a worker asked for": async (who, run) => sends("post", await recordReview(who, run, "worker"), me(who), { decision: "changes_requested", note: NO }),
    "cancels the task that a decision of the turn is about without a word": async (who, run) => { const issueId = await taskOf(who, { assigneeAgentId: null });
      await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Change the model there?", body: ASK,
        options: [{ id: "yes", label: "Do it", effects: [{ type: "update_issue_status", staleness: "lenient", targetIssueId: issueId, status: "done" }] }, { id: "no", label: "Leave it", effects: [] }] });
      return changes(who, issueId, { status: "cancelled" }); },
    "archives a card in the Inbox without a word": async (who, run) => closesInInbox(who, await cardOf(who, run.runId), {}),
    "cancels the task above a card's task without a word": async (who, run) => { const parent = await taskOf(who, { assigneeAgentId: null });
      await cardOf(who, run.runId, { issueId: await taskOf(who, { parentId: parent, assigneeAgentId: null }) });
      return sends("post", `/api/issues/${parent}/tree-holds`, me(who), { mode: "cancel" }); },
    "cancels the task of an approval without a word": async (who, run) => changes(who, (await linked(who, run, false)).issueId, { status: "cancelled" }),
    "closes the task under a comment of the turn without a word": async (who, run) => changes(who, (await inComment(who, run)).issueId, { status: "done" }),
    "only changes the priority of a card's task": async (who, run) => changes(who, (await cardOf(who, run.runId)).issueId, { priority: "high" }),
    "writes on a task that their agent never touched and deletes it": async (who) => { const issueId = await taskOf(who, { assigneeAgentId: null });
      await sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); return sends("delete", `/api/issues/${issueId}`, me(who)); },
    "closes a task that the turn made for them without a word": async (who, run) => changes(who, await askedTask(who, run), { status: "done" }),
    "only sorts away a task that the turn made for them": async (who, run) => sends("post", `/api/issues/${await askedTask(who, run)}/inbox-archive`, me(who)),
    "sees another member cancel a task that their agent made for them": async (who) => sends("patch", `/api/issues/${await oldTask(who)}`, asPerson(w.pA), { status: "cancelled" }),
    "votes for a message in the chat": async (who, run) => votes(who, run, { vote: "up" }),
    "accepts a permission prompt of the turn": async (who, run) => { await prompt(who, run.runId, "accept"); await pressed(who, run.runId, "accept"); },
    "declined a prompt of another turn": async (who) => prompt(who, await earlierTurn(who), "decline"),
    "writes on a task where an earlier turn wrote": async (who) => {
      const issueId = await taskOf(who);
      await a.db.insert(issueComments).values({ companyId: w.oa, issueId, authorAgentId: who.agentA, authorType: "agent", createdByRunId: await earlierTurn(who), body: "Done so far." });
      return sends("post", `/api/issues/${issueId}/comments`, me(who), { body: NO }); },
    "allows a tool call that has no card": async (who, run) => toolRequest(who, run, "approved"),
    "withdraws a question without a word": async (who, run) => press(who, await question(who, run), "withdraw"),
    "accepts a card that keeps no run": async (who, run) => press(who, await confirm(who, run), "accept"),
    "accepts a card of an earlier turn": async (who) => press(who, await oldCard(who), "accept"),
    "approves an approval of an earlier turn": async (who) => sends("post", `/api/approvals/${await oldApproval(who)}/approve`, me(who)),
    "writes on an approval that was settled before the message": async (who) => sends("post", `/api/approvals/${await oldApproval(who, { status: "approved", decidedByUserId: who.userA,
      decidedAt: minutesAgo(12) })}/comments`, me(who), { body: NO }),
    "writes on the task of a card that was settled before the message": async (who) => sends("post", `/api/issues/${(await oldCard(who, { status: "accepted", resolvedByUserId: who.userA,
      resolvedAt: minutesAgo(12), result: { version: 1, outcome: "accepted" } })).issueId}/comments`, me(who), { body: NO }),
    // Fixture: the card is the person's alone, so another member's answer is written here.
    "sees another member reject a card of an earlier turn": async (who) => oldCard(who, { status: "rejected", resolvedByUserId: w.pA, resolvedAt: new Date(), result: { version: 1, outcome: "rejected" } }),
    ...Object.fromEntries((["done", "cancelled"] as const).map((status) => [`closes a card's task as ${status} without a word`, async (who: Who, run: Run) =>
      sends("patch", `/api/issues/${(await cardOf(who, run.runId)).issueId}`, me(who), { status })])),
    "sees another member close a card's task": async (who, run) => sends("patch", `/api/issues/${(await cardOf(who, run.runId)).issueId}`, asPerson(w.pA), { status: "done" }),
  };

  it.each([...Object.entries(endsTheTurn).map(([what, way]) => [what, way, declined] as const),
    ...Object.entries(leavesTheTurn).map(([what, way]) => [what, way, ["settled", 200, null]] as const)])(
    "goes by whatever the person does on what their own agent asked: %s", async (what, way, outcome) => {
      const who = await linkedPerson("Asked");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const never = outcome === declined ? await lostAct(who, "never-ran") : null;
      const run = await who.message();
      const sent = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "sent-before" });
      expect(shapeOf(sent)).toEqual(["settled", 200, null]);
      const [change, saved] = [await who.change("after"), await who.saved()];
      await way(who, run);
      const after = await change.send(run);
      expect(outcomeOf(after)).toEqual(outcome);
      // Nobody can read on a task that is gone, so the refusal does not send the agent there.
      if (outcome === declined) expect(after.body.error).toContain(what.includes("deletes") ? "was deleted since this turn began" : "Read it there");
      const receipt = await request(a.origin).get(`/api/agents/me/primary-agent-links/${who.linkA}/acts/${sent.body.actId}`).set(run.headers);
      expect(shapeOf(receipt)).toEqual(["settled", 200, null]);
      if (never) {
        expect([outcomeOf(await never.send(run)), await who.saved(), (await inboundActs(who.linkB)).length]).toEqual([declined, saved, 1]);
        expect(shapeOf(await change.send(await who.message()))).toEqual(["settled", 200, null]);
      }
    }, 120_000);

  /** The reuse tool needs the file on a delivered message in a channel bound to this turn. */
  async function chatFile(who: Who, issueId: string, commentId: string) {
    const companyId = w.oa, agentId = who.agentA;
    const endpointId = randomUUID(), principalId = randomUUID(), conversationId = randomUUID(), deliveryId = randomUUID();
    const file = await request(a.origin).post(`/api/companies/${companyId}/issues/${issueId}/attachments`).set(me(who))
      .field("issueCommentId", commentId).attach("file", Buffer.from("Plan"), { filename: "plan.txt", contentType: "text/plain" }).expect(201);
    const [app] = await a.db.insert(toolApplications).values({ companyId, name: `Files ${endpointId}`, type: "chat" }).returning();
    const [connection] = await a.db.insert(toolConnections).values({ companyId, applicationId: app!.id, name: "Files",
      uid: randomUUID(), connectionPurpose: "channel", transport: "chat_sdk", status: "active" }).returning();
    await a.db.insert(chatEndpoints).values({ companyId, id: endpointId, connectionId: connection!.id, assignedAgentId: agentId,
      provider: "telegram", providerAccountId: agentId, publicId: randomUUID(), status: "active" });
    await a.db.insert(chatConversations).values({ companyId, id: conversationId, endpointId, issueId, externalConversationId: "42", externalLabel: "Files", isDirectMessage: true });
    await a.db.insert(chatExternalPrincipals).values({ companyId, id: principalId, provider: "telegram", providerAccountId: agentId, externalId: "42", kind: "user" });
    await a.db.insert(chatDeliveries).values({ companyId, id: deliveryId, endpointId, conversationId, principalId, providerEventId: "1",
      deduplicationKey: "1", eventKind: "message", normalizedEvent: {}, state: "processed", processedAt: new Date() });
    await a.db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, deliveryId, commentId, providerMessageId: "1", direction: "inbound" });
    return { sourceCommentId: commentId, attachmentId: file.body.id as string };
  }

  async function runnerFile(who: Who, tool: "register_deliverable" | "reuse_chat_attachment", filename = "plan.txt") {
    const companyId = w.oa, agentId = who.agentA, userId = who.userA;
    const issueId = await chatOf(a, companyId, agentId, userId);
    // The manager and instance admin in the controls can only see an open chat.
    await a.db.update(issues).set({ visibility: "open", privacyRootIssueId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const commentId = randomUUID();
    await a.db.insert(issueComments).values({ companyId, issueId, id: commentId, authorType: "user", authorUserId: userId,
      senderCredential: "session", body: "Send the plan and change the other model." });
    const source = tool === "reuse_chat_attachment" ? await chatFile(who, issueId, commentId) : null;
    const receiptId = await chatReceipt(a, { companyId, agentId, issueId, commentId, byId: userId });
    const run = await startRun(a, { companyId, agentId, issueId, receiptId, responsibleUserId: userId, keyUserId: userId, native: true,
      context: { conversationSessionGeneration: 0, wakeCommentIds: [commentId], ...(source && { source: "chat:telegram", paperclipHarnessCheckedOut: true }) } });
    const runner = new PaperclipRunnerToolAuthority(a.db, { companyId, agentId, issueId, runId: run.runId, workspaceRoot: a.directory, storage: a.storage });
    try {
      const body = Buffer.from("Plan");
      if (!source) await writeFile(join(a.directory, filename), body);
      const receipt = await runner.execute({ tool, callId: randomUUID(),
        arguments: { title: "Plan", idempotencyKey: "plan", ...(source ?? { filename, contentRef: filename, contentType: filename.endsWith(".md") ? "text/markdown" : "text/plain",
          byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex") }) } }) as { entityRefs: string[] };
      expect(receipt).toMatchObject({ disposition: "applied" });
      return { run, id: receipt.entityRefs[1]! };
    } finally {
      runner.close();
    }
  }

  it.each([
    ["register_deliverable", "the person", "this work", 409],
    ["reuse_chat_attachment", "the person", "this work", 409],
    ["register_deliverable", "the person", "nothing", 201],
    ["register_deliverable", "the person", "another agent's work", 201],
    ["register_deliverable", "another person", "this work", 201],
  ] as const)("a file handed in by the Runner with %s: %s takes away %s", async (tool, by, what, status) => {
    const who = await linkedPerson("Files");
    const { run, id } = await runnerFile(who, tool);
    await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "before-removal" }).expect(201);
    let removed = id;
    if (what === "another agent's work") {
      const manager = await agent(a, w.oa, "Manager");
      await a.db.update(agents).set({ reportsTo: manager }).where(and(eq(agents.companyId, w.oa), eq(agents.id, who.agentA)));
      removed = await product(run, { authorization: `Bearer ${await agentKey(a, w.oa, manager, who.userA)}` });
    }
    if (what !== "nothing") {
      const user = by === "the person" ? who.userA : await instanceAdmin(a);
      if (by === "another person") await member(a, w.oa, user);
      await request(a.origin).delete(`/api/work-products/${removed}`).set(asPerson(user)).expect(200);
    }
    const change = await who.change("after-file");
    const after = await change.send(run);
    expect([after.status, after.body.code, await who.saved()]).toEqual(status === 409 ? [...declined, M1] : [201, undefined, change.model]);
  }, 120_000);

  const attachmentOf = async (who: Who, issueId: string, workProductId: string) => ((await sends("get", `/api/issues/${issueId}/work-products`, me(who))) as Array<{ id: string; externalId: string }>)
    .find(({ id }) => id === workProductId)!.externalId;
  /** The turn or its person adds a file to the chat over the upload route. */
  const uploads = async (issueId: string, headers: Record<string, string>) => (await request(a.origin).post(`/api/companies/${w.oa}/issues/${issueId}/attachments`).set(headers)
    .attach("file", Buffer.from("Plan"), { filename: "plan.txt", contentType: "text/plain" }).expect(201)).body.id as string;
  const isOver = (run: Run) => a.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));

  it.each([
    ["register_deliverable", "the person", "this file", 409],
    ["reuse_chat_attachment", "the person", "this file", 409],
    ["the upload route", "the person", "this file", 409],
    ["register_deliverable", "the person", "a file of their own", 201],
    ["the upload route", "the person", "a file of an earlier turn", 409],
    ["register_deliverable", "another person", "this file", 201],
  ] as const)("a file handed in with %s: %s takes away only %s", async (road, by, what, status) => {
    const who = await linkedPerson("Onlyfile");
    let run: Run, file: string;
    if (road === "the upload route") {
      run = await who.message();
      file = await uploads(run.issueId, run.headers);
    } else {
      const made = await runnerFile(who, road);
      run = made.run;
      file = await attachmentOf(who, run.issueId, made.id);
    }
    if (what === "a file of their own") file = await uploads(run.issueId, me(who));
    if (what === "a file of an earlier turn") {
      await isOver(run);
      run = await who.message();
    }
    await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "before-removal" }).expect(201);
    const user = by === "the person" ? who.userA : await instanceAdmin(a);
    if (by === "another person") await member(a, w.oa, user);
    await sends("delete", `/api/attachments/${file}`, asPerson(user));
    const change = await who.change("after-file");
    const after = await change.send(run);
    expect([after.status, after.body.code, await who.saved()]).toEqual(status === 409 ? [...declined, M1] : [201, undefined, change.model]);
  }, 120_000);

  it.each([
    ["the person", "this draft", 409],
    ["the person", "nothing", 201],
    ["the person", "a draft of an earlier turn", 409],
    ["another person", "this draft", 201],
  ] as const)("a draft pull request that the turn proposed: %s takes away %s", async (by, what, status) => {
    const who = await linkedPerson("Draft");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    let run = await who.message();
    if (by === "another person") await a.db.update(issues).set({ visibility: "open", privacyRootIssueId: null }).where(and(eq(issues.companyId, w.oa), eq(issues.id, run.issueId)));
    const project = await sends("post", `/api/companies/${w.oa}/projects`, me(who), { name: `Draft ${run.runId}` });
    // Fixture: what propose_pull_request does once GitHub has opened the draft. The draft and its number are made up.
    const number = 1 + (counter += 1);
    const made = await finalizePublishedLowTrustPullRequest(a.db, { companyId: w.oa, issueId: run.issueId, runId: run.runId, agentId: who.agentA, payload: {
      repoFullName: "acorn/made-up", targetProjectId: project.id, title: "Change the plan", summary: { changedFiles: 1, additions: 1, deletions: 0, diffBytes: 10, paths: ["plan.txt"] },
      published: { number, url: `https://github.com/acorn/made-up/pull/${number}`, headRef: "low-trust/plan", baseRef: "main", draft: true, labelApplied: true, commitSha: "a".repeat(40) } } });
    if (what === "a draft of an earlier turn") {
      await isOver(run);
      run = await who.message();
    }
    await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "before-removal" }).expect(201);
    if (what !== "nothing") {
      const user = by === "the person" ? who.userA : await instanceAdmin(a);
      if (by === "another person") await member(a, w.oa, user);
      await sends("delete", `/api/work-products/${made.workProductId}`, asPerson(user));
    }
    const change = await who.change("after-draft");
    const after = await change.send(run);
    expect([after.status, after.body.code, await who.saved()]).toEqual(status === 409 ? [...declined, M1] : [201, undefined, change.model]);
  }, 120_000);

  // ---- A No on a page of its own, on something from this turn or an earlier one that is not a card or a task ----

  /** What an earlier turn of the agent did, which was over before the message of the turn that acts. */
  const earlier = async <T,>(who: Who, did: (old: Run) => Promise<T>) => {
    const old = await who.message();
    const made = await did(old);
    await isOver(old);
    return made;
  };
  const other = () => asPerson(w.pA);
  const NOTE_AT = { quote: { exact: "Shall I", prefix: "", suffix: "" }, position: { normalizedStart: 0, normalizedEnd: 7, markdownStart: 0, markdownEnd: 7 } };
  type Doc = { id: string; latestRevisionId: string; latestRevisionNumber: number };
  /** A document of an earlier turn on a task of the person's, with the agent's own note on it. */
  const oldPlan = (who: Who) => earlier(who, async (old) => {
    const issueId = await taskOf(who, { assigneeAgentId: null });
    const doc = await plan(old.headers, issueId, ASK) as Doc;
    const thread = await sends("post", `/api/issues/${issueId}/documents/plan/annotations`, old.headers, { baseRevisionId: doc.latestRevisionId, baseRevisionNumber: doc.latestRevisionNumber, body: ASK, selector: NOTE_AT });
    return { issueId, doc, threadId: thread.id as string };
  });
  type OldPlan = Awaited<ReturnType<typeof oldPlan>>;
  const deletesPlan = (issueId: string, headers: Record<string, string>) => sends("delete", `/api/issues/${issueId}/documents/plan`, headers);
  const pluginDeletesPlan = (issueId: string) => buildHostServices(a.db, "plugin-record-id", "paperclip.gateway", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never)
    .issueDocuments.delete({ issueId, key: "plan", companyId: w.oa } as never);
  const treeDecision = async (who: Who, run: Run) => {
    const top = await taskOf(who, { assigneeAgentId: null });
    const below = await taskOf(who, { assigneeAgentId: null, parentId: top });
    await sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Cancel it all?", body: ASK, options: [{ id: "yes", label: "Cancel", style: "destructive",
      effects: [{ type: "cancel_issue_tree", staleness: "strict", targetIssueId: top, reasonComment: "Not needed." }] }, { id: "no", label: "Leave it", effects: [] }] });
    return below;
  };
  const proposes = async (headers: Record<string, string>) => {
    await sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true });
    return (await sends("post", `/api/companies/${w.oa}/responsibilities`, headers, { title: `Watch the models? ${randomUUID().slice(0, 8)}`, description: ASK, status: "proposed",
      standard: "Someone looks every week.", metricName: "Looks", metricTarget: 1 })).id as string;
  };
  const routine = async (who: Who, headers: Record<string, string>) => (await sends("post", `/api/companies/${w.oa}/routines`, headers,
    { title: `Look at the models ${randomUUID().slice(0, 8)}`, description: "Shall I look at the models every week?", assigneeAgentId: who.agentA })).id as string;
  const notesOnRoutine = async (id: string, headers: Record<string, string>, body: string) => {
    const [text] = await a.db.execute(sql`select d.latest_revision_id as id, d.latest_revision_number as n from documents d join routine_documents r on r.document_id = d.id where r.routine_id = ${id}`) as unknown as { id: string; n: number }[];
    return (await sends("post", `/api/routines/${id}/description/annotations`, headers, { baseRevisionId: text!.id, baseRevisionNumber: text!.n, body, selector: NOTE_AT })).id as string;
  };
  /** The person's own routine, on whose text the turn has noted its question. */
  const askedRoutine = async (who: Who, run: Run) => { const id = await routine(who, me(who)); return { id, threadId: await notesOnRoutine(id, run.headers, ASK) }; };
  const work = async (issueId: string, headers: Record<string, string>) => (await sends("post", `/api/issues/${issueId}/work-products`, headers, { type: "preview_url", provider: "custom", title: ASK,
    url: "http://127.0.0.1:9/x", status: "ready_for_review", reviewState: "needs_board_review" })).id as string;
  const oldWork = (who: Who) => earlier(who, (old) => work(old.issueId, old.headers));
  const oldWorkOnTask = (who: Who) => earlier(who, async (old) => work(await taskOf(who, { assigneeAgentId: null }), old.headers));
  /** Handed in by an earlier turn with the Runner's own tool. */
  /** Fixture: the earlier turn is over, and the chat has its session, as every native turn leaves it. */
  const leavesSession = async (who: Who, run: Run) => {
    await isOver(run);
    await a.db.insert(agentTaskSessions).values({ companyId: w.oa, agentId: who.agentA, adapterType: "process", taskKey: run.issueId });
  };
  const oldFile = async (who: Who) => {
    const { run, id } = await runnerFile(who, "register_deliverable");
    await leavesSession(who, run);
    return { id, file: await attachmentOf(who, run.issueId, id) };
  };
  const sets = (id: string, headers: Record<string, string>, body: object) => sends("patch", `/api/work-products/${id}`, headers, body);

  /** Hands in a Markdown file with the Runner's own tool. No act of the server opens its preview yet. */
  const oldMarkdown = async (who: Who) => { const { run, id } = await runnerFile(who, "register_deliverable", "plan.md"); await leavesSession(who, run); return id; };
  const uploadsMarkdown = async (who: Who, issueId: string, headers: Record<string, string>) => {
    await request(a.origin).post(`/api/companies/${w.oa}/issues/${issueId}/attachments`).set(headers).attach("file", Buffer.from("# Plan\n\nShall I?"), { filename: "plan.md", contentType: "text/markdown" }).expect(201);
    return ((await sends("get", `/api/issues/${issueId}/work-products`, me(who))) as { id: string }[])[0]!.id; };
  /** An instance admin who is a member here too: who can change what a person's own agent runs, and write in an open chat. */
  const anotherMember = async () => { const admin = await instanceAdmin(a); await member(a, w.oa, admin, "owner"); return asPerson(admin); };
  const opensPreview = (who: Who, issueId: string, id: string) => sends("post", `/api/issues/${issueId}/work-products/${id}/review-document`, me(who));
  const reviewed = async (who: Who, run: Run) => { const issueId = await review(who, run); return { issueId, id: await work(issueId, run.headers) }; };
  /** A task that an earlier turn gave to review behind a card of its own, with somebody else's piece of work on it. The task stays the agent's. */
  const quietReview = (who: Who) => earlier(who, async (old) => { const issueId = await taskOf(who); await cardOf(who, old.runId, { issueId }); await sends("patch", `/api/issues/${issueId}`, old.headers, { status: "in_review" }); return { issueId, id: await work(issueId, other()) }; });
  const withResponsibilities = () => sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true });
  /** A responsibility that is active at once: the person's own, or one that a turn made for them. */
  const active = async (headers: Record<string, string>, runByAgentId?: string) => { await withResponsibilities();
    return (await sends("post", `/api/companies/${w.oa}/responsibilities`, headers, { title: `Watch the models? ${randomUUID().slice(0, 8)}`, standard: "Someone looks every week.", metricName: "Looks", metricTarget: 1, runByAgentId })).id as string; };
  const area = async (headers: Record<string, string>) => { await withResponsibilities(); return (await sends("post", `/api/companies/${w.oa}/responsibility-areas`, headers, { title: `Models ${randomUUID().slice(0, 8)}` })).id as string; };
  const onResponsibility = (id: string, headers: Record<string, string>, body: object) => sends("patch", `/api/responsibilities/${id}`, headers, body);
  const onArea = (id: string, headers: Record<string, string>, body: object) => sends("patch", `/api/responsibility-areas/${id}`, headers, body);
  const onRoutine = (id: string, headers: Record<string, string>, body: object) => sends("patch", `/api/routines/${id}`, headers, body);
  const onSchedule = (id: string, headers: Record<string, string>, body: object) => sends("patch", `/api/routine-triggers/${id}`, headers, body);
  const schedule = async (id: string, headers: Record<string, string>) => (await sends("post", `/api/routines/${id}/triggers`, headers, { kind: "schedule", cronExpression: "0 9 * * 1", timezone: "UTC" })).trigger.id as string;
  const scheduled = async (who: Who, headers: Record<string, string>) => { const id = await routine(who, headers); return { id, trigger: await schedule(id, headers) }; };
  /** A routine that the person had paused and turned on again before the message, with the version of the pause. */
  const pausedBefore = async (who: Who, headers: Record<string, string>) => { const id = await routine(who, headers); const { latestRevisionId } = await onRoutine(id, me(who), { status: "paused" });
    await onRoutine(id, me(who), { status: "active" }); return { id, version: latestRevisionId as string }; };
  /** The versions of their Dashboard, newest first, as the page reads them. */
  const versions = async (who: Who) => (await sends("get", `/api/companies/${w.oa}/responsibility-dashboard/versions`, me(who))).versions as { id: string; previousVersionId: string }[];
  const putsBack = (who: Who, version: string) => sends("post", `/api/responsibility-dashboard-versions/${version}/restore`, me(who));
  /** The Dashboard's Undo button. */
  const undoes = async (who: Who) => putsBack(who, (await versions(who))[0]!.previousVersionId);
  /** A routine that the agent offered on a card after a finished task, and that they accepted. */
  const offered = (who: Who) => earlier(who, async (old) => { const issueId = await taskOf(who, { status: "done", completedAt: new Date() });
    const card = await sends("post", `/api/issues/${issueId}/routine-suggestions`, old.headers, { title: "Look at the models", instructions: ASK, cadence: { frequency: "weekly", dayOfWeek: "monday", time: "09:00" } });
    return (await sends("post", `/api/issues/${issueId}/routine-suggestions/${card.id}/accept`, me(who), { timezone: "UTC" })).routine.id as string; });
  /** An area from the agent's card in a conversation about their Dashboard, which they accepted. */
  const acceptedArea = (who: Who) => earlier(who, async (old) => { await withResponsibilities();
    const { conversation } = await sends("post", `/api/companies/${w.oa}/responsibility-dashboard/conversation`, me(who), { mode: "edit", agentId: who.agentA });
    const card = await sends("post", `/api/issues/${conversation.issueId}/dashboard-changes`, old.headers, { changes: [{ op: "add_area", ref: "models", name: "Models" }] });
    await sends("post", `/api/issues/${conversation.issueId}/dashboard-changes/${card.id}/accept`, me(who));
    return ((await sends("get", `/api/companies/${w.oa}/responsibility-areas`, me(who))) as { id: string }[])[0]!.id; });

  /** The turn uses one of its agent's own tools, as the Runner calls it for the agent. Fixture: only for this call the run is the Runner's. */
  const uses = async (who: Who, run: Run, tool: string, input: Record<string, unknown>) => {
    const mark = (as: { runtimeMode: string | null; nativeIssueId: string | null }) => a.db.update(heartbeatRuns).set(as as never).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    const [before] = await a.db.select({ runtimeMode: heartbeatRuns.runtimeMode, nativeIssueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId)));
    await mark({ runtimeMode: "native", nativeIssueId: run.issueId });
    const runner = new PaperclipRunnerToolAuthority(a.db, { companyId: w.oa, agentId: who.agentA, issueId: run.issueId, runId: run.runId, apiUrl: a.origin, responsibilitiesEnabled: true });
    try { return await runner.execute({ tool, callId: randomUUID(), arguments: input }) as Record<string, any>; } finally { runner.close(); await mark(before!); }
  };
  const WEEKLY = { frequency: "weekly", dayOfWeek: "monday", time: "09:00", timezone: "UTC" };
  const changesRoutine = (who: Who, run: Run, routineId: string, input: Record<string, unknown>) => uses(who, run, "update_routine", { routineId, ...input });
  const putsBackVersion = (id: string, version: string, headers: Record<string, string>) => sends("post", `/api/routines/${id}/revisions/${version}/restore`, headers);
  const routineFolder = async (who: Who) => (await sends("post", `/api/companies/${w.oa}/folders`, me(who), { kind: "routine", name: `Models ${randomUUID().slice(0, 8)}` })).id as string;
  const movesTo = (itemId: string, folderId: string | null, headers: Record<string, string>) => sends("post", `/api/companies/${w.oa}/folders/items/move`, headers, { kind: "routine", itemId, folderId });
  /** A routine of the person's own in a folder of theirs, and another folder. */
  const inFolder = async (who: Who) => { const [id, home, away] = [await routine(who, me(who)), await routineFolder(who), await routineFolder(who)]; await movesTo(id, home, me(who)); return { id, home, away }; };
  type InFolder = Awaited<ReturnType<typeof inFolder>>;
  const files = (id: string, kind: string, item: string, headers: Record<string, string>) => sends("post", `/api/responsibilities/${id}/file`, headers, { items: [{ kind, id: item }] });
  const takesOut = (who: Who, run: Run, responsibilityId: string, kind: string, id: string) => uses(who, run, "remove_from_responsibility", { responsibilityId, items: [{ kind, id }] });
  /** A responsibility of the person's own with a task filed under it. */
  const withTask = async (who: Who) => { const [id, task] = [await active(me(who)), await taskOf(who, { assigneeAgentId: null })]; await files(id, "task", task, me(who)); return { id, task }; };
  type WithTask = Awaited<ReturnType<typeof withTask>>;
  const withRecords = () => sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true, enableRecords: true });
  /** The turn makes a new task under a responsibility with its agent's own tool. */
  const makesTaskUnder = async (who: Who, run: Run, responsibilityId: string) => { await withRecords();
    return (await uses(who, run, "create_coordinated_tasks", { tasks: [{ title: `Look at the models ${randomUUID().slice(0, 8)}`, description: ASK, responsibilityId }] })).tasks[0].issueId as string; };
  /** A responsibility of the person's own, with records whose review by another agent belongs to it. */
  const withReviews = async (who: Who, count = 1) => { const [data, id, mark, at] = [await database(who), await active(me(who)), randomUUID().slice(0, 8), `/api/companies/${w.oa}`];
    await files(id, "record_database", data, me(who));
    await sends("post", `${at}/requirements`, me(who), { ownerResponsibilityId: id, ownerDatabaseId: data, key: "checked", title: "Checked", description: ASK, kind: "quality", strength: "required",
      reviewConfig: { reviewerKind: "agent", reviewerAgentId: await agent(a, w.oa, "Reviewer"), invalidateOnChange: { body: true, columns: [] } }, autoAttach: { databaseId: data, appliesWhenCel: "true", position: 0 } });
    const records = []; for (let n = 0; n < count; n += 1) { const { record } = await sends("post", `${at}/record-databases/${data}/records/upsert`, me(who), { recordKey: `launch-${mark}-${n}`, title: `Launch ${n}`, properties: {}, body: ASK });
      records.push({ id: record.id as string, requirement: (await sends("get", `${at}/records/${record.id}/requirements`, me(who))).requirements[0].id as string }); }
    return { id, records }; };
  type WithReviews = Awaited<ReturnType<typeof withReviews>>;
  /** The turn asks for the review of a record with its agent's own tool. Returns the task that the reviewer gets. */
  const asksForReview = async (who: Who, run: Run, { records }: WithReviews) => { await uses(who, run, "set_record_requirements", { record: records[0]!.id, requestReview: { recordRequirementIds: [records[0]!.requirement], note: ASK } });
    return (await a.db.select().from(issues).where(and(eq(issues.companyId, w.oa), eq(issues.originKind, "coordination_peer_review"), eq(issues.originId, records[0]!.requirement))))[0]!.id; };
  const linkOf = async (responsibilityId: string, issueId: string) => (await a.db.select().from(responsibilityLinks).where(and(eq(responsibilityLinks.companyId, w.oa), eq(responsibilityLinks.responsibilityId, responsibilityId), eq(responsibilityLinks.issueId, issueId))))[0]!.id;
  const unfiles = (who: Who, id: string, task: string) => sends("post", `/api/responsibilities/${id}/unfile`, me(who), { items: [{ kind: "task", id: task }] });
  const database = async (who: Who) => { await sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableResponsibilities: true, enableRecords: true }); const mark = randomUUID().slice(0, 8);
    return (await sends("post", `/api/companies/${w.oa}/record-databases`, me(who), { path: `launches/${mark}`, name: `Launches ${mark}`, singularName: "Launch", columns: [{ key: "note", name: "Note", kind: "text" }] })).id as string; };
  /** A trigger on records as it is saved whole, also to turn it on or off. */
  const watchesWith = (id: string, headers: Record<string, string>, watchDatabaseId: string, more: object = {}) =>
    sends("post", `/api/routines/${id}/event-triggers`, headers, { kind: "record_event", watchDatabaseId, eventTypes: ["created"], ...more }).then(({ eventTrigger }) => eventTrigger.id as string);
  /** Two of them on the person's own routine: one is on, the other off. */
  const watchesTwo = async (who: Who) => { const [id, base] = [await routine(who, me(who)), await database(who)];
    return { id, base, one: await watchesWith(id, me(who), base), two: await watchesWith(id, me(who), base, { enabled: false }) }; };
  type Watches = Awaited<ReturnType<typeof watchesTwo>>;
  const watches = async (who: Who, id: string) => (await sends("post", `/api/routines/${id}/event-triggers`, me(who), { kind: "record_event", watchDatabaseId: await database(who), eventTypes: ["created"] })).eventTrigger.id as string;
  /** The server needs its own address to name a webhook's. */
  const named = async <T,>(call: () => Promise<T>) => { const before = process.env.PAPERCLIP_API_URL; process.env.PAPERCLIP_API_URL = a.origin;
    try { return await call(); } finally { if (before === undefined) delete process.env.PAPERCLIP_API_URL; else process.env.PAPERCLIP_API_URL = before; } };
  const webhook = async (id: string, headers: Record<string, string>, enabled = true) => (await named(() => sends("post", `/api/routines/${id}/triggers`, headers, { kind: "webhook", enabled }))).trigger.id as string;
  const newHookKey = (trigger: string, headers: Record<string, string>) => named(() => sends("post", `/api/routine-triggers/${trigger}/rotate-secret`, headers));
  const draws = (who: Who, id: string, display: string) => sends("patch", `/api/responsibilities/${id}/metrics/primary`, me(who), { display });
  /** A note of the person's on their own routine, which they settled themselves. */
  const settledNote = async (who: Who) => { const id = await routine(who, me(who)); const threadId = await notesOnRoutine(id, me(who), "Every week is fine."); await onNote({ id, threadId }, me(who), "resolved"); return { id, threadId }; };
  type Note = { id: string; threadId: string };
  const onNote = ({ id, threadId }: Note, headers: Record<string, string>, status: "open" | "resolved") => sends("patch", `/api/routines/${id}/description/annotations/${threadId}`, headers, { status });
  const repliesTo = ({ id, threadId }: Note, headers: Record<string, string>, body = "Thanks.") => sends("post", `/api/routines/${id}/description/annotations/${threadId}/comments`, headers, { body });
  /** An earlier turn's note on the text of the person's own routine. */
  const oldNote = (who: Who) => earlier(who, (old) => askedRoutine(who, old));

  type Place = { first?: (who: Who) => Promise<any>; does: (who: Who, run: Run, made: any) => Promise<unknown> };
  const COACH = () => `/api/companies/${w.oa}/built-in-agents/reflection-coach`;
  /** The routine of a built-in agent, for which the person has taken the responsibility, with its schedule on. */
  const builtIn = async (who: Who) => { await sends("patch", "/api/instance/settings/experimental", asPerson(w.adminA), { enableBuiltInAgents: true });
    await a.db.update(companies).set({ requireBoardApprovalForNewAgents: false }).where(eq(companies.id, w.oa));
    const made = await sends("post", `${COACH()}/provision`, await anotherMember(), { adapterType: "process", adapterConfig: { command: "true" } });
    const id = (made.resources ?? made.state.resources).find((one: { resourceKind: string }) => one.resourceKind === "routine").resourceId as string;
    await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "user", principalId: who.userA, permissionKey: "agents:create" });
    await onRoutine(id, me(who), { responsibleUserId: who.userA }); await sends("post", `${COACH()}/routines/recent-agent-reflection/enable`, me(who)); return id; };

  /** The routine of a built-in agent, for which a newer version of the product is there. Fixture: the version that it was made from is an older one. */
  const outdated = async (who: Who) => { const id = await builtIn(who); await a.db.update(routines).set({ title: "An older title" }).where(and(eq(routines.companyId, w.oa), eq(routines.id, id)));
    const { currentHash } = (await sends("get", `${COACH()}/status`, me(who))).resources.find((one: { resourceKind: string }) => one.resourceKind === "routine");
    await a.db.update(builtInManagedResources).set({ stockHash: currentHash }).where(and(eq(builtInManagedResources.companyId, w.oa), eq(builtInManagedResources.resourceId, id)));
    await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "agent", principalId: who.agentA, permissionKey: "agents:create" }); return id; };
  /** A routine that a plugin keeps, and the plugin's own calls for it. With a run, they are calls of a tool that this run's agent uses. */
  const pluginOf = async (who: Who, enabled = true) => { const [pluginId, key] = [randomUUID(), `acorn.made-up-${randomUUID().slice(0, 8)}`];
    const manifest = { id: key, apiVersion: 1, version: "0.1.0", displayName: "Made up", description: "Made up", author: "Acorn", categories: ["automation"], capabilities: ["routines.managed"], entrypoints: { worker: "./worker.js" },
      routines: [{ routineKey: "look", title: "Look at the models", description: ASK, status: "active", triggers: [{ kind: "schedule", cronExpression: "0 3 * * *", timezone: "UTC", enabled }] }] } as never;
    await a.db.insert(plugins).values({ id: pluginId, pluginKey: key, packageName: `@acorn/${key}`, version: "0.1.0", apiVersion: 1, categories: ["automation"], manifestJson: manifest, status: "ready", installOrder: 1 } as never);
    const host = buildHostServices(a.db, pluginId, key, { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never, undefined, { manifest }).routines;
    const calls = <T,>(call: (host_: typeof host, on: { companyId: string; routineKey: string }) => Promise<T>, by?: Run) =>
      withPluginInteractionOrigin(by && { companyId: w.oa, agentId: who.agentA, runId: by.runId }, () => call(host, { companyId: w.oa, routineKey: "look" }));
    return calls; };
  const keptByPlugin = async (who: Who, enabled = true) => { const calls = await pluginOf(who, enabled); return { id: (await calls((host, on) => host.managedReconcile({ ...on, assigneeAgentId: who.agentA }))).routineId!, calls }; };
  type KeptByPlugin = Awaited<ReturnType<typeof keptByPlugin>>;

  /** Files a task, or takes it out, in one request with a record database that is not there. */
  const withGoneDatabase = async (id: string, what: "file" | "unfile", task: string, headers: Record<string, string>) => {
    const res = await request(a.origin).post(`/api/responsibilities/${id}/${what}`).set(headers).send({ items: [{ kind: "task", id: task }, { kind: "record_database", id: randomUUID() }] });
    expect(res.status, JSON.stringify(res.body)).toBe(404);
  };

  /** What a turn of the message changed on the person's own routine or responsibility, and they change back. */
  const changesBack: Record<string, Place> = {
    "has their own responsibility without the turn's new task again (1)": { first: (who) => active(me(who)), does: async (who, run, id: string) => { const task = await makesTaskUnder(who, run, id);
      return sends("delete", `/api/responsibilities/${id}/links/${await linkOf(id, task)}`, me(who)); } },
    "has their own responsibility without the turn's new task again (2)": { first: (who) => active(me(who)), does: async (who, run, id: string) => unfiles(who, id, await makesTaskUnder(who, run, id)) },
    "has their own responsibility without the turn's new task again (3)": { first: async (who) => ({ id: await active(me(who)), away: await active(me(who)) }), does: async (who, run, { id, away }: { id: string; away: string }) =>
      sends("post", `/api/responsibilities/${away}/file`, me(who), { items: [{ kind: "task", id: await makesTaskUnder(who, run, id) }], moveFrom: id }) },
    "has their own responsibility without the turn's new task again (4)": { first: async (who) => { const id = await active(me(who)); return { id, version: (await versions(who))[0]!.id }; }, does: async (who, run, { id, version }: { id: string; version: string }) => {
      await makesTaskUnder(who, run, id); return putsBack(who, version); } },
    "has their own responsibility without the task of the turn's review again": { first: (who) => withReviews(who), does: async (who, run, made: WithReviews) => unfiles(who, made.id, await asksForReview(who, run, made)) },
    "has their own routine of a built-in agent as before after the turn had brought it up to date": { first: outdated, does: async (who, run, id: string) => { await sends("post", `${COACH()}/reconcile`, run.headers);
      expect((await sends("get", `/api/routines/${id}`, me(who))).title).not.toBe("An older title"); return onRoutine(id, me(who), { title: "An older title" }); } },
    // A database that is gone refuses the whole request, but the task has left or come already.
    "takes the turn's new task out together with a database that is gone": { first: (who) => active(me(who)), does: async (who, run, id: string) => {
      const task = await makesTaskUnder(who, run, id); await withGoneDatabase(id, "unfile", task, me(who));
      expect(await a.db.select().from(responsibilityLinks).where(and(eq(responsibilityLinks.companyId, w.oa), eq(responsibilityLinks.issueId, task)))).toEqual([]); } },
    "takes out their task that the turn had filed together with a database that is gone": { first: async (who) => ({ id: await active(me(who)), task: await taskOf(who, { assigneeAgentId: null }) }), does: async (who, run, { id, task }: WithTask) => {
      await withGoneDatabase(id, "file", task, run.headers); expect(await linkOf(id, task)).toBeTruthy(); return unfiles(who, id, task); } },
    "has the schedule on again that the turn had turned off on a routine of its plugin's": { does: async (who, run) => { const calls = await pluginOf(who);
      const { routineId } = await calls((host, on) => host.managedReconcile({ ...on, assigneeAgentId: who.agentA }), run); const [trigger] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, routineId!)));
      expect((await changesRoutine(who, run, routineId!, { schedule: null })).schedule).toEqual({ turnedOff: 1 }); return onSchedule(trigger!.id, me(who), { enabled: true }); } },
    "has the routine of a plugin on again that the turn's tool had paused": { first: keptByPlugin, does: async (who, run, { id, calls }: KeptByPlugin) => { await calls((host, on) => host.managedUpdate({ ...on, status: "paused" }), run); return onRoutine(id, me(who), { status: "active" }); } },
    "has the routine of a plugin without a schedule again that the turn's tool had put back": { first: async (who) => { const made = await keptByPlugin(who); const [trigger] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, made.id))); await sends("delete", `/api/routine-triggers/${trigger!.id}`, me(who)); return made; },
      does: async (who, run, { id, calls }: KeptByPlugin) => { await calls((host, on) => host.managedReconcile(on), run); const [trigger] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, id))); return sends("delete", `/api/routine-triggers/${trigger!.id}`, me(who)); } },
    "has their own routine without the turn's setting again by deleting the secret in it": { first: async (who) => ({ id: await routine(who, me(who)), secret: (await sends("post", `/api/companies/${w.oa}/secrets`, me(who), { name: `Made up ${randomUUID().slice(0, 8)}`, value: "made-up" })).id as string }),
      does: async (who, run, { id, secret }: { id: string; secret: string }) => {
        // Fixture: the agent holds the secret while it sets it on the routine, as after its person's yes to a proposal. It may set no other.
        const [held] = await a.db.insert(companySecretBindings).values({ companyId: w.oa, secretId: secret, targetType: "agent", targetId: who.agentA, configPath: "env.MADE_UP" }).returning();
        await onRoutine(id, run.headers, { env: { MADE_UP: { type: "secret_ref", secretId: secret, version: "latest" } } });
        await a.db.delete(companySecretBindings).where(and(eq(companySecretBindings.companyId, w.oa), eq(companySecretBindings.id, held!.id)));
        await sends("delete", `/api/secrets/${secret}`, me(who));
        expect((await sends("get", `/api/routines/${id}`, me(who))).env ?? {}).toEqual({}); } },
    "has their own schedule again, whichever way it was changed (1)": { first: (who) => scheduled(who, me(who)), does: async (who, run, { id, trigger }: { id: string; trigger: string }) => {
      expect((await changesRoutine(who, run, id, { schedule: null })).schedule).toEqual({ turnedOff: 1 }); return onSchedule(trigger, me(who), { enabled: true }); } },
    "has their own schedule again, whichever way it was changed (2)": { first: async (who) => { const one = await scheduled(who, me(who)); return { id: one.id, second: await schedule(one.id, me(who)) }; }, does: async (who, run, { id, second }: { id: string; second: string }) => {
      await changesRoutine(who, run, id, { schedule: WEEKLY }); return onSchedule(second, me(who), { enabled: true }); } },
    "has their own schedule again, whichever way it was changed (3)": { first: async (who) => { const { id, trigger } = await scheduled(who, me(who)); await onSchedule(trigger, me(who), { enabled: false }); const { latestRevisionId } = await sends("get", `/api/routines/${id}`, me(who));
      await onSchedule(trigger, me(who), { enabled: true }); return { id, trigger, version: latestRevisionId as string }; }, does: async (who, run, { id, trigger, version }: { id: string; trigger: string; version: string }) => {
      await putsBackVersion(id, version, run.headers); return onSchedule(trigger, me(who), { enabled: true }); } },
    "has an earlier turn's schedule again that a turn of the message had changed": { first: (who) => earlier(who, (old) => scheduled(who, old.headers)), does: async (who, run, { id, trigger }: { id: string; trigger: string }) => {
      await changesRoutine(who, run, id, { schedule: null }); return onSchedule(trigger, me(who), { enabled: true }); } },
    "has their own routine on again, whichever way it was changed": { first: (who) => pausedBefore(who, me(who)), does: async (who, run, { id, version }: { id: string; version: string }) => {
      await putsBackVersion(id, version, run.headers); expect((await sends("get", `/api/routines/${id}`, me(who))).status).toBe("paused"); return onRoutine(id, me(who), { status: "active" }); } },
    "has their own routine on again after another member gave it back its agent, whichever way it was changed": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => {
      await changesRoutine(who, run, id, { assigneeAgentId: null }); await onRoutine(id, await anotherMember(), { assigneeAgentId: who.agentA }); return onRoutine(id, me(who), { status: "active" }); } },
    "has their own schedule of a built-in agent again, whichever way it was changed": { first: builtIn, does: async (who, run, id: string) => { await changesRoutine(who, run, id, { schedule: null }); return sends("post", `${COACH()}/routines/recent-agent-reflection/enable`, me(who)); } },
    "has their own routine of a built-in agent as before, whichever way it was changed": { first: builtIn, does: async (who, run, id: string) => { await changesRoutine(who, run, id, { title: ASK }); return sends("post", `${COACH()}/reset`, me(who), { resources: ["routine"] }); } },
    // Fixture: an entry of a later version of the server, which does not say what changed.
    "has their own routine as before, whichever way it was changed": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => { await a.db.insert(activityLog).values({ companyId: w.oa, actorType: "agent", actorId: who.agentA,
      agentId: who.agentA, runId: run.runId, action: "routine.tuned", entityType: "routine", entityId: id, details: {} }); return onRoutine(id, me(who), { priority: "high" }); } },
    // Fixture: an entry of an older version, which does not say it either.
    "has their own routine as before on an older server, whichever way it was changed": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => { await changesRoutine(who, run, id, { title: ASK });
      return a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: who.userA, action: "routine.updated", entityType: "routine", entityId: id, details: { title: "Mine" } }); } },
    "has their own routine in its folder again, whichever way it was changed (1)": { first: inFolder, does: async (who, run, { id, home, away }: InFolder) => { await movesTo(id, away, run.headers); return movesTo(id, home, me(who)); } },
    "has their own routine in its folder again, whichever way it was changed (2)": { first: inFolder, does: async (who, run, { id, home, away }: InFolder) => { await movesTo(id, away, run.headers); return onRoutine(id, me(who), { folderId: home }); } },
    "has their own routine in its folder again, whichever way it was changed (3)": { first: inFolder, does: async (who, run, { id, home }: InFolder) => { await onRoutine(id, run.headers, { folderId: null }); return movesTo(id, home, me(who)); } },
    "has their own trigger on records again, whichever way it was changed": { first: async (who) => { const id = await routine(who, me(who)); return { id, trigger: await watches(who, id) }; }, does: async (who, run, { id, trigger }: { id: string; trigger: string }) => {
      await changesRoutine(who, run, id, { deleteEventTriggerIds: [trigger] }); return watches(who, id); } },
    "has their own trigger on records on again that the turn had turned off": { first: watchesTwo, does: async (_who, run, { id, base, one }: Watches) => { await watchesWith(id, run.headers, base, { triggerId: one, enabled: false });
      return watchesWith(id, me(_who), base, { triggerId: one, enabled: true }); } },
    "has their own webhook again, whichever way it was changed": { first: async (who) => { const id = await routine(who, me(who)); return { trigger: await webhook(id, me(who)) }; }, does: async (who, run, { trigger }: { trigger: string }) => {
      await newHookKey(trigger, run.headers); return newHookKey(trigger, me(who)); } },
    "has the note on their own routine settled again, whichever way it was changed": { first: settledNote, does: async (who, run, note: Note) => { await onNote(note, run.headers, "open"); return onNote(note, me(who), "resolved"); } },
    "has it under their own responsibility again, whichever way it was changed (1)": { first: withTask, does: async (who, run, { id, task }: WithTask) => { expect((await takesOut(who, run, id, "task", task)).unfiled).toBe(1); return files(id, "task", task, me(who)); } },
    "has it under their own responsibility again, whichever way it was changed (2)": { first: withTask, does: async (who, run, { id, task }: WithTask) => { await uses(who, run, "file_under_responsibility", { responsibilityId: await active(me(who)), items: [{ kind: "task", id: task }], moveFrom: id });
      return sends("post", `/api/responsibilities/${id}/links`, me(who), { issueId: task }); } },
    "has it under their own responsibility again, whichever way it was changed (3)": { first: async (who) => { const project = (await sends("post", `/api/companies/${w.oa}/projects`, me(who), { name: `Models ${randomUUID().slice(0, 8)}` })).id as string; const id = await active(me(who));
      await files(id, "project", project, me(who)); return { id, project, task: await taskOf(who, { assigneeAgentId: null, projectId: project }) }; }, does: async (who, run, { id, project, task }: WithTask & { project: string }) => {
      await takesOut(who, run, id, "project", project); return files(id, "task", task, me(who)); } },
    "has it under their own responsibility again, whichever way it was changed (4)": { first: async (who) => { const [data, id] = [await database(who), await active(me(who))]; await files(id, "record_database", data, me(who)); return { id, data }; }, does: async (who, run, { id, data }: { id: string; data: string }) => {
      await takesOut(who, run, id, "record_database", data); return sends("put", `/api/responsibilities/${id}/databases/${data}`, me(who)); } },
    "has the number of their own responsibility drawn as before, whichever way it was changed": { first: async (who) => { const id = await active(me(who)); await draws(who, id, "line"); return id; }, does: async (who, run, id: string) => {
      await uses(who, run, "update_responsibility", { responsibilityId: id, bar: { name: "Looks a week", target: 1 } }); return draws(who, id, "line"); } },
    "has their own area again, whichever way it was changed": { first: (who) => area(me(who)), does: async (who, run, id: string) => { await uses(who, run, "update_area", { areaId: id, status: "archived" }); return onArea(id, me(who), { status: "active" }); } },
  };
  /** On a routine, a responsibility, an area or their Dashboard: whatever they do with what the agent made or changed, except the short list in staysOnAPage. */
  const endsOnItsOwnPage: Record<string, Place> = {
    ...changesBack,
    "turns a routine on that the turn had made and then paused": { does: async (who, run) => { const id = await routine(who, run.headers); await changesRoutine(who, run, id, { status: "paused" }); return onRoutine(id, me(who), { status: "active" }); } },
    "archives a routine that came with a team that an earlier turn installed": { first: (who) => earlier(who, async (old) => { await a.db.update(companies).set({ requireBoardApprovalForNewAgents: false }).where(eq(companies.id, w.oa));
      await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "agent", principalId: who.agentA, permissionKey: "agents:create" });
      return (await sends("post", `/api/companies/${w.oa}/teams/catalog/product-engineering/install`, old.headers)).portabilityImport.routines[0].id as string; }), does: (who, _run, id: string) => onRoutine(id, me(who), { status: "archived" }) },
    "replaces the key of a webhook that the turn made": { does: async (who, run) => newHookKey(await webhook(await routine(who, run.headers), run.headers), me(who)) },
    "puts a webhook that the turn made under test": { does: async (who, run) => onSchedule(await webhook(await routine(who, run.headers), run.headers), me(who), { setupPending: true }) },
    "opens the turn's note on their routine again": { does: async (who, run) => { const note = await askedRoutine(who, run); await onNote(note, me(who), "resolved"); return onNote(note, me(who), "open"); } },
    "adjusts a proposed responsibility and confirms it in the same step": { does: async (who, run) => onResponsibility(await proposes(run.headers), me(who), { title: "Only look, change nothing", standard: NO, status: "active" }) },
    "writes No into the title of a proposed responsibility": { does: async (who, run) => onResponsibility(await proposes(run.headers), me(who), { title: NO }) },
    "sets a proposed responsibility to let go": { does: async (who, run) => onResponsibility(await proposes(run.headers), me(who), { status: "let_go" }) },
    "lets go of a responsibility that the turn made active": { does: async (who, run) => onResponsibility(await active(run.headers), me(who), { status: "let_go" }) },
    "lets go of a responsibility that an earlier turn proposed and they had kept": { first: async (who) => { const id = await earlier(who, (old) => proposes(old.headers)); await onResponsibility(id, me(who), { status: "active" }); return id; },
      does: (who, _run, id: string) => onResponsibility(id, me(who), { status: "let_go" }) },
    "dismisses a proposal that the agent has already dismissed itself": { does: async (who, run) => { const id = await proposes(run.headers); await onResponsibility(id, run.headers, { status: "dismissed" }); return onResponsibility(id, me(who), { status: "dismissed" }); } },
    "records a number on a responsibility that the turn made": { does: async (who, run) => onResponsibility(await active(run.headers), me(who), { metricCurrent: 0 }) },
    "writes how a responsibility that the turn made is doing": { does: async (who, run) => sends("post", `/api/responsibilities/${await active(run.headers)}/status-report`, me(who), { status: "behind", message: NO }) },
    "moves a responsibility that the turn made to another area": { does: async (who, run) => onResponsibility(await active(run.headers), me(who), { areaId: await area(me(who)) }) },
    "hands out a task under a responsibility that the turn made": { does: async (who, run) => sends("post", `/api/responsibilities/${await active(run.headers)}/delegate`, me(who), { title: NO, assigneeAgentId: who.agentA, mode: "handle_and_tell_me" }) },
    "renames their own responsibility back after the turn renamed it": { first: (who) => active(me(who)), does: async (who, run, id: string) => { await onResponsibility(id, run.headers, { title: ASK }); return onResponsibility(id, me(who), { title: "Mine" }); } },
    "takes back their own responsibility that the turn had let go": { first: (who) => active(me(who)), does: async (who, run, id: string) => { await onResponsibility(id, run.headers, { status: "let_go" }); return onResponsibility(id, me(who), { status: "active" }); } },
    "takes out what the turn filed under their own responsibility": { first: (who) => active(me(who)), does: async (who, run, id: string) => { const issueId = await taskOf(who, { assigneeAgentId: null });
      const { link } = await sends("post", `/api/responsibilities/${id}/links`, run.headers, { issueId }); return sends("delete", `/api/responsibilities/${id}/links/${link.id}`, me(who)); } },
    "archives an area that the turn made": { does: async (who, run) => onArea(await area(run.headers), me(who), { status: "archived" }) },
    "deletes an area that the turn made": { does: async (who, run) => sends("delete", `/api/responsibility-areas/${await area(run.headers)}`, me(who)) },
    "renames an area that an earlier turn made": { first: (who) => earlier(who, (old) => area(old.headers)), does: (who, _run, id: string) => onArea(id, me(who), { title: NO }) },
    "archives an area from a card of the agent's that they had accepted": { first: acceptedArea, does: (who, _run, id: string) => onArea(id, me(who), { status: "archived" }) },
    "undoes on their Dashboard what the turn added": { does: async (who, run) => { await active(run.headers); return undoes(who); } },
    "undoes on their Dashboard what the turn changed on a responsibility of their own": { first: (who) => active(me(who)), does: async (who, run, id: string) => { await onResponsibility(id, run.headers, { title: ASK }); return undoes(who); } },
    "puts back a version of their Dashboard from before an earlier turn's change": { first: async (who) => { await active(me(who)); const [before] = await versions(who); await earlier(who, (old) => active(old.headers)); await active(me(who)); return before!.id; },
      does: (who, _run, version: string) => putsBack(who, version) },
    "turns off the schedule of a routine that the turn made": { does: async (who, run) => onSchedule((await scheduled(who, run.headers)).trigger, me(who), { enabled: false }) },
    "removes the schedule of such a routine as its page does": { does: async (who, run) => onSchedule((await scheduled(who, run.headers)).trigger, me(who), { archived: true }) },
    "takes away the schedule of such a routine for good": { does: async (who, run) => sends("delete", `/api/routine-triggers/${(await scheduled(who, run.headers)).trigger}`, me(who)) },
    "changes the time of an earlier turn's schedule and turns it on": { first: (who) => earlier(who, (old) => scheduled(who, old.headers)), does: (who, _run, { trigger }: { trigger: string }) => onSchedule(trigger, me(who), { cronExpression: "0 9 1 1 *", enabled: true }) },
    "turns every schedule of such a routine off with its other settings": { does: async (who, run) => onRoutine((await scheduled(who, run.headers)).id, me(who), { schedule: null }) },
    "adds a schedule to a routine that the turn made": { does: async (who, run) => schedule(await routine(who, run.headers), me(who)) },
    "takes the schedule off that the turn put on their own routine": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => onSchedule(await schedule(id, run.headers), me(who), { archived: true }) },
    "writes No into the title of a routine that the turn made": { does: async (who, run) => onRoutine(await routine(who, run.headers), me(who), { title: NO }) },
    "turns their own routine on again that the turn had paused": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => { await onRoutine(id, run.headers, { status: "paused" }); return onRoutine(id, me(who), { status: "active" }); } },
    "turns the schedule on again that the turn had turned off": { first: (who) => scheduled(who, me(who)), does: async (who, run, { trigger }: { trigger: string }) => { await onSchedule(trigger, run.headers, { enabled: false }); return onSchedule(trigger, me(who), { enabled: true }); } },
    "renames their own routine back after the turn renamed it": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => { await onRoutine(id, run.headers, { title: ASK }); return onRoutine(id, me(who), { title: "Mine" }); } },
    "puts back a paused version of an earlier turn's routine": { first: (who) => earlier(who, (old) => pausedBefore(who, old.headers)), does: async (who, _run, { id, version }: { id: string; version: string }) => {
      await sends("post", `/api/routines/${id}/revisions/${version}/restore`, me(who)); expect((await sends("get", `/api/routines/${id}`, me(who))).status).toBe("paused"); } },
    "archives a routine that the agent had offered on a card and they had accepted": { first: offered, does: (who, _run, id: string) => onRoutine(id, me(who), { status: "archived" }) },
  };
  /** A piece of work of the person's own, from before the message, on a task of theirs. The turn then asks there with a card, an approval or a decision. */
  const theirPiece = async (who: Who) => { const issueId = await taskOf(who, { assigneeAgentId: null }); return { issueId, id: await work(issueId, me(who)) }; };
  type Piece = Awaited<ReturnType<typeof theirPiece>>;
  const asksOn = async (who: Who, run: Run, issueId: string, by: "card" | "approval" | "decision") => by === "card" ? cardOf(who, run.runId, { issueId })
    : by === "approval" ? sends("post", `/api/companies/${w.oa}/approvals`, run.headers, { type: "request_board_approval", payload: { title: ASK, summary: ASK, recommendedAction: "Approve." }, issueIds: [issueId] })
      : sends("post", `/api/companies/${w.oa}/decisions`, run.headers, { title: "Change the model there?", body: ASK,
        options: [{ id: "yes", label: "Do it", effects: [{ type: "update_issue_status", staleness: "lenient", targetIssueId: issueId, status: "done" }] }, { id: "no", label: "Leave it", effects: [] }] });
  const endsOnAPage: Record<string, Place> = {
    ...Object.fromEntries((["card", "approval", "decision"] as const).flatMap((by) => ([["writes a new text into", (who: Who, { id }: Piece) => sets(id, me(who), { summary: NO })],
      ["takes away", (who: Who, { id }: Piece) => sends("delete", `/api/work-products/${id}`, me(who))]] as const).map(([what, act_]) =>
      [`${what} their own piece of work on the task of the turn's ${by}`, { first: theirPiece, does: async (who: Who, run: Run, piece: Piece) => { await asksOn(who, run, piece.issueId, by); return act_(who, piece); } }]))),
    ...Object.fromEntries(([["changes the title of", { title: NO }], ["changes the address of", { url: "http://127.0.0.1:9/other" }], ["sends back", { reviewState: "changes_requested" }]] as const).map(([what, body]) =>
      [`${what} their own piece of work on a card's task`, { first: theirPiece, does: async (who: Who, run: Run, { issueId, id }: Piece) => { await asksOn(who, run, issueId, "card"); return sets(id, me(who), body); } }])),
    "adds a piece of work of their own on a card's task": { does: async (who, run) => work((await cardOf(who, run.runId)).issueId, me(who)) },
    "takes away only the file of their own piece of work on a card's task": { first: async (who) => { const issueId = await taskOf(who, { assigneeAgentId: null }); return { issueId, file: await uploads(issueId, me(who)) }; },
      does: async (who, run, { issueId, file }: { issueId: string; file: string }) => { await asksOn(who, run, issueId, "card"); return sends("delete", `/api/attachments/${file}`, me(who)); } },
    "writes a note on an earlier turn's document, and another person deletes it": { first: oldPlan, does: async (who, _run, { issueId, doc }: OldPlan) => { await notes(who, issueId, doc); return deletesPlan(issueId, other()); } },
    "replies to the agent's note on an earlier turn's document, and another person deletes it": { first: oldPlan, does: async (who, _run, { issueId, threadId }: OldPlan) => {
      await sends("post", `/api/issues/${issueId}/documents/plan/annotations/${threadId}/comments`, me(who), { body: NO }); return deletesPlan(issueId, other()); } },
    "changes an earlier turn's document, and another person deletes it": { first: oldPlan, does: async (who, _run, { issueId, doc }: OldPlan) => { await plan(me(who), issueId, NO, doc); return deletesPlan(issueId, other()); } },
    "changes an earlier turn's document, and a plugin deletes it": { first: oldPlan, does: async (who, _run, { issueId, doc }: OldPlan) => { await plan(me(who), issueId, NO, doc); return pluginDeletesPlan(issueId); } },
    "deletes an earlier turn's document without a word": { first: oldPlan, does: (who, _run, { issueId }: OldPlan) => deletesPlan(issueId, me(who)) },
    // Fixture: the moment between the deletion and its entry, and the entry of a server that does not name who had been there.
    "changes an earlier turn's document that another person deletes at this moment": { first: oldPlan, does: async (who, _run, { issueId, doc }: OldPlan) => {
      await plan(me(who), issueId, NO, doc);
      return whileDatabase(a, { table: "activity_log", write: "insert", when: `new.company_id = '${w.oa}' and new.entity_id = '${issueId}' and new.action = 'issue.document_deleted'`, body: "return null;" }, async () => {
        await request(a.origin).delete(`/api/issues/${issueId}/documents/plan`).set(other());
        expect(await a.db.execute(sql`select 1 from documents where company_id = ${w.oa} and id = ${doc.id}`)).toHaveLength(0); }); } },
    "sees a document deleted on an older server, which does not say who had been there": { does: async (who) => a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: w.pA, action: "issue.document_deleted",
      entityType: "issue", entityId: await taskOf(who, { assigneeAgentId: null }), details: { key: "plan" } }) },
    "writes on a task below one that a decision of the turn would cancel with everything under it": { does: async (who, run) => sends("post", `/api/issues/${await treeDecision(who, run)}/comments`, me(who), { body: NO }) },
    "writes on a task below such a one, and another person deletes that task": { does: async (who, run) => { const below = await treeDecision(who, run);
      await sends("post", `/api/issues/${below}/comments`, me(who), { body: NO }); return sends("delete", `/api/issues/${below}`, other()); } },
    "dismisses a responsibility that the turn proposed": { does: async (who, run) => sends("patch", `/api/responsibilities/${await proposes(run.headers)}`, me(who), { status: "dismissed" }) },
    "dismisses a responsibility that an earlier turn proposed": { first: (who) => earlier(who, (old) => proposes(old.headers)), does: (who, _run, id: string) => sends("patch", `/api/responsibilities/${id}`, me(who), { status: "dismissed" }) },
    "deletes a responsibility that the turn proposed": { does: async (who, run) => sends("delete", `/api/responsibilities/${await proposes(run.headers)}`, me(who)) },
    ...Object.fromEntries((["archived", "paused"] as const).map((status) => [`sets a routine that the turn made to ${status}`, { does: async (who: Who, run: Run) => sends("patch", `/api/routines/${await routine(who, run.headers)}`, me(who), { status }) }])),
    "archives a routine that an earlier turn made": { first: (who) => earlier(who, (old) => routine(who, old.headers)), does: (who, _run, id: string) => sends("patch", `/api/routines/${id}`, me(who), { status: "archived" }) },
    "replies to the turn's note on the text of their own routine": { does: async (who, run) => { const { id, threadId } = await askedRoutine(who, run); return sends("post", `/api/routines/${id}/description/annotations/${threadId}/comments`, me(who), { body: NO }); } },
    "writes a note of their own next to the turn's note on their routine": { does: async (who, run) => { const { id } = await askedRoutine(who, run); return notesOnRoutine(id, me(who), NO); } },
    "changes the text of their routine after the turn noted on it": { does: async (who, run) => { const { id } = await askedRoutine(who, run); return sends("patch", `/api/routines/${id}`, me(who), { description: NO }); } },
    "archives their routine after the turn noted on it": { does: async (who, run) => { const { id } = await askedRoutine(who, run); return sends("patch", `/api/routines/${id}`, me(who), { status: "archived" }); } },
    ...Object.fromEntries(([["text", { summary: NO }], ["title", { title: NO }], ["address", { url: "http://127.0.0.1:9/other" }]] as const).map(([what, body]) =>
      [`changes only the ${what} of a piece of work of the turn in the chat`, { does: async (who: Who, run: Run) => sets(await work(run.issueId, run.headers), me(who), body) }])),
    ...Object.fromEntries((["closed", "failed", "archived", "draft"] as const).map((status) => [`marks a piece of work of an earlier turn as ${status}`, { first: oldWork, does: (who: Who, _run: Run, id: string) => sets(id, me(who), { status }) }])),
    "changes only the text of a piece of work of an earlier turn": { first: oldWork, does: (who, _run, id: string) => sets(id, me(who), { summary: NO }) },
    "approves a piece of work and changes its text in the same request": { first: oldWork, does: (who, _run, id: string) => sets(id, me(who), { reviewState: "approved", summary: NO }) },
    "sends back a piece of work that an earlier turn handed in on a task": { first: oldWorkOnTask, does: (who, _run, id: string) => sets(id, me(who), { reviewState: "changes_requested" }) },
    "takes away a piece of work that an earlier turn handed in on a task": { first: oldWorkOnTask, does: (who, _run, id: string) => sends("delete", `/api/work-products/${id}`, me(who)) },
    "takes away a piece of work that an earlier turn handed in in the chat": { first: oldWork, does: (who, _run, id: string) => sends("delete", `/api/work-products/${id}`, me(who)) },
    "takes away a file that an earlier turn handed in with the Runner's tool": { first: oldFile, does: (who, _run, { id }: { id: string }) => sends("delete", `/api/work-products/${id}`, me(who)) },
    "takes away only the file of such a piece": { first: oldFile, does: (who, _run, { file }: { file: string }) => sends("delete", `/api/attachments/${file}`, me(who)) },
    // Fixture: the entry that an outside bot's session writes when it hands in a piece of work, with the agent as the actor only.
    "takes away a piece of work that an outside bot's session handed in": { first: async (who) => { const issueId = await taskOf(who, { assigneeAgentId: null }), id = await work(issueId, other());
      await a.db.insert(activityLog).values({ companyId: w.oa, actorType: "agent", actorId: who.agentA, action: "issue.work_product_created", entityType: "issue", entityId: issueId, details: { workProductId: id } }); return { id }; },
      does: (who, _run, { id }: { id: string }) => sends("delete", `/api/work-products/${id}`, me(who)) },
    "changes only the title of such a piece": { first: oldFile, does: (who, _run, { id }: { id: string }) => sets(id, me(who), { title: NO }) },
    "closes the pull request that an earlier turn named when it completed a task": { first: (who) => earlier(who, async (old) => {
      const issueId = await taskOf(who, { status: "todo" });
      await sends("post", `/api/issues/${issueId}/claim/complete`, old.headers, { prUrl: "https://github.com/acorn/made-up/pull/9" });
      return ((await sends("get", `/api/issues/${issueId}/work-products`, me(who))) as { id: string }[])[0]!.id; }), does: (who, _run, id: string) => sets(id, me(who), { status: "closed" }) },
    ...endsOnItsOwnPage,
    "has their own responsibility and its standards as before, whichever way it was changed": { first: (who) => active(me(who)), does: async (who, run, id: string) => { await uses(who, run, "update_responsibility", { responsibilityId: id, standardsMarkdown: ASK });
      return sends("put", `/api/responsibilities/${id}/standards`, me(who), { markdown: "" }); } },
    "replies to an earlier turn's note on their own routine": { first: oldNote, does: (who, _run, note: Note) => repliesTo(note, me(who)) },
    "replies on their own routine in a note of theirs where an earlier turn had answered": { first: async (who) => { const id = await routine(who, me(who)), note = { id, threadId: await notesOnRoutine(id, me(who), "Is every week too much?") }; await earlier(who, (old) => repliesTo(note, old.headers, ASK)); return note; },
      does: (who, _run, note: Note) => repliesTo(note, me(who), NO) },
    "replies to an earlier turn's note on their own routine that the turn had settled itself": { first: (who) => earlier(who, async (old) => { const note = await askedRoutine(who, old); await onNote(note, old.headers, "resolved"); return note; }), does: (who, _run, note: Note) => repliesTo(note, me(who), NO) },
    "replies to an earlier turn's note on their own routine that another person had settled": { first: async (who) => { const note = await oldNote(who); await onNote(note, other(), "resolved"); return note; }, does: (who, _run, note: Note) => repliesTo(note, me(who), NO) },
    "replies to an earlier turn's note on their own routine and settles it": { first: oldNote, does: async (who, _run, note: Note) => { await repliesTo(note, me(who), NO); return onNote(note, me(who), "resolved"); } },
    "replies to an earlier turn's note on their own routine that came after they had settled the others": { first: async (who) => { const note = await oldNote(who); await onNote(note, me(who), "resolved"); await earlier(who, (old) => repliesTo(note, old.headers, ASK)); return note; },
      does: (who, _run, note: Note) => repliesTo(note, me(who), NO) },
    "opens an earlier turn's note on their own routine again": { first: async (who) => { const note = await oldNote(who); await onNote(note, me(who), "resolved"); return note; }, does: (who, _run, note: Note) => onNote(note, me(who), "open") },
    "takes away their own piece in the chat, whose text the turn had changed to its question": { does: async (who, run) => { const id = await work(run.issueId, me(who)); await sets(id, run.headers, { summary: ASK }); return sends("delete", `/api/work-products/${id}`, me(who)); } },
    "takes away only the file of such a piece of their own": { does: async (who, run) => { const file = await uploads(run.issueId, me(who));
      const { id } = await sends("post", `/api/issues/${run.issueId}/work-products`, me(who), { type: "artifact", provider: "paperclip", title: "Plan", status: "active", metadata: { attachmentId: file } });
      await sets(id, run.headers, { summary: ASK }); return sends("delete", `/api/attachments/${file}`, me(who)); } },
    "sends back their own piece in the chat": { does: async (who, run) => sets(await work(run.issueId, me(who)), me(who), { reviewState: "changes_requested" }) },
    "sends back somebody else's piece on a task that an earlier turn gave to review": { first: quietReview, does: (who, _run, { id }: { id: string }) => sets(id, me(who), { status: "changes_requested" }) },
    "had approved such a piece before the message, and hands the task back now": { first: async (who) => { const made = await quietReview(who); await sets(made.id, me(who), { status: "approved" }); return made; },
      does: (who, _run, { issueId }: { issueId: string }) => changes(who, issueId, { status: "todo" }) },
    ...Object.fromEntries((["gives the turn's note a thumbs up", "settles the turn's note"] as const).map((what) => [`${what} on a task's document`, { first: oldPlan, does: async (who: Who, run: Run, { issueId, doc }: OldPlan) => {
      const thread = await sends("post", `/api/issues/${issueId}/documents/plan/annotations`, run.headers, { baseRevisionId: doc.latestRevisionId, baseRevisionNumber: doc.latestRevisionNumber, body: ASK, selector: NOTE_AT }), path = `/api/issues/${issueId}/documents/plan/annotations/${thread.id}`;
      return what.startsWith("settles") ? sends("patch", path, me(who), { status: "resolved" }) : sends("put", `${path}/comments/${thread.comments[0].id}/reactions/thumbs_up`, me(who)); } }])),
    "whose id ends like the name of a secret writes a note on an earlier turn's document, and another person deletes it": { first: oldPlan, does: async (who, _run, { issueId, doc }: OldPlan) => { await notes(who, issueId, doc); return deletesPlan(issueId, other()); } },
    // Fixture: an entry whose time can't be read.
    "sees a document deleted on which their last time can't be read": { does: async (who) => a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: w.pA, action: "issue.document_deleted", entityType: "issue",
      entityId: await taskOf(who, { assigneeAgentId: null }), details: { key: "plan", writtenByAgents: { [who.agentA]: new Date().toISOString() }, lastTouchedByUsers: [{ userId: who.userA, at: "***REDACTED***" }] } }) },
  };
  const staysOnAPage: Record<string, Place> = {
    ...Object.fromEntries((["card", "approval", "decision"] as const).map((by) => [`approves their own piece of work without a word on the task of the turn's ${by}, and sorts it`, { first: theirPiece, does: async (who: Who, run: Run, { issueId, id }: Piece) => {
      await asksOn(who, run, issueId, by); await sets(id, me(who), { reviewState: "approved" }); return sets(id, me(who), { status: "merged", isPrimary: true, healthStatus: "healthy" }); } }])),
    "changes, sends back and takes away their own piece of work on a task where the agent has asked nothing": { first: theirPiece, does: async (who, run, { issueId, id }: Piece) => { await cardOf(who, run.runId); await sets(id, me(who), { summary: NO, title: NO });
      await sets(id, me(who), { reviewState: "changes_requested" }); await sends("delete", `/api/work-products/${id}`, me(who)); return work(issueId, me(who)); } },
    "sees another member change and take away their own piece of work on a card's task": { first: theirPiece, does: async (who, run, { issueId, id }: Piece) => { await asksOn(who, run, issueId, "card"); await sets(id, other(), { summary: NO }); return sends("delete", `/api/work-products/${id}`, other()); } },
    "sorts their own routine after the turn reported a standing check on it": { first: async (who) => { await withResponsibilities(); const id = await routine(who, me(who)); await a.db.insert(routineTriggers).values({ companyId: w.oa, routineId: id, kind: "heartbeat", label: "Standing check" } as never); return id; },
      does: async (who, run, id: string) => { await sends("post", `/api/routines/${id}/standing-check-results`, run.headers, { outcome: "nothing_needed" }); return onRoutine(id, me(who), { priority: "high", status: "active" }); } },
    "had stopped a run before the message on a task where the turn then asks": { first: async (who) => { const issueId = await taskOf(who); await stops(await runOn(issueId), me(who)); return issueId; }, does: (_who, run, issueId: string) => sends("post", `/api/issues/${issueId}/comments`, run.headers, { body: ASK }) },
    "takes a task out of their own responsibility that an earlier turn had made there": { first: async (who) => { const id = await active(me(who)); return { id, task: await earlier(who, (old) => makesTaskUnder(who, old, id)) }; }, does: (who, _run, { id, task }: WithTask) => unfiles(who, id, task) },
    "sorts their own responsibility and files something else there after the turn made a task and asked for a review there": { first: (who) => withReviews(who), does: async (who, run, made: WithReviews) => { await makesTaskUnder(who, run, made.id); await asksForReview(who, run, made);
      await onResponsibility(made.id, me(who), { sortOrder: 4 }); return files(made.id, "task", await taskOf(who, { assigneeAgentId: null }), me(who)); } },
    "sorts a responsibility that the turn made and gave a new task": { does: async (who, run) => { const id = await active(run.headers); await makesTaskUnder(who, run, id); return onResponsibility(id, me(who), { sortOrder: 4, status: "active" }); } },
    "turns the routine of a plugin on that the plugin had paused by itself": { first: keptByPlugin, does: async (who, _run, { id, calls }: KeptByPlugin) => { await calls((host, on) => host.managedUpdate({ ...on, status: "paused" })); return onRoutine(id, me(who), { status: "active" }); } },
    "turns the routine of a plugin on that the turn's tool had the plugin make": { does: async (who, run) => { const calls = await pluginOf(who);
      const { routineId } = await calls((host, on) => host.managedReconcile({ ...on, assigneeAgentId: who.agentA }), run); await calls((host, on) => host.managedUpdate({ ...on, status: "paused" })); return onRoutine(routineId!, me(who), { status: "active", priority: "high" }); } },
    "turns another schedule of their own routine on after the turn deleted one": { first: async (who) => { const one = await scheduled(who, me(who)), second = await schedule(one.id, me(who)); await onSchedule(second, me(who), { enabled: false }); return { ...one, second }; },
      does: async (who, run, { trigger, second }: { trigger: string; second: string }) => { await sends("delete", `/api/routine-triggers/${trigger}`, run.headers); return onSchedule(second, me(who), { enabled: true }); } },
    "turns another schedule of their own routine on after the turn left it without one": { first: async (who) => { const one = await scheduled(who, me(who)), second = await schedule(one.id, me(who)); await onSchedule(second, me(who), { enabled: false }); return { ...one, second }; },
      does: async (who, run, { id, second }: { id: string; second: string }) => { expect((await changesRoutine(who, run, id, { schedule: null })).schedule).toEqual({ turnedOff: 1 }); return onSchedule(second, me(who), { enabled: true }); } },
    "turns the schedule of a plugin's routine on that the turn's tool had put back switched off": { first: async (who) => { const made = await keptByPlugin(who, false); const [trigger] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, made.id)));
      await sends("delete", `/api/routine-triggers/${trigger!.id}`, me(who)); return made; }, does: async (who, run, { id, calls }: KeptByPlugin) => { await calls((host, on) => host.managedReconcile(on), run);
      const [trigger] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, id))); return onSchedule(trigger!.id, me(who), { enabled: true }); } },
    "turns a new schedule on after the turn left their own routine without one and added that one switched off": { first: (who) => scheduled(who, me(who)), does: async (who, run, { id }: { id: string }) => {
      await onRoutine(id, run.headers, { schedule: null }); const { trigger } = await sends("post", `/api/routines/${id}/triggers`, run.headers, { kind: "schedule", cronExpression: "0 9 * * 5", timezone: "UTC", enabled: false });
      return onSchedule(trigger.id, me(who), { enabled: true }); } },
    "turns a schedule on that the turn had only added to their own routine": { first: (who) => routine(who, me(who)), does: async (who, run, id: string) => { const { trigger } = await sends("post", `/api/routines/${id}/triggers`, run.headers, { kind: "schedule", cronExpression: "0 9 * * 5", timezone: "UTC", enabled: false });
      return onSchedule(trigger.id, me(who), { enabled: true }); } },
    "turns another trigger on records on after the turn deleted one": { first: watchesTwo, does: async (who, run, { id, base, one, two }: Watches) => { await changesRoutine(who, run, id, { deleteEventTriggerIds: [one] }); return watchesWith(id, me(who), base, { triggerId: two, enabled: true }); } },
    "turns another trigger on records on after the turn changed one, and saves that one as it is": { first: watchesTwo, does: async (who, run, { id, base, one, two }: Watches) => { const maxBatchSize = 7; await watchesWith(id, run.headers, base, { triggerId: one, maxBatchSize });
      await watchesWith(id, me(who), base, { triggerId: two, enabled: true }); return watchesWith(id, me(who), base, { triggerId: one, maxBatchSize }); } },
    "turns a trigger on records on that the turn had only added to their own routine": { first: async (who) => ({ id: await routine(who, me(who)), base: await database(who) }), does: async (who, run, { id, base }: { id: string; base: string }) => {
      const triggerId = await watchesWith(id, run.headers, base, { enabled: false }); return watchesWith(id, me(who), base, { triggerId, enabled: true }); } },
    "turns the schedule of their own routine on that the turn had renamed": { first: async (who) => { const made = await scheduled(who, me(who)); await onSchedule(made.trigger, me(who), { enabled: false }); return made; }, does: async (who, run, { id, trigger }: { id: string; trigger: string }) => {
      await changesRoutine(who, run, id, { title: ASK }); return onSchedule(trigger, me(who), { enabled: true }); } },
    "changes one of their own routines and responsibilities after the turn changed another, and one before the turn changed it": { first: async (who) => ({ one: await scheduled(who, me(who)), two: await scheduled(who, me(who)), three: await withTask(who), four: await withTask(who) }),
      does: async (who, run, { one, two, three, four }) => { await onSchedule(two.trigger, me(who), { enabled: false }); await onSchedule(two.trigger, me(who), { enabled: true }); await onRoutine(two.id, me(who), { priority: "high" });
        await changesRoutine(who, run, one.id, { schedule: null }); await changesRoutine(who, run, two.id, { schedule: null, priority: "low" }); await takesOut(who, run, three.id, "task", three.task);
        await onResponsibility(four.id, me(who), { sortOrder: 2 }); return files(four.id, "task", three.task, me(who)); } },
    "turns a routine on that the turn made and gave its schedule and its triggers in further steps": { does: async (who, run) => {
      const paused = (await sends("post", `/api/companies/${w.oa}/routines`, run.headers, { title: `Look ${randomUUID().slice(0, 8)}`, assigneeAgentId: who.agentA, status: "paused" })).id as string;
      await changesRoutine(who, run, paused, { schedule: WEEKLY }); const second = (await sends("post", `/api/routines/${paused}/triggers`, run.headers, { kind: "schedule", cronExpression: "0 9 * * 5", timezone: "UTC", enabled: false })).trigger.id as string;
      const third = await webhook(paused, run.headers, false); await onSchedule(second, me(who), { enabled: true }); await onSchedule(third, me(who), { enabled: true }); return onRoutine(paused, me(who), { status: "active", priority: "high" }); } },
    "files, sorts and draws what the turn made and changed in further steps": { does: async (who, run) => { const { responsibility } = await uses(who, run, "create_responsibility", { title: `Watch ${randomUUID().slice(0, 8)}`, standard: "Someone looks every week.", bar: { name: "Looks", target: 1 }, standardsMarkdown: ASK });
      const id = responsibility.id as string, task = await taskOf(who, { assigneeAgentId: null }); await uses(who, run, "file_under_responsibility", { responsibilityId: id, items: [{ kind: "task", id: task }] }); await takesOut(who, run, id, "task", task);
      await files(id, "task", task, me(who)); await onResponsibility(id, me(who), { sortOrder: 2, status: "active" }); return draws(who, id, "line"); } },
    "has their own things again as they were before an earlier turn": { first: async (who) => { const [one, two, three, four] = [await scheduled(who, me(who)), await pausedBefore(who, me(who)), await inFolder(who), await withTask(who)];
      await earlier(who, async (old) => { await changesRoutine(who, old, one.id, { schedule: null }); await putsBackVersion(two.id, two.version, old.headers); await movesTo(three.id, three.away, old.headers); await takesOut(who, old, four.id, "task", four.task); }); return { one, two, three, four }; },
      does: async (who, _run, { one, two, three, four }) => { await onSchedule(one.trigger, me(who), { enabled: true }); await onRoutine(two.id, me(who), { status: "active" }); await movesTo(three.id, three.home, me(who)); return files(four.id, "task", four.task, me(who)); } },
    "sees another member set their own routine right again after the turn": { first: async (who) => ({ one: await scheduled(who, me(who)), two: await pausedBefore(who, me(who)), three: await inFolder(who) }), does: async (who, run, { one, two, three }) => { const admin = await anotherMember();
      await changesRoutine(who, run, one.id, { schedule: null }); await putsBackVersion(two.id, two.version, run.headers); await movesTo(three.id, three.away, run.headers);
      await onSchedule(one.trigger, admin, { enabled: true }); await onRoutine(two.id, admin, { status: "active" }); return movesTo(three.id, three.home, admin); } },
    "only runs their own routine that the turn had changed": { first: async (who) => ({ one: await scheduled(who, me(who)), two: await pausedBefore(who, me(who)) }), does: async (who, run, { one, two }) => { await changesRoutine(who, run, one.id, { schedule: null, title: ASK });
      await onRoutine(two.id, run.headers, { status: "paused" }); await putsBackVersion(two.id, (await sends("get", `/api/routines/${two.id}/revisions`, me(who)))[1].id, run.headers); await sends("post", `/api/routines/${two.id}/run`, me(who)); return sends("post", `/api/routines/${one.id}/run`, me(who)); } },
    "only asks how their own responsibility stands that the turn had changed, and opens the conversation about its bar": { first: async (who) => { const id = await active(me(who), who.agentA), task = await taskOf(who, { assigneeAgentId: null }); await files(id, "task", task, me(who)); return { id, task }; }, does: async (who, run, { id, task }: WithTask) => {
      await takesOut(who, run, id, "task", task); await uses(who, run, "update_responsibility", { responsibilityId: id, title: `Watch ${randomUUID().slice(0, 8)}`, bar: { name: "Looks a week", target: 1 } });
      await sends("post", `/api/responsibilities/${id}/status-report/request`, me(who)); return sends("post", `/api/responsibilities/${id}/bar-conversation`, me(who)); } },
    "sorts their own responsibility and files something else under it after the turn changed something else there": { first: withTask, does: async (who, run, { id, task }: WithTask) => { await uses(who, run, "update_responsibility", { responsibilityId: id, bar: { name: "Looks", target: 1, current: 1 }, standardsMarkdown: ASK });
      await takesOut(who, run, id, "task", task); await onResponsibility(id, me(who), { sortOrder: 4 }); return files(id, "task", await taskOf(who, { assigneeAgentId: null }), me(who)); } },
    "sorts their own routine and turns its webhook on after the turn changed its schedule, and saves it without a change": { first: async (who) => { const made = await scheduled(who, me(who)); return { ...made, hook: await webhook(made.id, me(who), false) }; }, does: async (who, run, { id, trigger, hook }: { id: string; trigger: string; hook: string }) => {
      await named(() => changesRoutine(who, run, id, { schedule: null })); await onRoutine(id, me(who), { priority: "high", folderId: await routineFolder(who) }); await onSchedule(hook, me(who), { enabled: true }); await onSchedule(trigger, me(who), { enabled: false }); return onRoutine(id, me(who), { status: "active" }); } },
    "writes on their own routine in a note that they had settled themselves before the message": { first: async (who) => { const note = await oldNote(who); await onNote(note, me(who), "resolved"); return note; }, does: (who, _run, note: Note) => repliesTo(note, me(who)) },
    "writes a note of their own next to an earlier turn's note on their routine": { first: oldNote, does: (who, _run, { id }: Note) => notesOnRoutine(id, me(who), "Every week is fine.") },
    "reacts to an earlier turn's note on their routine and settles it": { first: oldNote, does: async (who, _run, note: Note) => { const path = `/api/routines/${note.id}/description/annotations/${note.threadId}`;
      await sends("put", `${path}/comments/${(await sends("get", path, me(who))).comments[0].id}/reactions/thumbs_up`, me(who)); return onNote(note, me(who), "resolved"); } },
    "sees another person reply to an earlier turn's note on their routine, and open it again": { first: oldNote, does: async (_who, _run, note: Note) => { await repliesTo(note, other(), NO); await onNote(note, other(), "resolved"); return onNote(note, other(), "open"); } },
    "replies to another person's note on their own routine": { first: async (who) => { const id = await routine(who, me(who)); return { id, threadId: await notesOnRoutine(id, other(), ASK) }; }, does: (who, _run, note: Note) => repliesTo(note, me(who), NO) },
    "opens the preview of a Markdown file that this turn handed in in the chat": { does: async (who, run) => opensPreview(who, run.issueId, await uploadsMarkdown(who, run.issueId, run.headers)) },
    "opens the preview of a Markdown file that an earlier turn handed in with the Runner's tool": { first: oldMarkdown, does: (who, run, id: string) => opensPreview(who, run.issueId, id) },
    "opens the preview of a Markdown file that this turn put on a task": { does: async (who, run) => { const issueId = await taskOf(who, { assigneeAgentId: null }); return opensPreview(who, issueId, await uploadsMarkdown(who, issueId, run.headers)); } },
    "opens the preview of the turn's file on the task of its card, and closes that task without a word": { does: async (who, run) => { const issueId = await taskOf(who, { assigneeAgentId: null }); await cardOf(who, run.runId, { issueId });
      await opensPreview(who, issueId, await uploadsMarkdown(who, issueId, run.headers)); return changes(who, issueId, { status: "done" }); } },
    "approves a piece with its status, on a task that the turn gave to review": { does: async (who, run) => sets((await reviewed(who, run)).id, me(who), { status: "approved", reviewState: "approved" }) },
    "marks a piece as merged, on a task that the turn gave to review": { does: async (who, run) => sets((await reviewed(who, run)).id, me(who), { status: "merged" }) },
    "approves a piece with its status, on a task that an earlier turn gave to review": { first: (who) => earlier(who, (old) => reviewed(who, old)), does: (who, _run, { id }: { id: string }) => sets(id, me(who), { status: "approved", reviewState: "approved" }) },
    "confirms a proposed responsibility in the form without a change": { does: async (who, run) => { const id = await proposes(run.headers); const { title, standard, metricName, metricTarget } = await sends("get", `/api/responsibilities/${id}`, me(who));
      expect(title).toContain("Watch the models?"); return onResponsibility(id, me(who), { title, standard, metricName, metricTarget, status: "active" }); } },
    "confirms a proposed responsibility whose title the turn has changed since, and turns a routine on whose title it has": { does: async (who, run) => { const [p, r] = [await proposes(run.headers), await routine(who, run.headers)]; await onRoutine(r, me(who), { priority: "low" });
      await onResponsibility(p, run.headers, { title: `${ASK} ${randomUUID().slice(0, 8)}` }); await onRoutine(r, run.headers, { title: ASK, status: "active" }); await onResponsibility(p, me(who), { status: "active" }); return onRoutine(r, me(who), { status: "active", priority: "high" }); } },
    "sorts what the turn made, files something under it, asks how it stands, changes how it is shown and opens the conversation about its bar": { does: async (who, run) => { const id = await active(run.headers, who.agentA); await onResponsibility(id, me(who), { sortOrder: 3 }); await onArea(await area(run.headers), me(who), { sortOrder: 3 });
      await sends("post", `/api/responsibilities/${id}/links`, me(who), { issueId: await taskOf(who, { assigneeAgentId: null }) }); await sends("post", `/api/responsibilities/${id}/status-report/request`, me(who)); await sends("patch", `/api/responsibilities/${id}/metrics/primary`, me(who), { display: "line" });
      return sends("post", `/api/responsibilities/${id}/bar-conversation`, me(who)); } },
    "sorts a routine that the turn made by priority and into a folder, saves it without a change and runs it": { does: async (who, run) => { const id = await routine(who, run.headers); const { title, description } = await onRoutine(id, me(who), { priority: "high" });
      const folder = await sends("post", `/api/companies/${w.oa}/folders`, me(who), { kind: "routine", name: `Models ${randomUUID().slice(0, 8)}` }); await sends("post", `/api/companies/${w.oa}/folders/items/move`, me(who), { kind: "routine", itemId: id, folderId: folder.id });
      await onRoutine(id, me(who), { title, description, status: "active" }); return sends("post", `/api/routines/${id}/run`, me(who)); } },
    "turns a schedule on again and puts back one that they had removed": { first: (who) => earlier(who, async (old) => { const one = await scheduled(who, old.headers), two = await scheduled(who, old.headers); await onSchedule(one.trigger, me(who), { enabled: false }); await onSchedule(two.trigger, me(who), { archived: true }); return [one.trigger, two.trigger]; }),
      does: async (who, _run, [off, gone]: [string, string]) => { await onSchedule(off, me(who), { enabled: true }); return onSchedule(gone, me(who), { archived: false }); } },
    "turns off the schedule of their own routine, renames it, and lets go of their own responsibility and area": { does: async (who) => { const { id, trigger } = await scheduled(who, me(who)); await onSchedule(trigger, me(who), { enabled: false }); await onRoutine(id, me(who), { title: "Mine" });
      await onResponsibility(await active(me(who)), me(who), { status: "let_go" }); return onArea(await area(me(who)), me(who), { status: "archived" }); } },
    "undoes on their Dashboard a change of their own": { does: async (who) => { await active(me(who)); await versions(who); await active(me(who)); return undoes(who); } },
    "undoes on their Dashboard their own change after they had undone the agent's before the message": { first: async (who) => { await active(me(who)); const [before] = await versions(who); await earlier(who, (old) => active(old.headers)); await undoes(who); return before!.id; },
      does: async (who, _run, version: string) => { await active(me(who)); return putsBack(who, version); } },
    "puts back on their Dashboard what the agent had added and they had undone before the message": { first: async (who) => { await active(me(who)); await versions(who); await earlier(who, (old) => active(old.headers)); const [added] = await versions(who); await undoes(who); return added!.id; },
      does: (who, _run, version: string) => putsBack(who, version) },
    "sees the agent turn off its own schedule, archive its own routine and let go of its own responsibility": { does: async (who, run) => { const { id, trigger } = await scheduled(who, run.headers); await onSchedule(trigger, run.headers, { enabled: false }); await onRoutine(id, run.headers, { status: "archived" });
      return onResponsibility(await active(run.headers), run.headers, { status: "let_go" }); } },
    "only opens the routine, the responsibility and the versions of their Dashboard": { does: async (who, run) => { const [r, p] = [await routine(who, run.headers), await active(run.headers)];
      for (const path of [`routines/${r}`, `routines/${r}/revisions`, `responsibilities/${p}`, `companies/${w.oa}/responsibilities`, `companies/${w.oa}/responsibility-dashboard/versions`]) await sends("get", `/api/${path}`, me(who)); } },
    "reacts to the turn's note on the text of their routine and settles it": { does: async (who, run) => { const { id, threadId } = await askedRoutine(who, run); const thread = `/api/routines/${id}/description/annotations/${threadId}`;
      await sends("put", `${thread}/comments/${(await sends("get", thread, me(who))).comments[0].id}/reactions/thumbs_up`, me(who)); return sends("patch", thread, me(who), { status: "resolved" }); } },
    "renames their own routine and responsibility that only an earlier turn had changed": { first: async (who) => { const made = [await routine(who, me(who)), await active(me(who))]; await earlier(who, async (old) => { await onRoutine(made[0]!, old.headers, { title: ASK }); await onResponsibility(made[1]!, old.headers, { title: ASK }); }); return made; },
      does: async (who, _run, [r, p]: [string, string]) => { await onRoutine(r, me(who), { title: "Mine" }); return onResponsibility(p, me(who), { title: "Mine" }); } },
    "takes away their own piece in the chat that the agent had only approved": { does: async (who, run) => { const id = await work(run.issueId, me(who)); await sets(id, run.headers, { reviewState: "approved" }); return sends("delete", `/api/work-products/${id}`, me(who)); } },
    "whose id ends like the name of a secret had noted on it before the message, and another person deletes it now": { first: async (who) => { const made = await oldPlan(who); await notes(who, made.issueId, made.doc); return made; }, does: (_who, _run, { issueId }: OldPlan) => deletesPlan(issueId, other()) },
    "sees another member turn off, remove, take away and rename what the turn made, and put back a paused version": { does: async (who, run) => { const admin = await anotherMember(); const made = await Promise.all([1, 2, 3].map(() => scheduled(who, run.headers)));
      await onSchedule(made[0]!.trigger, admin, { enabled: false }); await onSchedule(made[1]!.trigger, admin, { archived: true }); await sends("delete", `/api/routine-triggers/${made[2]!.trigger}`, admin); await onRoutine(made[0]!.id, admin, { title: NO });
      const { latestRevisionId } = await onRoutine(made[1]!.id, admin, { status: "paused" }); await onRoutine(made[1]!.id, admin, { status: "active" }); return sends("post", `/api/routines/${made[1]!.id}/revisions/${latestRevisionId}/restore`, admin); } },
    "sees another member take away their piece in the chat, whose text the turn had changed": { does: async (who, run) => { const admin = await anotherMember(); await a.db.update(issues).set({ visibility: "open", privacyRootIssueId: null }).where(and(eq(issues.companyId, w.oa), eq(issues.id, run.issueId)));
      const id = await work(run.issueId, me(who)); await sets(id, run.headers, { summary: ASK }); return sends("delete", `/api/work-products/${id}`, admin); } },
    // Fixture: the entries of an older server, which don't say what changed on a routine.
    "sees what an older server wrote about a routine that the turn made": { does: async (who, run) => { const { id, trigger } = await scheduled(who, run.headers); for (const [action, details] of [["routine.updated", { title: NO }], ["routine.trigger_updated", { triggerId: trigger, kind: "schedule" }]] as const)
      await a.db.insert(activityLog).values({ companyId: w.oa, actorType: "user", actorId: who.userA, action, entityType: "routine", entityId: id, details }); } },
    "says nothing on an earlier turn's document that another person deletes": { first: oldPlan, does: (_who, _run, { issueId }: OldPlan) => deletesPlan(issueId, other()) },
    "had noted on it before the message, and another person deletes it now": { first: async (who) => { const made = await oldPlan(who); await notes(who, made.issueId, made.doc); return made; }, does: (_who, _run, { issueId }: OldPlan) => deletesPlan(issueId, other()) },
    "deletes a document that the agent never wrote, where it did not ask": { does: async (who) => { const issueId = await taskOf(who, { assigneeAgentId: null }); await plan(other(), issueId, "A plan."); return deletesPlan(issueId, me(who)); } },
    "sees a plugin ask for the deletion of a document that is not there": { does: async (who) => pluginDeletesPlan(await taskOf(who, { assigneeAgentId: null })) },
    "keeps a responsibility that the turn proposed": { does: async (who, run) => sends("patch", `/api/responsibilities/${await proposes(run.headers)}`, me(who), { status: "active" }) },
    "dismisses a responsibility that another agent proposed": { does: async (who) => { const theirs = await personMessageRun(a, w.oa, await agent(a, w.oa, "Proposer"), who.userA);
      return sends("patch", `/api/responsibilities/${await proposes(theirs.headers)}`, me(who), { status: "dismissed" }); } },
    "turns a routine of an earlier turn on again": { first: async (who) => { const id = await earlier(who, (old) => routine(who, old.headers)); await sends("patch", `/api/routines/${id}`, me(who), { status: "paused" }); return id; },
      does: (who, _run, id: string) => sends("patch", `/api/routines/${id}`, me(who), { status: "active" }) },
    "archives a routine of their own and notes on another": { does: async (who) => { await sends("patch", `/api/routines/${await routine(who, me(who))}`, me(who), { status: "archived" }); return notesOnRoutine(await routine(who, me(who)), me(who), "Every week is fine."); } },
    "approves a piece of work that the turn handed in on a task": { does: async (who, run) => sets(await work(await taskOf(who, { assigneeAgentId: null }), run.headers), me(who), { reviewState: "approved" }) },
    "approves a piece of work of an earlier turn, marks it as merged and makes it the main one": { first: oldWork, does: async (who, _run, id: string) => { await sets(id, me(who), { reviewState: "approved", status: "approved" });
      await sets(id, me(who), { status: "merged" }); return sets(id, me(who), { isPrimary: true, healthStatus: "healthy" }); } },
    "sees another person change, close and take away a piece of work of an earlier turn": { first: oldWorkOnTask, does: async (_who, _run, id: string) => { await sets(id, other(), { summary: NO }); await sets(id, other(), { status: "closed" });
      return sends("delete", `/api/work-products/${id}`, other()); } },
    "changes and takes away another person's piece of work on a task where the agent did not ask": { does: async (who) => { const id = await work(await taskOf(who, { assigneeAgentId: null }), other()); await sets(id, me(who), { summary: NO });
      return sends("delete", `/api/work-products/${id}`, me(who)); } },
  };
  it.each([...Object.entries(endsOnAPage).map(([what, place]) => [what, place, true] as const), ...Object.entries(staysOnAPage).map(([what, place]) => [what, place, false] as const)])(
    "goes by what the person does on a page of its own: %s", async (what, place, ends) => {
      const who = await linkedPerson(what.startsWith("whose id ends") ? "Token" : "Page");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const made = await place.first?.(who);
      const run = await who.message();
      const [change, saved] = [await who.change("page"), await who.saved()];
      const first = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "before-page" });
      expect(shapeOf(first), JSON.stringify(first.body)).toEqual(["settled", 200, null]);
      await place.does(who, run, made);
      const after = await change.send(run);
      expect([outcomeOf(after), await who.saved()]).toEqual(ends ? [declined, saved] : [["settled", 200, null], change.model]);
      if (ends) expect(after.body.error).toContain(/deletes (an earlier|at|it$|that task)|deleted on/.test(what) ? "was deleted since this turn began" : "Read it there");
    }, 180_000);

  // The rule goes by the name in the entry. Fixture: only the owner can change a responsibility, an area or a Dashboard, so the database writes another
  // member's name into the entries of what the owner does here. That another member may do it isn't shown.
  it.each(Object.entries(endsOnItsOwnPage))("goes on when the entry names another member: %s", async (_what, place) => {
    const who = await linkedPerson("Page");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const made = await place.first?.(who);
    const run = await who.message();
    const change = await who.change("page");
    const theirs = async () => (await a.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, w.oa), eq(activityLog.actorType, "user"), eq(activityLog.actorId, w.pA)))).length;
    const had = await theirs();
    await whileDatabase(a, { table: "activity_log", write: "insert", when: `new.company_id = '${w.oa}' and new.actor_type = 'user' and new.actor_id = '${who.userA}'`, body: `new.actor_id := '${w.pA}';` }, () => place.does(who, run, made));
    expect(await theirs()).toBeGreaterThan(had);
    expect([outcomeOf(await change.send(run)), await who.saved()]).toEqual([["settled", 200, null], change.model]);
  }, 180_000);

  it.each(["team routine", "direct routine", "different trigger"] as const)(
    "checks which schedule the turn disabled on its new routine: %s", async (which) => {
      const who = await linkedPerson("Schedule");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const run = await who.message();
      let id: string;
      if (which === "team routine") {
        const [defaults] = await a.db.select({ defaultResponsibleUserId: companies.defaultResponsibleUserId,
          requireBoardApprovalForNewAgents: companies.requireBoardApprovalForNewAgents }).from(companies).where(eq(companies.id, w.oa));
        await a.db.insert(principalPermissionGrants).values({ companyId: w.oa, principalType: "agent", principalId: who.agentA, permissionKey: "agents:create" });
        await a.db.update(companies).set({ defaultResponsibleUserId: who.userA, requireBoardApprovalForNewAgents: false }).where(eq(companies.id, w.oa));
        try {
          id = (await sends("post", `/api/companies/${w.oa}/teams/catalog/product-engineering/install`, run.headers)).portabilityImport.routines[0].id;
        } finally {
          await a.db.update(companies).set(defaults!).where(eq(companies.id, w.oa));
        }
      } else {
        id = await routine(who, run.headers);
      }
      await onRoutine(id, run.headers, { schedule: { cronExpression: "0 9 * * 1", timezone: "UTC" } });
      const [monday] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.routineId, id),
        eq(routineTriggers.kind, "schedule"), eq(routineTriggers.enabled, true)));
      const target = which === "different trigger" ? (await sends("post", `/api/routines/${id}/triggers`, run.headers,
        { kind: "schedule", cronExpression: "0 9 * * 5", timezone: "UTC", enabled: false })).trigger.id : monday!.id;
      await onRoutine(id, run.headers, { schedule: null });
      const [off] = await a.db.select().from(routineTriggers).where(and(eq(routineTriggers.companyId, w.oa), eq(routineTriggers.id, monday!.id)));
      expect(off?.enabled).toBe(false);
      expect(shapeOf(await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: "after-disable" }))).toEqual(["settled", 200, null]);
      expect(await onSchedule(target, me(who), { enabled: true })).toMatchObject({ id: target, enabled: true });
      const change = await who.change("after-enable");
      const saved = await who.saved();
      expect([outcomeOf(await change.send(run)), await who.saved()]).toEqual(
        which === "different trigger" ? [["settled", 200, null], change.model] : [declined, saved]);
    }, 180_000);

  /** Holds a lock of the database until it is let go, and says how many statements wait for it or behind it. */
  const holds = async (lock: string) => {
    let release!: () => void, locked!: (pid: number) => void;
    const [released, ready] = [new Promise<void>((resolve) => { release = resolve; }), new Promise<number>((resolve) => { locked = resolve; })];
    const done = a.db.transaction(async (tx) => { const [row] = await tx.execute(sql.raw(`select pg_backend_pid() as pid from (${lock}) as held`)) as unknown as [{ pid: number }]; locked(row.pid); await released; });
    const pid = await ready;
    const waiting = (count: number) => vi.waitFor(async () => {
      const rows = await a.db.execute(sql`with recursive behind(pid) as (select ${pid}::int union select activity.pid from pg_stat_activity activity join behind on behind.pid = any(pg_blocking_pids(activity.pid))) select pid from behind`);
      expect(rows.length - 1).toBe(count);
    }, { timeout: 30_000, interval: 25 });
    return { waiting, release: async () => { release(); await done; } };
  };
  const GATE = 7_316_204;

  it("counts that the person turned a plugin's routine on again, also when their entry comes after the turn's tool paused it once more", async () => {
    const who = await linkedPerson("Late");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const { id, calls } = await keptByPlugin(who);
    const run = await who.message();
    const change = await who.change("late-entry");
    const saved = await who.saved();
    const pauses = () => calls((host, on) => host.managedUpdate({ ...on, status: "paused" }), run);
    await pauses();
    const gate = await holds(`select pg_advisory_xact_lock(${GATE})`);
    await whileDatabase(a, { table: "activity_log", write: "insert", when: `new.entity_id = '${id}' and new.actor_id = '${who.userA}'`, body: `perform pg_advisory_xact_lock(${GATE});` }, async () => {
      const on = onRoutine(id, me(who), { status: "active" });
      await gate.waiting(1);
      expect((await sends("get", `/api/routines/${id}`, me(who))).status).toBe("active");
      await pauses();
      await gate.release();
      await on;
    });
    expect([outcomeOf(await change.send(run)), await who.saved()]).toEqual([declined, saved]);
  }, 120_000);

  it.each([["a trigger on records", true], ["a trigger on records", false], ["a schedule", true], ["a schedule", false], ["a routine", true], ["a routine", false]] as const)(
    "counts what the person takes back of a change that the turn saved while their own save was waiting: %s, turned on: %s", async (what, turnsOn) => {
      const who = await linkedPerson("Overlap");
      await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
      const id = await routine(who, me(who)), base = what === "a trigger on records" ? await database(who) : "";
      const trigger = base ? await watchesWith(id, me(who), base, { enabled: !turnsOn }) : what === "a schedule" ? await schedule(id, me(who)) : "";
      const puts = (headers: Record<string, string>, on: boolean): Promise<unknown> => base ? watchesWith(id, headers, base, { triggerId: trigger, enabled: on })
        : trigger ? onSchedule(trigger, headers, { enabled: on }) : onRoutine(id, headers, { status: on ? "active" : "paused" });
      if (!base) await puts(me(who), !turnsOn);
      const run = await who.message();
      const change = await who.change("overlap");
      const saved = await who.saved();
      const row = await holds(base ? `select id from routine_event_triggers where id = '${trigger}' for update` : `select id from routines where id = '${id}' for update`);
      const gate = await holds(`select pg_advisory_xact_lock(${GATE})`);
      const [table, key, state] = base ? ["routine_event_triggers", trigger, `new.enabled = ${!turnsOn}`] : trigger ? ["routine_triggers", trigger, `new.enabled = ${!turnsOn}`] : ["routines", id, `new.status = '${turnsOn ? "paused" : "active"}'`];
      await whileDatabase(a, { table: table!, write: "update", when: `new.id = '${key}' and ${state}`, body: `perform pg_advisory_xact_lock(${GATE});` }, async () => {
        // Both have read it as it was. The turn's save goes first and has its entry before theirs goes on.
        const turns = puts(run.headers, turnsOn);
        await row.waiting(1);
        const theirs = puts(me(who), !turnsOn);
        await row.waiting(2);
        await row.release();
        await turns;
        await gate.waiting(1);
        await gate.release();
        await theirs;
      });
      expect([outcomeOf(await change.send(run)), await who.saved()]).toEqual([declined, saved]);
    }, 120_000);

  it("keeps few rows of whose turn made a plugin change a routine, lets every change through, and lets nothing go on that it can't tell any more", async () => {
    const who = await linkedPerson("Page");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const [one, two] = [await keptByPlugin(who), await keptByPlugin(who)];
    const rows = async () => a.db.select({ page: activityLog.entityId, action: activityLog.action, at: activityLog.createdAt, runId: activityPluginCallers.runId }).from(activityPluginCallers)
      .innerJoin(activityLog, and(eq(activityLog.companyId, w.oa), eq(activityLog.id, activityPluginCallers.activityId)))
      .where(and(eq(activityPluginCallers.companyId, w.oa), eq(activityPluginCallers.agentId, who.agentA))).orderBy(activityLog.createdAt);
    const entries = async (id: string) => (await a.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, w.oa), eq(activityLog.action, "plugin.managed_routine.updated"), eq(activityLog.entityId, id)))).length;
    const puts = ({ calls }: KeptByPlugin, run: Run, status: string) => calls((host, on) => host.managedUpdate({ ...on, status }), run);
    /** Fixture: entries from before, each with its caller. */
    const earlierOnes = async (count: number, action: string, at: ReturnType<typeof sql>, page: string) => void await a.db.execute(sql`with saved as (insert into activity_log
      (company_id, actor_type, actor_id, action, entity_type, entity_id, details, created_at) select ${w.oa}, 'plugin', 'earlier', ${action}, 'routine', ${page}, ${JSON.stringify(action.endsWith("created") ? {} : { changedKeys: ["status"] })}::jsonb, ${at}
      from generate_series(1, ${count}::int) as nth returning id) insert into activity_plugin_callers (activity_id, company_id, agent_id) select id, ${w.oa}, ${who.agentA} from saved`);

    // One turn that calls the tool again and again keeps one row, the first, whatever the person does in between.
    const run = await who.message();
    for (let n = 0; n < 5; n += 1) { await puts(one, run, "paused"); await puts(one, run, "active"); }
    await puts(one, run, "active");
    expect([(await rows()).length, await entries(one.id)]).toEqual([1, 11]);
    const [first] = await rows();
    await onRoutine(one.id, me(who), { priority: "high" });
    await puts(one, run, "paused");
    expect(await rows()).toEqual([first]);

    // After 30 days a change goes, and so does the making of a routine that is gone. That of one that is still there stays.
    const old = sql`now() - interval '31 days'`, gone = randomUUID();
    await earlierOnes(3, "plugin.managed_routine.updated", old, one.id);
    await earlierOnes(1, "plugin.managed_routine.created", old, gone);
    await earlierOnes(1, "plugin.managed_routine.created", old, two.id);
    const second = await who.message();
    await puts(one, second, "active");
    expect((await rows()).map(({ page, action }) => [page, action.split(".").at(-1)])).toEqual([[two.id, "created"], [one.id, "updated"], [one.id, "updated"]]);

    // At the limit the oldest rows make room, and the plugin's change goes through as before.
    const turn = await who.message();
    await puts(one, turn, "paused");
    await earlierOnes(5_000, "plugin.managed_routine.updated", sql`clock_timestamp() + nth * interval '1 microsecond'`, two.id);
    await puts(two, turn, "paused");
    const kept = await rows();
    expect([kept.length, kept[0]!.page, kept.filter(({ page }) => page === one.id).length, (await sends("get", `/api/routines/${two.id}`, me(who))).status]).toEqual([5_001, two.id, 0, "paused"]);
    // That the turn had paused the first one stands in no row any more. So what the person then does there still counts.
    await onRoutine(one.id, me(who), { status: "active" });
    expect(outcomeOf(await (await who.change("no-row-left")).send(turn))).toEqual(declined);
    // Their next message is newer than the oldest row, so the agent goes on, also after the plugin paused a routine by itself and they turned it on.
    const next = await who.message();
    await one.calls((host, on) => host.managedUpdate({ ...on, status: "paused" }));
    await onRoutine(one.id, me(who), { status: "active" });
    expect(outcomeOf(await (await who.change("newer-than-the-rows")).send(next))).toEqual(["settled", 200, null]);
  }, 180_000);

  it("shows other members neither whose turn made a plugin act, nor a line on a routine that lost a setting with its secret", async () => {
    const who = await linkedPerson("Page");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const { id, calls } = await keptByPlugin(who);
    const secretId = (await sends("post", `/api/companies/${w.oa}/secrets`, me(who), { name: `Made up ${randomUUID().slice(0, 8)}`, value: "made-up" })).id as string;
    await onRoutine(id, me(who), { env: { MADE_UP: { type: "secret_ref", secretId, version: "latest" } } });
    const run = await who.message();
    await calls((host, on) => host.managedUpdate({ ...on, status: "paused" }), run);
    const seen = async () => await sends("get", `/api/companies/${w.oa}/activity?entityType=routine&entityId=${id}`, other()) as Array<Record<string, unknown>>;
    const before = await seen();
    const paused = before.filter(({ action }) => action === "plugin.managed_routine.updated");
    expect(paused.map(({ agentId, runId, responsibleUserId }) => [agentId, runId, responsibleUserId])).toEqual([[null, null, null]]);
    for (const own of [run.runId, who.agentA, who.userA]) expect(JSON.stringify(paused)).not.toContain(own);
    await sends("delete", `/api/secrets/${secretId}`, me(who));
    expect((await seen()).map((entry) => entry.id)).toEqual(before.map((entry) => entry.id));
  }, 120_000);

  it("writes one entry on a responsibility for each task that a call or a review files there, and none for one that was there or isn't saved", async () => {
    const who = await linkedPerson("Entries");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const made = await withReviews(who, 3);
    const run = await who.message();
    const filed = async () => (await a.db.select().from(activityLog).where(and(eq(activityLog.companyId, w.oa), eq(activityLog.action, "responsibility.linked"), eq(activityLog.entityId, made.id)))).map(({ actorType, actorId, agentId, runId, details }) => ({ actorType, actorId, agentId, runId, details }));
    const links = async () => (await a.db.select().from(responsibilityLinks).where(and(eq(responsibilityLinks.companyId, w.oa), eq(responsibilityLinks.responsibilityId, made.id))));
    const entry = (link: { id: string; issueId: string | null }) => ({ actorType: "agent", actorId: who.agentA, agentId: who.agentA, runId: run.runId, details: { linkId: link.id, targetType: "issue", targetId: link.issueId } });
    const sorted = (rows: { details: unknown }[]) => [...rows].sort((x, y) => JSON.stringify(x.details).localeCompare(JSON.stringify(y.details)));
    const call = { tasks: made.records.map(({ requirement }, n) => ({ key: `look-${n}`, title: `Look ${n} ${made.id.slice(0, 8)}`, responsibilityId: made.id, fulfillsRecordRequirementIds: [requirement] })) };
    expect((await uses(who, run, "create_coordinated_tasks", call)).tasks.map((task: { deduplicated: boolean }) => task.deduplicated)).toEqual([false, false, false]);
    const three = await links();
    expect([three.length, sorted(await filed())]).toEqual([3, sorted(three.map(entry))]);
    // The same call again is answered from the tasks that are there.
    expect((await uses(who, run, "create_coordinated_tasks", call)).tasks.map((task: { deduplicated: boolean }) => task.deduplicated)).toEqual([true, true, true]);
    // A call whose second task can't be made saves neither.
    const broken = await request(a.origin).post(`/api/companies/${w.oa}/coordination/tasks`).set(run.headers).send({ tasks: [{ title: "First", responsibilityId: made.id }, { title: "Second", responsibilityId: made.id, parentId: randomUUID() }] });
    expect(broken.status, JSON.stringify(broken.body)).toBe(404);
    expect([await links(), sorted(await filed())]).toEqual([three, sorted(three.map(entry))]);
    // The review's task is one more, also when the turn asks a second time while it is open.
    const task = await asksForReview(who, run, made);
    expect(await asksForReview(who, run, made)).toBe(task);
    const four = await links();
    expect([four.length, four.some(({ issueId }) => issueId === task), sorted(await filed())]).toEqual([4, true, sorted(four.map(entry))]);
    // Under a person's name it is theirs.
    await sends("post", `/api/companies/${w.oa}/coordination/tasks`, me(who), { tasks: [{ title: "Mine", responsibilityId: made.id }] });
    expect((await filed()).filter(({ actorType }) => actorType === "user")).toEqual([{ actorType: "user", actorId: who.userA, agentId: null, runId: null, details: { linkId: expect.any(String), targetType: "issue", targetId: expect.any(String) } }]);
    // The owner reads the entries on their responsibility, as those of the page's own filing. Another member reads neither.
    const reads = async (headers: Record<string, string>) => ((await sends("get", `/api/companies/${w.oa}/activity?entityType=responsibility&entityId=${made.id}`, headers)) as { action: string }[]).filter(({ action }) => action === "responsibility.linked").length;
    expect([await reads(me(who)), await reads(other())]).toEqual([5, 0]);
  }, 180_000);

  it("cancels nothing by a decision whose tree has changed since, so a word on a task that came under it later goes by", async () => {
    const who = await linkedPerson("Later");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const run = await who.message();
    const below = await treeDecision(who, run);
    const [{ top }] = await a.db.select({ top: issues.parentId }).from(issues).where(and(eq(issues.companyId, w.oa), eq(issues.id, below))) as [{ top: string }];
    const later = await taskOf(who, { assigneeAgentId: null, parentId: top });
    await sends("post", `/api/issues/${later}/comments`, me(who), { body: NO });
    const change = await who.change("later");
    expect([outcomeOf(await change.send(run)), await who.saved()]).toEqual([["settled", 200, null], change.model]);
    const [asked] = await a.db.select().from(decisions).where(and(eq(decisions.companyId, w.oa), eq(decisions.originAgentId, who.agentA)));
    await sends("post", `/api/decisions/${asked!.id}/decide`, me(who), { optionId: "yes" });
    const [effect] = await a.db.select().from(decisionEffectExecutions).where(inArray(decisionEffectExecutions.decisionId, a.db.select({ id: decisions.id }).from(decisions).where(and(eq(decisions.companyId, w.oa), eq(decisions.id, asked!.id)))));
    expect([effect!.status, effect!.error]).toEqual(["skipped", "target_changed"]);
    expect((await a.db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, w.oa), inArray(issues.id, [top, below, later])))).map(({ status }) => status)).toEqual(["in_progress", "in_progress", "in_progress"]);
  }, 180_000);

  it.each(["cancel", "pause"] as const)("counts the person's %s of a task above the chat also when the run itself can't be stopped at that moment", async (mode) => {
    const who = await linkedPerson("Above");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const run = await who.message();
    const parent = await taskOf(who, { assigneeAgentId: null });
    // Fixture: the chat stands under a task of theirs, and the database refuses every change of the run while the press arrives.
    await a.db.update(issues).set({ parentId: parent }).where(and(eq(issues.companyId, w.oa), eq(issues.id, run.issueId)));
    await a.db.execute(sql`create function refuse_run_change() returns trigger language plpgsql as $$ begin raise exception 'made-up outage'; end $$`);
    await a.db.execute(sql.raw(`create trigger refuse_run_change before update on heartbeat_runs for each row when (old.id = '${run.runId}') execute function refuse_run_change()`));
    const refusals = () => a.db.select().from(activityLog).where(and(eq(activityLog.companyId, w.oa), eq(activityLog.entityId, run.runId), eq(activityLog.action, "issue.tree_hold_run_interrupt_failed")));
    try {
      await request(a.origin).post(`/api/issues/${parent}/tree-holds`).set(me(who)).send({ mode });
      // The server says so when the run's own stop was refused. After a cancel that comes behind its answer.
      await vi.waitFor(async () => expect(await refusals()).toHaveLength(1), { timeout: 60_000, interval: 250 });
    } finally {
      await a.db.execute(sql`drop trigger refuse_run_change on heartbeat_runs`);
      await a.db.execute(sql`drop function refuse_run_change()`);
    }
    expect((await a.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.oa), eq(heartbeatRuns.id, run.runId))))[0]!.status).toBe("running");
    const [change, saved] = [await who.change("above"), await who.saved()];
    const after = await change.send(run);
    expect([after.status, await who.saved()]).toEqual([403, saved]);
  }, 120_000);

  it("answers in time when the agent wrote under many approvals and many links were taken away", async () => {
    const who = await linkedPerson("Many");
    const run = await who.message();
    const other = await agent(a, w.oa, "Asker", undefined, true);
    // Fixture: 200 approvals of another agent, under each a comment of this one, and 400 links that somebody took away since.
    const rows = await a.db.insert(approvals).values(Array.from({ length: 200 }, () => ({ companyId: w.oa, type: "request_board_approval", status: "pending", requestedByAgentId: other, payload: { title: "Other" } })) as never).returning();
    await a.db.insert(approvalComments).values(rows.map(({ id }) => ({ companyId: w.oa, approvalId: id, authorAgentId: who.agentA, body: ASK })) as never);
    const issueId = await taskOf(who, { assigneeAgentId: null });
    await a.db.insert(activityLog).values(rows.flatMap(({ id }) => [id, id]).map((approvalId) => ({ companyId: w.oa, actorType: "user", actorId: w.pA, action: "issue.approval_unlinked", entityType: "issue", entityId: issueId, details: { approvalId } })));
    const change = await who.change("many");
    const started = Date.now();
    const sent = await change.send(run);
    expect(shapeOf(sent), JSON.stringify(sent.body)).toEqual(["settled", 200, null]);
    expect(Date.now() - started).toBeLessThan(5_000);
    // One No among them still counts.
    await sends("post", `/api/approvals/${rows[120]!.id}/comments`, me(who), { body: NO });
    expect(outcomeOf(await (await who.change("many-no")).send(run))).toEqual(declined);
  }, 120_000);

  it("ends a turn's acts when the person's full board key approves a record's review that the turn asked for", async () => {
    const who = await linkedPerson("Record");
    await a.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, w.oa), eq(companyMemberships.principalId, who.userA)));
    const run = await who.message();
    const decision = await recordReview(who, run);
    const change = await who.change("record-key");
    await sends("post", decision, await boardKeyOf(who.userA), { decision: "approved" });
    expect([outcomeOf(await change.send(run)), await marksIn(run.issueId)]).toEqual([notTheirs, ["board_key"]]);
  }, 120_000);

  it("places every kind of card and every status of an approval, closed by the person with and without words", async () => {
    // What a new kind or status does is not decided here: it is missing in this table and fails the case until somebody has decided it.
    const noPlainYes = ["suggest_tasks", "request_checkbox_confirmation", "request_item_verdicts", "request_decision_view", "connection_intent", "suggest_routine", "propose_responsibility_bar",
      "propose_automation", "propose_dashboard_changes"];
    const stands = (kind: string, status: string, words: boolean): boolean | "undecided" => {
      if (!["ask_user_questions", "request_confirmation", ...noPlainYes].includes(kind)) return "undecided";
      switch (status) {
        case "pending": return true;
        case "accepted": return kind === "request_confirmation" && !words;
        case "cancelled": return kind === "ask_user_questions" && !words;
        // An answer counts as here only when the turn has it on record as received; an expiry is the person's own click.
        case "answered": case "expired": case "rejected": case "failed": return false;
        default: return "undecided";
      }
    };
    const who = await linkedPerson("Table");
    const run = await who.message();
    let sent = 0;
    const goesOn = async () => {
      const res = await act(a, run, who.linkA, { operation: "agent.model.read", idempotencyKey: `table-${sent += 1}` });
      return outcomeOf(res)[1] === "person_declined" ? false : shapeOf(res)[1] === 200 ? true : JSON.stringify(res.body);
    };
    const found: Record<string, unknown> = {};
    const wanted: Record<string, unknown> = {};
    for (const kind of ISSUE_THREAD_INTERACTION_KINDS) for (const status of ISSUE_THREAD_INTERACTION_STATUSES) for (const words of [false, true]) {
      if (status === "pending" && words) continue;
      const card = await cardOf(who, run.runId, { kind, status, ...(status === "pending" ? {} : { resolvedByUserId: who.userA, resolvedAt: new Date(),
        result: { version: 1, outcome: status, ...(words ? { reason: NO } : {}) } }) });
      const name = `${kind} ${status}${words ? " with words" : ""}`;
      found[name] = await goesOn();
      wanted[name] = stands(kind, status, words);
      await a.db.delete(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, w.oa), eq(issueThreadInteractions.id, card.id)));
    }
    expect(found).toEqual(wanted);
    const approvalsFound: Record<string, unknown> = {};
    for (const status of APPROVAL_STATUSES) for (const note of [null, NO]) {
      const id = await oldApproval(who, status === "pending" ? { createdAt: new Date() } : { createdAt: new Date(), status, decidedByUserId: who.userA, decidedAt: new Date(), decisionNote: note });
      approvalsFound[`${status}${note ? " with words" : ""}`] = await goesOn();
      await a.db.delete(approvals).where(and(eq(approvals.companyId, w.oa), eq(approvals.id, id)));
    }
    expect(approvalsFound).toEqual({ "pending": true, "pending with words": true, "revision_requested": false, "revision_requested with words": false, "approved": true, "approved with words": false,
      "rejected": false, "rejected with words": false, "cancelled": false, "cancelled with words": false });
  }, 180_000);
});

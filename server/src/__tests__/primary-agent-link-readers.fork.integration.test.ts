// test-budget:allow-standalone-db: exercise the real routes with real rows, sessions, keys and stored files.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { WebSocket } from "ws";
import { and, eq, sql, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentApiKeys,
  activityLog, agentRuntimeState, agents, agentTaskSessions, assets, authUsers, boardApiKeys, channels, companies, companyLogos, companyMemberships, heartbeatRuns,
  instanceUserRoles, issueComments, issueRelations, issues, mcpOauthClients, mcpOauthGrants, mcpOauthTokens, primaryAgentLinks, principalPermissionGrants, projects, userCompanyPreferences,
  connectionGrants, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolPolicies,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import { __clearIssueListResponseCacheForTests } from "../routes/issues.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { authorizationService, canActorReadIssuePrivacy, issueReadSqlCondition } from "../services/authorization.js";
import { publishLiveEvent } from "../services/live-events.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Fork: the thread of a person's primary agent link is read by that person, signed in, and by their own agent in the company.
// These are the ways around the task page: a company export, an agent's sessions and state, a key or an assistant connection
// that acts as the person, a delegated inbox, a saved API answer and a cached task list.
const ORIGIN = "https://readers.example.test";
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

describe.skipIf(!recoveryPostgresSupport.supported)("the ways around a private link thread", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const old = Object.fromEntries(["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_ISSUE_PRIVACY_MODE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED"].map((key) => [key, process.env[key]]));
  // Ada has the link. Olu owns the company, Ben is a member of it, and Ivy is a member and an instance admin.
  const w = {} as { companyId: string; prefix: string; ada: string; ben: string; olu: string; ivy: string; adasAgent: string; olusAgent: string; olusRun: string;
    worker: string; project: string; thread: string; threadIdentifier: string; ordinary: string; threadRun: string; ordinaryRun: string; secret: string; plain: string };
  let number = 100;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false"; // Four people sign in from one address.
    server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN });
    const { db } = server;
    const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
    Object.assign(w, { companyId: f.companyId, olu: f.responsibleUserId!, olusAgent: f.agentId, olusRun: f.runId, ada: randomUUID(), ben: randomUUID(), ivy: randomUUID(),
      adasAgent: randomUUID(), worker: randomUUID(), project: randomUUID(), secret: `Quillfeather ${randomUUID()}`, plain: `Ordinary words ${randomUUID()}` });
    const { companyId } = w;
    w.prefix = (await db.select().from(companies).where(eq(companies.id, companyId)))[0]!.issuePrefix;
    await db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, w.olu)));
    for (const [id, name] of [[w.ada, "Ada"], [w.ben, "Ben"], [w.ivy, "Ivy"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: "operator", status: "active" });
    }
    await db.insert(instanceUserRoles).values({ userId: w.ivy, role: "instance_admin" });
    for (const [id, name, createdByUserId] of [[w.adasAgent, "Ada's agent", w.ada], [w.worker, "Worker", w.olu]] as const) {
      await db.insert(agents).values({ companyId, id, name, createdByUserId, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
    }
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: w.olu, primaryAgentId: w.olusAgent, primaryAgentInitialized: true },
      { companyId, userId: w.ada, primaryAgentId: w.adasAgent, primaryAgentInitialized: true },
    ]);
    await db.insert(projects).values({ id: w.project, companyId, name: "Shared plans", status: "in_progress" });
    w.thread = await task({ title: "Messages with your other agent", originKind: "primary_agent_link", originId: randomUUID(), projectId: w.project });
    w.threadIdentifier = `${w.prefix}-${number}`;
    w.ordinary = await task({ title: "Ada's ordinary private task", projectId: w.project });
    await db.insert(issueComments).values([
      { companyId, issueId: w.thread, body: w.secret, authorType: "agent" }, { companyId, issueId: w.ordinary, body: w.plain, authorType: "agent" },
    ]);
    w.threadRun = await run(w.thread, "failed", { error: w.secret });
    w.ordinaryRun = await run(w.ordinary, "succeeded");
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    for (const [key, value] of Object.entries(old)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
  });

  /** A private task of Ada's with her agent on it, unless the values say otherwise. */
  async function task(values: Partial<typeof issues.$inferInsert> & { title: string }) {
    const id = randomUUID();
    number += 1;
    await server.db.insert(issues).values({ id, companyId: w.companyId, issueNumber: number, identifier: `${w.prefix}-${number}`, status: "in_progress",
      visibility: "private", privacyRootIssueId: id, responsibleUserId: w.ada, assigneeAgentId: w.adasAgent, ...values });
    return id;
  }
  async function run(issueId: string, status: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.adasAgent, status, responsibleUserId: w.ada, issueId,
      invocationSource: "assignment", contextSnapshot: { issueId }, ...(status === "running" ? {} : { finishedAt: new Date() }), ...values });
    return id;
  }
  /** Ada's one chat with her agent. */
  const adasChat = async () => (await server.db.select({ id: issues.id }).from(issues).where(and(eq(issues.conversationAgentId, w.adasAgent), eq(issues.conversationUserId, w.ada))))[0]?.id
    ?? task({ title: "Chat with Ada's agent", originKind: "agent_conversation", conversationAgentId: w.adasAgent, conversationUserId: w.ada, conversationState: "active", visibility: "open", privacyRootIssueId: null });
  type Reader = Record<string, string>;
  const signedIn = async (userId: string): Promise<Reader> => ({ cookie: await server.humanSession(userId), origin: server.apiUrl });
  const asAgent = (agentId: string, runId: string, userId: string): Reader =>
    ({ authorization: `Bearer ${createLocalAgentJwt(agentId, w.companyId, "paperclip_runner", runId, userId)!}`, "x-paperclip-run-id": runId });
  async function call(reader: Reader, path: string, body?: unknown, method = body === undefined ? "GET" : "POST") {
    const response = await fetch(`${server.apiUrl}${path}`, { method, headers: { ...reader, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    let json: any = null;
    try { json = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, text, json };
  }
  const attach = async (issueId: string, text: string) => {
    const form = new FormData();
    form.append("issueLevel", "true");
    form.append("file", new Blob([text], { type: "text/plain" }), "memo.txt");
    const response = await fetch(`${server.apiUrl}/api/companies/${w.companyId}/issues/${issueId}/attachments`, { method: "POST", headers: await signedIn(w.ada), body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return (await response.json() as { assetId: string }).assetId;
  };
  /** Nothing of the thread in an answer: not its text, not its id. */
  const holds = (text: string) => text.includes(w.secret) || text.includes(w.thread);

  it("a company export leaves the thread out: of everything, of its project, by its name, and its attached file wherever it is named", async () => {
    const memo = `${w.secret} memo`, open = `Open memo ${randomUUID()}`;
    const threadFile = await attach(w.thread, memo), openFile = await attach(w.ordinary, open);
    // An ordinary task that names both files: only the one of the ordinary task may travel with it.
    await server.db.update(issues).set({ description: [threadFile, openFile].map((id) => `[memo](/api/assets/${id}/content)`).join("\n") }).where(eq(issues.id, w.ordinary));
    await server.db.insert(companyLogos).values({ companyId: w.companyId, assetId: threadFile });
    // An export needs no right beyond membership today: Ben, an ordinary member, asks for it, and so does the owner.
    const ben = await signedIn(w.ben), include = { company: true, issues: true, projects: true };
    for (const [name, selection, ordinaryThere] of [
      ["everything", {}, true], ["its project", { projectIssues: [w.project] }, true],
      ["its id", { issues: [w.thread] }, null], ["its identifier", { issues: [w.threadIdentifier, w.ordinary] }, true],
    ] as const) {
      for (const [path, exporter] of [["exports", ben], ["exports/preview", ben], ["exports", await signedIn(w.olu)]] as const) {
        const answer = await call(exporter, `/api/companies/${w.companyId}/${path}`, { include, ...selection });
        const { warnings, ...exported } = answer.json as { warnings: string[]; files?: unknown; [key: string]: unknown };
        const text = JSON.stringify(exported);
        expect.soft({ name, path, status: answer.status, thread: holds(text) || text.includes("Messages with your other agent"), file: text.includes(sha256(memo)) })
          .toEqual({ name, path, status: 200, thread: false, file: false });
        if (ordinaryThere) expect.soft({ name, path, ordinary: text.includes("Ada's ordinary private task") }).toEqual({ name, path, ordinary: true });
        expect.soft({ name, path, logo: Object.keys(exported.files ?? {}).some((file) => file.startsWith("images/company-logo")) }).toEqual({ name, path, logo: false });
        if (ordinaryThere && path === "exports") expect.soft({ name, openFile: text.includes(sha256(open)) }).toEqual({ name, openFile: true });
        expect.soft({ name, path, said: warnings.filter((line) => line === "Private threads are left out of every export.").length }).toEqual({ name, path, said: 1 });
        // A selector that names the thread is answered as for a task that is not there.
        for (const warning of warnings.filter((line) => line.includes(w.thread) || line.includes(w.threadIdentifier))) {
          expect.soft(warning).toMatch(/^Issue selector ".*" was not found and was skipped\.$/);
        }
      }
    }
    // He gets nothing of the thread itself and of its file either.
    for (const path of [`/api/issues/${w.thread}`, `/api/issues/${w.thread}/comments`, `/api/assets/${threadFile}/content`]) {
      const answer = await call(ben, path);
      expect.soft({ path, refused: [403, 404].includes(answer.status), thread: holds(answer.text) }).toEqual({ path, refused: true, thread: false });
    }
  }, 60_000);

  it("the owner's agent opens every task of a private channel that its lists show, and the link thread, others and writes stay out", async () => {
    const { db } = server, { companyId } = w, channelId = randomUUID(), path = `quiet-${randomUUID().slice(0, 8)}`;
    await db.insert(channels).values({ id: channelId, companyId, path, visibility: "private", createdByUserId: w.ada });
    const open = { channelId, visibility: "open", privacyRootIssueId: null, assigneeAgentId: null } as const;
    const title = `Lanternfish ${randomUUID()}`, blockerTitle = `Saltmarsh ${randomUUID()}`, threadTitle = `Reedwhistle ${randomUUID()}`;
    const id = await task({ title, ...open }), blocker = await task({ title: blockerTitle, ...open });
    const hidden = await task({ title: threadTitle, channelId, originKind: "primary_agent_link", originId: randomUUID() });
    await db.insert(issueRelations).values([blocker, hidden].map((issueId) => ({ companyId, issueId, relatedIssueId: id, type: "blocks" as const })));
    const workerRun = randomUUID();
    await db.insert(heartbeatRuns).values({ id: workerRun, companyId, agentId: w.worker, status: "running", responsibleUserId: w.olu, invocationSource: "assignment" });
    const olus = asAgent(w.olusAgent, w.olusRun, w.olu), ada = await signedIn(w.ada);
    const reads = [`/api/issues/${id}`, `/api/issues/${id}?view=thread`, `/api/issues/${id}/dependencies`];

    const list = await call(olus, `/api/companies/${companyId}/issues?limit=200`);
    expect.soft({ status: list.status, there: list.text.includes(title), channel: list.text.includes(path) }).toEqual({ status: 200, there: true, channel: false });
    for (const way of reads) {
      const answer = await call(olus, way);
      expect.soft({ way, status: answer.status, task: answer.text.includes(id), channel: answer.text.includes(path), thread: answer.text.includes(threadTitle) })
        .toEqual({ way, status: 200, task: true, channel: false, thread: false });
    }
    expect.soft((await call(olus, reads[1]!)).json.issue).toMatchObject({ id, title, channelId, channel: null });
    expect.soft((await call(olus, reads[2]!)).json.blockedBy).toEqual([expect.objectContaining({ id: blocker, title: blockerTitle })]);
    // A member of the channel reads its name, too.
    expect.soft((await call(ada, `/api/issues/${id}?view=thread`)).json.issue).toMatchObject({ id, channel: path });

    // Not for a link thread, not for anybody else outside the channel, not past the caller's own scopes, and not to write.
    for (const [who, reader, ways] of [
      ["the owner's agent, a link thread", olus, [`/api/issues/${hidden}`, `/api/issues/${hidden}?view=thread`, `/api/issues/${hidden}/dependencies`]],
      ["another agent of the owner", asAgent(w.worker, workerRun, w.olu), reads],
      ["the owner", await signedIn(w.olu), reads], ["a member", await signedIn(w.ben), reads],
    ] as const) for (const way of ways) {
      const answer = await call(reader, way);
      expect.soft({ who, way, status: answer.status, title: [title, threadTitle].some((words) => answer.text.includes(words)) }).toEqual({ who, way, status: 404, title: false });
    }
    const scoped = { ...olus, "x-paperclip-actor-scopes": JSON.stringify({ channels: ["elsewhere"] }) };
    for (const way of reads) expect.soft({ way, status: (await call(scoped, way)).status }).toEqual({ way, status: 403 });
    expect.soft((await call(olus, `/api/issues/${id}/comments`, { body: "Hello" })).status).toBe(404);
    expect.soft((await call(olus, `/api/issues/${id}/dependencies`, { remove: [blocker] })).status).toBe(404);
  }, 60_000);

  it("a person's page lists the link thread to that person only, signed in", async () => {
    const words = `Marrowlight ${randomUUID()}`, ada = await signedIn(w.ada), token = `board-${randomUUID()}`;
    expect((await call(ada, `/api/issues/${w.thread}/comments`, { body: words })).status).toBe(201);
    await server.db.insert(boardApiKeys).values({ userId: w.ada, name: "Made-up key", keyHash: sha256(token) });
    const profile = async (reader: Reader) => {
      const answer = await call(reader, `/api/companies/${w.companyId}/users/${w.ada}/profile`);
      return { status: answer.status, thread: answer.text.includes(words) || holds(answer.text), herOwnPage: answer.text.includes('"recentActivity"') };
    };
    expect.soft(await profile(ada)).toEqual({ status: 200, thread: true, herOwnPage: true });
    for (const [name, reader] of [["a member", await signedIn(w.ben)], ["the owner", await signedIn(w.olu)], ["an instance admin", await signedIn(w.ivy)], ["the owner's agent", asAgent(w.olusAgent, w.olusRun, w.olu)],
      ["a key that acts as her", { authorization: `Bearer ${token}` }]] as const) {
      expect.soft({ name, ...await profile(reader) }).toEqual({ name, status: 200, thread: false, herOwnPage: true });
    }
  }, 60_000);

  it("an agent's session list and runtime state leave the thread out for the owner, the owner's agent and an instance admin", async () => {
    const { db } = server, { companyId, adasAgent } = w;
    const session = (agentId: string, taskKey: string, lastRunId: string | null, words: string, minutes: number) => ({ companyId, agentId, adapterType: "paperclip_runner",
      taskKey, lastRunId, sessionDisplayId: `${words} session`, sessionParamsJson: { note: words }, goalJson: { objective: words }, lastError: words,
      updatedAt: new Date(Date.now() + minutes * 60_000) });
    await db.insert(agentTaskSessions).values([session(adasAgent, w.thread, w.threadRun, w.secret, 2), session(adasAgent, w.ordinary, w.ordinaryRun, w.plain, 1)]);
    const state = { lastRunId: w.threadRun, lastRunStatus: "failed", lastError: w.secret, sessionId: `${w.secret} id`, stateJson: { note: w.secret } };
    await db.insert(agentRuntimeState).values({ agentId: adasAgent, companyId, adapterType: "paperclip_runner", ...state });
    // An owner may manage agents: the grant that comes with the role.
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: w.olu, permissionKey: "agents:create" });
    const managers = [["owner", await signedIn(w.olu)], ["owner's agent", asAgent(w.olusAgent, w.olusRun, w.olu)], ["instance admin", await signedIn(w.ivy)]] as const;
    for (const [who, reader] of managers) {
      const list = await call(reader, `/api/agents/${adasAgent}/task-sessions`);
      expect.soft({ who, status: list.status, ordinary: list.text.includes(w.ordinary), thread: holds(list.text) }).toEqual({ who, status: 200, ordinary: true, thread: false });
      const runtime = await call(reader, `/api/agents/${adasAgent}/runtime-state`);
      expect.soft({ who, status: runtime.status, thread: holds(runtime.text), run: runtime.text.includes(w.threadRun) }).toEqual({ who, status: 200, thread: false, run: false });
    }
    // The last run was the thread's and a later session an ordinary task's: that session stays readable.
    await db.update(agentTaskSessions).set({ updatedAt: new Date(Date.now() + 180_000) }).where(eq(agentTaskSessions.taskKey, w.ordinary));
    const later = await call(managers[0][1], `/api/agents/${adasAgent}/runtime-state`);
    expect.soft({ thread: holds(later.text), display: later.json.sessionDisplayId, params: later.json.sessionParamsJson })
      .toEqual({ thread: false, display: `${w.plain} session`, params: { note: w.plain } });
    // The last run was an ordinary task's: its state is told as before, and the thread's session is not.
    await db.update(agentRuntimeState).set({ lastRunId: w.ordinaryRun, lastRunStatus: "succeeded", lastError: w.plain, sessionId: null, stateJson: {} }).where(eq(agentRuntimeState.agentId, adasAgent));
    await db.update(agentTaskSessions).set({ updatedAt: new Date(Date.now() + 240_000) }).where(eq(agentTaskSessions.taskKey, w.thread));
    const ordinary = await call(managers[0][1], `/api/agents/${adasAgent}/runtime-state`);
    expect.soft({ thread: holds(ordinary.text), run: ordinary.json.lastRunId, error: ordinary.json.lastError }).toEqual({ thread: false, run: w.ordinaryRun, error: w.plain });
    // Resetting the sessions answers with the state that is left: nothing of the thread in it either.
    await db.update(agentRuntimeState).set(state).where(eq(agentRuntimeState.agentId, adasAgent));
    const reset = await call(await signedIn(w.ivy), `/api/agents/${adasAgent}/runtime-state/reset-session`, { taskKey: w.ordinary });
    expect.soft({ status: reset.status, thread: holds(reset.text) }).toEqual({ status: 200, thread: false });
    // The owner still sees the session of the owner's own thread; another member sees nobody's.
    const own = await task({ title: "The owner's own thread", originKind: "primary_agent_link", originId: randomUUID(), responsibleUserId: w.olu, assigneeAgentId: w.olusAgent });
    await db.insert(agentTaskSessions).values(session(w.olusAgent, own, null, "The owner's words", 0));
    expect.soft((await call(await signedIn(w.olu), `/api/agents/${w.olusAgent}/task-sessions`)).text).toContain(own);
    const ben = await call(await signedIn(w.ben), `/api/agents/${adasAgent}/task-sessions`);
    expect.soft(holds(ben.text)).toBe(false);
  }, 60_000);

  it("a board key and a connected assistant that act as the person ask for the thread and get nothing", async () => {
    const { db } = server, { companyId } = w;
    const keyOf = async (userId: string): Promise<Reader> => {
      const token = `pcp_board_${randomBytes(24).toString("hex")}`;
      await db.insert(boardApiKeys).values({ userId, name: "CLI", keyHash: sha256(token) });
      return { authorization: `Bearer ${token}` };
    };
    const paths = (issue: string, runId: string, words: string) => [`/api/issues/${issue}`, `/api/issues/${issue}/comments`, `/api/issues/${issue}/runs`, `/api/issues/${issue}/activity`,
      `/api/issues/${issue}/attachments`, `/api/heartbeat-runs/${runId}`, `/api/companies/${companyId}/issues?limit=200`, `/api/companies/${companyId}/issues?q=${encodeURIComponent(words)}`,
      `/api/companies/${companyId}/search?q=${encodeURIComponent(words)}`];
    const seen = async (reader: Reader, issue: string, runId: string, words: string) => {
      const found: string[] = [];
      for (const path of paths(issue, runId, words)) {
        const answer = await call(reader, path);
        // A search answers with the words asked for; a found task is a row with its id.
        const has = path.includes("/search") ? JSON.stringify(answer.json?.results ?? []).includes(issue) : path.endsWith("/attachments") ? answer.status === 200
          : answer.status === 200 && (answer.text.includes(issue) || answer.text.includes(words) || answer.text.includes(runId));
        if (has) found.push(path);
      }
      return found;
    };
    const ada = await signedIn(w.ada), key = await keyOf(w.ada);
    const ofThread = paths(w.thread, w.threadRun, w.secret), ofOrdinary = paths(w.ordinary, w.ordinaryRun, w.plain);
    const withoutActivity = (list: string[]) => list.filter((path) => !path.endsWith("/activity"));
    // Ada, signed in, finds her thread on every one of these ways. Her key finds her ordinary private task there, and not the thread.
    expect.soft(withoutActivity(await seen(ada, w.thread, w.threadRun, w.secret))).toEqual(withoutActivity(ofThread));
    expect.soft(withoutActivity(await seen(key, w.ordinary, w.ordinaryRun, w.plain))).toEqual(withoutActivity(ofOrdinary));
    expect.soft(await seen(key, w.thread, w.threadRun, w.secret)).toEqual([]);
    expect.soft(await seen(await keyOf(w.ben), w.thread, w.threadRun, w.secret)).toEqual([]);
    // The company's audit quotes comments. Ada, who may read it here, finds her thread's words in it signed in, and her key does not.
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: w.ada, permissionKey: "audit:view_agent_actions" });
    const comments = await db.select().from(issueComments).where(eq(issueComments.companyId, companyId));
    await db.insert(activityLog).values(comments.filter((comment) => [w.thread, w.ordinary].includes(comment.issueId)).map((comment) => ({ companyId, actorType: "agent", actorId: w.adasAgent,
      agentId: w.adasAgent, action: "issue.comment_added", entityType: "issue_comment", entityId: comment.id })));
    const audit = async (reader: Reader) => (await call(reader, `/api/companies/${companyId}/audit/agent-actions`)).text;
    const signedInAudit = await audit(ada), keyAudit = await audit(key);
    expect.soft({ thread: signedInAudit.includes(w.secret), ordinary: signedInAudit.includes(w.plain) }).toEqual({ thread: true, ordinary: true });
    expect.soft({ thread: holds(keyAudit), ordinary: keyAudit.includes(w.plain) }).toEqual({ thread: false, ordinary: true });
    // The key writes nothing there either.
    expect.soft((await call(key, `/api/issues/${w.thread}/comments`, { body: "From a script" })).status).toBe(404);

    // Her assistant connection, as its consent page leaves it.
    const clientId = `client-${randomUUID()}`, token = `pcmcp_at_${randomBytes(32).toString("base64url")}`;
    await db.insert(mcpOauthClients).values({ id: clientId, name: "Assistant", redirectUris: ["https://assistant.example.test/callback"] });
    const [grant] = await db.insert(mcpOauthGrants).values({ companyId, userId: w.ada, clientId, resource: `${ORIGIN}/mcp/paperclip`, purpose: "personal",
      scopes: ["paperclip:read", "paperclip:write"] }).returning();
    await db.insert(mcpOauthTokens).values({ grantId: grant!.id, tokenHash: sha256(token), kind: "access", expiresAt: new Date(Date.now() + 3_600_000) });
    const tool = async (name: string, args: Record<string, unknown>) => (await call({ authorization: `Bearer ${token}`, accept: "application/json, text/event-stream" }, "/mcp/paperclip",
      { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: { companyId, ...args } } })).text;
    expect.soft(await tool("paperclip_read_task", { taskId: w.ordinary })).toContain(w.plain);
    expect.soft(await tool("paperclip_search_tasks", {})).toContain(w.ordinary);
    for (const [name, args] of [["paperclip_read_task", { taskId: w.thread }], ["paperclip_list_deliverables", { taskId: w.thread }], ["paperclip_search_tasks", {}],
      ["paperclip_search_tasks", { query: "Messages with your other agent" }]] as const) {
      const text = await tool(name, args);
      expect.soft({ name, args, title: text.includes("Messages with your other agent\\\""), words: text.includes(w.secret), id: text.includes(`\\"id\\":\\"${w.thread}`) })
        .toEqual({ name, args, title: false, words: false, id: false });
    }
  }, 60_000);

  it("the thread's kind closes it, whatever its privacy mark says", async () => {
    // As if the mark were lost: the row reads open. Nobody else gets it, and a check for "anyone may read this" says no.
    const open = await task({ title: "A thread without its mark", originKind: "primary_agent_link", originId: randomUUID(), visibility: "open" });
    const [row] = await server.db.select().from(issues).where(eq(issues.id, open));
    expect.soft(await canActorReadIssuePrivacy(server.db, { type: "none" }, row!)).toBe(false);
    expect.soft(await canActorReadIssuePrivacy(server.db, { type: "board", userId: w.ben, source: "session" }, row!)).toBe(false);
    expect.soft(await canActorReadIssuePrivacy(server.db, { type: "board", userId: w.ada, source: "session" }, row!)).toBe(true);
    for (const reader of [await signedIn(w.ben), await signedIn(w.olu), asAgent(w.olusAgent, w.olusRun, w.olu)]) {
      expect.soft((await call(reader, `/api/issues/${open}`)).status).toBe(404);
    }
    expect.soft((await call(await signedIn(w.ada), `/api/issues/${open}`)).status).toBe(200);
  }, 60_000);

  it("an agent that may read a person's inbox gets it without the thread, on both ways, and another member gets nothing of it", async () => {
    const { db } = server, { companyId } = w;
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: w.worker, membershipRole: "member", status: "active" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: w.worker, permissionKey: "inbox:read" });
    // Ada took part in both tasks, and her agent's last failed run was on the thread.
    await db.insert(activityLog).values([w.thread, w.ordinary].map((entityId) => ({ companyId, actorType: "user", actorId: w.ada, action: "issue.inbox_touched", entityType: "issue", entityId })));
    const failed = await run(w.thread, "failed", { error: w.secret, contextSnapshot: { issueId: w.thread, summary: w.secret } });
    const own = await call(await signedIn(w.ada), `/api/companies/${companyId}/inbox/mine`);
    expect.soft({ status: own.status, task: own.json.issues.some((row: { id: string }) => row.id === w.thread), failure: own.text.includes(failed) }).toEqual({ status: 200, task: true, failure: true });
    const workersTask = await task({ title: "Worker's task", visibility: "open", privacyRootIssueId: null, responsibleUserId: w.olu, assigneeAgentId: w.worker });
    const reader = asAgent(w.worker, await run(workersTask, "running", { agentId: w.worker, responsibleUserId: w.olu }), w.olu);
    const inbox = await call(reader, `/api/agents/me/inboxes/${w.ada}`);
    expect.soft({ status: inbox.status, ordinary: inbox.text.includes(w.ordinary), thread: holds(inbox.text) }).toEqual({ status: 200, ordinary: true, thread: false });
    const older = await call(reader, `/api/agents/me/inbox/mine?userId=${w.ada}`);
    expect.soft({ status: older.status, thread: holds(older.text) }).toEqual({ status: 200, thread: false });
    const bens = await call(await signedIn(w.ben), `/api/companies/${companyId}/inbox/mine`);
    expect.soft({ status: bens.status, thread: holds(bens.text) }).toEqual({ status: 200, thread: false });
  }, 60_000);

  it("an API answer with the thread in it is never saved as a file: an explicit save is refused, and a long answer stays out of the store", async () => {
    const { db, apiUrl, storage } = server, { companyId } = w;
    // A file goes by the readers of the run that made it, today; the thread's words are not left to that. Ada's agent works on an ordinary task, and in the thread.
    const work = await task({ title: "Ordinary work" });
    const working = async (issueId: string) => {
      const runId = await run(issueId, "running", { runtimeMode: "native", nativeIssueId: issueId });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
      await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId: w.ada, cause: "instruction" });
      return new PaperclipRunnerToolAuthority(db, { companyId, agentId: w.adasAgent, issueId, runId, apiUrl, storage, apiToolsEnabled: true });
    };
    let authority = await working(work);
    const api = (tool: "call_api" | "save_api_response", operationId: string, pathParams?: Record<string, string>, more: Record<string, unknown> = {}) =>
      authority.execute({ tool, callId: randomUUID(), arguments: { operationId, ...(pathParams ? { pathParams } : {}), ...more } }) as Promise<any>;
    const files = async () => (await db.select({ id: assets.id }).from(assets).where(eq(assets.companyId, companyId))).length;
    const comments = "GET /api/issues/{id}/comments";
    // Without the thread nothing changes: an ordinary answer is saved, asked for or because it is long.
    await db.insert(issueComments).values([w.thread, work].map((issueId) => ({ companyId, issueId, authorAgentId: w.adasAgent, authorType: "agent" as const, body: `${"notes é ".repeat(5_000)} the end` })));
    expect.soft(await api("save_api_response", comments, { id: work })).toHaveProperty("artifact.artifactId");
    expect.soft(await api("call_api", comments, { id: work })).toHaveProperty("artifact.artifactId");

    // From the ordinary run the thread is not there at all.
    expect.soft(await api("call_api", comments, { id: w.thread })).toMatchObject({ ok: false, status: 404 });
    authority = await working(w.thread);
    const attachment = await attach(w.thread, `${w.secret} file`);
    const before = await files();
    for (const [operationId, pathParams, more] of [[comments, { id: w.thread }], ["GET /api/issues/{id}", { id: w.thread }], ["GET /api/heartbeat-runs/{runId}", { runId: w.threadRun }],
      ["GET /api/assets/{assetId}/content", { assetId: attachment }], ["GET /api/agents/me/primary-agent-links", undefined],
      ["GET /api/companies/{companyId}/search", { companyId }, { query: { q: w.secret } }]] as Array<[string, Record<string, string>?, Record<string, unknown>?]>) {
      const saved = await api("save_api_response", operationId, pathParams, more);
      expect.soft({ operationId, ok: saved.ok, status: saved.status, error: saved.error, artifact: "artifact" in saved, thread: holds(JSON.stringify(saved)) })
        .toEqual({ operationId, ok: false, status: 200, error: "private_thread_response_not_savable", artifact: false, thread: false });
    }
    // The long answer: its beginning and the way to read the rest, page by page, and all of it is there.
    const long = await api("call_api", comments, { id: w.thread });
    expect.soft({ ok: long.ok, artifact: "artifact" in long, preview: typeof long.preview, guidance: String(long.guidance) }).toEqual({ ok: true, artifact: false, preview: "string", guidance: expect.stringContaining("responseText") });
    let text = "", offsetBytes: number | null = 0;
    while (offsetBytes !== null) {
      const page: any = await api("call_api", comments, { id: w.thread }, { responseText: { offsetBytes } });
      expect(page).toMatchObject({ ok: true });
      expect(page).not.toHaveProperty("artifact");
      text += page.data;
      offsetBytes = page.responseText.nextOffsetBytes;
    }
    expect.soft({ words: text.includes(w.secret), end: text.includes("the end"), rows: Array.isArray(JSON.parse(text)) }).toEqual({ words: true, end: true, rows: true });
    // A short answer about the thread reads as before.
    expect.soft(await api("call_api", "GET /api/issues/{id}", { id: w.thread })).toMatchObject({ ok: true, data: { id: w.thread } });
    expect.soft(await files()).toBe(before);
    const ben = await call(await signedIn(w.ben), `/api/issues/${w.thread}/comments`);
    expect.soft({ status: ben.status, thread: holds(ben.text) }).toEqual({ status: 404, thread: false });
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, w.thread));
  }, 60_000);

  it("the person's agent reads the thread only in a run on that thread: not in another run, not from their chat, not with a key alone", async () => {
    const { db } = server, { companyId } = w, search = `/api/companies/${companyId}/search?q=${encodeURIComponent("Quillfeather")}&scope=all`;
    const key = async (agentId: string, userId: string) => {
      const token = `agent-${randomUUID()}`;
      await db.insert(agentApiKeys).values({ companyId, agentId, name: "Made-up key", keyHash: sha256(token), responsibleUserId: userId });
      return { authorization: `Bearer ${token}` };
    };
    const chat = await adasChat();
    const here = await run(w.thread, "running"), elsewhere = await run(w.ordinary, "running"), inChat = await run(chat, "running");
    const theirs = await run(w.thread, "running", { agentId: w.worker });
    const reads = async (reader: Reader) => {
      const roads = { task: `/api/issues/${w.thread}`, comments: `/api/issues/${w.thread}/comments`, run: `/api/heartbeat-runs/${w.threadRun}`,
        list: `/api/companies/${companyId}/issues?view=compact&limit=200`, search };
      const seen: Record<string, boolean> = {};
      for (const [road, path] of Object.entries(roads)) seen[road] = holds((await call(reader, path)).text);
      return seen;
    };
    const all = { task: true, comments: true, run: true, list: true, search: true };
    const none = { task: false, comments: false, run: false, list: false, search: false };
    const byKey = await key(w.adasAgent, w.ada);
    // The same agent, one right after the other: a list read in the thread's run is not handed to the next one.
    expect.soft({ from: "the thread", ...await reads(asAgent(w.adasAgent, here, w.ada)) }).toEqual({ from: "the thread", ...all });
    expect.soft({ from: "another task", ...await reads(asAgent(w.adasAgent, elsewhere, w.ada)) }).toEqual({ from: "another task", ...none });
    expect.soft({ from: "the person's chat", ...await reads(asAgent(w.adasAgent, inChat, w.ada)) }).toEqual({ from: "the person's chat", ...none });
    expect.soft({ from: "a key in the thread's run", ...await reads({ ...byKey, "x-paperclip-run-id": here }) }).toEqual({ from: "a key in the thread's run", ...all });
    expect.soft({ from: "a key alone", ...await reads(byKey) }).toEqual({ from: "a key alone", ...none });
    expect.soft({ from: "a key that names another agent's run", ...await reads({ ...byKey, "x-paperclip-run-id": theirs }) }).toEqual({ from: "a key that names another agent's run", ...none });
    // A run that is over opens nothing: its id stands in the agent's own list of runs, and its token outlives it.
    expect.soft({ from: "a finished run's token", ...await reads(asAgent(w.adasAgent, w.threadRun, w.ada)) }).toEqual({ from: "a finished run's token", ...none });
    expect.soft({ from: "a key that names a finished run", ...await reads({ ...byKey, "x-paperclip-run-id": w.threadRun }) }).toEqual({ from: "a key that names a finished run", ...none });
    // The same for the server's own work, which names a run and says nothing of a thread: the stored run decides, in one company, while it is going.
    const inside = async (runId: string | null, more: Record<string, unknown> = {}) => {
      const actor = { type: "agent" as const, source: "agent_jwt" as const, companyId, agentId: w.adasAgent, runId, onBehalfOfUserId: w.ada, ...more };
      const decided = await authorizationService(db).decide({ actor, action: "issue:read", resource: { type: "issue", companyId, issueId: w.thread } });
      const listed = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.id, w.thread), await issueReadSqlCondition(db, actor)));
      return [decided.allowed, listed.length === 1];
    };
    expect.soft({ here: await inside(here), elsewhere: await inside(elsewhere), finished: await inside(w.threadRun), none: await inside(null), anothers: await inside(theirs) })
      .toEqual({ here: [true, true], elsewhere: [false, false], finished: [false, false], none: [false, false], anothers: [false, false] });
    // It still sees its ordinary private work there, and the person sees the thread as before.
    expect.soft((await call(asAgent(w.adasAgent, inChat, w.ada), `/api/issues/${w.ordinary}`)).status).toBe(200);
    expect.soft(holds((await call(await signedIn(w.ada), `/api/issues/${w.thread}/comments`)).text)).toBe(true);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.id, [here, elsewhere, inChat, theirs]));
  }, 60_000);

  it("a call to an app made in the thread's run is in no list outside that run, and a connection can still be asked for there", async () => {
    const { db } = server, { companyId, adasAgent } = w;
    const chat = await adasChat();
    const here = await run(w.thread, "running"), inChat = await run(chat, "running");
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: adasAgent, membershipRole: "member", status: "active" }).onConflictDoNothing();
    // Both may read the lists of calls: a new agent gets these rights with its others.
    await db.insert(principalPermissionGrants).values(([["agent", adasAgent], ["user", w.ada]] as const).flatMap(([principalType, principalId]) =>
      (["tools:view_audit", "tools:manage_connections"] as const).map((permissionKey) => ({ companyId, principalType, principalId, permissionKey }))));
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: "notes", name: "Notes", type: "mcp_http", status: "active" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Notes", uid: `notes/${randomUUID()}`, transport: "mcp_remote", authKind: "none",
      credentialPolicy: "shared", status: "active", enabled: true, healthStatus: "ok", config: { url: "http://127.0.0.1:9/mcp" } }).returning();
    const connectionId = connection!.id, toolName = "write_note";
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", status: "active", isDefault: true });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId, entryKind: "tool", name: toolName, toolName, title: toolName, status: "active", riskLevel: "write",
      isReadOnly: false, versionHash: randomUUID(), schemaHash: randomUUID() });
    // Ada answers before each call: the calls below are logged and wait for her, and none leaves the server.
    await db.insert(toolPolicies).values({ companyId, name: "Ask first", policyType: "require_approval", enabled: true, selectors: { connectionId } });
    const words = { [here]: `${w.secret} for an app`, [inChat]: `Lunch notes ${randomUUID()}` };
    for (const [runId, issueId] of [[here, w.thread], [inChat, chat]] as const) {
      const session = await call(asAgent(adasAgent, runId, w.ada), "/api/tool-gateway/sessions", { companyId, agentId: adasAgent, runId, issueId });
      expect(session.status, session.text).toBe(201);
      const gateway = { "x-paperclip-tool-gateway-token": session.json.token };
      const listed = await call(gateway, "/api/tool-gateway/tools");
      const tool = (listed.json.tools ?? listed.json).find((entry: { connectionId?: string }) => entry.connectionId === connectionId);
      expect(tool, listed.text).toBeDefined();
      const made = await call(gateway, "/api/tool-gateway/tools/call", { tool: tool.name, parameters: { text: words[runId] } });
      expect(made.text).toContain("actionRequestId");
    }
    const lists = (runId: string) => ({ "a run's calls": `/api/companies/${companyId}/tools/runs/${runId}/decisions`, "a connection's calls": `/api/tool-connections/${connectionId}/activity?limit=100`,
      "all calls": `/api/tool-gateway/audit?companyId=${companyId}`, "calls that wait": `/api/companies/${companyId}/tools/action-requests` });
    const shown = async (reader: Reader, runId: string) => Object.fromEntries(await Promise.all(Object.entries(lists(runId)).map(async ([name, path]) => {
      const answer = await call(reader, path);
      return [name, answer.text.includes(words[runId]!) || (runId === here && holds(answer.text)) || (runId === inChat && answer.text.includes(chat))];
    })));
    const all = { "a run's calls": true, "a connection's calls": true, "all calls": true, "calls that wait": true };
    const none = { "a run's calls": false, "a connection's calls": false, "all calls": false, "calls that wait": false };
    const fromThread = asAgent(adasAgent, here, w.ada), fromChat = asAgent(adasAgent, inChat, w.ada);
    expect.soft({ of: "the thread's call, in the thread", ...await shown(fromThread, here) }).toEqual({ of: "the thread's call, in the thread", ...all });
    expect.soft({ of: "the thread's call, from the chat", ...await shown(fromChat, here) }).toEqual({ of: "the thread's call, from the chat", ...none });
    expect.soft({ of: "the chat's call, from the chat", ...await shown(fromChat, inChat) }).toEqual({ of: "the chat's call, from the chat", ...all });
    expect.soft({ of: "the thread's call, for Ada", ...await shown(await signedIn(w.ada), here) }).toMatchObject({ of: "the thread's call, for Ada", "a run's calls": true });

    // The mail of a task is asked for by the same rule. A finished run's token is refused before that.
    const mail = async (reader: Reader) => (await call(reader, `/api/companies/${companyId}/email/tasks/${w.thread}`)).status;
    expect.soft({ thread: await mail(fromThread), chat: await mail(fromChat), finished: await mail(asAgent(adasAgent, w.threadRun, w.ada)) }).toEqual({ thread: 200, chat: 403, finished: 401 });

    // The agent asks for a connection in the thread as in any other task.
    const runtime = createRuntimeToolsToken({ companyId, agentId: adasAgent, runId: here, responsibleUserId: w.ada })!;
    const asked = await call({ authorization: `Bearer ${runtime.token}` }, "/runtime-tools/connections/request", { service: `connection:${connectionId}`, connectionId, toolNames: [toolName] });
    expect.soft({ status: asked.status, asked: typeof asked.json?.interactionId }, asked.text).toEqual({ status: 200, asked: "string" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.id, [here, inChat]));
  }, 60_000);

  it("an agent that listens to the company's live events with its key hears its ordinary private runs, and nothing of a run on the thread", async () => {
    const token = `agent-${randomUUID()}`, { db } = server;
    await db.insert(agentApiKeys).values({ companyId: w.companyId, agentId: w.adasAgent, name: "Made-up key", keyHash: sha256(token), responsibleUserId: w.ada });
    const here = await run(w.thread, "running"), elsewhere = await run(w.ordinary, "running");
    const http = createServer(), sockets = setupLiveEventsWebSocketServer(http, db, { deploymentMode: "authenticated" });
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    const socket = new WebSocket(`ws://127.0.0.1:${(http.address() as AddressInfo).port}/api/companies/${w.companyId}/events/ws`, { headers: { authorization: `Bearer ${token}` } });
    let heard = "";
    socket.on("message", (bytes) => { heard += bytes.toString(); });
    try {
      await once(socket, "open");
      for (const [runId, chunk] of [[here, w.secret], [elsewhere, w.plain]] as const) {
        publishLiveEvent({ companyId: w.companyId, type: "heartbeat.run.log", payload: { runId, agentId: w.adasAgent, chunk } });
        publishLiveEvent({ companyId: w.companyId, type: "heartbeat.run.status", payload: { runId, agentId: w.adasAgent, status: "running" } });
      }
      // The ordinary run was published last: once it is here, the thread's would have been too.
      await expect.poll(() => heard.includes(w.plain), { timeout: 10_000 }).toBe(true);
      expect(heard.includes(w.secret) || heard.includes(here) || heard.includes(w.thread)).toBe(false);
    } finally {
      socket.terminate();
      for (const client of sockets.clients) client.terminate();
      http.close();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.id, [here, elsewhere]));
    }
  }, 60_000);

  it("an agent that is no longer the person's main agent does not see its old task list for some seconds more", async () => {
    const { db } = server, { companyId } = w;
    const next = randomUUID();
    const spare = async (id: string, name: string) => {
      await db.insert(agents).values({ companyId, id, name, createdByUserId: w.ada, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
      return id;
    };
    await spare(next, "Ada's next agent");
    const link = randomUUID();
    await db.insert(primaryAgentLinks).values({ id: link, companyId, userId: w.ada, primaryAgentId: w.adasAgent, peerServer: ORIGIN, peerCompanyId: randomUUID(), peerUserId: w.ada,
      checkedAt: new Date(), localIssuer: ORIGIN });
    await db.update(issues).set({ originId: link }).where(eq(issues.id, w.thread));
    const ada = await signedIn(w.ada), ivy = await signedIn(w.ivy);
    for (const [way, change] of [
      ["an instance admin sets another", () => call(ivy, `/api/companies/${companyId}/primary-agents/${w.ada}`, { primaryAgentId: next }, "PUT")],
      ["the person leaves the agent", (agentId: string) => call(ada, `/api/companies/${companyId}/resource-memberships/me/agents/${agentId}`, { state: "left" }, "PUT")],
    ] as Array<[string, (agentId: string) => ReturnType<typeof call>]>) {
      const former = await spare(randomUUID(), `Ada's agent before: ${way}`);
      await db.update(userCompanyPreferences).set({ primaryAgentId: former }).where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, w.ada)));
      await db.update(primaryAgentLinks).set({ primaryAgentId: former, endedAt: null, endedReason: null }).where(eq(primaryAgentLinks.id, link));
      await db.update(issues).set({ assigneeAgentId: former }).where(eq(issues.id, w.thread));
      const work = await task({ title: "Work of the former agent", assigneeAgentId: former });
      const reader = asAgent(former, await run(w.thread, "running", { agentId: former }), w.ada);
      const list = async () => {
        const response = await fetch(`${server.apiUrl}/api/companies/${companyId}/issues?view=compact&limit=200`, { headers: reader });
        const text = await response.text();
        return { status: response.status, cache: response.headers.get("x-paperclip-request-cache"), thread: text.includes(w.thread), work: text.includes(work) };
      };
      expect.soft({ way, ...await list() }).toEqual({ way, status: 200, cache: "miss", thread: true, work: true });
      expect.soft({ way, ...await list() }).toEqual({ way, status: 200, cache: "hit", thread: true, work: true });
      const changed = await change(former);
      expect.soft({ way, status: changed.status, body: changed.status === 200 ? "" : changed.text }).toEqual({ way, status: 200, body: "" });
      expect.soft({ way, ...await list() }).toEqual({ way, status: 200, cache: "miss", thread: false, work: true });
      if (way !== "an instance admin sets another") continue;

      // A list that was begun before the change and ends after it is not kept for the next question.
      await db.update(userCompanyPreferences).set({ primaryAgentId: former }).where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, w.ada)));
      await db.update(primaryAgentLinks).set({ primaryAgentId: former, endedAt: null, endedReason: null }).where(eq(primaryAgentLinks.id, link));
      await db.update(issues).set({ assigneeAgentId: former }).where(eq(issues.id, w.thread));
      __clearIssueListResponseCacheForTests();
      let begun!: ReturnType<typeof list>;
      await db.transaction(async (tx) => {
        await tx.execute(sql`lock table issue_labels in access exclusive mode`);
        begun = list();
        const until = Date.now() + 20_000;
        for (;;) {
          const waiting = await tx.execute(sql`select 1 from pg_locks where not granted and relation = 'issue_labels'::regclass`);
          if (waiting.length > 0) break;
          if (Date.now() > until) throw new Error("The list did not reach the labels");
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        expect.soft((await change(former)).status).toBe(200);
      });
      // Its rows were read before the change, what is said about them after it: the thread is in the answer neither way.
      expect.soft({ way: "the open one itself", ...await begun }).toEqual({ way: "the open one itself", status: 200, cache: "miss", thread: false, work: true });
      expect.soft({ way: "begun before", ...await list() }).toEqual({ way: "begun before", status: 200, cache: "miss", thread: false, work: true });
    }
  }, 60_000);
});

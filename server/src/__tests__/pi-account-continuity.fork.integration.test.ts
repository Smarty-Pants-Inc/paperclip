// Run the real admission, runnerd, checkpoint publication and resume path.
// The loopback provider speaks the thread protocol and records what runnerd
// actually opened. A fresh thread, even with a handoff prompt, cannot pass.
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, environments, heartbeatRuns, instanceSettings,
  instanceUserRoles, issueComments, issues } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { writeSelectionCatalog } from "./helpers/selection-catalog.js";

const homeModel = "claude-alpine", visitModel = "gpt-summit";
const original = { ...process.env };
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
let catalogId: string, localId: string;
const userId = randomUUID(), companyId = randomUUID();
let cookie: string;

beforeAll(async () => {
  const home = await mkdtemp(join(tmpdir(), "pi-switch-"));
  Object.assign(process.env, {
    PAPERCLIP_HOME: home, PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
  });
  server = await startRunnerApiTestServer({ humanSessions: true });
  const { db } = server;
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: userId + "@example.test",
    emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId });
  await db.insert(companies).values({ id: companyId, name: "Summit", issuePrefix: "SUM", defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", membershipRole: "owner", status: "active" });
  cookie = await server.humanSession(userId);
  await db.insert(instanceSettings).values({}).onConflictDoNothing();
  await db.insert(environments).values({ name: "Local", driver: "local" }).onConflictDoNothing();
  const [local] = await db.select().from(environments).where(eq(environments.driver, "local"));
  const [catalog] = await db.insert(environments).values({ name: "Selection catalog", driver: "sandbox" }).returning();
  localId = local!.id;
  catalogId = catalog!.id;
  await writeSelectionCatalog(home, [visitModel], [homeModel]);
  process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify({ [localId]: home, [catalogId]: home });
}, 120_000);

afterAll(async () => {
  await server?.close();
  for (const key of Object.keys(process.env)) if (!(key in original)) delete process.env[key];
  Object.assign(process.env, original);
});

async function exercise(rotate: boolean) {
  const { db, apiUrl, root } = server;
  const issueId = randomUUID(), agentId = randomUUID(), proxy = join(root, agentId);
  const opened: { method: string; thread: string }[] = [];
  let thread = "", turn = "", result: unknown;
  const gateway = createServer(async (req, res) => {
    if (req.url?.endsWith("/models")) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ data: [{ id: req.url.includes("messages") ? homeModel : visitModel }] }));
      return;
    }
    let body = "";
    for await (const chunk of req) body += chunk;
    const { method, params, id } = JSON.parse(body);
    const out: unknown[] = [];
    if (method === "initialize") {
      out.push({ id, result: { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "test" } } });
    } else if (method === "thread/start" || method === "thread/resume") {
      thread = method === "thread/resume" ? params.threadId : randomUUID();
      opened.push({ method, thread });
      out.push({ id, result: { thread: { id: thread, sessionId: thread, cwd: params.cwd }, model: params.model } });
    } else if (method === "turn/start") {
      turn = randomUUID();
      out.push({ id, result: { turn: { id: turn, status: "inProgress" } } },
        { method: "turn/started", params: { threadId: thread, turn: { id: turn } } },
        { method: "item/tool/call", id: "finish", params: { threadId: thread, turnId: turn,
          callId: randomUUID(), tool: "paperclip_finish", arguments: result } });
    } else if (id === "finish") {
      out.push({ method: "warning", params: { threadId: thread, turnId: turn, code: "pi_session_checkpoint",
        message: 'pi_session_checkpoint: {"state":"none"}' } },
        { method: "turn/completed", params: { threadId: thread, turn: { id: turn, status: "completed" } } });
    } else if (id !== undefined) out.push({ id, result: {} });
    res.end(JSON.stringify(out));
  });
  gateway.listen(0, "127.0.0.1");
  await once(gateway, "listening");
  const address = gateway.address();
  if (!address || typeof address === "string") throw new Error("Missing provider address");
  const url = "http://127.0.0.1:" + address.port;
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
  async function api(path: string, method: string, data?: object) {
    const response = await fetch(apiUrl + "/api" + path, { method, headers: { cookie, origin: apiUrl, "content-type": "application/json" },
      body: data && JSON.stringify(data) });
    if (!response.ok) throw new Error(method + " " + path + ": " + response.status);
    return response.json();
  }
  async function connect(protocol: "messages" | "responses", connectionId?: string) {
    const provider = protocol === "messages" ? "anthropic" : "openai";
    const ids = await api("/companies/" + companyId + "/ai-connections", "POST", {
      connectionId, provider, name: protocol + "-" + agentId, ownership: "shared", method: "api_key", allAgents: true, apiKey: randomUUID(),
      routing: { kind: "gateway", protocol, baseUrl: url + "/" + protocol, models: [{ id: protocol === "messages" ? homeModel : visitModel }] },
    });
    return { mode: "shared", provider, method: "api_key", connectionId: ids.connectionId, grantId: ids.grantId };
  }
  async function launch(execution: NativeExecutionInput) {
    const { runId } = execution.binding;
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const contract = execution.completionContract.contract;
    const version = 1;
    result = { schema: `paperclip.run_result.v${version}`, reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
        criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })) },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] };
    const runnerInstanceId = run!.runnerInstanceId!, normalizedSessionId = execution.session.normalizedSessionId!;
    return createNativeSessionBackend(execution, { runnerInstanceId, codexTransportFactory: recovery => {
      const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: execution.provider.model ?? undefined,
        codexCommand: proxy, runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [], stateDirectory: join(root, normalizedSessionId),
        lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
        providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
        prpIdentity: { runnerInstanceId, environmentLeaseId: execution.binding.executionWorkspaceId!, runId, normalizedSessionId,
          turnId: "turn-" + runId, itemId: "item-" + runId },
        controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
      });
      transports.push(bundle);
      return bundle.transport;
    } });
  }
  const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
    const backend = launch(execution);
    return {
      descriptor: async () => (await backend).descriptor(),
      openSession: async input => (await backend).openSession(input),
      recoverSession: async (session, opts) => (await backend).recoverSession!(session, opts),
    };
  } });
  async function send(body: string) {
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    const commentId = randomUUID();
    await db.insert(issueComments).values({ companyId, issueId, id: commentId, authorType: "user", authorUserId: userId,
      body, clientRequestId: randomUUID() });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId },
      contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    for (const bundle of transports.splice(0)) await bundle.transport.close();
    const rows = await api("/issues/" + issueId + "/runs?requestCommentIds=" + commentId, "GET");
    expect(rows).toHaveLength(1);
    const actual = await api("/heartbeat-runs/" + rows[0].runId, "GET");
    console.info("turn", actual.id, actual.status, actual.nativeSessionId, actual.contextSnapshot?.aiSelection?.source, opened.at(-1));
    expect(actual.status, actual.error).toBe("succeeded");
    return actual;
  }
  async function save(choice: object | null) {
    // As in the dispatch suite the catalog host and the local test host use
    // the same pack. Both save and dispatch authorize the real binding.
    await db.update(agents).set({ defaultEnvironmentId: catalogId }).where(eq(agents.id, agentId));
    await api("/issues/" + issueId, "PATCH", { assigneeAdapterOverrides: choice });
    await db.update(agents).set({ defaultEnvironmentId: localId }).where(eq(agents.id, agentId));
  }
  try {
    await writeFile(proxy, `#!${process.execPath}
const lines = require("node:readline").createInterface({ input: process.stdin });
(async () => {
  for await (const body of lines) {
    const response = await fetch("${url}", { method: "POST", body });
    for (const frame of await response.json()) console.log(JSON.stringify(frame));
  }
})();`, { mode: 0o700 });
    const home = await connect("messages"), visit = await connect("responses");
    await db.insert(agents).values({ id: agentId, companyId, name: "Climber", role: "engineer", status: "active",
      defaultEnvironmentId: localId, adapterType: "paperclip_runner", runtimeConfig: { aiConnection: home },
      adapterConfig: { provider: "pi_rpc", model: "paperclip/" + homeModel, piRpcThinkingLevel: "xhigh", lifecycleMode: "per_turn" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the route", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, createdByUserId: userId });
    const first = await send("Start");
    await save({ aiConnection: visit, adapterConfig: { model: "paperclip/" + visitModel, piRpcThinkingLevel: "high" } });
    const second = await send("Visit");
    if (rotate) expect(await connect("messages", home.connectionId)).toEqual(home);
    await save(null);
    const third = await send("Return");
    const turns = [first, second, third];
    expect(turns.map(t => t.contextSnapshot.aiSelection.connectionId)).toEqual([home.connectionId, visit.connectionId, home.connectionId]);
    expect(turns.map(t => t.contextSnapshot.aiSelection.level)).toEqual(["xhigh", "high", "xhigh"]);
    expect(turns.map(t => t.contextSnapshot.aiSelection.personPick?.act)).toEqual([undefined, "pick", "reset"]);
    expect(opened.map(t => t.method)).toEqual(["thread/start", "thread/resume", rotate ? "thread/start" : "thread/resume"]);
    expect(second.nativeSessionId).toBe(first.nativeSessionId);
    expect(opened[1]!.thread).toBe(opened[0]!.thread);
    expect(third.nativeSessionId === first.nativeSessionId).toBe(!rotate);
    expect(opened[2]!.thread === opened[0]!.thread).toBe(!rotate);
  } finally {
    for (const bundle of transports) await bundle.transport.close();
    gateway.closeAllConnections();
    gateway.close();
  }
}

it("resumes one Pi thread across a person's gateway choice and reset", () => exercise(false), 120_000);
it("carries on the visit but starts fresh after the default credential rotates", () => exercise(true), 120_000);

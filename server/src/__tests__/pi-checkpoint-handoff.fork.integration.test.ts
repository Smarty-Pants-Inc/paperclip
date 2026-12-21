// Two isolated boards. Only the external Pi protocol endpoint is local: real heartbeat,
// runnerd, PRP normalization, session publication, next launch and board read-back.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues, projects,
  toolApplications, toolConnections } from "@paperclipai/db";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { heartbeatService } from "../services/heartbeat.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { accessService } from "../services/access.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const source = "paperclip/example-large", target = "paperclip/example-small";
const refused = "pi_native_checkpoint_identity_unverified";
const words = "Your message wasn't sent. Pi can't verify the saved checkpoint.";
const schemaVersion = 1;
const opaque = { state: "opaque", provider: "openai", api: "openai-responses", model: "example-large",
  baseUrl: "http://127.0.0.1:40123/api" };

describe.each(["checkpoint", "upgrade"])("Pi session on the %s board", (board) => {
  const companyId = randomUUID();
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: ReturnType<typeof createIsolatedTestHome>;
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const userId = randomUUID();
  let cookie: string;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    process.env.PAPERCLIP_HOME = home.home;
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    await server.db.insert(companies).values({ id: companyId, name: "Checkpoints", issuePrefix: "CHK" });
    await server.db.insert(authUsers).values({ id: userId, name: "Owner", email: "owner@example.test",
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await server.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await accessService(server.db).ensureRoleDefaultGrants(companyId, userId, "owner", userId);
    cookie = await server.humanSession(userId);
  }, 120_000);
  afterAll(async () => {
    await server?.close();
    home?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
  });

  async function exercise(report: unknown, options: {
    refuse?: boolean; sameModel?: boolean; sameRoute?: boolean; legacy?: boolean; large?: boolean; fresh?: boolean;
    chat?: boolean; damaged?: boolean;
  } = {}) {
    const runtimeRoot = server.root;
    const { db, apiUrl } = server;
    const issueId = randomUUID(), agentId = randomUUID(), connectionId = randomUUID(), other = randomUUID();
    const proxy = join(runtimeRoot, issueId);
    const projectId = randomUUID(), toolOnly = randomUUID();
    let toolRead = false;
    const sent: string[] = [];
    const methods: string[] = [];
    const reads: string[] = [];
    let previousRun = "";
    let authority: PaperclipRunnerToolAuthority;
    let result: unknown;
    let threadId = "", turnId = "";
    let refuse = false;
    const gateway = createServer(async (req, res) => {
      let line = "";
      for await (const chunk of req) line += chunk;
      const { method, id, params } = JSON.parse(line);
      const frames: unknown[] = [];
      if (method === "initialize") {
        frames.push({ id, result: { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "test" } } });
      } else if (method === "thread/start" || method === "thread/resume") {
        methods.push(method);
        if (method === "thread/resume" && refuse) {
          frames.push({ id, error: { code: -32000, message: words, data: { providerFailure: {
            schema: `paperclip.provider-failure.v${schemaVersion}`, provider: "pi_rpc", phase: "startup",
            category: "invalid_request", retryability: "requires_action", providerCode: refused, message: words } } } });
        } else {
          threadId = params.threadId ?? randomUUID();
          frames.push({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params.cwd }, model: params.model } });
        }
      } else if (method === "turn/start") {
        const envelope = JSON.parse(params.input[0].text);
        const prompt: string = envelope.task?.prompt ?? envelope.events;
        sent.push(prompt);
        turnId = randomUUID();
        if (options.large && !previousRun) {
          const read = await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
            operationId: "GET /api/projects/{id}", pathParams: { id: projectId },
          } });
          toolRead = JSON.stringify(read).includes(toolOnly);
        }
        // Search is not installed here. Take the fallback with the new run's
        // actual tool authority, using only the IDs and routes in the prompt.
        if (previousRun && prompt?.includes("search_traces_unavailable")) {
          const runId = prompt.split("\n")[0]?.match(/([\da-f-]{36})[,.]/)?.[1];
          for (const [operationId, kind] of prompt.matchAll(/GET \/api\/heartbeat-runs\/\{runId\}\/(events|log)/g)) {
            const reply = await authority.execute({ tool: "call_api", callId: randomUUID(),
              arguments: { operationId, pathParams: { runId } } }) as { ok: boolean; status: number };
            console.info("record read", operationId, runId, reply.status);
            if (reply.ok && reply.status === 200 && runId === previousRun) reads.push(kind!);
          }
        }
        frames.push({ id, result: { turn: { id: turnId, status: "inProgress" } } },
          { method: "turn/started", params: { threadId, turn: { id: turnId } } },
          { method: "item/tool/call", id: "finish", params: { threadId, turnId, callId: randomUUID(),
            tool: "paperclip_finish", arguments: result } });
      } else if (id === "finish") {
        if (report) {
          const checkpoint = sent.length === 1 ? report : { state: "none" };
          const body = options.damaged && sent.length === 1 ? '{"state":"readable"' : JSON.stringify(checkpoint);
          frames.push({ method: "warning", params: { threadId, turnId, code: "pi_session_checkpoint",
            message: "pi_session_checkpoint: " + body } });
        }
        frames.push({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
      } else if (id !== undefined) frames.push({ id, result: {} });
      res.end(JSON.stringify(frames));
    });
    gateway.listen(0, "127.0.0.1");
    await once(gateway, "listening");
    const address = gateway.address();
    if (!address || typeof address === "string") throw new Error("No loopback port");
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    try {
      await writeFile(proxy, `#!${process.execPath}
const lines = require("node:readline").createInterface({ input: process.stdin });
(async () => {
  for await (const body of lines) {
    const response = await fetch("http://127.0.0.1:${address.port}", { method: "POST", body });
    for (const frame of await response.json()) console.log(JSON.stringify(frame));
  }
})();`, { mode: 0o700 });
      if (options.legacy) {
        const applicationId = randomUUID();
        await db.insert(toolApplications).values({ companyId, id: applicationId, name: "Old gateway", type: "mcp_http" });
        await db.insert(toolConnections).values({ companyId, id: connectionId, applicationId, uid: "ai-" + connectionId,
          name: "Old connection", connectionPurpose: "ai", transport: "runtime_auth",
          config: { ai: { provider: "openai", routing: { kind: "gateway", protocol: "responses" } } } });
      }
      await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "active",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: target, lifecycleMode: "per_turn" } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Switch models", status: "in_progress",
        ...(options.chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" } : {}),
        assigneeAgentId: agentId, responsibleUserId: userId, createdByUserId: userId });
      const fact = randomUUID();
      await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, body: "Remember " + fact });
      if (options.large) {
        await db.insert(projects).values({ id: projectId, companyId, name: "Other project", description: toolOnly });
        await db.insert(issueComments).values(Array.from({ length: 15 }, (_, i) => ({
          companyId, issueId, authorUserId: userId, body: i + "é".repeat(3_000),
        })));
      }
      async function launch(execution: NativeExecutionInput) {
        const { runId } = execution.binding;
        authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, apiUrl, storage: server.storage });
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const contract = execution.completionContract.contract;
        result = { schema: `paperclip.run_result.v${schemaVersion}`, reportedWorkDisposition: "done", summary: "Checked.",
          completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
            criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] };
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: execution.provider.model ?? undefined,
            codexCommand: proxy, runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
            stateDirectory: join(runtimeRoot, execution.session.normalizedSessionId!),
            lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
            providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!,
              runId, normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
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
      async function send(visit: boolean) {
        const model = visit || options.sameModel ? source : target;
        const personPick = { act: visit ? "pick" : "reset", userId, at: new Date().toISOString() };
        // Supply the admitted selection at the heartbeat boundary. The list and
        // the settings mutation have separate coverage; no managed account runs.
        const aiSelection = { model, source: visit ? "person_pick" : "agent_default", personPick,
          connectionId: visit || options.sameRoute ? connectionId : other,
          protocol: visit || options.sameRoute || options.sameModel ? "responses" : "messages" };
        await db.update(issues).set({ status: "in_progress", completedAt: null,
          assigneeAdapterOverrides: { adapterConfig: { model } } }).where(eq(issues.id, issueId));
        const commentId = randomUUID();
        await db.insert(issueComments).values({ companyId, issueId, id: commentId, authorType: "user", authorUserId: userId,
          body: visit ? "Check the notes" : "Continue", clientRequestId: randomUUID() });
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId },
          contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
            ...(options.chat ? { conversationSessionGeneration: 0 } : {}),
            ...(visit && options.legacy ? { aiConnection: { connectionId } } : { aiSelection }),
            ...(!visit && options.fresh ? { forceFreshSession: true } : {}) } });
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
        for (const bundle of transports.splice(0)) await bundle.transport.close();
        const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
          eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
        const run = runs.at(-1)!;
        console.info("launch", board, issueId, run.id, run.status, run.errorCode, run.nativeSessionId, methods, sent.length);
        const response = await fetch(`${apiUrl}/api/agents/${agentId}/task-sessions`, { headers: { cookie } });
        expect(response.status).toBe(200);
        const rows = await response.json() as { taskKey: string; sessionParamsJson: Record<string, unknown> }[];
        const saved = rows.find(row => row.taskKey === issueId)?.sessionParamsJson;
        return { run, saved, count: runs.length };
      }
      const prior = await send(true);
      expect(prior.run.status, prior.run.error ?? undefined).toBe("succeeded");
      expect(prior.saved?.sessionId).toBe(prior.run.nativeSessionId);
      previousRun = prior.run.id;
      if (report) expect.soft(prior.saved?.paperclipPiCheckpoint).toMatchObject({
        ...(options.damaged ? { state: "unknown" } : report), reportedByRunId: prior.run.id,
      });
      if (options.legacy) {
        expect(prior.run.contextSnapshot).not.toHaveProperty("aiSelection");
        expect(prior.run.contextSnapshot?.aiConnection).toMatchObject({ connectionId });
      }
      if (options.refuse) {
        refuse = true;
        const stopped = await send(false);
        expect(stopped.run.status).toBe("failed");
        expect(stopped.run.error).toContain(words);
        expect(stopped.saved?.paperclipPiCheckpoint).toMatchObject({ state: "opaque" });
        expect(stopped.run.errorCode).toBe("native_checkpoint_resume_refused");
        expect(methods).toEqual(["thread/start", "thread/resume"]);
        expect(stopped.saved?.sessionId).toBe(prior.run.nativeSessionId);
        expect(stopped.count).toBe(2);
        previousRun = stopped.run.id;
        expect(sent).toHaveLength(1);
        refuse = false;
      }
      const next = await send(false);
      expect(next.run.status, next.run.error ?? undefined).toBe("succeeded");
      expect(next.count).toBe(options.refuse ? 3 : 2);
      expect(sent).toHaveLength(2);
      if (options.refuse) {
        expect(sent[1]?.split("\n")[0]).toContain(prior.run.id);
        expect(sent[1]?.split("\n")[0]).toContain(previousRun);
      }
      if (options.chat) {
        const thread = await fetch(`${apiUrl}/api/issues/${issueId}/comments`, { headers: { cookie } });
        expect(thread.status).toBe(200);
        const comments = await thread.json() as { metadata?: { sourceRunId?: string } }[];
        const markers = comments.filter(c => c.metadata?.sourceRunId === next.run.id);
        expect(markers).toHaveLength(1);
        expect(JSON.stringify(markers[0])).toContain("24 KB");
      }
      return { prior, next, methods, input: sent[1]!, fact, reads, toolOnly, toolRead };
    } finally {
      for (const bundle of transports) await bundle.transport.close();
      gateway.closeAllConnections();
      gateway.close();
    }
  }

  if (board === "checkpoint") {
    it("starts fresh on leaving an opaque checkpoint and leads with the earlier run", async () => {
      const { prior, next, methods, input, fact, reads, toolOnly, toolRead } = await exercise(opaque, { large: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
      expect(methods).toEqual(["thread/start", "thread/start"]);
      expect(input.split("\n")[0]).toContain("search_traces");
      expect(input.split("\n")[0]).toContain("run_id");
      expect(input).toContain(fact);
      expect(toolRead).toBe(true);
      expect(input).not.toContain(toolOnly);
      const handoff = input.split("\n\n")[0]!;
      console.info("handoff bytes", Buffer.byteLength(handoff), "prior", prior.run.id, "session", prior.run.nativeSessionId);
      expect(Buffer.byteLength(handoff)).toBeLessThanOrEqual(24_000);
      expect(handoff).toContain('"truncated":true');
      expect(next.run.runnerProfileJson?.sessionContinuity).toMatchObject({
        freshWithPriorConversation: true, reason: expect.stringContaining("24 KB"),
      });
      expect(reads).toEqual(["events", "log"]);
      expect(input).toContain(prior.run.nativeSessionId);
      expect(input).toContain(prior.run.id);
      expect(input.indexOf("search_traces")).toBeLessThan(input.indexOf(fact));
      expect(next.saved?.paperclipPiCheckpoint).toMatchObject({ state: "none", reportedByRunId: next.run.id });
    }, 120_000);
    it("names the bounded handoff in the owner's new chat session marker", async () => {
      const { prior, next } = await exercise(opaque, { chat: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
    }, 120_000);
    it("can carry a readable summary off the route", async () => {
      const { prior, next } = await exercise({ state: "readable" });
      expect(next.run.nativeSessionId).toBe(prior.run.nativeSessionId);
    }, 120_000);
    it("keeps the same model only on its original connection", async () => {
      const kept = await exercise(opaque, { sameModel: true, sameRoute: true });
      expect(kept.next.run.nativeSessionId).toBe(kept.prior.run.nativeSessionId);
      const moved = await exercise(opaque, { sameModel: true });
      expect(moved.next.run.nativeSessionId).not.toBe(moved.prior.run.nativeSessionId);
    }, 120_000);
  } else {
    it("does not treat a truncated readable report as permission to carry", async () => {
      const { prior, next } = await exercise({ state: "readable" }, { damaged: true, sameRoute: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
    }, 120_000);
    it("treats a session without a report that used Responses as bound", async () => {
      const { prior, next } = await exercise(null, { legacy: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
    }, 120_000);
    it("also opens an unrelated fresh session with the previous run review", async () => {
      const { prior, next, input, reads } = await exercise({ state: "readable" }, { fresh: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
      expect(input.split("\n")[0]).toContain(prior.run.id);
      expect(reads).toEqual(["events", "log"]);
    }, 120_000);
    it("does not resend a refused message and starts fresh on the next send", async () => {
      const { prior, next } = await exercise({ state: "none" }, { refuse: true, chat: true });
      expect(next.run.nativeSessionId).not.toBe(prior.run.nativeSessionId);
    }, 120_000);
  }
});

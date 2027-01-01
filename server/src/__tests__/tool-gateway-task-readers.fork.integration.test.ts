// test-budget:allow-standalone-db: exercise the real routes with real rows, sign-ins, keys and run tokens.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, or } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles, issues, principalPermissionGrants,
  toolGatewaySessions, toolMcpGateways, toolMcpGatewayTokens, toolProfiles,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { agentService } from "../services/agents.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { watchSecondConnections } from "./helpers/second-connections.fork.js";

// Fork: a tool session belongs to the task of its run, and a gateway with its client tokens to the tasks the gateway names. Who cannot
// open such a task changes neither, and every answer is the one for something that does not exist. What a caller may open is never
// assumed here: each case asks the task's own page first.
const ORIGIN = "https://gateways.example.test";
const ENV = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_ISSUE_PRIVACY_MODE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED"];

describe.skipIf(!recoveryPostgresSupport.supported)("tool sessions and gateway clients of a task, and who may open it", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let db: typeof server.db;
  const old = Object.fromEntries(ENV.map((key) => [key, process.env[key]]));
  type Caller = { name: string; headers: Record<string, string> };
  // The private work is Ada's. Ben manages tools, Olu owns the company, Ivy runs the instance; all four are members.
  let ada: Caller, ben: Caller, olu: Caller, ivy: Caller;
  const users = { ada: randomUUID(), ben: randomUUID(), olu: randomUUID(), ivy: randomUUID() };
  const companyId = randomUUID(), adasAgent = randomUUID(), bensAgent = randomUUID();
  const shared = randomUUID(), bensWork = randomUUID(), privateTask = randomUUID(), thread = randomUUID(), planningThread = randomUUID();
  const closed = [["a private task", privateTask], ["a link's thread", thread]] as const;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false"; // Four people sign in from one address.
    server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN });
    ({ db } = server);
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Gateways", issuePrefix: `G${companyId.slice(0, 6).toUpperCase()}` });
    for (const [name, id] of Object.entries(users)) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: name === "olu" ? "owner" : "operator", status: "active" });
    }
    await db.insert(instanceUserRoles).values({ userId: users.ivy, role: "instance_admin" });
    for (const [id, createdByUserId] of [[adasAgent, users.ada], [bensAgent, users.ben]] as const) {
      await db.insert(agents).values({ companyId, id, name: `Agent ${id.slice(0, 6)}`, createdByUserId, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, membershipRole: "member", status: "active" });
    }
    const permissions = ["tools:admin", "tools:manage_connections", "tools:manage_profiles", "tools:use", "agents:configure"] as const;
    await db.insert(principalPermissionGrants).values([
      ...Object.values(users).map((id) => ["user", id] as const), ["agent", adasAgent] as const, ["agent", bensAgent] as const,
    ].flatMap(([principalType, principalId]) => permissions.map((permissionKey) => ({ companyId, principalType, principalId, permissionKey }))));
    const adas = { companyId, status: "in_progress", visibility: "private" as const, responsibleUserId: users.ada, assigneeAgentId: adasAgent };
    const link = { originKind: "primary_agent_link", originId: randomUUID() };
    await db.insert(issues).values([
      { companyId, id: shared, title: "Shared work", status: "in_progress", assigneeAgentId: adasAgent, responsibleUserId: users.ada },
      { companyId, id: bensWork, title: "Ben's open work", status: "in_progress", assigneeAgentId: bensAgent, responsibleUserId: users.ben },
      { ...adas, id: privateTask, title: "Ada's private task", privacyRootIssueId: privateTask },
      { ...adas, ...link, id: thread, title: "Messages with your other agent", privacyRootIssueId: thread },
      { ...adas, ...link, id: planningThread, title: "Messages with your other agent", privacyRootIssueId: planningThread, workMode: "planning", originId: randomUUID() },
    ]);
    const signedIn = async (name: keyof typeof users): Promise<Caller> =>
      ({ name, headers: { cookie: await server.humanSession(users[name]), origin: server.apiUrl } });
    ada = await signedIn("ada"); ben = await signedIn("ben"); olu = await signedIn("olu"); ivy = await signedIn("ivy");
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    for (const [key, value] of Object.entries(old)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
  });

  async function send(caller: Caller, method: string, path: string, body?: unknown) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { ...caller.headers, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json().catch(() => null) as Record<string, any> };
  }
  async function done(caller: Caller, method: string, path: string, body?: unknown) {
    const answer = await send(caller, method, path, body);
    expect([200, 201], `${caller.name} ${method} ${path} ${JSON.stringify(answer.body)}`).toContain(answer.status);
    return answer.body;
  }
  const opens = async (caller: Caller, taskId: string) => (await send(caller, "GET", `/issues/${taskId}`)).status === 200;
  async function runOn(issueId: string | null, agentId = adasAgent, userId = users.ada) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", responsibleUserId: userId, invocationSource: "assignment",
      issueId, contextSnapshot: issueId ? { issueId } : {} });
    return id;
  }
  const inRun = (runId: string, agentId = adasAgent, userId = users.ada): Caller => ({ name: `agent in run ${runId}`,
    headers: { authorization: `Bearer ${createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, userId)!}`, "x-paperclip-run-id": runId } });
  async function withKey(agentId: string, userId: string): Promise<Caller> {
    const key = await agentService(db).createApiKey(agentId, "integration", { kind: "standard" }, { responsibleUserId: userId });
    return { name: `key of agent ${agentId}`, headers: { authorization: `Bearer ${key.token}` } };
  }

  describe("ending a tool session", () => {
    async function session(issueId: string | null) {
      const runId = await runOn(issueId), own = inRun(runId);
      const opened = await done(own, "POST", "/tool-gateway/sessions", { runId });
      const [saved] = await db.select().from(toolGatewaySessions).where(eq(toolGatewaySessions.id, opened.sessionId));
      expect(saved).toMatchObject({ runId, issueId, revokedAt: null });
      const end = (caller: Caller, id: string = opened.sessionId) => send(caller, "POST", `/tool-gateway/sessions/${id}/revoke`, { companyId });
      /** What the agent at work has: its tools, or nothing any more. */
      const tools = async () => (await send({ name: "session", headers: { "x-paperclip-tool-gateway-token": opened.token } }, "GET", "/tool-gateway/tools")).status;
      const ends = async () => (await db.select().from(activityLog).where(and(eq(activityLog.runId, runId), eq(activityLog.action, "tool_gateway.session_revoked")))).length;
      expect(await tools()).toBe(200);
      return { runId, own, end, tools, ends };
    }

    it.each(closed)("only those who may open %s end a session on it", async (_kind, taskId) => {
      const others = [ada, ben, olu, ivy, await withKey(adasAgent, users.ada), await withKey(bensAgent, users.ben),
        inRun(await runOn(bensWork, bensAgent, users.ben), bensAgent, users.ben), inRun(await runOn(taskId === thread ? privateTask : thread))];
      let refused = 0;
      for (const caller of others) {
        const work = await session(taskId);
        if (await opens(caller, taskId)) continue;
        refused += 1;
        const answer = await work.end(caller);
        expect.soft({ caller: caller.name, ...answer }).toEqual({ caller: caller.name, ...await work.end(caller, randomUUID()) });
        expect.soft({ caller: caller.name, status: answer.status, tools: await work.tools(), ends: await work.ends() })
          .toEqual({ caller: caller.name, status: 404, tools: 200, ends: 0 });
      }
      expect(refused).toBeGreaterThanOrEqual(4);
      const readers = taskId === thread ? [ada] : [ada, ivy, await withKey(adasAgent, users.ada)];
      for (const caller of readers) {
        const work = await session(taskId);
        expect(await opens(caller, taskId)).toBe(true);
        expect({ caller: caller.name, status: (await work.end(caller)).status, tools: await work.tools(), ends: await work.ends() })
          .toEqual({ caller: caller.name, status: 200, tools: 401, ends: 1 });
      }
    });

    it("a run always ends its own session, also when its task has gone to somebody else", async () => {
      for (const taskId of [shared, privateTask, thread, null]) {
        const work = await session(taskId);
        expect((await work.end(work.own)).status).toBe(200);
        expect(await work.tools()).toBe(401);
      }
      const moved = randomUUID();
      await db.insert(issues).values({ companyId, id: moved, title: "Moved", status: "in_progress", visibility: "private", privacyRootIssueId: moved,
        responsibleUserId: users.ada, assigneeAgentId: adasAgent });
      const work = await session(moved);
      await db.update(issues).set({ assigneeAgentId: bensAgent, responsibleUserId: users.ben }).where(eq(issues.id, moved));
      expect(await opens(work.own, moved)).toBe(false);
      expect((await work.end(work.own)).status).toBe(200);
    });

    it("asks about the run's task when the session was opened before the run had one", async () => {
      const work = await session(null);
      await db.update(heartbeatRuns).set({ issueId: privateTask, contextSnapshot: { issueId: privateTask } }).where(eq(heartbeatRuns.id, work.runId));
      expect(await work.end(ben)).toEqual(await work.end(ben, randomUUID()));
      expect(await work.tools()).toBe(200);
      expect((await work.end(ada)).status).toBe(200);
    });

    it("leaves a session on shared work, and one without a task, to every member as before", async () => {
      for (const taskId of [shared, null]) for (const caller of [ben, olu, ivy]) {
        const work = await session(taskId);
        expect((await work.end(caller)).status).toBe(200);
        expect(await work.tools()).toBe(401);
      }
      // Another run of the same agent, on work it may open, still hears that the session is not its own.
      const work = await session(shared);
      expect(await work.end(inRun(await runOn(shared)))).toMatchObject({ status: 403, body: { reasonCode: "session_scope_mismatch" } });
    });
  });

  const list = `/companies/${companyId}/tools/gateways`;
  const fields = ["issueId", "approvalIssueId", "contextScopeId"] as const;
  const naming = (field: (typeof fields)[number], id: string) => field === "contextScopeId" ? { contextScopeType: "issue", contextScopeId: id } : { [field]: id };
  // Its own profile: a change also checks the other gateways of the profile.
  async function profile() {
    const id = randomUUID();
    await db.insert(toolProfiles).values({ companyId, id, profileKey: id, name: id });
    return id;
  }

  describe("taking back a gateway's client token", () => {
    async function client(reference: object) {
      const gateway = await done(ada, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...reference });
      const token = await done(ada, "POST", `/tool-gateway/gateways/${gateway.id}/tokens`, { companyId, name: "Laptop", clientLabel: "Laptop" });
      const takeBack = (caller: Caller, id: string = token.id) => send(caller, "POST", `/tool-gateway/gateway-tokens/${id}/revoke`, { companyId });
      const revoked = async () => (await db.select().from(toolMcpGatewayTokens).where(eq(toolMcpGatewayTokens.id, token.id)))[0]!.revokedAt !== null;
      const shown = async (caller: Caller) => ((await done(caller, "GET", list)).gateways as Array<Record<string, any>>).find((row) => row.id === gateway.id);
      const rename = (caller: Caller) => send(caller, "PATCH", `/tool-gateway/gateways/${gateway.id}`, { companyId, name: `Gateway ${randomUUID()}` });
      return { id: token.id as string, takeBack, revoked, shown, rename };
    }

    it.each(closed.flatMap(([kind, id]) => fields.map((field) => [field, kind, id] as const)))("only those who may open the task in %s see and take back the clients: %s", async (field, _kind, taskId) => {
      for (const caller of [ben, olu, ivy]) {
        const gateway = await client(naming(field, taskId));
        const reads = await opens(caller, taskId);
        expect(reads).toBe(caller === ivy && taskId === privateTask);
        // The gateway itself stays in the list, and its name can be changed; its clients are for the task's readers.
        for (const row of [await gateway.shown(caller), (await gateway.rename(caller)).body]) {
          expect.soft({ caller: caller.name, tokens: (row?.tokens as Array<{ id: string }> | undefined)?.map(({ id }) => id) }).toEqual({ caller: caller.name, tokens: reads ? [gateway.id] : [] });
          expect.soft(JSON.stringify(row).includes(gateway.id)).toBe(reads);
        }
        const answer = await gateway.takeBack(caller);
        if (reads) expect(answer.status).toBe(200);
        else {
          expect.soft({ caller: caller.name, ...answer }).toEqual({ caller: caller.name, ...await gateway.takeBack(caller, randomUUID()) });
          expect.soft(answer.status).toBe(404);
        }
        expect.soft({ caller: caller.name, revoked: await gateway.revoked() }).toEqual({ caller: caller.name, revoked: reads });
        expect((await gateway.shown(ada))!.tokens.map(({ id }: { id: string }) => id)).toEqual([gateway.id]);
        if (!reads) expect((await gateway.takeBack(ada)).status).toBe(200);
      }
    });

    it.each(fields)("an agent takes back a client only where it may open the task in %s", async (field) => {
      const onShared = inRun(await runOn(shared)), onThread = inRun(await runOn(thread)), bens = inRun(await runOn(bensWork, bensAgent, users.ben), bensAgent, users.ben);
      for (const [caller, taskId] of [[onShared, thread], [bens, thread], [bens, privateTask]] as const) {
        const gateway = await client(naming(field, taskId));
        expect(await opens(caller, taskId)).toBe(false);
        expect.soft({ caller: caller.name, listed: JSON.stringify(await gateway.shown(caller) ?? null).includes(gateway.id) }).toEqual({ caller: caller.name, listed: false });
        expect.soft(await gateway.takeBack(caller)).toEqual(await gateway.takeBack(caller, randomUUID()));
        expect.soft(await gateway.revoked()).toBe(false);
      }
      for (const [caller, taskId] of [[onShared, shared], [onThread, thread]] as const) {
        const gateway = await client(naming(field, taskId));
        expect(await opens(caller, taskId)).toBe(true);
        expect((await gateway.shown(caller))!.tokens).toHaveLength(1);
        const answer = await gateway.takeBack(caller);
        expect(answer.status, JSON.stringify(answer.body)).toBe(200);
        expect(await gateway.revoked()).toBe(true);
      }
    });

    it.each(closed.flatMap(([kind, id]) => fields.map((field) => [field, kind, id] as const)))("only those who may open the task in %s make and reveal a client: %s", async (field, _kind, taskId) => {
      const gateway = await done(ada, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...naming(field, taskId) });
      const make = (caller: Caller) => send(caller, "POST", `/tool-gateway/gateways/${gateway.id}/tokens`, { companyId, name: "Laptop", clientLabel: "Laptop" });
      const pending = async (userId: string) => (await db.insert(toolMcpGatewayTokens).values({ companyId, gatewayId: gateway.id, name: "Laptop", tokenHash: randomUUID(),
        pendingReveal: true, responsibleUserId: userId, createdByAgentId: adasAgent }).returning())[0]!.id;
      const reveal = (caller: Caller, id: string) => send(caller, "POST", `/tool-gateway/gateway-tokens/${id}/reveal`, { companyId });
      const made = async () => (await db.select().from(toolMcpGatewayTokens).where(eq(toolMcpGatewayTokens.gatewayId, gateway.id))).length;
      for (const [caller, userId] of [[ada, users.ada], [ben, users.ben], [olu, users.olu], [ivy, users.ivy]] as const) {
        const reads = await opens(caller, taskId), before = await made(), answer = await make(caller);
        if (reads) expect(answer.body.token).toBeTruthy();
        else expect.soft({ caller: caller.name, ...answer }).toEqual({ caller: caller.name, status: 404, body: { error: "Issue not found" } });
        expect.soft(await made()).toBe(before + (reads ? 1 : 0));
        const revealed = await reveal(caller, await pending(userId));
        if (reads) expect(revealed.body.token).toBeTruthy();
        else expect.soft({ caller: caller.name, ...revealed }).toEqual({ caller: caller.name, ...await reveal(caller, randomUUID()) });
      }
    });

    it("leaves the clients of a gateway on shared work, or on a task that is gone, to every manager", async () => {
      const gone = randomUUID();
      await db.insert(issues).values({ companyId, id: gone, title: "Gone", status: "done" });
      for (const reference of [{}, { issueId: shared, approvalIssueId: shared, ...naming("contextScopeId", shared) }, naming("contextScopeId", gone)]) {
        const gateway = await client(reference);
        if ("contextScopeId" in reference && reference.contextScopeId === gone) await db.delete(issues).where(eq(issues.id, gone));
        expect((await gateway.shown(ben))!.tokens).toHaveLength(1);
        expect((await gateway.takeBack(ben)).status).toBe(200);
      }
    });
  });

  describe("the tasks that a gateway names", () => {
    it.each(closed.flatMap(([kind, id]) => fields.map((field) => [field, kind, id] as const)))("only those who may open the task in %s see it there, set it and take it away: %s", async (field, _kind, taskId) => {
      const row = async (caller: Caller, id: string) => ((await done(caller, "GET", list)).gateways as Array<Record<string, any>>).find((gateway) => gateway.id === id)!;
      const make = async (caller: Caller, reference: object) => (await done(caller, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...reference })).id as string;
      const on = await make(ada, naming(field, taskId)), off = await make(ada, {});
      const change = (caller: Caller, id: string, body: object) => send(caller, "PATCH", `/tool-gateway/gateways/${id}`, { companyId, ...body });
      const away = field === "contextScopeId" ? [naming(field, shared), { contextScopeId: shared }, { contextScopeId: null }, { contextScopeType: "none" }] : [{ [field]: shared }, { [field]: null }];
      for (const caller of [ben, olu, ivy]) {
        const reads = await opens(caller, taskId);
        expect.soft({ caller: caller.name, named: (await row(caller, on))[field] }).toEqual({ caller: caller.name, named: reads ? taskId : null });
        for (const body of reads ? [] : [...away, { status: "disabled", ...away[0] }]) {
          expect.soft({ caller: caller.name, ...await change(caller, on, body) }).toEqual({ caller: caller.name, status: 404, body: { error: "Issue not found" } });
          expect.soft((await row(ada, on))[field]).toBe(taskId);
        }
        // Naming it says nothing about whether it is there.
        for (const [path, method, rest] of [[list, "POST", { name: `Gateway ${randomUUID()}`, profileId: await profile() }], [`/tool-gateway/gateways/${off}`, "PATCH", { companyId }]] as const) {
          const named = await send(caller, method, path, { ...rest, ...naming(field, taskId) });
          if (reads) expect(named.body[field]).toBe(taskId);
          else expect.soft({ caller: caller.name, method, ...named }).toEqual({ caller: caller.name, method, ...await send(caller, method, path, { ...rest, ...naming(field, randomUUID()) }) });
          if (!reads) expect.soft(named.status).toBe(404);
        }
        expect((await change(ada, off, field === "contextScopeId" ? { contextScopeType: "none", contextScopeId: null } : { [field]: null })).status).toBe(200);
      }
      for (const body of away) {
        expect((await change(ada, on, body)).body).toMatchObject(body);
        expect((await change(ada, on, naming(field, taskId))).body[field]).toBe(taskId);
      }
    });

    it("reads a context id in any letter case, and lets go of one that is gone", async () => {
      const upper = await done(ada, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...naming("contextScopeId", privateTask.toUpperCase()) });
      expect(((await done(ben, "GET", list)).gateways as Array<Record<string, any>>).find(({ id }) => id === upper.id)).toMatchObject({ contextScopeType: "issue", contextScopeId: null });
      expect((await send(ben, "PATCH", `/tool-gateway/gateways/${upper.id}`, { companyId, contextScopeId: null })).status).toBe(404);
      const gone = randomUUID();
      await db.insert(issues).values({ companyId, id: gone, title: "Gone", status: "done" });
      const left = await done(ada, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...naming("contextScopeId", gone) });
      await db.delete(issues).where(eq(issues.id, gone));
      expect((await send(ben, "PATCH", `/tool-gateway/gateways/${left.id}`, { companyId, contextScopeType: "none", contextScopeId: null })).status).toBe(200);
    });

    it("asks on the change's own database connection", async () => {
      // A change holds its gateway's row. If the question took a second connection, as many changes at once as the server has would hang it.
      for (const [saved, change] of [[shared, privateTask], [privateTask, shared], [thread, null]] as const) {
        const { id } = await done(ada, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), issueId: saved });
        const watch = watchSecondConnections();
        const answer = await send(ben, "PATCH", `/tool-gateway/gateways/${id}`, { companyId, issueId: change }).finally(watch.stop);
        expect({ status: answer.status, second: watch.seen }).toEqual({ status: 404, second: [] });
      }
    });
  });

  describe("an agent names a task for a gateway", () => {
    const saved = (ids: string[]) => db.$count(toolMcpGateways, or(inArray(toolMcpGateways.issueId, ids), inArray(toolMcpGateways.approvalIssueId, ids), inArray(toolMcpGateways.contextScopeId, ids)));

    it.each(fields)("hears the same about a thread it cannot open as about a task that does not exist: %s", async (field) => {
      const callers = [inRun(await runOn(shared)), await withKey(adasAgent, users.ada), inRun(await runOn(bensWork, bensAgent, users.ben), bensAgent, users.ben)];
      for (const caller of callers) {
        const { id: own } = await done(caller, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile() });
        const before = await saved([thread, planningThread, privateTask]);
        for (const [method, path, rest] of [["POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile() }], ["PATCH", `/tool-gateway/gateways/${own}`, { companyId }]] as const) {
          const missing = await send(caller, method, path, { ...rest, ...naming(field, randomUUID()) });
          expect([403, 404]).toContain(missing.status);
          for (const taskId of [thread, planningThread, privateTask]) {
            if (await opens(caller, taskId)) continue;
            expect.soft({ caller: caller.name, method, taskId, ...await send(caller, method, path, { ...rest, ...naming(field, taskId) }) }).toEqual({ caller: caller.name, method, taskId, ...missing });
          }
        }
        expect.soft(await saved([thread, planningThread, privateTask])).toBe(before);
      }
    });

    it("may still name the work it can open, and the thread it is at work on", async () => {
      for (const [taskId, caller] of [[shared, inRun(await runOn(shared))], [privateTask, inRun(await runOn(shared))], [thread, inRun(await runOn(thread))]] as const) {
        for (const field of fields) {
          const gateway = await done(caller, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), ...naming(field, taskId) });
          expect(gateway[field]).toBe(taskId);
          expect((await done(caller, "PATCH", `/tool-gateway/gateways/${gateway.id}`, { companyId, [field]: null }))[field]).toBeNull();
          expect((await done(caller, "PATCH", `/tool-gateway/gateways/${gateway.id}`, { companyId, [field]: taskId }))[field]).toBe(taskId);
        }
      }
    });

    it("the client an agent made on its thread goes on when the run is over", async () => {
      const caller = inRun(await runOn(thread));
      const gateway = await done(caller, "POST", list, { name: `Gateway ${randomUUID()}`, profileId: await profile(), issueId: thread });
      const pending = await done(caller, "POST", `/tool-gateway/gateways/${gateway.id}/tokens`, { companyId, name: "Laptop", clientLabel: "Laptop" });
      const { token } = await done(ada, "POST", `/tool-gateway/gateway-tokens/${pending.id}/reveal`, { companyId });
      const use = async () => (await fetch(`${server.apiUrl}/mcp/gateways/${gateway.gatewayPublicId}`, { method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }) })).status;
      expect(await use()).toBe(200);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, caller.headers["x-paperclip-run-id"]!));
      expect(await use()).toBe(200);
    });
  });
});

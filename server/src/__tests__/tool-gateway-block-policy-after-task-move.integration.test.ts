import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companies,
  connectionGrants,
  heartbeatRuns,
  issues,
  projects,
  toolAccessAuditEvents,
  toolApplications,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolPolicies,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
  toolInvocations,
  toolRateLimitCounters,
} from "@paperclipai/db";
import { toolRateLimitRuleSchema } from "@paperclipai/shared";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { buildPaperclipRuntimeMcpServers } from "../services/heartbeat.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * A run's task can move to another project (or out of every project) while the run is
 * going. Black box: the assembled server (createApp) on an embedded database, called
 * over HTTP on its MCP gateway route, with real MCP servers behind the connections.
 * Nothing is mocked and the clock is real.
 *
 * - The run keeps its gateway tools after the move.
 * - A run that started under a project's block, require_approval or rate_limit policy
 *   stays under it after its task moves out, also when the policy's selector matches
 *   both projects and only its conditions name the start project, and an allow or trust
 *   rule of the project the task moved to does not lift it. allow only permits, so it
 *   stays on the task's current project. A run whose task moves into a blocked project
 *   is blocked from its next call.
 * - A block wins over a require_approval or rate_limit of the other project: a block of
 *   the project the task moved to refuses the call, and tools/list hides the tool, as
 *   for a run that started there, also when the start project asks approval for the
 *   call or limits it; a block of the start project refuses it when the project the
 *   task moved to asks approval for it, also when the start project's own trust rule
 *   yields to that block ahead of the start project's require_approval.
 * - The run moves its own task the way a run does: PATCH /api/issues/:id with
 *   projectId, authenticated with the run's own agent token.
 * - A project-bound gateway serves a run only while the run's task is in the gateway's
 *   project; after the task leaves it, the run token is refused with 403
 *   gateway_run_task_moved, recorded as tool_gateway.session_rejected on the run and
 *   its task.
 */
describe("tool gateway after a run's task moves to another project", () => {
  let server!: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalApiUrl = process.env.PAPERCLIP_API_URL;
  const originalJwtSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const mcpServers: Server[] = [];

  beforeAll(async () => {
    // The secret the server signs and checks run tokens with, for this test only.
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
    // The URL the run's MCP server entry points at: this server.
    process.env.PAPERCLIP_API_URL = server.apiUrl;
  }, 90_000);

  afterAll(async () => {
    if (originalApiUrl === undefined) delete process.env.PAPERCLIP_API_URL;
    else process.env.PAPERCLIP_API_URL = originalApiUrl;
    if (originalJwtSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalJwtSecret;
    await Promise.all(mcpServers.splice(0).map((mcp) => new Promise<void>((resolve) => {
      mcp.close(() => resolve());
      mcp.closeAllConnections();
    })));
    await server?.close();
  });

  /** A local MCP server whose `ping` tool answers `pong from <label>`. */
  async function startMcpServer(label: string) {
    const mcp = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
      req.on("end", () => {
        const message = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as { id?: unknown; method?: string };
        if (message.method === "notifications/initialized") {
          res.statusCode = 202;
          res.end();
          return;
        }
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({
          jsonrpc: "2.0",
          id: message.id,
          result: message.method === "initialize"
            ? { protocolVersion: "2025-06-18", capabilities: {}, serverInfo: { name: label, version: "0.0.0" } }
            : { content: [{ type: "text", text: `pong from ${label}` }] },
        }));
      });
    });
    mcpServers.push(mcp);
    await new Promise<void>((resolve) => mcp.listen(0, "127.0.0.1", resolve));
    const address = mcp.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP address");
    return `http://127.0.0.1:${address.port}/mcp`;
  }

  type RpcResult = { status: number; body: any };

  /** One JSON-RPC request to a gateway endpoint of the server, over HTTP. */
  async function rpcAt(path: string, token: string, method: string, params?: Record<string, unknown>): Promise<RpcResult> {
    const response = await fetch(`${server.apiUrl}${path}`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, ...(params ? { params } : {}) }),
    });
    const text = await response.text();
    let body: unknown = null;
    try { body = text ? JSON.parse(text) : null; } catch { body = text; }
    return { status: response.status, body };
  }

  /**
   * A fresh company with two connections of one agent, each with a `ping` tool behind
   * its own MCP server: C (the one the policies name) and D (never named, the control).
   * Projects A and B. `startRun` starts a run on a new task in a project.
   */
  async function seed(options: { profileDefault?: "allow" | "deny" } = {}) {
    const db = server.db;
    const [company] = await db.insert(companies).values({
      name: `Task move ${randomUUID()}`,
      issuePrefix: `TM${randomUUID().slice(0, 5).toUpperCase()}`,
    }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company!.id,
      name: "Task move agent",
      role: "engineer",
      adapterType: "codex_local",
      adapterConfig: {},
    }).returning();
    const [projectA, projectB] = await db.insert(projects).values([
      { companyId: company!.id, name: `Project A ${randomUUID()}` },
      { companyId: company!.id, name: `Project B ${randomUUID()}` },
    ]).returning();

    const makeConnection = async (label: string) => {
      const url = await startMcpServer(label);
      const [application] = await db.insert(toolApplications).values({
        companyId: company!.id,
        applicationKey: `${label.toLowerCase()}-${randomUUID().slice(0, 8)}`,
        name: `App ${label}`,
        type: "mcp_http",
        status: "active",
      }).returning();
      const [connection] = await db.insert(toolConnections).values({
        companyId: company!.id,
        applicationId: application!.id,
        name: `Connection ${label}`,
        uid: `test/${randomUUID()}`,
        transport: "mcp_remote",
        status: "active",
        enabled: true,
        healthStatus: "ok",
        config: { url },
        transportConfig: { url },
      }).returning();
      await db.insert(connectionGrants).values({
        companyId: company!.id,
        connectionId: connection!.id,
        kind: "organization",
        credentialSecretRefs: [],
        status: "active",
        isDefault: true,
      });
      await db.insert(toolCatalogEntries).values({
        companyId: company!.id,
        applicationId: application!.id,
        connectionId: connection!.id,
        entryKind: "tool",
        name: `ping-${label}-${randomUUID()}`,
        toolName: "ping",
        title: `Ping ${label}`,
        description: `Call ping on ${label}`,
        // `note` lets a case send arguments new to the task, which the gateway decides
        // afresh instead of replaying an earlier request for approval of the same call.
        inputSchema: { type: "object", properties: { note: { type: "string" } }, additionalProperties: false },
        annotations: { readOnlyHint: true },
        riskLevel: "read",
        isReadOnly: true,
        status: "active",
        versionHash: randomUUID(),
      });
      await db.insert(toolConnectionInstalls).values({
        companyId: company!.id,
        connectionId: connection!.id,
        targetType: "agent",
        targetId: agent!.id,
      });
      return { connection: connection!, label };
    };
    const named = await makeConnection("C");
    const control = await makeConnection("D");

    const [profile] = await db.insert(toolProfiles).values({
      companyId: company!.id,
      profileKey: `task-move-${randomUUID()}`,
      name: "Task move tools",
      defaultAction: options.profileDefault ?? "allow",
    }).returning();
    await db.insert(toolProfileBindings).values({
      companyId: company!.id,
      profileId: profile!.id,
      targetType: "agent",
      targetId: agent!.id,
    });
    if (options.profileDefault === "deny") {
      // The profile then lets through the control D only.
      await db.insert(toolProfileEntries).values({
        companyId: company!.id,
        profileId: profile!.id,
        selectorType: "connection",
        effect: "include",
        connectionId: control.connection.id,
      });
    }

    // A run that started on a task in `startProject`: its context snapshot holds that project.
    const startRun = async (startProject: { id: string }) => {
      const [issue] = await db.insert(issues).values({
        companyId: company!.id,
        projectId: startProject.id,
        title: `Task ${randomUUID()}`,
        status: "in_progress",
        assigneeAgentId: agent!.id,
      }).returning();
      // The run is written as a row, the way the heartbeat writes it when a run starts.
      // The public route that starts a run (POST /api/agents/:id/wakeup) also executes
      // the agent's adapter, and this harness has no model account behind it: such a
      // run fails on its own (acpx_auth_required) a few seconds after it starts, at a
      // time the test does not control, and its gateway token is handed only to the
      // adapter's process. Keeping one running would need a model account or a stand-in
      // adapter, which is a test double. The run's gateway entry and its agent token are
      // minted below by the functions a run start uses, and the task moves only through
      // the issue route.
      const [run] = await db.insert(heartbeatRuns).values({
        companyId: company!.id,
        agentId: agent!.id,
        invocationSource: "assignment",
        status: "running",
        contextSnapshot: { issueId: issue!.id, projectId: startProject.id },
      }).returning();
      // The run's own gateway entry, minted as a run start mints it.
      const servers = await buildPaperclipRuntimeMcpServers({ db, agent: agent!, runId: run!.id });
      expect(servers).toHaveLength(1);
      const entry = servers[0]!;
      const path = new URL(entry.url!).pathname;
      const rpc = (method: string, params?: Record<string, unknown>) => rpcAt(path, entry.token!, method, params);
      // The run's own agent token, as the heartbeat gives it to the run.
      const agentToken = createLocalAgentJwt(agent!.id, company!.id, agent!.adapterType, run!.id);
      expect(agentToken, "run token").toBeTruthy();
      // The run moves its own task, through the issue update route.
      const moveTask = async (projectId: string | null) => {
        const response = await fetch(`${server.apiUrl}/api/issues/${issue!.id}`, {
          method: "PATCH",
          headers: {
            Authorization: `Bearer ${agentToken}`,
            "X-Paperclip-Run-Id": run!.id,
            "Content-Type": "application/json",
          },
          body: JSON.stringify({ projectId }),
        });
        const text = await response.text();
        expect(response.status, `PATCH /api/issues/:id projectId=${projectId}: ${text}`).toBe(200);
        expect((JSON.parse(text) as { projectId?: string | null }).projectId, "the route moved the task").toBe(projectId);
      };
      return { issue: issue!, run: run!, token: entry.token!, rpc, moveTask };
    };
    return { company: company!, agent: agent!, profile: profile!, projectA: projectA!, projectB: projectB!, named, control, startRun };
  }

  type Seeded = Awaited<ReturnType<typeof seed>>;
  type Rpc = (method: string, params?: Record<string, unknown>) => Promise<RpcResult>;

  /** A policy on connection C, scoped to project A. */
  async function policyOnCInProjectA(
    s: Seeded,
    policyType: "block" | "require_approval" | "rate_limit" | "allow",
    extra: { config?: Record<string, unknown>; priority?: number; selectorShape?: "projectId" | "projectIds" } = {},
  ) {
    const selectors = extra.selectorShape === "projectIds"
      ? { projectIds: [s.projectA.id], connectionId: s.named.connection.id }
      : { projectId: s.projectA.id, connectionId: s.named.connection.id };
    const [policy] = await server.db.insert(toolPolicies).values({
      companyId: s.company.id,
      name: `${policyType} on C in project A`,
      policyType,
      priority: extra.priority ?? 100,
      selectors,
      ...(extra.config ? { config: extra.config } : {}),
    }).returning();
    return policy!;
  }

  /** The tool a gateway lists for connection `label`, found by its description. */
  async function listedPing(rpc: Rpc, label: string) {
    const listed = await rpc("tools/list");
    expect(listed.status, JSON.stringify(listed.body)).toBe(200);
    const tools = listed.body.result.tools as Array<{ name: string; description?: string }>;
    return tools.find((entry) => entry.description?.includes(`Call ping on ${label}`));
  }

  /** The names the gateway gives the two `ping` tools, read before any policy exists. */
  async function toolNames(rpc: Rpc) {
    expect((await rpc("initialize")).status).toBe(200);
    const c = await listedPing(rpc, "C");
    const d = await listedPing(rpc, "D");
    expect(c).toBeDefined();
    expect(d).toBeDefined();
    return { c: c!.name, d: d!.name };
  }

  /** True when a tools/call carries the MCP server's answer. */
  const answered = (body: { result?: { content?: Array<{ text?: string }>; isError?: boolean } } | null, label: string) =>
    body?.result?.isError !== true && body?.result?.content?.[0]?.text === `pong from ${label}`;

  const call = (rpc: Rpc, name: string, args: Record<string, unknown> = {}) => rpc("tools/call", { name, arguments: args });

  /**
   * The policies that decided the gateway's call `invocationId`. A 409 approval_required
   * names its invocation; with arguments new to the task, that is the call just made.
   */
  const decidedBy = async (invocationId: string) => {
    const [row] = await server.db.select().from(toolInvocations).where(eq(toolInvocations.id, invocationId));
    return { policyDecision: row?.policyDecision, matchedPolicyIds: row?.matchedPolicyIds };
  };

  const APPROVAL_NOTE = /Requires human approval/;

  /**
   * A rate-limit window that cannot end while a case runs, on the real clock.
   *
   * A window starts at a multiple of its length since the epoch. The largest length the
   * validator accepts (31,536,000 s) has a boundary at 2026-12-18T00:00Z, so a fixed
   * length can put a boundary inside a run. This takes the length, just under that
   * largest one, whose window has the current time in its middle: the nearest boundary
   * is then about 178 days away on either side. Read once per case, before its first
   * call; nothing waits or retries.
   */
  function windowAroundNow(limit: number) {
    const max = 31_536_000;
    const nowSeconds = Date.now() / 1000;
    const windows = Math.floor(nowSeconds / max) + 1;
    const windowSeconds = Math.floor(nowSeconds / (windows + 0.5));
    const rule = toolRateLimitRuleSchema.parse({ limit, windowSeconds });
    const intoWindow = nowSeconds - Math.floor(nowSeconds / windowSeconds) * windowSeconds;
    expect(intoWindow, "seconds since the window began").toBeGreaterThan(100 * 86_400);
    expect(windowSeconds - intoWindow, "seconds until the window ends").toBeGreaterThan(100 * 86_400);
    return rule;
  }

  const sessionRejections = async (companyId: string) => ({
    audits: (await server.db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.companyId, companyId)))
      .filter((row) => (row.details as { source?: string } | null)?.source === "tool_gateway.session_rejected"),
    activity: await server.db.select().from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "tool_gateway.session_rejected"))),
  });

  it("keeps a run's own gateway tools after its task moves to another project, out of every project and back", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    for (const [stage, projectId] of [
      ["task in project A", s.projectA.id],
      ["task moved to project B", s.projectB.id],
      ["task moved to no project", null],
      ["task moved back to project A", s.projectA.id],
    ] as const) {
      await run.moveTask(projectId);
      const initialized = await run.rpc("initialize");
      expect(initialized.status, `${stage}: initialize ${JSON.stringify(initialized.body)}`).toBe(200);
      for (const label of ["C", "D"]) {
        const tool = await listedPing(run.rpc, label);
        expect(tool, `${stage}: tools/list lists ${label}`).toBeDefined();
        const called = await call(run.rpc, tool!.name);
        expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(200);
        expect(answered(called.body, label), `${stage}: ${label} answers: ${JSON.stringify(called.body)}`).toBe(true);
      }
    }
    expect((await sessionRejections(s.company.id)).activity, "no refused session").toEqual([]);
  });

  for (const selectorShape of ["projectId", "projectIds"] as const) {
    it(`keeps refusing the blocked connection after the run's task moves to a project with no block, then to none (selector ${selectorShape}); an unblocked connection still answers`, async () => {
      const s = await seed();
      const run = await s.startRun(s.projectA);
      const names = await toolNames(run.rpc);

      // Before any block: both answer.
      expect(answered((await call(run.rpc, names.c)).body, "C")).toBe(true);
      expect(answered((await call(run.rpc, names.d)).body, "D")).toBe(true);

      const policy = await policyOnCInProjectA(s, "block", { selectorShape });

      const expectBlockedStill = async (stage: string) => {
        const called = await call(run.rpc, names.c);
        expect(answered(called.body, "C"), `${stage}: gateway answered the blocked connection: ${JSON.stringify(called.body)}`).toBe(false);
        expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(403);
        expect(called.body.error?.data, `${stage}: refusal is the block policy`).toMatchObject({
          reasonCode: "deny_policy_block",
          decision: "deny",
          matchedPolicyIds: [policy.id],
        });
        expect(await listedPing(run.rpc, "C"), `${stage}: tools/list hides the blocked connection's tool`).toBeUndefined();
        // The control: a connection that is not blocked still answers and is listed.
        const control = await call(run.rpc, names.d);
        expect(answered(control.body, "D"), `${stage}: control connection: ${JSON.stringify(control.body)}`).toBe(true);
        expect(await listedPing(run.rpc, "D"), `${stage}: tools/list lists the control`).toBeDefined();
      };

      await expectBlockedStill("task in project A");
      await run.moveTask(s.projectB.id);
      await expectBlockedStill("task moved to project B (no block policy)");
      await run.moveTask(null);
      await expectBlockedStill("task moved to no project");
      await run.moveTask(s.projectA.id);
      await expectBlockedStill("task moved back to project A");
    });
  }

  it("does not block a run that started in a project with no block policy (the block is scoped to project A)", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectB);
    const names = await toolNames(run.rpc);
    await policyOnCInProjectA(s, "block");

    for (const [stage, projectId] of [["task in project B", s.projectB.id], ["task moved to no project", null]] as const) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, names.c);
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(200);
      expect(answered(called.body, "C"), `${stage}: ${JSON.stringify(called.body)}`).toBe(true);
      expect(await listedPing(run.rpc, "C"), `${stage}: tools/list lists C`).toBeDefined();
    }
  });

  it("refuses the blocked connection from the first call after the run's task moves into project A, where a block covers it, and tools/list hides its tools as for a run that started in A", async () => {
    const s = await seed();
    // The run that moves: its task starts in project B, which has no block policy.
    const moving = await s.startRun(s.projectB);
    const names = await toolNames(moving.rpc);
    // The reference: a run whose task started in project A.
    const startedInA = await s.startRun(s.projectA);
    await toolNames(startedInA.rpc);

    const policy = await policyOnCInProjectA(s, "block");

    // In project B the block does not apply: C answers and is listed.
    const before = await call(moving.rpc, names.c);
    expect(answered(before.body, "C"), `task in project B: ${JSON.stringify(before.body)}`).toBe(true);
    expect(await listedPing(moving.rpc, "C"), "task in project B: tools/list lists C").toBeDefined();

    await moving.moveTask(s.projectA.id);

    // The next call to C is refused by the block, the same way as for the run that started in A.
    const moved = await call(moving.rpc, names.c);
    const reference = await call(startedInA.rpc, names.c);
    for (const [label, called] of [["moved into A", moved], ["started in A", reference]] as const) {
      expect(answered(called.body, "C"), `${label}: gateway answered the blocked connection: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.status, `${label}: ${JSON.stringify(called.body)}`).toBe(403);
      expect(called.body.error?.data, `${label}: refusal is the block policy`).toMatchObject({
        reasonCode: "deny_policy_block",
        decision: "deny",
        matchedPolicyIds: [policy.id],
      });
    }
    expect(moved.body.error?.code, "same error code as the run that started in A").toBe(reference.body.error?.code);

    // tools/list hides C for both runs and lists the control D for both.
    expect(await listedPing(startedInA.rpc, "C"), "started in A: tools/list hides C").toBeUndefined();
    expect(await listedPing(moving.rpc, "C"), "moved into A: tools/list hides C, as for the run that started in A").toBeUndefined();
    expect(await listedPing(startedInA.rpc, "D"), "started in A: tools/list lists D").toBeDefined();
    expect(await listedPing(moving.rpc, "D"), "moved into A: tools/list lists D").toBeDefined();
    expect(answered((await call(moving.rpc, names.d)).body, "D"), "moved into A: control").toBe(true);
  });

  it("keeps the require_approval policy of the start project in force after the task moves to a project with no policy, then to none; the call is not answered and the tool is still marked in tools/list", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    const policy = await policyOnCInProjectA(s, "require_approval");

    const expectApprovalStill = async (stage: string) => {
      // Arguments new to the task at each stage: the gateway decides the call after the
      // move, rather than replaying the request for approval made before it.
      const called = await call(run.rpc, names.c, { note: stage });
      expect(answered(called.body, "C"), `${stage}: gateway answered a connection that needs approval: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(409);
      expect(called.body.error?.data, `${stage}: the call waits for approval on the run's task`).toMatchObject({
        reasonCode: "approval_required",
        issueId: run.issue.id,
      });
      expect(await decidedBy(called.body.error.data.invocationId), `${stage}: the policy asked for approval`).toEqual({
        policyDecision: "require_approval",
        matchedPolicyIds: [policy.id],
      });
      // tools/list still lists the tool and marks it as needing approval, as before the move.
      const listed = await listedPing(run.rpc, "C");
      expect(listed, `${stage}: tools/list lists C`).toBeDefined();
      expect(listed!.description, `${stage}: tools/list marks C`).toMatch(APPROVAL_NOTE);
      // The control is not affected.
      expect(answered((await call(run.rpc, names.d)).body, "D"), `${stage}: control`).toBe(true);
      expect((await listedPing(run.rpc, "D"))?.description, `${stage}: tools/list does not mark D`).not.toMatch(APPROVAL_NOTE);
    };

    await expectApprovalStill("task in project A");
    await run.moveTask(s.projectB.id);
    await expectApprovalStill("task moved to project B (no policy)");
    await run.moveTask(null);
    await expectApprovalStill("task moved to no project");
    await run.moveTask(s.projectA.id);
    await expectApprovalStill("task moved back to project A");
  });

  it("does not ask approval of a run that started in a project with no require_approval policy", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectB);
    const names = await toolNames(run.rpc);
    await policyOnCInProjectA(s, "require_approval");

    for (const [stage, projectId] of [["task in project B", s.projectB.id], ["task moved to no project", null]] as const) {
      await run.moveTask(projectId);
      expect(answered((await call(run.rpc, names.c)).body, "C"), stage).toBe(true);
      expect((await listedPing(run.rpc, "C"))?.description, `${stage}: tools/list`).not.toMatch(APPROVAL_NOTE);
    }
  });

  it("keeps the rate_limit policy of the start project in force after the task moves, counting in the bucket the limit counted in at the start", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    const policy = await policyOnCInProjectA(s, "rate_limit", { config: windowAroundNow(2) });
    const counters = () => server.db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, policy.id));

    const expectLimited = async (stage: string) => {
      const called = await call(run.rpc, names.c);
      expect(answered(called.body, "C"), `${stage}: gateway answered past the limit: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(429);
      expect(called.body.error?.data, `${stage}: refusal is the rate limit`).toMatchObject({
        reasonCode: "rate_limited",
        matchedPolicyIds: [policy.id],
      });
      // The control has no limit.
      expect(answered((await call(run.rpc, names.d)).body, "D"), `${stage}: control`).toBe(true);
    };

    // One call in project A, one after the move to project B: the second is counted
    // through the start project, in the same bucket as the first.
    expect(answered((await call(run.rpc, names.c)).body, "C")).toBe(true);
    await run.moveTask(s.projectB.id);
    expect(answered((await call(run.rpc, names.c)).body, "C"), "second call, task in project B").toBe(true);
    const afterTwo = await counters();
    expect(afterTwo, "one bucket for both calls").toHaveLength(1);
    expect(afterTwo[0]!.limit - afterTwo[0]!.remaining).toBe(2);
    expect(afterTwo[0]!.counterKey.startsWith(`${policy.id}:`)).toBe(true);

    await expectLimited("task moved to project B, limit spent");
    await run.moveTask(null);
    await expectLimited("task moved to no project");
    await run.moveTask(s.projectA.id);
    await expectLimited("task moved back to project A");
    expect(await counters(), "still one bucket").toHaveLength(1);
  });

  it("limits a run whose task moved out of project A from the first call after the move (limit 1, spent in A)", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    const policy = await policyOnCInProjectA(s, "rate_limit", { config: windowAroundNow(1) });
    expect(answered((await call(run.rpc, names.c)).body, "C")).toBe(true);
    for (const [stage, projectId] of [["project B", s.projectB.id], ["no project", null]] as const) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, names.c);
      expect(answered(called.body, "C"), `${stage}: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.status, stage).toBe(429);
      expect(called.body.error?.data, stage).toMatchObject({ reasonCode: "rate_limited", matchedPolicyIds: [policy.id] });
    }
  });

  it("does not limit a run that started in a project with no rate_limit policy", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectB);
    const names = await toolNames(run.rpc);
    const policy = await policyOnCInProjectA(s, "rate_limit", { config: windowAroundNow(1) });
    for (const projectId of [s.projectB.id, null, s.projectB.id]) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, names.c);
      expect(answered(called.body, "C"), JSON.stringify(called.body)).toBe(true);
    }
    expect(await server.db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, policy.id))).toHaveLength(0);
  });

  it("an allow policy scoped to project A does not follow the run out of A (it permits, so it stays on the task's current project)", async () => {
    // The profile denies by default and includes only D, so only the allow policy lets C through.
    const s = await seed({ profileDefault: "deny" });
    const run = await s.startRun(s.projectA);
    await policyOnCInProjectA(s, "allow", { priority: 10 });
    expect((await run.rpc("initialize")).status).toBe(200);
    const c = await listedPing(run.rpc, "C");
    expect(c, "task in project A: tools/list lists C").toBeDefined();
    const inA = await call(run.rpc, c!.name);
    expect(answered(inA.body, "C"), `task in project A: ${JSON.stringify(inA.body)}`).toBe(true);

    for (const [stage, projectId] of [["task moved to project B", s.projectB.id], ["task moved to no project", null]] as const) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, c!.name);
      expect(answered(called.body, "C"), `${stage}: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.body.error?.data?.reasonCode, `${stage}: not the allow policy`).not.toBe("allow_policy");
      expect(await listedPing(run.rpc, "C"), `${stage}: tools/list hides C`).toBeUndefined();
      // The control, which the profile includes, still answers.
      const d = await listedPing(run.rpc, "D");
      expect(d, `${stage}: tools/list lists D`).toBeDefined();
      expect(answered((await call(run.rpc, d!.name)).body, "D"), `${stage}: control`).toBe(true);
    }
  });

  /** The policies that let each of a run's calls to C through, oldest first. */
  const permitsOfCalls = async (s: Seeded, runId: string) => (await server.db.select().from(toolInvocations)
    .where(and(eq(toolInvocations.runId, runId), eq(toolInvocations.connectionId, s.named.connection.id))))
    .sort((left, right) => left.createdAt.getTime() - right.createdAt.getTime())
    .map((row) => row.matchedPolicyIds);

  type Restriction = "block" | "require_approval" | "rate_limit";
  const RESTRICTIONS: readonly Restriction[] = ["block", "require_approval", "rate_limit"];

  /** A policy on connection C with the given selectors and conditions. */
  async function policyOnC(
    s: Seeded,
    policyType: Restriction | "allow",
    selectors: Record<string, unknown>,
    extra: { conditions?: Record<string, unknown>; config?: Record<string, unknown>; priority?: number } = {},
  ) {
    const [policy] = await server.db.insert(toolPolicies).values({
      companyId: s.company.id,
      name: `${policyType} on C`,
      policyType,
      priority: extra.priority ?? 100,
      selectors: { ...selectors, connectionId: s.named.connection.id },
      ...(extra.conditions ? { conditions: extra.conditions } : {}),
      ...(extra.config ? { config: extra.config } : {}),
    }).returning();
    return policy!;
  }

  /**
   * A trust rule on connection C in `project`, for any arguments, in the shape its writer
   * gives it. That writer promotes a reviewed action request once two matching actions
   * were approved, so the rule is written as its row here, like the other policies.
   */
  async function trustRuleOnC(s: Seeded, project: { id: string }, priority: number) {
    const [policy] = await server.db.insert(toolPolicies).values({
      companyId: s.company.id,
      name: "trust_rule on C",
      policyType: "trust_rule",
      priority,
      selectors: {
        agentId: s.agent.id,
        projectId: project.id,
        applicationId: s.named.connection.applicationId,
        connectionId: s.named.connection.id,
      },
      config: {
        trustRule: {
          argumentFilters: { allowAny: true },
          approvalThreshold: 2,
          sourceApprovalCount: 2,
          expiresAt: null,
          revokedAt: null,
          hitCount: 0,
          lastHitAt: null,
          catalogVersionHash: null,
          schemaHash: null,
        },
      },
    }).returning();
    return policy!;
  }

  /** The call to C is refused by `policyId` the way `kind` refuses, and tools/list shows it. */
  async function expectRestricted(stage: string, run: { rpc: Rpc; issue: { id: string } }, name: string, kind: Restriction, policyId: string) {
    // Arguments new to the task: the gateway decides this call, it does not replay one.
    const called = await call(run.rpc, name, { note: `${stage} ${randomUUID()}` });
    expect(answered(called.body, "C"), `${stage}: gateway answered C: ${JSON.stringify(called.body)}`).toBe(false);
    if (kind === "block") {
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(403);
      expect(called.body.error?.data, `${stage}: refusal is the block`).toMatchObject({
        reasonCode: "deny_policy_block",
        decision: "deny",
        matchedPolicyIds: [policyId],
      });
      expect(await listedPing(run.rpc, "C"), `${stage}: tools/list hides C`).toBeUndefined();
    } else if (kind === "require_approval") {
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(409);
      expect(called.body.error?.data, `${stage}: the call waits for approval on the run's task`).toMatchObject({
        reasonCode: "approval_required",
        issueId: run.issue.id,
      });
      expect(await decidedBy(called.body.error.data.invocationId), `${stage}: the policy asked for approval`).toEqual({
        policyDecision: "require_approval",
        matchedPolicyIds: [policyId],
      });
      expect((await listedPing(run.rpc, "C"))?.description, `${stage}: tools/list marks C`).toMatch(APPROVAL_NOTE);
    } else {
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(429);
      expect(called.body.error?.data, `${stage}: refusal is the rate limit`).toMatchObject({
        reasonCode: "rate_limited",
        matchedPolicyIds: [policyId],
      });
    }
  }

  for (const kind of RESTRICTIONS) {
    it(`keeps a ${kind} policy whose selector matches both projects and whose conditions hold only in the start project, after the task moves out of it`, async () => {
      const s = await seed();
      const run = await s.startRun(s.projectA);
      const names = await toolNames(run.rpc);
      // The selector names connection C only, so it matches in every project; the
      // condition holds only in project A.
      const policy = await policyOnC(s, kind, {}, {
        conditions: { context: { projectId: s.projectA.id } },
        ...(kind === "rate_limit" ? { config: windowAroundNow(1) } : {}),
      });
      if (kind === "rate_limit") {
        expect(answered((await call(run.rpc, names.c)).body, "C"), "task in project A: the one call the limit allows").toBe(true);
      }

      await expectRestricted("task in project A", run, names.c, kind, policy.id);
      await run.moveTask(s.projectB.id);
      await expectRestricted("task moved to project B, where the condition does not hold", run, names.c, kind, policy.id);
      await run.moveTask(null);
      await expectRestricted("task moved to no project", run, names.c, kind, policy.id);
      // The control: D is not restricted.
      expect(answered((await call(run.rpc, names.d)).body, "D"), "control connection").toBe(true);

      // The condition still decides: a run that started in project B is not restricted.
      const startedInB = await s.startRun(s.projectB);
      const inB = await call(startedInB.rpc, names.c);
      expect(answered(inB.body, "C"), `run that started in project B: ${JSON.stringify(inB.body)}`).toBe(true);
    });
  }

  for (const kind of RESTRICTIONS) {
    for (const permission of ["allow", "trust_rule"] as const) {
      it(`keeps the start project's ${kind} on C after the task moves to a project whose ${permission} on C comes first in priority order`, async () => {
        const s = await seed();
        const run = await s.startRun(s.projectA);
        const names = await toolNames(run.rpc);
        const restriction = await policyOnC(s, kind, { projectId: s.projectA.id }, {
          priority: 100,
          ...(kind === "rate_limit" ? { config: windowAroundNow(1) } : {}),
        });
        // Project B's permission on C, ahead of the restriction in priority order.
        const permit = permission === "allow"
          ? await policyOnC(s, "allow", { projectId: s.projectB.id }, { priority: 10 })
          : await trustRuleOnC(s, s.projectB, 10);
        if (kind === "rate_limit") {
          expect(answered((await call(run.rpc, names.c)).body, "C"), "task in project A: the one call the limit allows").toBe(true);
        }

        await expectRestricted("task in project A", run, names.c, kind, restriction.id);
        await run.moveTask(s.projectB.id);
        await expectRestricted(`task moved to project B, which has the ${permission}`, run, names.c, kind, restriction.id);
        await expectRestricted(`task in project B, next call`, run, names.c, kind, restriction.id);
        expect(answered((await call(run.rpc, names.d)).body, "D"), "control connection").toBe(true);

        // The permission is in force in project B: a run that started there calls C through it.
        const startedInB = await s.startRun(s.projectB);
        const inB = await call(startedInB.rpc, names.c);
        expect(answered(inB.body, "C"), `run that started in project B: ${JSON.stringify(inB.body)}`).toBe(true);
        expect(await permitsOfCalls(s, startedInB.run.id), `the ${permission} let the call through`).toEqual([[permit.id]]);
      });
    }
  }

  it("does not carry over a start project's require_approval that the start project's own trust rule clears, and the trust rule does not follow the run", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    // Project A asks approval for C, and its trust rule, ahead in priority order, clears C.
    await policyOnC(s, "require_approval", { projectId: s.projectA.id }, { priority: 100 });
    const trust = await trustRuleOnC(s, s.projectA, 40);

    for (const [stage, projectId] of [
      ["task in project A", s.projectA.id],
      ["task moved to project B", s.projectB.id],
      ["task moved to no project", null],
    ] as const) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, names.c);
      expect(called.status, `${stage}: ${JSON.stringify(called.body)}`).toBe(200);
      expect(answered(called.body, "C"), `${stage}: ${JSON.stringify(called.body)}`).toBe(true);
      expect((await listedPing(run.rpc, "C"))?.description, `${stage}: tools/list does not mark C`).not.toMatch(APPROVAL_NOTE);
    }
    // In A the trust rule let the call through. After the move neither project A policy
    // applies: the agent's profile lets it through, as for a run that started in B.
    expect(await permitsOfCalls(s, run.run.id)).toEqual([[trust.id], [], []]);
  });

  it("keeps the priority order of policies that name no project: an allow ahead of a block still permits after the move", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    const allow = await policyOnC(s, "allow", {}, { priority: 50 });
    await policyOnC(s, "block", {}, { priority: 200 });

    for (const [stage, projectId] of [
      ["task in project A", s.projectA.id],
      ["task moved to project B", s.projectB.id],
      ["task moved to no project", null],
    ] as const) {
      await run.moveTask(projectId);
      const called = await call(run.rpc, names.c);
      expect(answered(called.body, "C"), `${stage}: ${JSON.stringify(called.body)}`).toBe(true);
    }
    expect(await permitsOfCalls(s, run.run.id)).toEqual([[allow.id], [allow.id], [allow.id]]);
  });

  /** A gateway bound to `projectId`, and a token for the run on it, made by the gateway service. */
  async function projectGateway(s: Seeded, run: { id: string }, projectId: string) {
    const service = createToolGatewayService(server.db);
    const gateway = await service.createNamedGateway({
      companyId: s.company.id,
      body: { name: `Gateway ${randomUUID()}`, profileId: s.profile.id, projectId },
      actor: { agentId: s.agent.id },
    });
    const token = await service.createNamedGatewayToken({
      companyId: s.company.id,
      gatewayId: gateway.id,
      body: {
        name: "Run token",
        subjectType: "heartbeat_run",
        subjectId: run.id,
        clientLabel: "Task move test client",
        ownerNote: "",
        allowedActions: ["tools/list", "tools/call"],
        expiresAt: new Date(Date.now() + 10 * 60_000),
      },
      actor: { agentId: s.agent.id },
    });
    const path = `/mcp/gateways/${gateway.gatewayPublicId}`;
    return { gateway, rpc: (method: string, params?: Record<string, unknown>) => rpcAt(path, token.token, method, params) };
  }

  it("refuses a project-bound gateway's run token with 403 gateway_run_task_moved once the task left the gateway's project, and records it on the run and its task", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const bound = await projectGateway(s, run.run, s.projectA.id);

    // The task is still in the gateway's project.
    expect((await bound.rpc("initialize")).status).toBe(200);
    expect((await sessionRejections(s.company.id)).activity).toEqual([]);

    await run.moveTask(s.projectB.id);
    const refused = await bound.rpc("initialize");
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    const refusedText = JSON.stringify(refused.body);
    expect(refusedText).toContain("gateway_run_task_moved");
    for (const id of [run.run.id, run.issue.id, s.projectA.id, s.projectB.id]) expect(refusedText).toContain(id);
    expect((await bound.rpc("tools/list")).status, "tools/list is refused the same way").toBe(403);

    const { audits, activity } = await sessionRejections(s.company.id);
    expect(audits.length).toBeGreaterThanOrEqual(1);
    expect(audits[0]).toMatchObject({
      companyId: s.company.id,
      actorType: "agent",
      actorId: s.agent.id,
      outcome: "denied",
      reasonCode: "gateway_run_task_moved",
      details: expect.objectContaining({
        decision: "deny",
        reasonCode: "gateway_run_task_moved",
        runId: run.run.id,
        issueId: run.issue.id,
        gatewayId: bound.gateway.id,
        gatewayPublicId: bound.gateway.gatewayPublicId,
        snapshotProjectId: s.projectA.id,
        currentProjectId: s.projectB.id,
        gatewayProjectId: s.projectA.id,
      }),
    });
    expect(activity.length).toBe(audits.length);
    expect(activity[0]).toMatchObject({
      companyId: s.company.id,
      agentId: s.agent.id,
      runId: run.run.id,
      entityType: "issue",
      entityId: run.issue.id,
      details: expect.objectContaining({ reasonCode: "gateway_run_task_moved", issueId: run.issue.id }),
    });

    // Moving the task back restores the gateway.
    await run.moveTask(s.projectA.id);
    expect((await bound.rpc("initialize")).status).toBe(200);
  });

  it("serves a project-bound gateway only when its project is the one the task is in now, not the one the run started in", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    await run.moveTask(s.projectB.id);

    // Bound to project B, where the task is now: it serves the run, and both tools answer.
    const inB = await projectGateway(s, run.run, s.projectB.id);
    expect((await inB.rpc("initialize")).status).toBe(200);
    for (const label of ["C", "D"]) {
      const tool = await listedPing(inB.rpc, label);
      expect(tool, `gateway bound to B lists ${label}`).toBeDefined();
      const called = await call(inB.rpc, tool!.name);
      expect(answered(called.body, label), `gateway bound to B: ${label}: ${JSON.stringify(called.body)}`).toBe(true);
    }

    // Bound to project A, where the run started: refused as a moved task.
    const inA = await projectGateway(s, run.run, s.projectA.id);
    const refusedA = await inA.rpc("initialize");
    expect(refusedA.status, JSON.stringify(refusedA.body)).toBe(403);
    expect(JSON.stringify(refusedA.body)).toContain("gateway_run_task_moved");

    // The task is out of every project: a gateway bound to any project is refused.
    await run.moveTask(null);
    const refusedB = await inB.rpc("initialize");
    expect(refusedB.status, JSON.stringify(refusedB.body)).toBe(403);
    expect(JSON.stringify(refusedB.body)).toContain("gateway_run_task_moved");
  });

  it("records a refused run token of an inactive run on the run and its task, and keeps the 401", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    expect((await run.rpc("initialize")).status).toBe(200);
    await server.db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run.run.id));

    expect((await run.rpc("initialize")).status).toBe(401);

    const { audits, activity } = await sessionRejections(s.company.id);
    expect(activity).toHaveLength(1);
    expect(activity[0]).toMatchObject({
      agentId: s.agent.id,
      runId: run.run.id,
      entityType: "issue",
      entityId: run.issue.id,
      details: expect.objectContaining({
        decision: "deny",
        reasonCode: "gateway_token_run_inactive",
        snapshotProjectId: s.projectA.id,
        tokenPrefix: expect.any(String),
      }),
    });
    expect(audits).toHaveLength(1);
    expect(audits[0]).toMatchObject({ actorId: s.agent.id, outcome: "denied", reasonCode: "gateway_token_run_inactive" });
    expect(JSON.stringify(audits[0]!.details)).not.toContain(run.token);
    expect(JSON.stringify(activity[0]!.details)).not.toContain(run.token);
  });

  /**
   * The moved run's task is now in project B, whose block covers C. The moved run's
   * call to C is refused by that block, and tools/list hides C, the same as for a run
   * that started in B; the control D still answers for both.
   */
  async function expectBlockedAsStartedInB(s: Seeded, moved: { rpc: Rpc }, names: { c: string; d: string }, blockId: string) {
    const startedInB = await s.startRun(s.projectB);
    const codes: unknown[] = [];
    for (const [label, run] of [["task moved to project B", moved], ["run that started in project B", startedInB]] as const) {
      // Arguments new to the task: the gateway decides this call, it does not replay one.
      const called = await call(run.rpc, names.c, { note: `${label} ${randomUUID()}` });
      expect(answered(called.body, "C"), `${label}: gateway answered C: ${JSON.stringify(called.body)}`).toBe(false);
      expect(called.status, `${label}: ${JSON.stringify(called.body)}`).toBe(403);
      expect(called.body.error?.data, `${label}: refusal is project B's block`).toMatchObject({
        reasonCode: "deny_policy_block",
        decision: "deny",
        matchedPolicyIds: [blockId],
      });
      expect(await listedPing(run.rpc, "C"), `${label}: tools/list hides C`).toBeUndefined();
      expect(answered((await call(run.rpc, names.d)).body, "D"), `${label}: control`).toBe(true);
      expect(await listedPing(run.rpc, "D"), `${label}: tools/list lists D`).toBeDefined();
      codes.push(called.body.error?.code);
    }
    expect(codes[0], "same error code as the run that started in B").toBe(codes[1]);
  }

  it("refuses C with the block of the project the task moved to, and tools/list hides C, when the start project asks approval for C", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    // Project A asks approval for C; project B blocks C, later in priority order.
    const approval = await policyOnC(s, "require_approval", { projectId: s.projectA.id }, { priority: 10 });
    const block = await policyOnC(s, "block", { projectId: s.projectB.id }, { priority: 200 });

    await expectRestricted("task in project A", run, names.c, "require_approval", approval.id);
    await run.moveTask(s.projectB.id);
    await expectBlockedAsStartedInB(s, run, names, block.id);
  });

  it("refuses C with the start project's block, and tools/list hides C, when the project the task moved to asks approval for C", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    // Project A blocks C; project B asks approval for C, earlier in priority order.
    const block = await policyOnC(s, "block", { projectId: s.projectA.id }, { priority: 200 });
    const approval = await policyOnC(s, "require_approval", { projectId: s.projectB.id }, { priority: 10 });

    await expectRestricted("task in project A", run, names.c, "block", block.id);
    await run.moveTask(s.projectB.id);
    await expectRestricted("task moved to project B, which asks approval for C", run, names.c, "block", block.id);
    await expectRestricted("task in project B, next call", run, names.c, "block", block.id);
    expect(answered((await call(run.rpc, names.d)).body, "D"), "control connection").toBe(true);

    // Project B's require_approval is in force there: a run that started in B is asked.
    const startedInB = await s.startRun(s.projectB);
    await expectRestricted("run that started in project B", startedInB, names.c, "require_approval", approval.id);
  });

  it("refuses C with the block of the project the task moved to when the start project's rate limit on C is spent", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    // Project A limits C to one call; project B blocks C, later in priority order.
    const limit = await policyOnC(s, "rate_limit", { projectId: s.projectA.id }, { priority: 10, config: windowAroundNow(1) });
    const block = await policyOnC(s, "block", { projectId: s.projectB.id }, { priority: 200 });

    expect(answered((await call(run.rpc, names.c)).body, "C"), "task in project A: the one call the limit allows").toBe(true);
    await expectRestricted("task in project A, limit spent", run, names.c, "rate_limit", limit.id);
    await run.moveTask(s.projectB.id);
    await expectBlockedAsStartedInB(s, run, names, block.id);
  });

  it("keeps refusing C after the move when the start project's trust rule yields to its block, ahead of its require_approval", async () => {
    const s = await seed();
    const run = await s.startRun(s.projectA);
    const names = await toolNames(run.rpc);
    // Project A asked approval for C, a trust rule was promoted for C at the priority
    // its writer gives it (40), and C was blocked in A afterwards.
    await policyOnC(s, "require_approval", { projectId: s.projectA.id }, { priority: 100 });
    await trustRuleOnC(s, s.projectA, 40);
    const block = await policyOnC(s, "block", { projectId: s.projectA.id }, { priority: 100 });

    // In A the trust rule comes first and yields to the block.
    await expectRestricted("task in project A", run, names.c, "block", block.id);
    await run.moveTask(s.projectB.id);
    await expectRestricted("task moved to project B", run, names.c, "block", block.id);
    await run.moveTask(null);
    await expectRestricted("task moved to no project", run, names.c, "block", block.id);
    expect(answered((await call(run.rpc, names.d)).body, "D"), "control connection").toBe(true);

    // None of the three applies to a run that started in B.
    const startedInB = await s.startRun(s.projectB);
    const inB = await call(startedInB.rpc, names.c);
    expect(answered(inB.body, "C"), `run that started in project B: ${JSON.stringify(inB.body)}`).toBe(true);
  });
});

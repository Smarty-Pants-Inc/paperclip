import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, desc, eq } from "drizzle-orm";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  principalPermissionGrants,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * A board wake may name a comment in its payload. A comment reference that is
 * not a UUID must be refused at the route before a wake request or run is
 * queued; otherwise the queue's delivery recheck compares a uuid column with
 * the raw string after the insert has committed. Agent callers keep the
 * existing behavior: their comment markers are stripped and the wake proceeds.
 */
if (!support.supported) console.warn(`Skipping board wake malformed comment tests: ${support.reason}`);
describe.skipIf(!support.supported)("board wake with a malformed comment reference is refused before queueing", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const cookies = new Map<string, string>();
  let board: string;
  let issueSequence = 100;

  // What a signed-in member of a company holds by default on a real instance.
  const MEMBER_GRANTS = ["agents:create", "agents:configure", "skills:create", "environments:manage", "users:invite", "tasks:assign",
    "tools:manage_connections", "tools:manage_profiles", "tools:manage_runtime", "tools:use"];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    companyId = (await server.fixture({ connectionScenario: "fresh" })).companyId;
    board = randomUUID();
    await server.db.insert(authUsers).values({
      id: board,
      name: "board person",
      email: `${board}@fixture.invalid`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await server.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: board, status: "active", membershipRole: "member",
    });
    await server.db.insert(principalPermissionGrants).values(
      MEMBER_GRANTS.map(permissionKey => ({ companyId, principalType: "user", principalId: board, permissionKey })),
    );
    cookies.set(board, await server.humanSession(board));
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function target(comment?: string) {
    const agentId = randomUUID();
    const issueId = randomUUID();
    const number = issueSequence++;
    await server.db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Agent ${agentId.slice(0, 6)}`,
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      status: "active",
    });
    await server.db.insert(issues).values({
      id: issueId,
      companyId,
      issueNumber: number,
      identifier: `WAKE-${number}`,
      title: `Wake target ${number}`,
      status: "in_progress",
      assigneeAgentId: agentId,
    });
    let commentId: string | null = null;
    if (comment !== undefined) {
      const [row] = await server.db.insert(issueComments).values({
        companyId,
        issueId,
        authorType: "user",
        authorUserId: board,
        body: comment,
      }).returning({ id: issueComments.id });
      commentId = row!.id;
    }
    return { agentId, issueId, commentId };
  }

  async function agentToken(agentId: string) {
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "succeeded",
      invocationSource: "on_demand",
      triggerDetail: "system",
      finishedAt: new Date(),
      contextSnapshot: {},
    });
    return createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, board)!;
  }

  const boardCall = (method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method,
    headers: {
      "Content-Type": "application/json",
      Cookie: cookies.get(board)!,
      Origin: server.apiUrl,
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });

  const agentCall = (token: string, method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method,
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });

  async function counts(agentId: string) {
    const wakes = await server.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, agentId));
    const runs = await server.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.agentId, agentId));
    return { wakes: wakes.length, runs: runs.length };
  }

  it("(a) refuses a board wakeup whose payload.commentId is not a UUID", async () => {
    const { agentId, issueId } = await target();
    const before = await counts(agentId);
    const response = await boardCall("POST", `/agents/${agentId}/wakeup`, {
      source: "on_demand",
      payload: { issueId, commentId: "not-a-uuid" },
    });
    expect.soft(response.status, await response.clone().text()).toBe(400);
    const after = await counts(agentId);
    expect(after.wakes - before.wakes, "no wake request was written").toBe(0);
    expect(after.runs - before.runs, "no run was queued").toBe(0);
  });

  it("(b) refuses a board wakeup whose payload.wakeCommentId or wakeCommentIds is malformed", async () => {
    for (const marker of [
      { wakeCommentId: "not-a-uuid" },
      { wakeCommentIds: ["not-a-uuid"] },
    ]) {
      const { agentId, issueId } = await target();
      const before = await counts(agentId);
      const response = await boardCall("POST", `/agents/${agentId}/wakeup`, {
        source: "on_demand",
        payload: { issueId, ...marker },
      });
      expect.soft(response.status, await response.clone().text()).toBe(400);
      const after = await counts(agentId);
      expect(after.wakes - before.wakes, `${JSON.stringify(marker)}: no wake request was written`).toBe(0);
      expect(after.runs - before.runs, `${JSON.stringify(marker)}: no run was queued`).toBe(0);
    }
  });

  it("(c) refuses the same malformed marker through heartbeat/invoke", async () => {
    const { agentId, issueId } = await target();
    const before = await counts(agentId);
    const response = await boardCall("POST", `/agents/${agentId}/heartbeat/invoke`, {
      source: "on_demand",
      payload: { issueId, commentId: "not-a-uuid" },
    });
    expect.soft(response.status, await response.clone().text()).toBe(400);
    const after = await counts(agentId);
    expect(after.wakes - before.wakes, "no wake request was written").toBe(0);
    expect(after.runs - before.runs, "no run was queued").toBe(0);
  });

  it("(d) control: a board wake with a real comment id is admitted and its queued run carries the marker", async () => {
    const { agentId, issueId, commentId } = await target("A real board comment");
    const response = await boardCall("POST", `/agents/${agentId}/wakeup`, {
      source: "on_demand",
      payload: { issueId, commentId },
    });
    expect(response.status, await response.clone().text()).toBe(202);
    const receipt = await response.json() as { id?: string };
    const [run] = await server.db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(desc(heartbeatRuns.createdAt))
      .limit(1);
    expect(run, "a queued run exists").toBeDefined();
    if (receipt.id) expect(run!.id, "the response points at the queued run").toBe(receipt.id);
    expect(run!.contextSnapshot).toMatchObject({
      commentId,
      wakeCommentId: commentId,
      wakeCommentIds: [commentId],
    });
  });

  it("(f) control: an agent caller's malformed markers are stripped and its wake is admitted", async () => {
    const { agentId, issueId } = await target();
    const token = await agentToken(agentId);
    const before = await counts(agentId);
    const response = await agentCall(token, "POST", `/agents/${agentId}/wakeup`, {
      source: "on_demand",
      payload: {
        issueId,
        commentId: "not-a-uuid",
        wakeCommentId: "not-a-uuid",
        wakeCommentIds: ["not-a-uuid"],
      },
    });
    expect(response.status, await response.clone().text()).toBe(202);
    await response.clone().text();
    const after = await counts(agentId);
    expect(after.wakes - before.wakes, "the wake request was written").toBe(1);
    expect(after.runs - before.runs, "the run was queued").toBe(1);
    const wakes = await server.db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, agentId));
    const runs = await server.db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.agentId, agentId));
    expect(JSON.stringify(wakes), "no malformed marker survives on the wake request").not.toContain("not-a-uuid");
    expect(JSON.stringify(runs), "no malformed marker survives on the queued run").not.toContain("not-a-uuid");
  });
});

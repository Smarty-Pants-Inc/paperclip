import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// While an agent is paused, its saved messages wait in deferred wakes. The board
// reads the held list through GET /api/issues/:id/queued-comments. Two messages
// saved in two separate deferred wakes must both appear, in order; a single
// deferred wake with two messages is the control. Resuming through the agent
// route must send each message exactly once.

if (!support.supported) console.warn(`Skipping paused-agent held-message tests: ${support.reason}`);
describe.skipIf(!support.supported)("paused agent held messages", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let workspace: string;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const originalRateLimit = process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    server = await startRunnerApiTestServer({ humanSessions: true });
    workspace = await mkdtemp(join(tmpdir(), "paused-agent-held-messages-"));
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (workspace) await rm(workspace, { recursive: true, force: true });
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalRateLimit === undefined) delete process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
    else process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = originalRateLimit;
  });

  type Person = { id: string; role: "owner" | "member"; name: string; marker: string };

  async function pollUntil<T>(read: () => Promise<T>, ready: (value: T) => boolean, timeoutMs: number, label: string): Promise<T> {
    const deadline = Date.now() + timeoutMs;
    let value = await read();
    while (!ready(value) && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 50));
      value = await read();
    }
    expect(ready(value), label).toBe(true);
    return value;
  }

  async function seedCase() {
    const companyId = randomUUID();
    const prefix = `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
    const ownerMarker = `marker-${randomUUID()}`;
    const memberMarker = `marker-${randomUUID()}`;
    const owner: Person = { id: randomUUID(), role: "owner", name: `Owner ${ownerMarker}`, marker: ownerMarker };
    const member: Person = { id: randomUUID(), role: "member", name: `Member ${memberMarker}`, marker: memberMarker };
    await server.db.insert(companies).values({
      id: companyId,
      name: `Paused held messages ${companyId}`,
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
    });
    await server.db.insert(authUsers).values([owner, member].map(person => ({
      id: person.id,
      name: person.name,
      email: `${person.id}@fixture.invalid`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    })));
    await server.db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: owner.id, status: "active", membershipRole: "owner", updatedAt: new Date() },
      { companyId, principalType: "user", principalId: member.id, status: "active", membershipRole: "member", updatedAt: new Date() },
    ]);
    await ensureHumanRoleDefaultGrants(server.db, { companyId, principalId: owner.id, membershipRole: "owner", grantedByUserId: null });
    await ensureHumanRoleDefaultGrants(server.db, { companyId, principalId: member.id, membershipRole: "member", grantedByUserId: null });

    const agentId = randomUUID();
    await server.db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Worker ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "idle",
      lifecycleState: "ready",
      lifecycleHolds: [],
      adapterType: "process",
      adapterConfig: {
        command: process.execPath,
        args: ["-e", "process.exit(0)"],
        cwd: workspace,
        timeoutSec: 15,
      },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      permissions: {},
    });
    const issueId = randomUUID();
    await server.db.insert(issues).values({
      id: issueId,
      companyId,
      issueNumber: 1,
      identifier: `${prefix}-1`,
      title: `Held messages ${issueId.slice(0, 8)}`,
      description: "Fixture task for held messages.",
      status: "todo",
      priority: "medium",
      assigneeAgentId: agentId,
    });
    // A task that has run before saves a refused person message in its own deferred wake.
    await server.db.insert(heartbeatRuns).values({
      id: randomUUID(),
      companyId,
      agentId,
      status: "succeeded",
      invocationSource: "assignment",
      triggerDetail: "system",
      startedAt: new Date(Date.now() - 60_000),
      finishedAt: new Date(Date.now() - 50_000),
      contextSnapshot: { issueId },
    });

    const cookies = new Map<string, string>([
      [owner.id, await server.humanSession(owner.id)],
      [member.id, await server.humanSession(member.id)],
    ]);
    const people = [owner, member];
    async function call(actor: Person, method: string, path: string, body?: unknown) {
      const response = await fetch(`${server.apiUrl}/api${path}`, {
        method,
        headers: {
          "Content-Type": "application/json",
          Cookie: cookies.get(actor.id)!,
          Origin: server.apiUrl,
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      const text = await response.text();
      for (const other of people) {
        if (other.id === actor.id) continue;
        expect(text, `${method} ${path} as ${actor.role} must not disclose another member's marker`).not.toContain(other.marker);
      }
      return { status: response.status, text, body: text ? JSON.parse(text) : null };
    }
    async function pauseAgent(actor: Person) {
      const paused = await call(actor, "POST", `/agents/${agentId}/pause`, {});
      expect(paused.status, paused.text).toBe(200);
      await pollUntil(
        () => server.db.select({ lifecycleState: agents.lifecycleState, status: agents.status })
          .from(agents).where(eq(agents.id, agentId)).then(rows => rows[0]),
        row => row?.lifecycleState === "paused" && row?.status === "paused",
        20_000,
        "the agent reaches the paused state",
      );
    }
    async function postComment(actor: Person, text: string) {
      const posted = await call(actor, "POST", `/issues/${issueId}/comments`, {
        body: text,
        clientRequestId: randomUUID(),
      });
      expect(posted.status, posted.text).toBe(201);
      expect(posted.body?.id).toBeTruthy();
      return posted.body.id as string;
    }
    function deferredWakes() {
      return server.db.select({
        id: agentWakeupRequests.id,
        status: agentWakeupRequests.status,
        payload: agentWakeupRequests.payload,
      }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      )).orderBy(agentWakeupRequests.createdAt, agentWakeupRequests.id);
    }
    function commentIdsOfWake(payload: unknown) {
      const context = (payload as { _paperclipWakeContext?: { wakeCommentIds?: unknown } } | null)?._paperclipWakeContext;
      return Array.isArray(context?.wakeCommentIds) ? context!.wakeCommentIds as string[] : [];
    }
    async function waitForDeferredWakes(expected: string[][]) {
      await pollUntil(
        deferredWakes,
        wakes => JSON.stringify(wakes.map(wake => commentIdsOfWake(wake.payload))) === JSON.stringify(expected),
        10_000,
        "the held messages reach their deferred wakes",
      );
    }
    async function readHeld(actor: Person) {
      const listed = await call(actor, "GET", `/issues/${issueId}/queued-comments`);
      expect(listed.status, listed.text).toBe(200);
      return (listed.body?.entries ?? []).map((entry: { comment: { id: string } }) => entry.comment.id) as string[];
    }
    return { server, companyId, agentId, issueId, owner, member, call, pauseAgent, postComment, deferredWakes, commentIdsOfWake, waitForDeferredWakes, readHeld };
  }

  it("lists both messages held in separate deferred wakes while the agent is paused", async () => {
    const f = await seedCase();
    await f.pauseAgent(f.owner);

    const first = await f.postComment(f.owner, "First held message");
    await f.waitForDeferredWakes([[first]]);
    const second = await f.postComment(f.member, "Second held message");
    await f.waitForDeferredWakes([[first], [second]]);

    const listed = await f.readHeld(f.owner);
    expect(listed, "While an agent is paused, the board lists only the first held wake's messages; both held messages must be listed in order")
      .toEqual([first, second]);
  }, 60_000);

  it("keeps the first held message editable with the revision the board shows", async () => {
    const f = await seedCase();
    await f.pauseAgent(f.owner);
    const first = await f.postComment(f.owner, "First held message");
    await f.waitForDeferredWakes([[first]]);
    const second = await f.postComment(f.member, "Second held message");
    await f.waitForDeferredWakes([[first], [second]]);
    const path = `/issues/${f.issueId}/queued-comments`;
    const { body: queue } = await f.call(f.owner, "GET", path);
    expect(queue.entries[0]).toMatchObject({ comment: { id: first }, canEdit: true });
    const steer = await f.call(f.owner, "POST", `${path}/${first}/steer`, {
      queueId: queue.queueId, revision: queue.revision, targetRunId: randomUUID(),
    });
    expect(steer.status, steer.text).toBe(409);
    expect(steer.body.code).toBe("queued_comment_stale_target");
    const edit = await f.call(f.owner, "PATCH", `${path}/${first}`, {
      queueId: queue.queueId, revision: queue.revision, body: "Edited first message",
    });
    expect(edit.status, edit.text).toBe(200);
    expect(edit.body.entries[0].comment.body).toBe("Edited first message");
    await f.waitForDeferredWakes([[first], [second]]);
    const { body: updated } = await f.call(f.owner, "GET", path);
    const discard = await f.call(f.owner, "DELETE", `${path}/${first}`, {
      queueId: updated.queueId, revision: updated.revision,
    });
    expect(discard.status, discard.text).toBe(200);
    expect(await f.readHeld(f.member)).toEqual([second]);
    const { body: remaining } = await f.call(f.member, "GET", path);
    expect(remaining.entries[0]).toMatchObject({ comment: { id: second }, canEdit: true, canDiscard: true });
  }, 60_000);

  it("lists a repeated comment only once in first-seen dispatch order", async () => {
    const f = await seedCase();
    await f.pauseAgent(f.owner);
    const first = await f.postComment(f.owner, "First held message");
    await f.waitForDeferredWakes([[first]]);
    const second = await f.postComment(f.member, "Second held message");
    await f.waitForDeferredWakes([[first], [second]]);
    const [, later] = await f.deferredWakes();
    await f.server.db.update(agentWakeupRequests).set({
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{_paperclipWakeContext,wakeCommentIds}', ${JSON.stringify([first, second])}::jsonb)`,
    }).where(eq(agentWakeupRequests.id, later!.id));
    expect(await f.readHeld(f.member)).toEqual([first, second]);
    const { body: queue } = await f.call(f.member, "GET", `/issues/${f.issueId}/queued-comments`);
    expect(queue.entries[1]).toMatchObject({ position: 1, canEdit: false, canDiscard: false, heldForLaterWake: true });
  }, 60_000);

  it("lists both messages while the agent is paused when both wait in the same deferred wake", async () => {
    const f = await seedCase();
    await f.pauseAgent(f.member);
    const first = randomUUID();
    const second = randomUUID();
    const createdAt = new Date();
    await f.server.db.insert(issueComments).values([
      {
        id: first, companyId: f.companyId, issueId: f.issueId,
        authorType: "user", authorUserId: f.owner.id, body: "First same-wake message",
        createdAt, updatedAt: createdAt,
      },
      {
        id: second, companyId: f.companyId, issueId: f.issueId,
        authorType: "user", authorUserId: f.member.id, body: "Second same-wake message",
        createdAt: new Date(createdAt.getTime() + 1000), updatedAt: new Date(createdAt.getTime() + 1000),
      },
    ]);
    await f.server.db.insert(agentWakeupRequests).values({
      companyId: f.companyId,
      agentId: f.agentId,
      source: "issue_comment",
      reason: "issue_commented",
      status: "deferred_issue_execution",
      requestedByActorType: "user",
      requestedByActorId: f.owner.id,
      payload: {
        issueId: f.issueId,
        mutation: "comment",
        commentId: second,
        _paperclipWakeContext: {
          issueId: f.issueId,
          taskId: f.issueId,
          wakeReason: "issue_commented",
          source: "issue.comment",
          commentId: second,
          wakeCommentId: second,
          wakeCommentIds: [first, second],
        },
      },
    });
    expect(await f.readHeld(f.owner), "both messages in one held wake are listed while paused").toEqual([first, second]);
  }, 60_000);

  it("sends each message exactly once after the agent is resumed", async () => {
    const f = await seedCase();
    await f.pauseAgent(f.owner);
    const first = await f.postComment(f.owner, "First resumed message");
    await f.waitForDeferredWakes([[first]]);
    const second = await f.postComment(f.member, "Second resumed message");
    await f.waitForDeferredWakes([[first], [second]]);

    const resumed = await f.call(f.owner, "POST", `/agents/${f.agentId}/resume`, {});
    expect(resumed.status, resumed.text).toBe(200);
    await pollUntil(
      () => f.server.db.select({ lifecycleState: agents.lifecycleState, status: agents.status }).from(agents).where(eq(agents.id, f.agentId)).then(rows => rows[0]),
      row => row?.lifecycleState === "ready" && row?.status === "idle",
      15_000,
      "the agent reaches the ready state after resume",
    );
    type RunRow = { id: string; status: string; contextSnapshot: Record<string, unknown> | null };
    const readRuns = () => f.server.db.select({
      id: heartbeatRuns.id, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, f.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
    )) as Promise<RunRow[]>;
    const deliveredRuns = (runs: RunRow[], commentId: string) => runs.filter(run => {
      const context = run.contextSnapshot ?? {};
      const ids = Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds as string[] : [];
      return ids.includes(commentId) || context.wakeCommentId === commentId;
    });
    const heartbeat = heartbeatService(f.server.db);
    const runs = await pollUntil(
      async () => {
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        return readRuns();
      },
      all => [first, second].every(commentId => {
        const matches = deliveredRuns(all, commentId);
        return matches.length === 1 && matches[0]!.status === "succeeded";
      }),
      40_000,
      "each resumed message runs once and succeeds",
    );
    for (const [label, commentId] of [["first", first], ["second", second]] as const) {
      const matches = deliveredRuns(runs, commentId);
      expect(matches, `the ${label} message is sent in exactly one resumed run`).toHaveLength(1);
      expect(matches[0]!.status).toBe("succeeded");
    }
    expect(await f.readHeld(f.owner), "no held message remains listed after resume").toEqual([]);
    await drainHeartbeatRunsToQuiescence(f.server.db, heartbeat);
  }, 90_000);
});

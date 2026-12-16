// test-budget:allow-standalone-db: fork-only real-route case kept out of the upstream route suites so upstream syncs merge cleanly
import { randomUUID as id } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs, issueComments, issues,
  nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
let starter: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("correlated-stop-");
  db = createDb(database.connectionString);
  starter = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await starter?.$client.end({ timeout: 5 });
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

/** A person's message woke a Pi run; `status`, `runtimeMode` and `resultJson` give the run's state when the Stop arrives. */
async function chatRun(run: { status: "queued" | "running"; runtimeMode?: "native" | "legacy"; resultJson?: Record<string, unknown> }) {
  const companyId = id(), userId = `person-${id()}`, agentId = id(), issueId = id(), runId = id(), native = run.runtimeMode !== "legacy";
  await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "Stop", issuePrefix: `C${companyId.slice(0, 5).toUpperCase()}` });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Pi", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Chat", assigneeAgentId: agentId, status: "in_progress" });
  const [message] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user",
    body: "reply with the single word KILO", createdAt: new Date(Date.now() - 2_000) }).returning();
  await db.insert(runs).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand", nextEventSeq: 100,
    status: run.status, startedAt: run.status === "running" ? new Date() : null, runtimeMode: native ? "native" : "legacy",
    nativeIssueId: native ? issueId : null, driverKind: native ? "pi_rpc" : null, resultJson: run.resultJson ?? null,
    runnerProfileJson: native ? { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } : { adapterDispatch: { adapterType: "paperclip_runner" } },
    contextSnapshot: { issueId, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } });
  if (native) await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
  const app = express().use(express.json()).use((req, _res, next) => {
    req.actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false }; next();
  }).use("/api", agentRoutes(db)).use(errorHandler);
  const stop = (body: Record<string, unknown>) => request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send(body).then(r => r);
  const read = async () => (await db.select().from(runs).where(eq(runs.id, runId)))[0]!;
  return { companyId, userId, runId, messageId: message!.id, stop, read };
}

// An API caller's Stop carries a cancellationRequestId. When it settles a native run before the run's first
// turn, the cancellation under that id must find this Stop, not an earlier one, and the same id stays answerable.
describe("a Stop with a request id that reaches a native run before its first turn", () => {
  it.each(["started while the Stop of the waiting run was handled", "already started"] as const)("%s", async (shape) => {
    const waiting = shape !== "already started", requestId = id();
    const { companyId, userId, runId, messageId, stop, read } = await chatRun({ status: waiting ? "queued" : "running" });
    let first: Awaited<ReturnType<typeof stop>>;
    if (waiting) {
      // Another connection starts the run and holds that write until the Stop's waiting-run step waits on it.
      let release!: () => void, holding!: (pid: number) => void;
      const gate = new Promise<void>(resolve => { release = resolve; }), held = new Promise<number>(resolve => { holding = resolve; });
      const start = starter.transaction(async tx => {
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        await tx.update(runs).set({ status: "running", startedAt: new Date() }).where(eq(runs.id, runId));
        holding(Number(pid)); await gate;
      });
      const pid = await held, pressed = stop({ cancellationRequestId: requestId });
      try {
        await vi.waitFor(async () => {
          const [row] = await db.execute<{ blocked: boolean }>(sql`select exists(select 1 from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))) as blocked`);
          expect(row!.blocked).toBe(true);
        }, { timeout: 5_000, interval: 20 });
      } finally { release(); await start; }
      first = await pressed;
    } else first = await stop({ cancellationRequestId: requestId });

    expect(first.status, JSON.stringify(first.body)).toBe(200);
    expect(await read()).toMatchObject({ status: "cancelled", resultJson: {
      startupCancellation: { cancellationRequestId: requestId, requestedBy: { type: "board", userId } },
      personStop: { returned: [messageId] } } });
    expect((await db.select().from(activityLog).where(eq(activityLog.companyId, companyId))).map(row => row.action))
      .toContain("heartbeat.cancelled");
    // The same request again gets the same answer.
    const again = await stop({ cancellationRequestId: requestId });
    expect(again.status, JSON.stringify(again.body)).toBe(200);
    expect(again.body.status).toBe("cancelled");
  });

  // Paperclip's own correlated-Stop rules refuse these. The refused press hands nothing back and records nothing,
  // and the same request again gets the same answer.
  const plainFence = { requestedAt: new Date().toISOString(), beforeNativeSelection: false };
  const otherCaller = { type: "board", userId: "someone-else" };
  it.each([
    // What an overlapping plain Stop's first write leaves on the run before its cancellation runs.
    ["an earlier plain Stop's fence", "running", "native", () => ({ startupCancellation: plainFence })],
    ["another request's reservation", "running", "native", () => ({ startupCancellation: { ...plainFence, cancellationRequestId: id(), requestedBy: otherCaller } })],
    ["the same request id reserved by another caller", "running", "native",
      (requestId: string) => ({ startupCancellation: { ...plainFence, cancellationRequestId: requestId, requestedBy: otherCaller } })],
    ["a waiting run whose runtime is not native yet", "queued", "legacy", () => undefined],
  ] as const)("refuses a correlated Stop over %s", async (name, status, runtimeMode, state) => {
    const requestId = id(), { stop, read } = await chatRun({ status, runtimeMode, resultJson: state(requestId) });
    const before = await read();
    for (const press of [await stop({ cancellationRequestId: requestId }), await stop({ cancellationRequestId: requestId })]) {
      expect(press.status, JSON.stringify(press.body)).toBe(409);
      expect(press.body.error).toMatch(name.includes("another caller") ? /another actor/ : runtimeMode === "legacy" ? /requires a native run/ : /earlier Stop/);
    }
    const after = await read();
    expect({ status: after.status, resultJson: after.resultJson }).toEqual({ status: before.status, resultJson: before.resultJson });
  });
});

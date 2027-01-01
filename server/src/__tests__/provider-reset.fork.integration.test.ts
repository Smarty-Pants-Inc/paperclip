import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";

const minute = 60_000;
const hour = 60 * minute;
const day = 24 * hour;
const owner = "local-board";
let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let heartbeat: ReturnType<typeof heartbeatService>;
const app = express();

beforeAll(async () => {
  temporary = await startEmbeddedPostgresTestDatabase("provider-reset-");
  db = createDb(temporary.connectionString);
  heartbeat = heartbeatService(db);
  await db.insert(authUsers).values({ id: owner, name: "Owner", email: "owner@example.invalid",
    createdAt: new Date(), updatedAt: new Date() });
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: owner, source: "local_implicit" };
    next();
  });
  app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
  app.use(errorHandler);
}, 90_000);

afterAll(async () => {
  await heartbeat?.drainActiveRunExecutions();
  await db?.$client.end({ timeout: 5 });
  await temporary?.cleanup();
});

type Task = { companyId: string; agentId: string; issueId: string };
async function fixture(prefix: string) {
  const companyId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: prefix, issuePrefix: prefix, defaultDecisionOwnerUserId: owner });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner,
    status: "active", membershipRole: "owner" });
  return task(companyId);
}

async function task(companyId: string, existingAgent?: string) {
  const agentId = existingAgent ?? randomUUID();
  const issueId = randomUUID();
  if (!existingAgent) await db.insert(agents).values({ id: agentId, companyId, name: "Worker " + agentId,
    status: "idle", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('Ready')"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Continue work", status: "in_progress",
    assigneeAgentId: agentId, createdByUserId: owner, responsibleUserId: owner });
  return { companyId, agentId, issueId };
}

// Insert completed turns, not attempts: the server creates the hold and its scheduled successor.
async function turn(t: Task, at: number, reset: number | "unknown" | "success", grantId?: string, retryNowRequestedAt?: string) {
  const failed = reset !== "success";
  await db.insert(heartbeatRuns).values({ ...t, scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system",
    contextSnapshot: { issueId: t.issueId, ...(grantId && { aiConnection: { grantId } }), retryNowRequestedAt },
    status: failed ? "failed" : "succeeded", createdAt: new Date(at - 1000), startedAt: new Date(at - 1000),
    finishedAt: new Date(at), errorCode: failed ? "native_provider_usage_limit" : null,
    resultJson: failed ? { providerFailure: { schema: "paperclip.provider-failure.v1", provider: "anthropic", phase: "turn",
      category: "rate_limit", message: "Usage limit reached", retryability: "requires_action",
      ...(typeof reset === "number" && { retryAt: new Date(reset).toISOString() }) } } : {} });
}

async function shortage(t: Task, misses: number, grantId?: string, last = Date.now() - 1000) {
  for (let i = misses; i >= 0; --i) {
    const at = last - i * hour;
    await turn(t, at, at + minute, grantId);
  }
  return last;
}

function runs(t: Task) {
  return db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.issueId, t.issueId)));
}

async function schedule(t: Task) {
  await heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
    payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
  await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
  const scheduled = async () => (await runs(t)).find(row => row.status === "scheduled_retry");
  await expect.poll(scheduled, { timeout: 20_000 }).toBeDefined();
  const retry = (await scheduled())!;
  const held = (await runs(t)).find(row => row.id === retry.retryOfRunId)!;
  expect(held.errorCode).toBe("provider_limit_wait");
  return { due: retry.scheduledRetryAt!.getTime(), heldAt: held.finishedAt!.getTime() };
}

describe("provider resets through dispatch and the board", () => {
  it("slows the fourth retry of a service that always reports another minute, then keeps trying hourly", async () => {
    const t = await fixture("MIS");
    const last = await shortage(t, 3);
    expect((await schedule(t)).due).toBe(last + 15 * minute);
    const later = await task(t.companyId);
    const latest = await shortage(later, 12);
    expect((await schedule(later)).due).toBe(latest + hour);
  }, 60_000);

  it("keeps the first three resets and does not charge a different task for this agent's refusals", async () => {
    const t = await fixture("FST");
    const last = await shortage(t, 2);
    expect((await schedule(t)).due).toBe(last + minute + 1000);
    const busy = await task(t.companyId);
    const latest = await shortage(busy, 6);
    const fresh = await task(t.companyId, busy.agentId);
    expect((await schedule(fresh)).due).toBe(latest + minute + 1000);
  }, 60_000);

  it("does not charge daily rechecks before a weekly reset and forgets misses after success", async () => {
    const t = await fixture("DAY");
    const now = Date.now();
    for (let i = 5; i >= 0; --i) await turn(t, now - i * day, now + day * 2);
    const check = await schedule(t);
    expect(check.due - check.heldAt).toBe(day + 1000);
    const fresh = await task(t.companyId);
    await shortage(fresh, 6, undefined, now - 3 * minute);
    await turn(fresh, now - minute, "success");
    await turn(fresh, now, now + 3 * minute);
    expect((await schedule(fresh)).due).toBe(now + 3 * minute + 1000);
  }, 60_000);

  it("counts guessed resets but not failures on a previous account", async () => {
    const t = await fixture("UND");
    const now = Date.now() - 1000;
    for (let i = 4; i > 0; --i) await turn(t, now - i * 2 * hour, "unknown");
    await turn(t, now, now + minute);
    expect((await schedule(t)).due).toBe(now + 15 * minute);
    const changed = await task(t.companyId);
    await shortage(changed, 7, randomUUID(), now - 2 * minute);
    await turn(changed, now, now + minute);
    expect((await schedule(changed)).due).toBe(now + minute + 1000);
  }, 60_000);

  const ask = async (t: Task, action: "reply" | "retry") => {
    const result = await request(app).post(`/api/issues/${t.issueId}/${action === "reply" ? "comments" : "scheduled-retry/retry-now"}`)
      .send(action === "reply" ? { body: "Continue now" } : {});
    expect(result.status, JSON.stringify(result.body)).toBeLessThan(300);
    if (action === "retry") expect(result.body.outcome, result.body.message).toBe("promoted");
    await heartbeat.promoteDueScheduledRetries(new Date());
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
  };

  it.each(["reply", "retry"] as const)("a person's %s starts a slowed task whose reset has passed", async action => {
    const t = await fixture(action === "reply" ? "RPL" : "RTY");
    // This task's reset has passed. Another task on the account causes
    // a hold, then confirms the allowance is back before the slow retry.
    const now = Date.now();
    const last = await shortage(t, 3, undefined, now - 2 * minute);
    const sibling = await task(t.companyId, t.agentId);
    await turn(sibling, now - 2000, now + minute);
    expect((await schedule(t)).due).toBe(last + 15 * minute);
    await turn(sibling, Date.now(), "success");
    await ask(t, action);
    await expect.poll(async () => (await runs(t)).map(row => row.status), { timeout: 20_000 }).toContain("succeeded");
    expect((await runs(t)).filter(row => row.status === "scheduled_retry")).toHaveLength(0);
  }, 60_000);

  it.each(["reply", "retry"] as const)("a person's %s keeps one try at the reset even when another task moves it", async action => {
    const t = await fixture(action === "reply" ? "RPB" : "RTB");
    const last = await shortage(t, 4);
    const reset = last + minute;
    expect((await schedule(t)).due).toBe(last + 15 * minute);
    await ask(t, action);
    const waiting = async () => (await runs(t)).filter(row => row.status === "scheduled_retry").map(row => row.scheduledRetryAt!.getTime());
    await expect.poll(waiting, { timeout: 20_000 }).toEqual([reset + 1000]);

    // Promote the saved check with the scheduler's clock. Dispatch still sees
    // the later reset reported by another task on this account.
    const sibling = await task(t.companyId, t.agentId);
    const moved = reset + 2 * minute;
    await turn(sibling, Date.now(), moved);
    await heartbeat.promoteDueScheduledRetries(new Date(reset + 1000));
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
    await expect.poll(waiting, { timeout: 20_000 }).toEqual([moved + 1000]);
    expect((await runs(t)).filter(row => row.status === "succeeded" || row.status === "running")).toHaveLength(0);
  }, 60_000);

  it.each([0, 1, 2, 3, 4, 5, 6])("after Retry and %i more missed resets, counts the press only once", async misses => {
    const t = await fixture(`SEQ${misses}`);
    const last = Date.now() - 1000;
    const first = last - misses * hour;
    await shortage(t, 6, undefined, first - minute - 2000);
    const pressed = new Date(first - 30_000).toISOString();
    // All these turns were created after the press. Only the first consumes it.
    for (let at = first; at <= last; at += hour) await turn(t, at, at + minute, undefined, pressed);
    const delay = misses < 3 ? minute + 1000 : misses < 6 ? 15 * minute : hour;
    expect((await schedule(t)).due).toBe(last + delay);
  }, 60_000);

  it("a reply that comes while a refused turn was at work keeps one try, at the reset", async () => {
    const t = await fixture("RPW");
    const last = await shortage(t, 4);
    // Save the comment inside the last turn, independent of the speed of the test.
    await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorUserId: owner,
      body: "Continue now", createdAt: new Date(last - 500) });
    expect((await schedule(t)).due).toBe(last + minute + 1000);
    expect((await runs(t)).filter(row => row.status === "succeeded" || row.status === "running")).toHaveLength(0);
  }, 60_000);

  it("counts the slower wait from the task's own last refusal, not from another task's", async () => {
    const t = await fixture("OWN");
    const now = Date.now();
    await shortage(t, 4, undefined, now - 12 * minute);
    const sibling = await task(t.companyId, t.agentId);
    await turn(sibling, now, now + minute);
    expect((await schedule(t)).due).toBe(now + 3 * minute);
  }, 60_000);

  it("keeps the reported wait when the task's history cannot be read", async () => {
    const t = await fixture("BAD");
    const last = await shortage(t, 5);
    // The oldest creation time cannot be serialized for the reply lookup.
    await db.insert(heartbeatRuns).values({ ...t, scopeKind: "issue", invocationSource: "assignment",
      status: "failed", createdAt: sql`'-infinity'::timestamptz` });
    expect((await schedule(t)).due).toBe(last + minute + 1000);
  }, 60_000);
});

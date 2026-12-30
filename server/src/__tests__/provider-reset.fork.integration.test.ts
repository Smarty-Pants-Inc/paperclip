import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues,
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
async function turn(t: Task, at: number, reset: number | "unknown" | "success", grantId?: string, scope?: string) {
  const failed = reset !== "success";
  await db.insert(heartbeatRuns).values({ ...t, scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system",
    contextSnapshot: { issueId: t.issueId, ...(grantId && { aiConnection: { grantId } }), providerQuotaScope: scope },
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
  return { retry, delay: retry.scheduledRetryAt!.getTime() - held.finishedAt!.getTime() };
}

describe("provider resets through dispatch and the board", () => {
  it("slows the fourth retry of a service that always reports another minute, then keeps trying hourly", async () => {
    const t = await fixture("MIS");
    await shortage(t, 3);
    expect((await schedule(t)).delay).toBeGreaterThanOrEqual(15 * minute);
    const later = await task(t.companyId);
    await shortage(later, 12);
    expect((await schedule(later)).delay).toBeGreaterThanOrEqual(hour);
  }, 60_000);

  it("keeps the first three resets and does not charge a different task for this agent's refusals", async () => {
    const t = await fixture("FST");
    await shortage(t, 2);
    expect((await schedule(t)).delay).toBeLessThan(2 * minute);
    const busy = await task(t.companyId);
    await shortage(busy, 6);
    const fresh = await task(t.companyId, busy.agentId);
    expect((await schedule(fresh)).delay).toBeLessThan(2 * minute);
  }, 60_000);

  it("does not charge daily rechecks before a weekly reset and forgets misses after success", async () => {
    const t = await fixture("DAY");
    const now = Date.now();
    for (let i = 5; i >= 0; --i) await turn(t, now - i * day, now + day * 2);
    expect((await schedule(t)).delay).toBe(day + 1000);
    const fresh = await task(t.companyId);
    await shortage(fresh, 6, undefined, now - 3 * minute);
    await turn(fresh, now - minute, "success");
    await turn(fresh, now, now + 3 * minute);
    expect((await schedule(fresh)).delay).toBeLessThan(4 * minute);
  }, 60_000);

  it("counts guessed resets but not failures on a previous account", async () => {
    const t = await fixture("UND");
    const now = Date.now() - 1000;
    for (let i = 4; i > 0; --i) await turn(t, now - i * 2 * hour, "unknown");
    await turn(t, now, now + minute);
    expect((await schedule(t)).delay).toBeGreaterThanOrEqual(15 * minute);
    const changed = await task(t.companyId);
    await shortage(changed, 7, randomUUID(), now - 2 * minute);
    await turn(changed, now, now + minute);
    expect((await schedule(changed)).delay).toBeLessThan(2 * minute);
  }, 60_000);

  it.each(["reply", "retry"])("a person's %s starts a slowed task without waiting for the deadline", async action => {
    const t = await fixture(action === "reply" ? "RPL" : "RTY");
    await shortage(t, 4);
    const { delay } = await schedule(t);
    expect(delay).toBeGreaterThanOrEqual(15 * minute);
    const route = action === "reply" ? "comments" : "scheduled-retry/retry-now";
    const result = await request(app).post(`/api/issues/${t.issueId}/${route}`).send(action === "reply" ? { body: "Continue now" } : {});
    expect(result.status, JSON.stringify(result.body)).toBeLessThan(300);
    await heartbeat.promoteDueScheduledRetries(new Date());
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
    await expect.poll(async () => (await runs(t)).map(row => row.status), { timeout: 20_000 }).toContain("succeeded");
    expect((await runs(t)).filter(row => row.status === "scheduled_retry")).toHaveLength(0);
  }, 60_000);
});

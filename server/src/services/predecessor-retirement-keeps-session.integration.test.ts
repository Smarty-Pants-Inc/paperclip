import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { failedOnlyOnControllerLease } from "./continuation-cause.js";
import { nativeSessionUntouchedByRun } from "./fresh-continuation-fallback.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE } from "./native-runtime/predecessor-retirement.js";

// A new run that could not retire the previous run's warm Runner on a reused sandbox fails with
// native_predecessor_retirement_unproven before any provider work. Its continuation resumes the task's own session
// only when the failure counts as a controller-only one; otherwise the continuation starts the session fresh.
describe("a run that failed because the previous Runner's retirement was unproven", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("predecessor-retirement-keeps-session-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function failedRun(errorCode: string, providerTurn: boolean) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Retirement unproven", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "active", adapterType: "paperclip_runner", adapterConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native",
      nativeIssueId: issueId, issueId, contextSnapshot: { issueId }, invocationSource: "on_demand", errorCode, finishedAt: new Date() }).returning();
    if (providerTurn) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.accepted",
      payload: { prpEvent: { turnId: "turn-1" } } });
    return run;
  }

  it("is a controller-only failure", () => {
    expect(failedOnlyOnControllerLease({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE })).toBe(true);
  });

  it("leaves the task's session untouched when no provider turn started, so the continuation keeps it", async () => {
    const run = await failedRun(NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, false);
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(true);
  }, 30_000);

  it("does not keep the session when a provider turn started (the continuation goes fresh)", async () => {
    const run = await failedRun(NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, true);
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(false);
  }, 30_000);

  it("counts the live row: the generic adapter_failed code with the retirement's own error text", () => {
    const error = "The previous run's session on this sandbox could not be retired (Boat command result_unconfirmed, evidence=unknown (possibly ran).)";
    expect(failedOnlyOnControllerLease({ errorCode: "adapter_failed", error })).toBe(true);
    expect(failedOnlyOnControllerLease({ errorCode: "adapter_failed", error: "Sandbox provider rejected the request (quota)" })).toBe(false);
    expect(failedOnlyOnControllerLease({ errorCode: "adapter_failed", error: null })).toBe(false);
  });

  it("still does not count an unrelated failure code as controller-only", async () => {
    const run = await failedRun("native_provider_failed", false);
    expect(failedOnlyOnControllerLease(run)).toBe(false);
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(false);
  }, 30_000);
});

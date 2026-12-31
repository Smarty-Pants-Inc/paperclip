import { randomUUID } from "node:crypto";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { asc, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { PLACE_IN_LINE_KEY } from "./place-in-line.fork.js";

// The provider has no computer for a run, again and again. Each next try carries where the first one stood in the line of waiting runs.
// Real server, queue, retries and PostgreSQL; the provider's answers are made up.
describe("the place in the line of a run that the provider had no computer for", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, count = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("place-in-line-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values({ id: "person", name: "Person", email: "person@example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); }, 60_000);

  const noComputer = () => new JsonRpcCallError({ code: -32000, message: "Sandbox creation failed (HTTP 502)",
    data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 502 } } });

  it.each([["on", "true"], ["off", undefined]] as const)("is handed on from try to try with the setting %s", async (_name, setting) => {
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", setting);
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), prefix = `PL${String.fromCharCode(65 + count++)}`;
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: prefix, defaultResponsibleUserId: "person", defaultDecisionOwnerUserId: "person" });
    await db.insert(companyMemberships).values({ companyId, principalId: "person", principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('done')"], cwd: process.cwd() } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the notes", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: "person", issueNumber: 1, identifier: `${prefix}-1` });
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local, acquireRunLease: async () => { throw noComputer(); } }] }) });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const work = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", payload: { issueId }, requestedByActorType: "user", requestedByActorId: "person",
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" } });
    await work();
    for (let retry = 0; retry < 3; retry++) {
      const due = new Date(), scheduled = (await runs()).find(run => run.status === "scheduled_retry");
      await db.update(heartbeatRuns).set({ scheduledRetryAt: due }).where(eq(heartbeatRuns.id, scheduled!.id));
      await heartbeat.promoteDueScheduledRetries(due);
      await work();
    }
    const all = await runs(), first = all[0]!;
    // Two quick tries, and then the patient wait for the provider.
    expect(all.map(run => [run.status, run.errorCode])).toEqual([...Array(4).fill(["failed", "environment_provider_unavailable"]), ["scheduled_retry", null]]);
    expect(all.slice(1).map(run => run.contextSnapshot?.[PLACE_IN_LINE_KEY])).toEqual(all.slice(1).map((_run, at) => setting ? { since: first.createdAt.toISOString(), after: all[at]!.id, first: first.id, wake: first.wakeupRequestId, reason: "issue_commented" } : undefined));
  }, 120_000);
});

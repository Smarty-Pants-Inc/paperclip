import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { personStartupStopDidNoProviderWork } from "./stopped-follower.js";
import { startStoppedBeforeRunner } from "./stopped-start-proof.fork.js";

// Fork: a person's Stop reached a start that its server had claimed, before any Runner of it was heard from. Their next message goes on in the same
// conversation once the start's sandbox is on record as stopped. Until then a Runner that was asked for may still come up in it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a person's Stop of a start that was claimed and had no Runner yet", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const companyId = randomUUID(), person = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stopped-claimed-start-");
    db = createDb(database.connectionString) as unknown as Db;
    await db.insert(authUsers).values({ id: person, name: "Member", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "SCS", defaultResponsibleUserId: person });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {} });
  }, 120_000);
  afterAll(async () => { await (db as unknown as ReturnType<typeof createDb>)?.$client.end(); await database?.cleanup(); });

  async function stoppedStart({ sandbox, heard, processPid, inherited }: { sandbox: "stopped" | "not confirmed" | "none"; heard?: string; processPid?: number; inherited?: true }) {
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), at = new Date();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, invocationSource: "automation", triggerDetail: "system", responsibleUserId: person,
      runtimeMode: "native", driverKind: "pi_rpc", status: "cancelled", nativeSessionId: sessionId, runnerInstanceId: randomUUID(), processPid, startedAt: at, finishedAt: at,
      runnerProfileJson: { sessionCheckpoint: { identity: { runId } }, ...(inherited ? { inheritedProcessIdentityRunId: randomUUID() } : {}) }, resultJson: { cancelledByActorType: "user", cancelledByUserId: person,
        startupCancellation: { errorCode: "cancelled", requestedAt: at.toISOString() }, nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId,
          scope: "run", reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", attempt: 1, controllerGeneration: 1, controllerBootId: randomUUID(), failureCode: "native_retry_cancelled" });
    const saw = (eventType: string, seq: number) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType, stream: "system", level: "info", message: eventType });
    await saw(PROCESS_START_REQUESTED, 1);
    if (heard) await saw(heard, 2);
    const lease = { id: randomUUID(), companyId, heartbeatRunId: runId, provider: "boat", providerLeaseId: randomUUID() };
    if (sandbox !== "none") await db.insert(environmentLeases).values({ ...lease, issueId, leasePolicy: "reuse_by_environment",
      ...(sandbox === "stopped" ? { status: "released", releasedAt: at, cleanupStatus: "success",
        metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } } : { status: "active" }) });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body: "Only April, please." }).returning();
    return { companyId, runId, userId: person, commentId: comment!.id, issueId, sessionId };
  }

  it("keeps the conversation when its sandbox is on record as stopped", async () => {
    expect(await personStartupStopDidNoProviderWork(db, await stoppedStart({ sandbox: "stopped" }))).toBe(true);
  });

  // A start in the same session is given the process number of the run before it. It is taken off again only some time after the start has ended.
  it("keeps the conversation while the number of the process before it is still on record", async () => {
    const { sessionId, issueId, ...stopped } = await stoppedStart({ sandbox: "stopped", processPid: 4242, inherited: true });
    expect(await personStartupStopDidNoProviderWork(db, stopped)).toBe(true);
    expect(await startStoppedBeforeRunner(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, runId: stopped.runId })).not.toBeNull();
  });

  it.each([
    ["nothing confirms that its sandbox stopped", { sandbox: "not confirmed" }],
    ["no sandbox is on record", { sandbox: "none" }],
    ["its Runner was heard from", { sandbox: "stopped", heard: "adapter.invoke" }],
    ["its session was opened", { sandbox: "stopped", heard: "session.started" }],
    ["a process of it is on record", { sandbox: "stopped", processPid: 4242 }],
    ["a process of its own has taken the place of the one before it", { sandbox: "stopped", processPid: 4242, inherited: true, heard: PROCESS_IDENTITY_RECORDED }],
  ] as const)("proves nothing when %s", async (_what, how) => {
    expect(await personStartupStopDidNoProviderWork(db, await stoppedStart(how))).toBe(false);
  });

  it("proves nothing for another person", async () => {
    expect(await personStartupStopDidNoProviderWork(db, { ...await stoppedStart({ sandbox: "stopped" }), userId: randomUUID() })).toBe(false);
  });

  // The next start waits for that server before it looks into the sandbox. Here, where it is only admitted, nothing is opened.
  it("keeps the conversation while the server that ran it hasn't let go of it, and the next start's own question waits for that", async () => {
    const { sessionId, issueId, ...stopped } = await stoppedStart({ sandbox: "stopped" });
    await db.update(nativeRunFinalizations).set({ leaseOwner: "a server", leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, stopped.runId));
    expect(await personStartupStopDidNoProviderWork(db, stopped)).toBe(true);
    expect(await startStoppedBeforeRunner(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, runId: stopped.runId })).toBeNull();
  });
});

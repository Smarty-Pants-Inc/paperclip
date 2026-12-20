import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { findNativeSessionResumeRun } from "../services/native-runtime/native-session-resume.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Inherited follower refusal resume tests unavailable: ${support.reason}`);

(support.supported ? describe : describe.skip)("resume past a refused inherited follower", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const issueId = randomUUID();
  const sessionId = randomUUID();
  const sourceId = randomUUID();
  const currentId = randomUUID();
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));

  const sourceCheckpoint = () => ({
    backendKind: "runner",
    driverKind: "codex_app_server",
    sessionId: "fixture-provider-thread",
    providerSessionId: "fixture-provider-thread",
    cursor: "2",
    activeTurnId: null,
    terminal: null,
    pendingRuntimeRequests: [],
    identity: { companyId, agentId, issueId, runId: sourceId, sessionId },
  });
  const inheritedCheckpoint = (runId: string) => ({
    ...sourceCheckpoint(),
    cursor: null,
    identity: { companyId, agentId, issueId, runId, sessionId },
  });
  const selection = (beforeCreatedAt = at(30)) => ({
    companyId,
    agentId,
    issueId,
    normalizedSessionId: sessionId,
    currentRunId: currentId,
    beforeCreatedAt,
  });

  const sourceRun = () => ({
    id: sourceId,
    companyId,
    agentId,
    nativeIssueId: issueId,
    nativeSessionId: sessionId,
    runtimeMode: "native",
    status: "succeeded",
    errorCode: null,
    createdAt: at(0),
    processPid: 17,
    processGroupId: 19,
    processStartedAt: at(0),
    sessionIdAfter: null,
    resultJson: {},
    runnerProfileJson: { sessionCheckpoint: sourceCheckpoint() },
  });
  const refusedFollower = (id: string, overrides: Partial<ReturnType<typeof sourceRun>> = {}) => ({
    id,
    companyId,
    agentId,
    nativeIssueId: issueId,
    nativeSessionId: sessionId,
    runtimeMode: "native",
    status: "failed",
    errorCode: "runner_harness_state_mismatch",
    createdAt: at(10),
    processPid: null,
    processGroupId: null,
    processStartedAt: null,
    sessionIdAfter: null,
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    runnerProfileJson: { sessionCheckpoint: inheritedCheckpoint(id) },
    ...overrides,
  });
  const currentRun = () => ({
    id: currentId,
    companyId,
    agentId,
    nativeIssueId: issueId,
    nativeSessionId: sessionId,
    runtimeMode: "native",
    status: "running",
    createdAt: at(30),
    runnerProfileJson: {},
  });
  const controllerRecord = (runId: string) => db.insert(nativeRunFinalizations).values({
    companyId,
    issueId,
    runId,
    phase: "terminal_failure",
    failureCode: "runner_harness_state_mismatch",
    resultId: null,
    leaseOwner: null,
    controllerPid: null,
  });

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("inherited-follower-refused-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Fixture Works", issuePrefix: `FW${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Fixture Agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fixture task" });
  }, 90_000);
  afterEach(async () => {
    await db.delete(nativeRunResults).where(eq(nativeRunResults.companyId, companyId));
    await db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.companyId, companyId));
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, companyId));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, companyId));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
  });
  afterAll(async () => {
    if (!db) return;
    try {
      await db.delete(issues).where(eq(issues.companyId, companyId));
      await db.delete(agents).where(eq(agents.companyId, companyId));
      await db.delete(companies).where(eq(companies.id, companyId));
    } finally {
      try { await db.$client.end({ timeout: 0 }); }
      finally { await database.cleanup(); }
    }
  });

  it("keeps a refused follower with a process id as the resume barrier", async () => {
    const refusedId = randomUUID();
    await db.insert(heartbeatRuns).values([
      sourceRun(),
      refusedFollower(refusedId, { processPid: 4242 }),
      currentRun(),
    ]);
    await controllerRecord(refusedId);

    const selected = await findNativeSessionResumeRun(db, selection());
    expect(selected?.id).toBe(refusedId);
  });

  it("keeps a refused follower without a controller record as the resume barrier", async () => {
    const refusedId = randomUUID();
    await db.insert(heartbeatRuns).values([sourceRun(), refusedFollower(refusedId), currentRun()]);

    const selected = await findNativeSessionResumeRun(db, selection());
    expect(selected?.id).toBe(refusedId);
  });

  it("skips a refused follower with no process and a controller record that proves it never started", async () => {
    const refusedId = randomUUID();
    await db.insert(heartbeatRuns).values([sourceRun(), refusedFollower(refusedId), currentRun()]);
    await controllerRecord(refusedId);

    const selected = await findNativeSessionResumeRun(db, selection());
    expect(selected?.id).toBe(sourceId);
  });
});

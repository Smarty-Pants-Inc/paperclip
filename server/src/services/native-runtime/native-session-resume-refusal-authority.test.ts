import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { isPersonExplicitStartFresh, refusalTargetForTask } from "./native-session-resume-refusal.js";

const REFUSED = "native_checkpoint_resume_refused";

/**
 * A refused conversation is left only by a person's own start-fresh that was aimed at THAT session and THAT refusal, that
 * their own request created, and that the run actually consumed. Real Postgres rows, no stand-ins.
 */
describe("a refused conversation's authorized transition", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, issueId: string;
  const person = "operator";
  const refusedSession = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-refusal-authority-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => temporary?.cleanup());

  beforeEach(async () => {
    companyId = randomUUID(); agentId = randomUUID(); issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Refusal authority", issuePrefix: `RA${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", adapterType: "codex_local", status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Refused conversation", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
  });

  /** The refusal: a failed run on the refused session that stopped for a person. */
  async function refusal() {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, nativeSessionId: refusedSession, status: "failed",
      runtimeMode: "native", errorCode: REFUSED, startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 50_000),
      contextSnapshot: { issueId }, resultJson: { checkpointResumeRefusal: { boundProviderSessionId: "provider-owner" } } }).returning();
    return run!;
  }

  /** A person's request to start fresh, and the run it created on another session. */
  async function startFresh(input: { refusedRunId: string; sessionId?: string; reason?: string; opened: boolean; context?: Record<string, unknown> }) {
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: input.reason ?? "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId } }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, nativeSessionId: randomUUID(), status: "succeeded",
      runtimeMode: "native", wakeupRequestId: wake!.id, startedAt: new Date(Date.now() - 20_000), finishedAt: new Date(Date.now() - 10_000),
      contextSnapshot: { issueId, forceFreshSession: true,
        explicitStartFresh: { actorId: person, sessionId: input.sessionId ?? refusedSession, refusedRunId: input.refusedRunId, pointerSessionId: refusedSession },
        ...(input.context ?? {}) } }).returning();
    if (input.opened) await db.insert(heartbeatRunEvents).values({ companyId, runId: run!.id, agentId, seq: 1, eventType: "session.started" });
    return run!;
  }

  const agent = () => ({ id: agentId, companyId });

  it("holds the conversation when nothing has left it", async () => {
    const refused = await refusal();
    expect(await refusalTargetForTask(db, agent(), issueId, refusedSession)).toMatchObject({ sessionId: refusedSession, refusal: { runId: refused.id } });
  });

  it("is left by a start-fresh the run actually consumed (it opened its session)", async () => {
    const refused = await refusal();
    await startFresh({ refusedRunId: refused.id, opened: true });
    expect(await refusalTargetForTask(db, agent(), issueId, refusedSession)).toBeNull();
  });

  it("is NOT left by a run that merely had another session selected, with no session ever opened", async () => {
    const refused = await refusal();
    await startFresh({ refusedRunId: refused.id, opened: false });
    expect(await refusalTargetForTask(db, agent(), issueId, refusedSession)).toMatchObject({ sessionId: refusedSession });
  });

  it("is NOT left by a task Retry, even if it opened a session", async () => {
    const refused = await refusal();
    await startFresh({ refusedRunId: refused.id, opened: true, reason: "task_retry" });
    expect(await refusalTargetForTask(db, agent(), issueId, refusedSession)).toMatchObject({ sessionId: refusedSession });
  });

  it("is NOT left by a run that inherited a retry or a previous run", async () => {
    const refused = await refusal();
    await startFresh({ refusedRunId: refused.id, opened: true, context: { previousRunId: randomUUID() } });
    expect(await refusalTargetForTask(db, agent(), issueId, refusedSession)).toMatchObject({ sessionId: refusedSession });
  });

  describe("a start-fresh is aimed at the pointer the person saw", () => {
    const aimed = (pointerSessionId: string | null) => ({ sessionId: refusedSession, refusedRunId: "", pointerSessionId });

    it("lifts the hold while the saved pointer is the one the request was made against", async () => {
      const refused = await refusal();
      const run = await startFresh({ refusedRunId: refused.id, opened: false });
      expect(await isPersonExplicitStartFresh(db, companyId, run.id, run.contextSnapshot as Record<string, unknown>,
        { ...aimed(refusedSession), refusedRunId: refused.id })).toBe(true);
    });

    it("does not lift it once the pointer has moved to another session", async () => {
      const refused = await refusal();
      const run = await startFresh({ refusedRunId: refused.id, opened: false });
      expect(await isPersonExplicitStartFresh(db, companyId, run.id, run.contextSnapshot as Record<string, unknown>,
        { ...aimed(randomUUID()), refusedRunId: refused.id })).toBe(false);
    });
  });
});

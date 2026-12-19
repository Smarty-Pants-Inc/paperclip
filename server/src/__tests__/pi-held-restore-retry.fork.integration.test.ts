import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agents, agentTaskSessions, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { describe, expect, it } from "vitest";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { NativeCheckpointResumeRefusedError } from "../services/native-runtime/native-checkpoint-resume-stop.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { retryKeepsSession } from "../services/native-runtime/retry-keeps-session.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

// A kept Pi conversation whose restore could not be
// made stops HELD (pi_history_resume_refused). A person's Retry reruns the restore, every time: only an explicit new
// conversation starts fresh. An ordinary failed chain keeps its one kept-session Retry.
// Real heartbeat, queue, Retry and run completion on embedded Postgres; the Pi backend is synthetic: its first run
// opens and completes a turn, and each later run's exact recovery does what the case says. Synthetic data only.
type Recovery = "held" | "turn_fails";

function piBackend(db: ReturnType<typeof createDb>, recovery: () => Recovery): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId: string;
    let activeTurnId: string | null = null;
    let fails = false;
    const turn = Promise.withResolvers<string>();
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      steer: async () => {},
      interrupt: async () => {},
      startTurn: async () => {
        const turnId = randomUUID();
        activeTurnId = turnId;
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
          schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`, sourceSeq,
          runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
          schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload,
        });
        yield event(1, "turn.started", {});
        activeTurnId = null;
        if (fails) {
          yield event(2, "turn.failed", { error: { message: "synthetic provider failure" } });
          return;
        }
        yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Done." });
        yield event(3, "turn.completed", { status: "completed" });
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: "kept-pi-session", identity,
        providerSessionId: "kept-pi-provider-session", cursor: null, activeTurnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        if (!run?.runnerInstanceId) throw new Error("Normal native admission did not persist a runner identity");
        sourceInstanceId = run.runnerInstanceId;
        return { kind: "mock", name: "pi-held-restore-retry", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => {
        identity = snapshot.identity;
        if (recovery() === "held") {
          // What the executor throws on a replaced box, and for a refused Pi history restore.
          throw new NativeCheckpointResumeRefusedError("pi_history_resume_refused", "pi_history_resume_refused: the "
            + "conversation's history could not be restored onto this box; not replaced by a new conversation");
        }
        fails = true;
        return { recovered: true, session };
      },
    };
  };
}

describe.skipIf(!support.supported)("a person's Retry after a held Pi restore", () => {
  const fixture = nativeRestartFixture({});

  it.each([
    ["held", "pi_history_resume_refused: every Retry reruns the restore"],
    ["turn_fails", "an ordinary failed chain (control): one kept-session Retry, then fresh"],
  ] as const)("%s: %s", async (mode, _description) => {
    const { companyId, agentId } = fixture.current;
    const db = createDb(fixture.current.temporary.connectionString);
    let recovery: Recovery = mode;
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: piBackend(db, () => recovery) });
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "pi_rpc", model: "openai/gpt-5" } }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const [issue] = await db.insert(issues).values({ companyId, title: `Kept Pi conversation (${mode})`, status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning();
    const issueId = issue!.id;
    const message = async (body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body })
        .returning();
      const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId, commentId: comment!.id }, contextSnapshot: { issueId, taskKey: issueId, wakeCommentId: comment!.id } });
      expect(run).not.toBeNull();
      await waitForCondition("the run to settle", () => heartbeat.getTaskDrainStatus().quiescent);
      return (await heartbeat.getRun(run!.id))!;
    };
    const pointer = async () => {
      const [row] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
        eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
      return { lastRunId: row?.lastRunId ?? null, sessionId: (row?.sessionParamsJson as { sessionId?: unknown } | null)?.sessionId ?? null };
    };
    const retry = async (sourceRunId: string, press: number) => {
      console.log(`[held-retry ${mode}] retryKeepsSession before press ${press}: ${await retryKeepsSession(db as never, { companyId, issueId,
        agentId, adapterType: "paperclip_runner", sourceRunId })}`);
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
        idempotencyKey: `retry-${sourceRunId}-${press}`, observedRunId: sourceRunId }) as { requestId?: string };
      expect(receipt.requestId, JSON.stringify(receipt)).toEqual(expect.any(String));
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
      await waitForCondition("the Retry's run to settle", () => heartbeat.getTaskDrainStatus().quiescent);
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId)))
        .then(rows => rows.filter(row => (row.contextSnapshot as { taskRetryRequestId?: unknown } | null)?.taskRetryRequestId === receipt.requestId));
      expect(run, `the Retry run of press ${press}`).toBeDefined();
      const pick = (value: unknown) => Object.fromEntries(Object.entries((value ?? {}) as Record<string, unknown>)
        .filter(([key]) => /session|fresh|reset|retry|previous|continu/i.test(key)));
      console.log(`[held-retry ${mode}] Retry ${press} context: ${JSON.stringify(pick(run!.contextSnapshot))} result: ${JSON.stringify(pick(run!.resultJson))} `
        + `profile: ${JSON.stringify(Object.keys((run!.runnerProfileJson ?? {}) as object))} error: ${run!.error}`);
      const { heartbeatRunEvents } = await import("@paperclipai/db");
      const events = await db.select({ type: heartbeatRunEvents.eventType, message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, run!.id));
      console.log(`[held-retry ${mode}] Retry ${press} events: ${JSON.stringify(events.filter(event => /session|fresh|reset/i.test(`${event.type} ${event.message}`)).slice(0, 12))}`);
      return run!;
    };
    const facts = (run: typeof heartbeatRuns.$inferSelect) => ({ status: run.status, errorCode: run.errorCode,
      forceFreshSession: (run.contextSnapshot as { forceFreshSession?: unknown } | null)?.forceFreshSession === true,
      sessionIdBefore: run.sessionIdBefore,
      checkpointRunId: ((run.runnerProfileJson as { sessionCheckpoint?: { identity?: { runId?: unknown } } } | null)
        ?.sessionCheckpoint?.identity?.runId) ?? null });

    // The conversation: one completed turn.
    recovery = mode;
    const first = await message("Start.");
    expect(first.status, first.error ?? "").toBe("succeeded");
    const kept = (await pointer()).sessionId;
    expect(kept, "the task's saved Pi session").toEqual(expect.any(String));
    // The next message resumes it, and the resume stops (held) or its turn fails.
    const stopped = await message("Continue.");
    console.log(`[held-retry ${mode}] stopped run: ${JSON.stringify(facts(stopped))} pointer: ${JSON.stringify(await pointer())}`);
    expect(facts(stopped)).toMatchObject({ status: "failed",
      ...(mode === "held" ? { errorCode: "native_checkpoint_resume_refused" } : {}) });
    // After heartbeat completion the task's pointer names the stopped run and the same session, and so does the stopped
    // run's own checkpoint: retryKeepsSession needs all three, or even the first Retry is fresh.
    expect(await pointer(), "the task's session pointer after the stop").toEqual({ lastRunId: stopped.id, sessionId: kept });
    expect(facts(stopped).checkpointRunId, "the stopped run's own checkpoint names it").toBe(stopped.id);

    const [keptPointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));

    // A person's first Retry: the queue withdraws the Retry's own fresh request (retryKeepsSession), in both cases.
    const firstRetry = await retry(stopped.id, 1);
    console.log(`[held-retry ${mode}] Retry 1: ${JSON.stringify(facts(firstRetry))}`);
    expect(facts(firstRetry).forceFreshSession, "a person's first Retry keeps the stopped run's session").toBe(false);
    // Whether that Retry then resumes is stock preparation's call too: a Retry continues the session only in a workspace
    // it keeps (fresh-workspace-continuation.ts R2; a Boat workspace with this task's clean committed save qualifies).
    // This harness's local workspace is not task-owned, so its preparation resets the session for the new workspace.
    // So the Retry's run is written as the held stop it ends in when it does resume: the same failure, its own
    // checkpoint of the kept session, and the task's pointer back on that session, naming it.
    const stoppedCheckpoint = (stopped.runnerProfileJson as { sessionCheckpoint: { identity: Record<string, unknown> } }).sessionCheckpoint;
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: stopped.errorCode, error: stopped.error,
      resultJson: stopped.resultJson, nativeSessionId: stopped.nativeSessionId, driverKind: stopped.driverKind,
      sessionIdBefore: stopped.sessionIdBefore, runnerProfileJson: { ...(firstRetry.runnerProfileJson as Record<string, unknown>),
        sessionCheckpoint: { ...stoppedCheckpoint, identity: { ...stoppedCheckpoint.identity, runId: firstRetry.id } } } })
      .where(eq(heartbeatRuns.id, firstRetry.id));
    await db.update(agentTaskSessions).set({ sessionParamsJson: keptPointer!.sessionParamsJson,
      sessionDisplayId: keptPointer!.sessionDisplayId, lastRunId: firstRetry.id }).where(eq(agentTaskSessions.id, keptPointer!.id));

    // The second press, on the first Retry's stop.
    const secondRetry = await retry(firstRetry.id, 2);
    console.log(`[held-retry ${mode}] Retry 2: ${JSON.stringify(facts(secondRetry))}`);
    expect(facts(secondRetry).forceFreshSession, mode === "held"
      ? "after a second held stop, a person's Retry still reruns the restore; only an explicit new conversation is fresh"
      : "an ordinary failed chain: its second Retry starts fresh (one resume per failed chain)").toBe(mode !== "held");
  }, 120_000);
});

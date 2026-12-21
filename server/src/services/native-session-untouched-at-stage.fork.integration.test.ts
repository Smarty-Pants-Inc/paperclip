import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { createIsolatedTestHome } from "../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { freshContinuationKeepsSession, nativeSessionUntouchedByRun } from "./fresh-continuation-fallback.js";

// HQ, Dec 21: a native run whose Runner stage upload was refused by the sandbox provider ended
// 'native_session_interrupted' with the error 'Boat signed upload failed', before the Runner started and before any
// provider turn. Its automatic continuation was written without `freshContinuation.session = "kept"`, so the next run
// forced a fresh session and set the task's kept conversation aside (45 of 45 such losses that day).
describe("a native run lost at the Runner stage upload, before any provider turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-untouched-stage-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  type Shape = { errorCode: string; error: string; events?: Array<{ eventType: string; payload?: Record<string, unknown> }> };
  async function failedRun(shape: Shape) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stage loss", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi", model: "test-model" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Kept conversation", status: "in_progress", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "automation",
      errorCode: shape.errorCode, error: shape.error }).returning();
    // The stored events of HQ's 0e72a697: started, environment reuse, transport, the error. No turn, provider or session event.
    const events = shape.events ?? [];
    const rows = [{ eventType: "lifecycle", message: "run started" }, { eventType: "run.startup.reuse", message: "environment (fresh)" },
      ...events.map(event => ({ eventType: event.eventType, payload: event.payload ?? {} })),
      { eventType: "error", message: shape.error }];
    await db.insert(heartbeatRunEvents).values(rows.map((row, index) => ({ companyId, runId, agentId, seq: index + 1, ...row })));
    return run!;
  }
  const turn = (turnId: string) => [
    { eventType: "turn.accepted", payload: { prpEvent: { turnId } } },
    { eventType: "item.completed", payload: { prpEvent: { turnId, payload: { kind: "agent_message" } } } },
  ];

  it("keeps the task's session: the upload loss touched nothing in it", async () => {
    const run = await failedRun({ errorCode: "native_session_interrupted", error: "Boat signed upload failed" });
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(true);
  });

  it("keeps it for the add-on's private staging wording of the same refusal", async () => {
    const run = await failedRun({ errorCode: "native_session_interrupted", error: "Boat private staging upload failed." });
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(true);
  });

  it("keeps it for the add-on's later wordings of a refused or timed-out stage upload", async () => {
    for (const error of ["Boat signed upload failed: the transfer was refused", "Boat signed upload failed: deadline reached"])
      expect(await nativeSessionUntouchedByRun(db, await failedRun({ errorCode: "native_session_interrupted", error })), error).toBe(true);
  });

  it("does not keep it once a provider turn was accepted in the run", async () => {
    const run = await failedRun({ errorCode: "native_session_interrupted", error: "Boat signed upload failed", events: turn(randomUUID()) });
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(false);
  });

  it("does not widen any other interruption or any other code", async () => {
    for (const shape of [
      { errorCode: "native_session_interrupted", error: "native_session_interrupted: Runner exited" },
      { errorCode: "native_session_interrupted", error: "Boat signed upload failed; then the Runner exited" },
      { errorCode: "native_session_interrupted", error: "Boat signed download failed" },
      { errorCode: "native_session_interrupted", error: "Boat signed upload failed: something else" },
      { errorCode: "adapter_failed", error: "Boat signed upload failed" },
      { errorCode: "native_checkpoint_resume_refused", error: "Boat signed upload failed" },
    ]) expect(await nativeSessionUntouchedByRun(db, await failedRun(shape)), JSON.stringify(shape)).toBe(false);
  });

  it("leaves the controller-lease rule as it was", async () => {
    const run = await failedRun({ errorCode: "controller_lease_lost", error: "controller lease lost" });
    expect(await nativeSessionUntouchedByRun(db, run)).toBe(true);
  });

  it("writes only a shape every build already reads: a continuation marked kept", () => {
    // Mixed controllers: the head records freshContinuation.session = "kept", the value bc7d5dce's readers already
    // honour (fresh-continuation-retry-fold, execution-recovery-resolution). No new key, no new value.
    expect(freshContinuationKeepsSession({ freshContinuation: { session: "kept" } })).toBe(true);
    expect(freshContinuationKeepsSession({ freshContinuation: {} })).toBe(false);
  });
});

// test-budget:allow-standalone-db: the encrypted journal and the private admission must commit together on PostgreSQL.
import { eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { loadNativeRunnerCheckpointPart, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";

describeEmbeddedPostgres("private tool input admissions", () => {
  const fixture = nativeRestartFixture();
  it("commits once with the checkpoint, refuses conflicting replay and rolls both back together", async () => {
    const { db, runId, issueId, native } = await fixture.seedRun("ADMISSION");
    const { companyId, successor } = fixture.current;
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: successor.bootId,
      generation: 1, leaseOwner: "admission-controller" };
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc" }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ controllerBootId: owner.bootId, controllerPid: successor.pid,
      controllerProcessStartedAt: successor.processStartedAt, controllerGeneration: owner.generation,
      leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const write = nativeRunnerCheckpointWriter(db, owner);
    const input = { runId, normalizedSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      turnId: native.turnId, itemId: native.itemId, sourceEventId: "original-event", callId: "call-1", operationId: "get_task_context",
      inputDigest: "a".repeat(64), inputEventSha256: "b".repeat(64) };
    const save = (admission: typeof input, value: string) => {
      const records = new Map([["event:1", value]]);
      const snapshot = { runId, runnerVersion: "test", runnerDigest: "a".repeat(64), records, changedRecords: records,
        reset: false, predecessor: null, removedRecords: [], workCommandIds: [], toolOutputAdmissions: [admission],
        recoveryEvidence: { runnerInstanceId: native.runnerInstanceId, normalizedSessionId: native.normalizedSessionId,
          authenticatedConnectionCount: 1, highestRecordedSourceSeq: 1 }, restoreSessionDirectory() { throw new Error("not restoring"); } };
      return write(snapshot);
    };
    const rows = () => db.execute(sql`select *, xmin::text as inserted_by from native_tool_output_admissions
      where company_id = ${companyId} and run_id = ${runId}`);
    await save(input, "first");
    const first = await rows();
    expect(first).toMatchObject([{ company_id: companyId, run_id: runId, source_event_id: input.sourceEventId,
      normalized_session_id: input.normalizedSessionId, runner_instance_id: input.runnerInstanceId,
      turn_id: input.turnId, item_id: input.itemId, operation_id: input.operationId, call_id: input.callId,
      input_digest: input.inputDigest, input_event_sha256: input.inputEventSha256 }]);
    const [checkpoint] = await db.execute(sql`select xmin::text as inserted_by from native_runner_checkpoints
      where run_id = ${runId} and part = 'event:1'`);
    expect(first[0]!.inserted_by).toBe(checkpoint!.inserted_by);
    await save(input, "replayed");
    expect([...await rows()]).toEqual([...first]);
    await expect(save({ ...input, inputDigest: "c".repeat(64) }, "conflict")).rejects.toThrow();
    await expect(save({ ...input, inputEventSha256: "c".repeat(64) }, "conflict")).rejects.toThrow();
    await expect(save({ ...input, sourceEventId: "other", runId: companyId }, "foreign")).rejects.toThrow();
    await expect(save({ ...input, sourceEventId: "other", inputEventSha256: "" }, "incomplete")).rejects.toThrow();
    // The owner check can refuse a checkpoint even after its insert. Nothing
    // from that failed transaction may become authority for a tool output.
    await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    await expect(save({ ...input, sourceEventId: "after-loss" }, "stale")).rejects.toThrow();
    expect(await loadNativeRunnerCheckpointPart(db, owner, "event:1")).toBe("replayed");
    expect([...await rows()]).toEqual([...first]);
  });
});

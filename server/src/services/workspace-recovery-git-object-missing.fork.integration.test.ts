// Fork: a finished turn whose repository misses a Git object. The real capture refuses to save it, the hold asks a person
// once, and Retry applies the kept result as soon as the object is back. Real database, Git and files; only the sandbox
// provider is a stand-in.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile, rename } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { acceptedRemoteExport, action, db, receiptOnlyRecoveryApp, recoverRunHolds, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { heartbeatService } from "./heartbeat.js";
import { finalizeNativeRun } from "./native-runtime/native-run-finalizer.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("a finished turn whose repository misses a Git object", () => {
  useWorkspaceRecoveryFixture(targets);

  it("asks once, keeps the result, and applies it on Retry after the object is back", async () => {
    const f = await acceptedRemoteExport();
    const blob = (await promisify(execFile)("git", ["-C", f.remote, "rev-parse", "HEAD:saved.txt"])).stdout.trim();
    const object = path.join(f.remote, ".git", "objects", blob.slice(0, 2), blob.slice(2)), aside = path.join(path.dirname(f.remote), `aside-${blob}`);
    await rename(object, aside);
    const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, f.runId));
    const [event] = await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: (await run(f.runId)).agentId,
      seq: 900, eventType: "tool.execution.completed", payload: { tool: "read_file", output: "kept" } }).returning();
    /** What the turn left behind: its result, its events and its files. */
    const expectTurnKept = async () => {
      expect((await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, f.runId)))[0]).toEqual(accepted);
      expect((await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId))).find(row => row.id === event!.id)).toEqual(event);
      expect(await readFile(path.join(f.remote, "saved.txt"), "utf8")).toBe("finished work\n");
    };
    const refused = { state: "exhausted", nextAttemptAt: null, attempts: 1, failure: { code: "export_interrupted",
      retryClass: "user_action_required", cause: { label: "git_object_missing" } } };

    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toMatchObject(refused);
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence), "no try of its own").toMatchObject(refused);
    const hold = await action(f.actionId);
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    expect(hold.nextAction).toMatch(/Git object is missing/);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(await taskInterruptionPresentation(db, task!)).toMatchObject({ canRetry: true, observedRunId: f.runId });
    await expectTurnKept();

    const runIds = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).map(row => row.id).sort();
    const before = await runIds();
    const retry = async () => {
      const { body } = await request(receiptOnlyRecoveryApp()).post(`/api/issues/${f.issueId}/retry`)
        .send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
      await recoverRunHolds(f.input);
      await heartbeatService(db).resumeTaskRetry(f.companyId, (body as { requestId: string }).requestId);
    };
    await retry();
    expect(readSystemRecovery((await action(f.actionId)).evidence), "Retry while the object is still missing").toMatchObject(refused);
    await expectTurnKept();

    await rename(aside, object);
    await retry();
    expect(readWorkspaceRecovery((await action(f.actionId)).evidence)?.status).toBe("recovered");
    const [finalizer] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(finalizer).toMatchObject({ phase: "workspace_finalizing", resultId: f.resultId });
    await finalizeNativeRun({ db, runId: f.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "done", executionRunId: null });
    expect((await run(f.runId)).status).toBe("succeeded");
    expect(await runIds(), "no new turn").toEqual(before);
    await expectTurnKept();
  }, 90_000);
});

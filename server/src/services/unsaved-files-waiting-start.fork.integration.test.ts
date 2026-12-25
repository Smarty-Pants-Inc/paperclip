import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { acceptedRemoteExport, action, connectionString, db, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { nativeWorkspaceFinalizationBlockSchema } from "./native-runtime/preserved-native-result-finalization.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

// The workspace fixture's temporary directories stand in for the remote sandbox.
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

type Held = Awaited<ReturnType<typeof seed>>;

describe("unsaved files and the task's own waiting start", () => {
  useWorkspaceRecoveryFixture(targets);

  /** A finished turn whose save failed until its tries were used up: its hold carries the finalization block. */
  async function heldSave(cause = "native_workspace_sync_out_retry_exhausted") {
    const f = await acceptedRemoteExport();
    const held = await action(f.actionId), source = await run(f.runId);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const workspaceFinalizationBlock = { schema: "paperclip.native-workspace-finalization-block.v1", companyId: f.companyId, issueId: f.issueId,
      runId: f.runId, agentId: source.agentId, resultId: f.resultId, resultSha256: "result", contractId: source.completionContractId, contractSha256: "contract",
      identityContextId: null, responsibleUserId: null, statusVersion: Number(task!.statusVersion), priorDecisionId: null };
    expect(nativeWorkspaceFinalizationBlockSchema.safeParse(workspaceFinalizationBlock).success).toBe(true);
    await db.update(issueRecoveryActions).set({ cause, evidence: { ...held.evidence, workspaceFinalizationBlock } }).where(eq(issueRecoveryActions.id, f.actionId));
    return f;
  }

  async function start(f: Held, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const [created] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: (await run(f.runId)).agentId,
      status: "queued", contextSnapshot: { issueId: f.issueId }, ...values }).returning();
    return created!;
  }

  const rescue = async (f: Held) => {
    await recoverRetainedWorkspace(f.input);
    return readSystemRecovery((await action(f.actionId)).evidence);
  };
  const waitsForWriter = { state: "awaiting_evidence", attempts: 1, failure: { code: "workspace_writer_active" } };

  it.each(["native_workspace_sync_out_retry_exhausted", "native_workspace_sync_out_unrecoverable"])(
    "saves the files although the task's next start waits behind the hold (%s)", async cause => {
      const f = await heldSave(cause);
      const waiting = await start(f);
      // The start can't begin before the files are saved.
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId, cause });
      expect(await rescue(f)).toMatchObject({ state: "complete", attempts: 1 });
      // Now it can, and nothing has touched it.
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
      expect(await run(waiting.id)).toEqual(waiting);
    }, 60_000);

  it("saves the files of a workspace on the server in the same way", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ resultJson: {} }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted", evidence: { runId: f.runId } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await adoptSystemRecovery(db, f);
    const waiting = await start(f);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId });
    expect(await rescue(f)).toMatchObject({ state: "complete", attempts: 1 });
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(await run(waiting.id)).toEqual(waiting);
  }, 60_000);

  it.each([
    ["a run that has begun", () => ({ status: "running", startedAt: new Date() })],
    ["a claimed run without a start time", () => ({ status: "running" })],
    ["a run that began and was put back", () => ({ startedAt: new Date() })],
    ["a waiting run with a process", () => ({ processPid: 4_242 })],
  ] as const)("still waits for %s", async (_name, values) => {
    const f = await heldSave();
    await start(f, values());
    expect(await rescue(f)).toMatchObject(waitsForWriter);
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
  }, 60_000);

  it("still waits for another task's waiting run in the same folder", async () => {
    const f = await heldSave();
    const agentId = (await run(f.runId)).agentId;
    const [other] = await db.insert(issues).values({ companyId: f.companyId, assigneeAgentId: agentId, status: "todo",
      title: "Another task in the same folder", executionWorkspaceId: f.workspaceId }).returning();
    await start(f, { contextSnapshot: { issueId: other!.id, executionWorkspaceId: f.workspaceId } });
    // This hold doesn't keep the other task's run from starting.
    expect(await getExecutionBlocker(db, f.companyId, other!.id)).toBeNull();
    expect(await rescue(f)).toMatchObject(waitsForWriter);
  }, 60_000);

  it("still waits for a start whose claim is in progress", async () => {
    const f = await heldSave();
    const waiting = await start(f);
    const claimant = createDb(connectionString);
    let locked!: () => void, commit!: () => void;
    const held = new Promise<void>(resolve => { locked = resolve; }), release = new Promise<void>(resolve => { commit = resolve; });
    // A claim locks the run's row, then writes the start. Until it commits, everyone else reads "queued".
    const claim = claimant.transaction(async tx => {
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting.id)).for("update");
      await tx.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waiting.id));
      locked(); await release;
    });
    try {
      await held;
      expect((await run(waiting.id)).status).toBe("queued");
      expect(await rescue(f)).toMatchObject(waitsForWriter);
    } finally { commit(); await claim; await claimant.$client.end(); }
    expect((await run(waiting.id)).status).toBe("running");
  }, 60_000);

  it.each(["closed", "stopped"] as const)("still waits when the hold no longer keeps the start back (%s)", async kind => {
    const f = await heldSave();
    if (kind === "stopped") await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, f.runId));
    else {
      // The hold is closed, and only a person's request for the files is still open.
      const held = await action(f.actionId);
      await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date(), evidence: { ...held.evidence,
        workspaceRecovery: { ...held.evidence.workspaceRecovery as object, status: "queued", requestIds: [randomUUID()] } } })
        .where(eq(issueRecoveryActions.id, f.actionId));
    }
    await start(f);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    expect(await rescue(f)).toMatchObject(waitsForWriter);
  }, 60_000);
});

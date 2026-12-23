import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmod, mkdir, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { acceptedRemoteExport, action, db, receiptOnlyRecoveryApp, recoverRunHolds, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { recordNativeFinalizationFailure } from "./native-runtime/native-run-finalizer.js";
import { workspaceSaveRestCause } from "./native-runtime/native-workspace-failure.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

// The workspace fixture's temporary directories stand in for the remote sandbox; the save's own script reads them.
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

const secretName = "written-by-another-user.db";
const rests = { state: "exhausted", attempts: 1, nextAttemptAt: null, failure: { code: "export_interrupted",
  retryClass: "user_action_required", cause: { label: "unreadable_file", code: null, status: null } } };

// Root reads every file, whatever its rights are.
describe.skipIf(process.getuid?.() === 0)("a workspace file that the save is not allowed to read", () => {
  useWorkspaceRecoveryFixture(targets);

  /** One closed file or folder is left out of the save. More than 300, or a closed `.git`, still refuse it. */
  async function closed(kind: "file" | "folder" | "files" | "repository") {
    const f = await acceptedRemoteExport();
    // The block that the turn's last failed save writes: the task is blocked by this hold.
    const source = await run(f.runId), held = await action(f.actionId);
    const [blocked] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    await db.update(issueRecoveryActions).set({ evidence: { ...held.evidence, workspaceFinalizationBlock: {
      schema: "paperclip.native-workspace-finalization-block.v1", companyId: f.companyId, issueId: f.issueId, runId: f.runId, agentId: source.agentId,
      resultId: f.resultId, resultSha256: "result", contractId: source.completionContractId, contractSha256: "contract", identityContextId: null,
      responsibleUserId: null, statusVersion: Number(blocked!.statusVersion), priorDecisionId: null } } }).where(eq(issueRecoveryActions.id, f.actionId));
    const entry = path.join(f.remote, secretName);
    let entries = [entry];
    if (kind === "folder") { await mkdir(entry); await writeFile(path.join(entry, "inside.txt"), "kept\n"); }
    else if (kind === "repository") {
      execFileSync("git", ["init", "-q", entry]);
      entries = [path.join(entry, ".git")];
    } else {
      if (kind === "files") entries = Array.from({ length: 301 }, (_, at) => `${entry}-${at}`);
      await Promise.all(entries.map(name => writeFile(name, "kept\n")));
    }
    // The sandbox's own user owns the file here; without any right it can't open it, as with another user's 0600 file.
    await Promise.all(entries.map(name => chmod(name, 0)));
    const target = targets.get(f.lease.id)!, execute = target.runner!.execute;
    let reads = 0;
    target.runner!.execute = input => { reads++; return execute(input); };
    const retry = async () => (await request(receiptOnlyRecoveryApp()).post(`/api/issues/${f.issueId}/retry`)
      .send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202)).body as { requestId: string };
    return { ...f, open: () => Promise.all(entries.map(name => chmod(name, 0o700))), rights: async () => (await stat(entries[0]!)).mode & 0o777, reads: () => reads, retry, state: async () => readSystemRecovery((await action(f.actionId)).evidence),
      runs: async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).length };
  }

  it.each(["file", "folder"] as const)("saves all others at the first try and tells of the %s without its name", async kind => {
    const f = await closed(kind);
    await writeFile(path.join(f.remote, "open.txt"), "open\n");
    await recoverRetainedWorkspace(f.input);
    expect(readWorkspaceRecovery((await action(f.actionId)).evidence)?.status).toBe("recovered");
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(workspace!.metadata?.unreadableFiles).toMatchObject([{ path: secretName, mode: 0 }]);
    const told = await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
    expect(told.filter(comment => comment.body.includes("left out 1 file or folder"))).toHaveLength(1);
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    expect(events.filter(event => event.eventType === "workspace.unreadable_files_left_out")).toMatchObject([{ payload: { count: 1 } }]);
    expect(JSON.stringify([told, events, await action(f.actionId)])).not.toContain(secretName);
    expect(await f.rights()).toBe(0);
  }, 60_000);

  it.each(["files", "repository"] as const)("rests after the first try and says why, without the name of the %s", async kind => {
    const f = await closed(kind);
    await recoverRetainedWorkspace(f.input);
    expect(await f.state()).toMatchObject(rests);
    const afterFirst = f.reads();
    expect(afterFirst).toBeGreaterThan(0);
    await recoverRetainedWorkspace(f.input);
    expect(f.reads()).toBe(afterFirst);
    const held = await action(f.actionId);
    expect(held).toMatchObject({ status: "active", ownerType: "board",
      nextAction: expect.stringMatching(/has a file or folder that the save is not allowed to read.*Retry, or your next message/) });
    expect(JSON.stringify(held)).not.toContain(secretName);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId, workspaceRecovery: { canRetry: true } });
    // Nobody opened it.
    expect(await f.rights()).toBe(0);
  }, 60_000);

  it("saves the files on Retry once the file can be read", async () => {
    const f = await closed("files");
    await recoverRetainedWorkspace(f.input);
    await f.open();
    await f.retry();
    await recoverRunHolds(f.input);
    expect(readWorkspaceRecovery((await action(f.actionId)).evidence)?.status).toBe("recovered");
  }, 60_000);

  it("goes on from the last saved files when Retry finds the file still closed, and keeps the unsaved ones", async () => {
    const f = await closed("files");
    await recoverRetainedWorkspace(f.input);
    const proceed = () => ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId, trigger: "held_recovery" });
    // Nobody asked yet: the hold waits for a person.
    expect(await proceed()).toEqual({ kind: "person_owned", reason: "retry_needed" });
    const runs = await f.runs();
    const { requestId } = await f.retry();
    await recoverRunHolds(f.input);
    expect(await f.state()).toMatchObject(rests);
    await heartbeatService(db).resumeTaskRetry(f.companyId, requestId);
    expect(await proceed()).toMatchObject({ kind: expect.stringMatching(/^(?:already_)?continued$/) });
    expect(await f.runs()).toBe(runs);
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(readRemoteWorkspaceAuthority(workspace!.metadata)).toMatchObject({ dirty: false, writerRunId: null });
    expect(workspace!.metadata?.remoteWorkspaceAbandonedEpochs).toMatchObject([{ runId: f.runId, location: { providerLeaseId: f.providerLeaseId } }]);
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, f.issueId)));
    expect(task!.executionRunId).toBeNull();
    expect((await run(f.runId)).status).toBe("failed");
  }, 60_000);

  it.each([["eacces", "terminal_failure"], ["eperm", "terminal_failure"], ["eio", "retryable_failure"]])(
    "a turn's own save that fails with %s ends as %s at the first try", async (code, phase) => {
      const f = await seed();
      await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, errorCode: null, resultJson: {} }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(nativeRunFinalizations).set({ phase: "observed", attempt: 1 }).where(eq(nativeRunFinalizations.runId, f.runId));
      const failed = await recordNativeFinalizationFailure({ db, runId: f.runId, error: new Error("native_workspace_sync_out_failed"),
        projectRunStatus: true, failureScope: "workspace", failureCause: `remote_workspace_archive_fs_${code}` });
      expect(failed).toMatchObject({ phase });
      if (phase === "terminal_failure") expect((await run(f.runId)).error).toMatch(/not allowed to read.*does not repeat a save that fails the same way/);
    }, 60_000);

  it("knows only a refusal of rights as such a file", () => {
    expect(["eacces", "eperm", "enoent", "eio", "emfile"].map(code => workspaceSaveRestCause(new Error(`remote_workspace_archive_fs_${code}`))))
      .toEqual(["unreadable_file", "unreadable_file", null, null, null]);
    expect(workspaceSaveRestCause("remote_workspace_archive_fs_eacces: /home/user/x")).toBeNull();
  });
});

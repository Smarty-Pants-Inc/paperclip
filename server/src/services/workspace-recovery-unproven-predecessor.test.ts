// A run that failed because its predecessor's Runner on the reused sandbox could not be retired
// (native_predecessor_retirement_unproven) leaves that Runner possibly alive. Recovery stops the box and REOPENS
// it to capture the files; a stopped box can bring running programs back on resume. So capture must not start
// while a Runner of an earlier session still holds the reopened allocation: the writer stays dirty and unattributed,
// the save action stays scheduled, and it retries. Real Postgres, real files, a real surviving process.
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { environmentLeases, heartbeatRuns, workspaceOperations } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { readSystemRecovery } from "./system-recovery-state.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { action, db, failedWarmSource } from "./__tests__/workspace-recovery-fixture.js";
import { useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("workspace recovery after an unproven predecessor retirement (fork)", () => {
  useWorkspaceRecoveryFixture(targets);
  const processes: ChildProcess[] = [];
  afterEach(() => { for (const child of processes.splice(0)) child.kill("SIGKILL"); });

  /** The source run (the failed follow-up) says it failed on the predecessor's unproven retirement, or on another cause. */
  async function failedFollowUp(cause: string) {
    const f = await failedWarmSource(false, 1);
    await db.update(heartbeatRuns).set({ errorCode: "adapter_failed", resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      failureCause: cause, stopReason: "adapter_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    return f;
  }

  /** An earlier session's Runner on the box, recorded the way the Runner records itself (identity file + state). */
  async function earlierRunner(f: Awaited<ReturnType<typeof failedFollowUp>>, options: { alive: boolean }) {
    const runnerInstanceId = randomUUID(), nonce = randomUUID().replaceAll("-", "");
    const child = spawn(process.execPath, ["-e", options.alive ? "setInterval(() => {}, 1000)" : "process.exit(0)", "--", "--runner-id", runnerInstanceId],
      { stdio: "ignore" });
    processes.push(child);
    const pid = child.pid!;
    if (!options.alive) await new Promise(resolve => child.once("exit", resolve));
    const bootId = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
    const stat = await readFile(`/proc/${pid}/stat`, "utf8").catch(() => "");
    const ticks = stat ? stat.slice(stat.lastIndexOf(") ") + 2).trim().split(/\s+/)[19] : "0";
    const session = path.join(f.remote, ".paperclip-runtime", "paperclip-runner", "sessions", createHash("sha256").update(randomUUID()).digest("hex"));
    await mkdir(path.join(session, "runner"), { recursive: true });
    await writeFile(path.join(session, "runner", "runner-process.identity"),
      [nonce, String(pid), new Date().toISOString(), runnerInstanceId, `linux:${bootId}:${ticks}`].join("\n") + "\n");
    await writeFile(path.join(session, "runner", "runner-state.json"), JSON.stringify({
      runId: "priorRunId" in f ? f.priorRunId : f.runId, runnerInstanceId, outbox: [], pendingTerminalDelivery: null }));
    return { pid };
  }

  const captured = (f: { host: string }) => readFile(path.join(f.host, "after-warm-stop.txt"), "utf8").then(() => true, () => false);

  it("does not capture while an earlier session's Runner still lives on the reopened box: the hold stays and the action retries", async () => {
    const f = await failedFollowUp("native_predecessor_retirement_unproven");
    await earlierRunner(f, { alive: true });
    await recoverRetainedWorkspace(f.input);
    const state = readSystemRecovery((await action(f.actionId)).evidence)!;
    expect(state.state).not.toBe("complete");
    expect(state.failure?.code).toBe("agent_stop_unconfirmed");
    // The box was reopened for the check (that is where the Runner is seen) but nothing was captured.
    expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
    expect(await captured(f)).toBe(false);
    expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, f.runId))).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.resultJson)
      .toMatchObject({ workspaceRestoreFailure: "restore_failed" });
  }, 60_000);

  it("gates on the lease's replace-before-reuse marker when the run's own record lacks the cause", async () => {
    const f = await failedFollowUp("adapter_failed");
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ replaceBeforeReuse: {
      schema: "paperclip.replace-before-reuse.v1", runId: f.runId, predecessorRunId: "priorRunId" in f ? f.priorRunId : null,
      recordedAt: new Date().toISOString() } })}::jsonb` }).where(eq(environmentLeases.id, f.lease.id));
    await earlierRunner(f, { alive: true });
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.failure?.code).toBe("agent_stop_unconfirmed");
    expect(await captured(f)).toBe(false);
  }, 60_000);

  it("captures when no earlier Runner is left, or its process is gone", async () => {
    const none = await failedFollowUp("native_predecessor_retirement_unproven");
    await recoverRetainedWorkspace(none.input);
    expect(readSystemRecovery((await action(none.actionId)).evidence)?.state).toBe("complete");
    expect(await captured(none)).toBe(true);
    const gone = await failedFollowUp("native_predecessor_retirement_unproven");
    await earlierRunner(gone, { alive: false });
    await recoverRetainedWorkspace(gone.input);
    expect(readSystemRecovery((await action(gone.actionId)).evidence)?.state).toBe("complete");
    expect(await captured(gone)).toBe(true);
  }, 90_000);

  it("keeps today's behaviour for a source that did not fail on an unproven predecessor retirement", async () => {
    const f = await failedFollowUp("adapter_failed");
    await earlierRunner(f, { alive: true });
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
    expect(await captured(f)).toBe(true);
  }, 60_000);
});

// test-budget:allow-standalone-db: fork-only cases for the fork's port-holder rule; sandbox-runner-port-holders.test.ts is upstream's file
// Fork-only: on a resumed box, a Runner left by an earlier run still holds the box's Runner port. Which holders a new run
// may stop is decided by retireSandboxRunnerPortHolders from the holder run's rows; the stop is recorded in the activity log.
// A run that ended failed or timed out is stopped only when its finalization is settled (a phase restart recovery never
// claims, no controller lease) AND its Runner, read again under the lock, holds nothing undelivered.
// The run rows and the activity log are real (a test database); the box is a real session tree on disk listed by the real
// holder-list script; only the process check and its signals are simulated.
import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";

const sessionDirectory = (key: string) => createHash("sha256").update(key).digest("hex");

// A box with one holder: the Runner of `holderRunId`, in another session's directory.
async function boxWithHolder(root: string, holderRunId: string, idle: boolean, options: { busyAfterFirstProbe?: boolean } = {}) {
  const runtimeRoot = join(root, ".paperclip-runtime", "paperclip-runner");
  const holderDirectory = join(runtimeRoot, "sessions", sessionDirectory(`session-of-${holderRunId}`), "runner");
  await mkdir(holderDirectory, { recursive: true });
  await writeFile(join(holderDirectory, "runner-process.identity"), "holdernonce\n4711\n2026-12-17T05:40:00.000Z\nrunner-holder\nlinux:abcd-1234:100\n");
  const writeState = (idleNow: boolean) => writeFile(join(holderDirectory, "runner-state.json"), JSON.stringify({ runnerInstanceId: "runner-holder",
    runId: holderRunId, normalizedSessionId: `session-of-${holderRunId}`, lifecycle: "ready", outbox: idleNow ? [] : [{ seq: 1 }],
    pendingTerminalDelivery: idleNow ? null : { status: "failed" }, pendingProviderCleanup: null, warmTransition: null }));
  await writeState(idle);
  const box = { alive: true, signals: [] as string[], probes: 0 };
  const runner = { execute: async (request: { command: string; args?: string[] }) => {
    const args = request.args ?? [];
    if (args[2] === "paperclip-runner-port-holders") {
      const listed = spawnSync(request.command, args, { encoding: "utf8", timeout: 10_000 });
      return { exitCode: listed.status, timedOut: listed.error !== undefined, stdout: listed.stdout ?? "", stderr: listed.stderr ?? "" };
    }
    expect(args[2]).toBe("paperclip-runner-port-holder-check");
    expect(args[6]).toBe("4711");
    const signal = args.length === 9 ? args[8]! : null;
    // The Runner takes new work after the first look: its next state is not idle.
    if (!signal && (box.probes += 1) === 1 && options.busyAfterFirstProbe) await writeState(false);
    if (signal) { box.signals.push(signal); box.alive = false; return { exitCode: 0, timedOut: false, stdout: "", stderr: "" }; }
    return { exitCode: box.alive ? 0 : 45, timedOut: false, stdout: "", stderr: "" };
  } };
  return { runtimeRoot, runner, signals: box.signals };
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("Runner port holders of an ended run on a resumed box", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), issueId = randomUUID();
  beforeAll(async () => {
    fixture = await startEmbeddedPostgresTestDatabase("runner-port-holder-ended-run-");
    db = createDb(fixture.connectionString);
    root = await mkdtemp(join(tmpdir(), "runner-port-holder-ended-run-"));
    await db.insert(companies).values({ id: companyId, name: "Port holders", issuePrefix: `P${companyId.slice(0, 6)}` });
    await db.insert(agents).values([{ id: agentId, companyId, name: "Writer", role: "engineer", adapterType: "codex_local" },
      { id: otherAgentId, companyId, name: "Other", role: "engineer", adapterType: "codex_local" }]);
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", identifier: `P${companyId.slice(0, 6)}-1`, issueNumber: 1 });
  }, 30_000);
  afterAll(async () => { await fixture?.cleanup(); if (root) await rm(root, { recursive: true, force: true }); });

  async function run(status: string, agent = agentId, finalization?: { phase: string; leaseOwner?: string; providerWorkStarted?: boolean }) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId: agent, runtimeMode: "native", status, ...(finalization ? { nativeIssueId: issueId } : {}),
      ...(finalization?.providerWorkStarted === false ? { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } } : {}) });
    if (finalization) await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: finalization.phase,
      leaseOwner: finalization.leaseOwner ?? null, ...(finalization.phase === "terminal_failure" ? { recoveryState: "blocked" } : {}) });
    return id;
  }
  const settled = { phase: "terminal_failure" };
  const retire = (box: Awaited<ReturnType<typeof boxWithHolder>>, runId: string, ownKey: string) => retireSandboxRunnerPortHolders({
    db, companyId, agentId, runId, runner: box.runner as never, runtimeRoot: box.runtimeRoot,
    ownSessionRoot: join(box.runtimeRoot, "sessions", sessionDirectory(ownKey)), providerLeaseId: "resumed-box-1",
    retireInProcess: async () => false, waitMs: 0, pollMs: 0 });
  const retiredRows = (runId: string) => db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId), eq(activityLog.action, "native.runner_port_holder_retired")));

  for (const status of ["failed", "timed_out"]) {
    it(`stops the idle Runner of a settled run that ended ${status}, and records it`, async () => {
      const holderRunId = await run(status, agentId, settled), runId = await run("running");
      const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, true);
      await expect(retire(box, runId, `fresh-${runId}`)).resolves.toEqual([holderRunId]);
      expect(box.signals).toEqual(["TERM"]);
      expect(await retiredRows(runId)).toEqual([{ details: expect.objectContaining({ holderRunId, holderStatus: status, outcome: "stopped" }) }]);
    });
  }

  // Status failed does not prove the Runner is done: restart recovery still claims a failed run in observed or
  // retryable_failure, a controller lease may hold it, and a settled run's Runner may hold work it never delivered. The
  // preparation's providerWorkStarted=false stamp says only that THAT preparation did not dispatch: a re-attached run whose
  // re-preparation failed carries it although its earlier process started the Runner's work.
  it("refuses a failed run's Runner that recovery may still claim, that a controller holds, or that holds undelivered work", async () => {
    for (const [label, finalization, idle] of [
      ["restart recovery will still recover it (retryable_failure)", { phase: "retryable_failure" }, true],
      ["restart recovery will still recover it (observed)", { phase: "observed" }, true],
      ["a controller still leases it", { phase: "terminal_failure", leaseOwner: "native-finalizer:other" }, true],
      ["it has no finalization", undefined, true],
      ["its Runner holds undelivered work", settled, false],
      ["its Runner holds undelivered work, though its last preparation recorded no provider work", { ...settled, providerWorkStarted: false }, false],
    ] as const) {
      const holderRunId = await run("failed", agentId, finalization), runId = await run("running");
      const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, idle);
      await expect(retire(box, runId, `fresh-${runId}`), label)
        .rejects.toMatchObject({ cause: expect.objectContaining({ message: "runner_port_holder_owner_not_settled" }) });
      expect(box.signals, label).toEqual([]);
      expect(await retiredRows(runId), label).toEqual([]);
    }
  });

  it("refuses a settled run's Runner that took new work after the first look (its state is read again under the lock)", async () => {
    const holderRunId = await run("failed", agentId, settled), runId = await run("running");
    const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, true, { busyAfterFirstProbe: true });
    await expect(retire(box, runId, `fresh-${runId}`))
      .rejects.toMatchObject({ cause: expect.objectContaining({ message: "runner_port_holder_owner_not_settled" }) });
    expect(box.signals).toEqual([]);
    expect(await retiredRows(runId)).toEqual([]);
  });

  it("refuses a holder whose run may be re-attached, belongs to another agent, or finished with work undelivered", async () => {
    for (const [status, agent, idle] of [["interrupted", agentId, true], ["running", agentId, true], ["queued", agentId, true],
      ["scheduled_retry", agentId, true], ["failed", otherAgentId, true], ["succeeded", agentId, false]] as const) {
      const holderRunId = await run(status, agent), runId = await run("running");
      const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, idle);
      await expect(retire(box, runId, `fresh-${runId}`)).rejects.toMatchObject({ cause: expect.objectContaining({ message: "runner_port_holder_owner_not_settled" }) });
      expect(box.signals).toEqual([]);
      expect(await retiredRows(runId)).toEqual([]);
    }
  });

  // A run failed in setup after a server restart, and its Runner stayed alive holding the box's Runner port; recovery then
  // continued FRESH six times on the same, resumed, box. Each fresh hop has a new session directory, so the failed run's
  // Runner is another session's holder.
  it("lets the first of six fresh hops stop a settled failed run's idle Runner", async () => {
    const holderRunId = await run("failed", agentId, settled);
    const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, true);
    const outcomes: string[][] = [];
    for (let hop = 1; hop <= 6; hop += 1) outcomes.push(await retire(box, await run("running"), `fresh-hop-${hop}`));
    expect(outcomes).toEqual([[holderRunId], [], [], [], [], []]);
    expect(box.signals).toEqual(["TERM"]);
  });

  // The same chain as production records it: the re-attached run's failed re-preparation stamps providerWorkStarted=false
  // (run-completion failRunSetup), while the Runner its earlier process started still holds an undelivered turn. No hop
  // stops it; recovery must move to another box instead.
  it("refuses every fresh hop when the settled failed run's Runner holds undelivered work, stamped as production writes it", async () => {
    const holderRunId = await run("failed", agentId, { ...settled, providerWorkStarted: false });
    const box = await boxWithHolder(await mkdtemp(join(root, "box-")), holderRunId, false);
    for (let hop = 1; hop <= 6; hop += 1) {
      await expect(retire(box, await run("running"), `stuck-hop-${hop}`))
        .rejects.toMatchObject({ cause: expect.objectContaining({ message: "runner_port_holder_owner_not_settled" }) });
    }
    expect(box.signals).toEqual([]);
  });
});

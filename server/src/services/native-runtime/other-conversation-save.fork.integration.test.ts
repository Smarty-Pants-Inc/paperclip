// Fork: a turn has ended well and its Runner is still warm, and the task goes on in another conversation. The last turn of the old one may
// still be saved then: the two write to different places. But only beside a start that somebody holds, or that is over. A start that no
// server has claimed, or whose claim has run out, can still be taken up by anybody, so the save is refused, as beside every other
// such start. Real PostgreSQL, storage on disk and the product's own writers; no Runner starts here.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { agentTaskSessions, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

describeEmbeddedPostgres("the last save of a warm conversation while the task has another one", () => {
  const environment = nativeRestartFixture();
  let current: typeof environment.current;
  beforeAll(() => { current = environment.current; });
  afterEach(() => { vi.unstubAllEnvs(); });
  const scopeOf = (session: string) => createHash("sha256").update(session).digest("hex");

  it.each([
    ["is at work on another server", "claimed", true],
    ["has ended", "ended", true],
    ["is claimed by nobody", "unclaimed", false],
    ["has a claim that has run out", "expired", false],
    ["runs the same conversation on another server", "same", false],
    ["is claimed and has no conversation yet", "unchosen", false],
  ] as const)("the newer start %s", async (_what, state, allowed) => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const { companyId, agentId, successor, runtimeRoot } = current;
    const { db, runId, issueId, native } = await environment.seedRun(`OTHER-CONVERSATION-${state}`);
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "last-save-objects")));
    const controlPlane = (run: { runId: string; native: typeof native }) => new DurablePrpControlPlane({
      stateDirectory: resolve(runtimeRoot, run.runId, "last-save", "control-plane"),
      identity: environment.transportOptions({ db, issueId, ...run } as never, runtimeRoot).prpIdentity,
      expectedRunnerVersion: "last-save-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    /** Saves the files of a conversation as its owner does. */
    const save = async (run: string, session: string, bootId: string, text: string) => {
      const root = join(runtimeRoot, randomUUID());
      await mkdir(join(root, "runner"), { recursive: true });
      await writeFile(join(root, "runner", "talk.jsonl"), text, { mode: 0o600 });
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId: session,
        directories: ["runner"] }), { mode: 0o600 });
      await persistNativeHarnessBackup({ db, storage, root, scopeDigest: scopeOf(session),
        owner: await nativeHarnessBackupOwner(db, { companyId, issueId, runId: run, bootId }) });
    };
    /** The files that a new sandbox would get for a conversation. */
    const opened = async (session: string) => {
      const backupRoot = join(runtimeRoot, randomUUID());
      return await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest: scopeOf(session), backupRoot })
        ? await readFile(join(backupRoot, "current", "runner", "talk.jsonl"), "utf8") : null;
    };
    const currentSaves = (session: string) => db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, scopeOf(session)), eq(nativeHarnessBackups.status, "current")));

    const old = controlPlane({ runId, native });
    let newer: DurablePrpControlPlane | undefined;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner: "warm-owner",
      leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
    try {
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: successor.bootId, authority: old });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const oldSession = run!.nativeSessionId!, newSession = randomUUID(), nextRunId = randomUUID(), nextBoot = randomUUID(), resultId = randomUUID();
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, turnId: native.turnId, completionContractId: run!.completionContractId!,
        serverFingerprint: `last-save-${state}`, schemaStatus: "accepted", canonicalSha256: "a".repeat(64),
        resultJson: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked." } });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));

      // The newer start of the task, on another server. It has saved its own conversation once.
      const session = state === "same" ? oldSession : newSession;
      await db.insert(heartbeatRuns).values({ id: nextRunId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue", contextSnapshot: { issueId },
        runtimeMode: "native", nativeSessionId: session, invocationSource: "manual", status: "running" });
      await db.insert(nativeRunFinalizations).values({ runId: nextRunId, companyId, issueId, phase: "observed", controllerBootId: nextBoot,
        controllerGeneration: 1, leaseOwner: "the other server", leaseExpiresAt: new Date(Date.now() + 60_000) });
      await db.update(issues).set({ executionRunId: nextRunId }).where(eq(issues.id, issueId));
      if (state !== "same" && state !== "unchosen") {
        newer = controlPlane({ runId: nextRunId, native: { ...native, runnerInstanceId: randomUUID(), normalizedSessionId: newSession, turnId: randomUUID(), itemId: randomUUID() } });
        await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId: nextRunId }, bootId: nextBoot, authority: newer });
        newer.queueCommand("runner.suspend", {}, "newer");
        await newer.flushCheckpoint();
        await save(nextRunId, newSession, nextBoot, "April");
        await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "codex_local", taskKey: issueId, sessionParamsJson: { sessionId: newSession },
          sessionDisplayId: newSession, lastRunId: nextRunId });
      }
      if (state === "ended") await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, nextRunId));
      if (state === "unchosen") await db.update(heartbeatRuns).set({ nativeSessionId: null }).where(eq(heartbeatRuns.id, nextRunId));
      if (state === "unclaimed" || state === "ended") await db.update(nativeRunFinalizations).set({ controllerBootId: null, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, nextRunId));
      if (state === "expired") await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, nextRunId));

      /** Everything the newer start and its conversation have, and which conversation the task goes on in. */
      const others = async () => JSON.stringify([
        await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextRunId)),
        await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, nextRunId)),
        await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, nextRunId)),
        await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, nextRunId)),
        await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId)),
        await db.select().from(issues).where(eq(issues.id, issueId)),
        await opened(newSession)]);
      const before = await others();
      old.queueCommand("runner.suspend", {}, `last-save-${state}`);
      const journal = old.flushCheckpoint();
      if (allowed) await expect(journal, "the journal of the old conversation").resolves.toBeUndefined();
      else await expect(journal, "the journal of the old conversation").rejects.toThrow("native_runner_checkpoint_owner_lost");
      const files = save(runId, oldSession, successor.bootId, "March");
      if (allowed) await expect(files, "the files of the old conversation").resolves.toBeUndefined();
      else await expect(files, "the files of the old conversation").rejects.toThrow("native_runner_checkpoint_owner_lost");

      expect(await currentSaves(oldSession)).toEqual(allowed ? [{ runId }] : []);
      expect(await opened(oldSession)).toBe(allowed ? "March" : null);
      expect(await others()).toBe(before);
      if (newer) expect([await currentSaves(newSession), await opened(newSession)]).toEqual([[{ runId: nextRunId }], "April"]);
    } finally { await old.stop(); await newer?.stop(); }
  }, 60_000);
});

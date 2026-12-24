import { randomUUID } from "node:crypto";
import { mkdir, readdir } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";

describeEmbeddedPostgres("checkpoint retirement cutover", () => {
  const environment = nativeRestartFixture();

  async function session(count: number) {
    const { companyId, agentId } = environment.current;
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const sessionId = randomUUID();
    const old = new Date(Date.now() - 10 * 86_400_000);
    const siblings = Array.from({ length: count - 1 }, () => randomUUID());
    const runIds = [runId, ...siblings].sort();
    await db.update(issues).set({ status: "done", executionRunId: null, completedAt: old }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ status: "failed", nativeSessionId: sessionId, finishedAt: old })
      .where(eq(heartbeatRuns.id, runId));
    if (siblings.length) {
      await db.insert(heartbeatRuns).values(siblings.map(id => ({ id, companyId, agentId, nativeIssueId: issueId,
        nativeSessionId: sessionId, status: "failed", finishedAt: old })));
      await db.insert(nativeRunFinalizations).values(siblings.map(id => ({ companyId, issueId, runId: id, phase: "observed" })));
    }
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, recoveryState: null })
      .where(inArray(nativeRunFinalizations.runId, runIds));
    const legacy = { schema: "paperclip.native-runner-checkpoint-retirement.v1", companyId, agentId,
      sessionId, runIds, retiredAt: old.toISOString() };
    const proof = { ...legacy, archives: runIds.map(id => ({
      runId: id, objectKey: `${companyId}/native-runner-checkpoint-archive/v1/${sessionId}/${id}/copy.json`,
      versionId: null, byteSize: 512, sha256: "a".repeat(64),
      parts: ["header", "cursor"].map(part => ({ part, bytes: 10, sha256: "b".repeat(64) })),
    })) };
    const binding = (id: string) => ({ companyId, issueId, runId: id });
    async function seed(headers: Record<string, unknown>[]) {
      await db.insert(nativeRunnerCheckpoints).values(runIds.flatMap((id, index) => [
        { ...binding(id), part: "header", material: headers[index]! },
        { ...binding(id), part: "cursor", material: { cursor: index } },
      ]));
    }
    // xmin catches even an update that restores identical material.
    const snapshot = () => db.select({ id: nativeRunnerCheckpoints.runId, part: nativeRunnerCheckpoints.part,
      material: nativeRunnerCheckpoints.material, written: sql<string>`native_runner_checkpoints.xmin::text`,
      generation: nativeRunFinalizations.controllerGeneration })
      .from(nativeRunnerCheckpoints).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, nativeRunnerCheckpoints.runId))
      .where(inArray(nativeRunnerCheckpoints.runId, runIds)).orderBy(asc(nativeRunnerCheckpoints.runId), asc(nativeRunnerCheckpoints.part));
    return { db, legacy, proof, runIds, seed, snapshot, binding };
  }

  it("recognizes both formats through the stored checkpoint loader and rejects malformed proofs", async () => {
    const f = await session(2);
    const [id, other] = f.runIds;
    await f.seed([f.proof, f.legacy]);
    // Keep this reader fixture out of the expiration pass.
    await f.db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(inArray(heartbeatRuns.id, f.runIds));
    await expect(loadNativeRunnerCheckpointHeader(f.db, f.binding(other!))).rejects.toThrow("native_runner_checkpoint_retired");
    const [first, second] = f.proof.archives;
    const invalid = [
      { ...f.proof, extra: true }, { ...f.proof, archives: [] }, { ...f.proof, archives: [first, first] },
      ...[{ extra: true }, { runId: randomUUID() }, { objectKey: "other/copy.json" },
        { objectKey: first!.objectKey.replace("copy.json", "../copy.json") }, { objectKey: first!.objectKey + ".txt" },
        { versionId: "" }, { byteSize: 0 }, { sha256: "x".repeat(64) }, { parts: [...first!.parts, ...first!.parts] },
        { parts: [{ ...first!.parts[0], extra: true }] }, { parts: [{ ...first!.parts[0], sha256: "bad" }] },
      ].map(change => ({ ...f.proof, archives: [{ ...first, ...change }, second] })),
    ];
    for (const material of [...invalid, f.proof]) {
      await f.db.update(nativeRunnerCheckpoints).set({ material }).where(and(
        eq(nativeRunnerCheckpoints.runId, id!), eq(nativeRunnerCheckpoints.part, "header")));
      await expect(loadNativeRunnerCheckpointHeader(f.db, f.binding(id!))).rejects.toThrow(
        material === f.proof ? "native_runner_checkpoint_retired" : "native_runner_checkpoint_retirement_invalid");
    }
  });

  it("keeps a whole mixed session, a legacy retry with an ineligible proof sibling and a newer release's proofs", async () => {
    const mixed = await session(3);
    await mixed.seed([{ retained: true }, mixed.proof, mixed.proof]);
    const retry = await session(2);
    await retry.seed([{ ...retry.legacy, runIds: retry.runIds.slice(0, 1) }, retry.proof]);
    await retry.db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, retry.runIds[1]!));
    const newer = await session(2);
    await newer.seed([newer.proof, newer.proof]);
    const legacy = await session(2);
    await legacy.seed([legacy.legacy, legacy.legacy]);
    const ordinary = await session(1);
    await ordinary.seed([{ retained: true }]);

    const root = join(environment.current.runtimeRoot, "checkpoint-objects");
    await mkdir(root);
    const storage = createStorageService(createLocalDiskStorageProvider(root));
    const expiry = nativeHarnessBackupExpirationService(mixed.db, { storage });
    const snapshots = async () => ({ mixed: await mixed.snapshot(), retry: await retry.snapshot(),
      newer: await newer.snapshot(), legacy: await legacy.snapshot(), ordinary: await ordinary.snapshot() });
    const before = await snapshots();
    const first = await expiry.tickCheckpoints();
    const middle = await snapshots();
    const next = await expiry.tickCheckpoints();
    const after = await snapshots();
    for (const key of Object.keys(before) as (keyof typeof before)[]) {
      const initial = before[key];
      const changed = middle[key].filter(row => !initial.some(old =>
        old.id === row.id && old.part === row.part && old.written === row.written)).length;
      console.info(key, { before: initial.length, afterFirst: middle[key].length, rewrittenSurvivors: changed,
        afterSecond: after[key].length });
    }
    expect(middle).toEqual({ ...before, legacy: [], ordinary: [] });
    expect(after).toEqual(middle);
    expect(first).toMatchObject({ failed: 0, expiredCheckpoints: 3, checkpointCandidates: 1, skipped: { proof_keyed_session: 3 } });
    expect(next).toMatchObject({ failed: 0, expiredCheckpoints: 0, checkpointCandidates: 0, skipped: { proof_keyed_session: 3 } });
    await expect(loadNativeRunnerCheckpointHeader(newer.db, newer.binding(newer.runIds[0]!)))
      .rejects.toThrow("native_runner_checkpoint_retired");
    expect(await readdir(root)).toEqual([]);
  });
});

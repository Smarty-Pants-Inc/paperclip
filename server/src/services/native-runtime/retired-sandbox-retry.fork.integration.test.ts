// Fork: the task needs its old sandbox because the last turn was never saved. The handoff alone is too late to prevent two wakes.
// test-budget:allow-standalone-db: The board, warm Runner and overlapping acquisitions share a real task and lease.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { environmentLeases, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { retireReplacedReusableSandboxLease, tryRetiredSandboxOnceMore } from "../reusable-sandbox-resume-replacement.js";

describeEmbeddedPostgres("trying a retired sandbox again", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("takes the same sandbox when the claiming run is no longer there", async () => {
    const t = await refusingSandboxTask(fixture);
    const { db, companyId, pluginWorkerManager } = t;
    try {
      t.provider.reopenRecordedFolder = true;
      let refused = false;
      t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && (refused = true);
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
      const [row] = await db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, first!.id)));
      const lease = (await environmentService(db).getLeaseById(row!.id))!;
      expect(await retireReplacedReusableSandboxLease({ db, companyId, lease, heartbeatRunId: randomUUID(), onlyCopy: true })).toBe(true);
      // The claim is all that remains of the earlier start. There is no live run to wait for.
      const gone = randomUUID();
      expect((await tryRetiredSandboxOnceMore(db, lease, gone))?.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ triedBy: gone });
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, gone))).toHaveLength(0);
      let wakes = 0;
      t.provider.before = async (method, id) => { if (method === "environmentResumeLease" && id === lease.providerLeaseId) wakes++; };
      await sandboxBoard(db, pluginWorkerManager, t).comment("Check April too.", true);
      await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBeGreaterThan(1);
      await t.drain();
      expect(wakes).toBe(1);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
      expect([...t.boxes.keys()]).toEqual([lease.providerLeaseId]);
    } finally { await t.close(); }
  }, 180_000);

  boxIt("asks the provider only once when another start arrives before the handoff", async () => {
    const t = await refusingSandboxTask(fixture);
    const { db, companyId, agentId, issueId, pluginWorkerManager } = t;
    const service = environmentService(db);
    const environment = (await service.getById(t.environmentId))!;
    let answer!: () => void;
    const held = new Promise<void>(resolve => { answer = resolve; });
    try {
      let refused = false;
      t.provider.reopenRecordedFolder = true;
      t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && (refused = true);
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
      const [row] = await db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, first!.id)));
      const lease = (await service.getLeaseById(row!.id))!;
      // A start that gave it up but got no replacement leaves this mark.
      expect(await retireReplacedReusableSandboxLease({ db, companyId, lease, heartbeatRunId: randomUUID(), onlyCopy: true })).toBe(true);
      let wakes = 0, creates = 0;
      t.provider.before = async (method, id) => {
        if (method === "environmentResumeLease" && id === lease.providerLeaseId && ++wakes === 1) await held;
        if (method === "environmentAcquireLease") creates++;
      };
      await sandboxBoard(db, pluginWorkerManager, t).comment("Check April too.", true);
      await expect.poll(() => wakes, { timeout: 30_000 }).toBe(1);
      const winner = (await t.runs()).at(-1)!;
      const other = randomUUID();
      await db.insert(heartbeatRuns).values({ id: other, companyId, agentId, issueId, nativeIssueId: issueId,
        invocationSource: "automation", runtimeMode: "native", status: "running", startedAt: new Date() });
      const attempt = await environmentRuntimeService(db, { pluginWorkerManager }).acquireRunLease({
        companyId, agentId, issueId, heartbeatRunId: other, environment, adapterType: "paperclip_runner",
        persistedExecutionWorkspace: lease.executionWorkspaceId ? { id: lease.executionWorkspaceId, mode: "isolated_workspace" } : null,
      }).catch((error: unknown) => error);
      expect({ wakes, creates }).toEqual({ wakes: 1, creates: 0 });
      expect(attempt).toMatchObject({ code: "reusable_sandbox_resume_failed" });
      expect((await service.getLeaseById(lease.id))?.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ triedBy: winner.id });
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other));
      answer();
      await t.drain();
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
      expect([...t.boxes.keys()]).toEqual([lease.providerLeaseId]);
    } finally { answer(); await t.close(); }
  }, 180_000);
});

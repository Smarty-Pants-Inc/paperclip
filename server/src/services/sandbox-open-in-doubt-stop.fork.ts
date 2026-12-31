import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, ne, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { currentControllerProcess } from "./controller-process-identity.js";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import type { environmentRuntimeService } from "./environment-runtime.js";
import { readSandboxOpenInDoubt, SANDBOX_OPEN_IN_DOUBT_KEY, sandboxStopOwedAfterDoubt } from "./sandbox-open-in-doubt.fork.js";
import { prepareStoppedSandboxForRecovery, restoreSandboxStopAfterFailedRestart, SANDBOX_ALLOCATION_HOLDER_STATUSES, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";

/**
 * Fork: stops each sandbox that was opened for its files and could not be stopped then, once the provider stops one again. The lease is without its receipt only while
 * the provider is asked. One that another lease has taken since is that lease's to stop, and so is one that another lease has had and given back.
 */
export async function stopSandboxesOpenedInDoubt(db: Db, environmentRuntime: Pick<ReturnType<typeof environmentRuntimeService>, "retryPendingSandboxTeardown">): Promise<void> {
  const due = await db.select().from(environmentLeases).where(sandboxStopOwedAfterDoubt()).orderBy(asc(environmentLeases.updatedAt)).limit(10);
  for (const lease of due) {
    const attemptId = randomUUID(), controller = { ...await currentControllerProcess(), attemptId };
    const claimed = await db.transaction(async tx => {
      await lockLeaseAllocation(tx, lease);
      const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, lease.id), sandboxStopOwedAfterDoubt())).for("update");
      const note = readSandboxOpenInDoubt(fresh?.metadata);
      if (!fresh || !note) return null;
      const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, fresh.id),
        eq(environmentLeases.provider, fresh.provider!), eq(environmentLeases.providerLeaseId, fresh.providerLeaseId!),
        or(inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]), sql`${environmentLeases.acquiredAt} > ${note.since}::timestamptz`))).limit(1);
      // A start asks the provider to resume the sandbox before it can record its lease. Leave the stop due, after another pause.
      if (!other && (fresh.issueId || fresh.executionWorkspaceId)) {
        const [starting] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, fresh.companyId),
          sql`(${heartbeatRuns.status} = 'running' or (${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.startedAt} is not null))`,
          or(fresh.issueId ? or(eq(heartbeatRuns.issueId, fresh.issueId), eq(heartbeatRuns.nativeIssueId, fresh.issueId),
              sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${fresh.issueId}`) : undefined,
            fresh.executionWorkspaceId ? sql`${heartbeatRuns.contextSnapshot}->>'executionWorkspaceId' = ${fresh.executionWorkspaceId}` : undefined))).limit(1);
        if (starting) {
          await tx.update(environmentLeases).set({ updatedAt: new Date() }).where(and(
            eq(environmentLeases.companyId, fresh.companyId), eq(environmentLeases.id, fresh.id)));
          return null;
        }
      }
      const taken = other ? null : await prepareStoppedSandboxForRecovery(tx as unknown as Db, fresh, {
        pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000, pendingCleanupController: controller });
      if (!taken) await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${SANDBOX_OPEN_IN_DOUBT_KEY}::text` }).where(eq(environmentLeases.id, fresh.id));
      return taken;
    });
    if (!claimed) continue;
    const settled = await environmentRuntime.retryPendingSandboxTeardown({ environment: null, lease: claimed as unknown as EnvironmentLease })
      .then(receipt => settleStopOnlyCleanup(db, claimed, { attemptId, receipt }),
        async () => await restoreSandboxStopAfterFailedRestart(db, claimed, { attemptId }) ?? await settleStopOnlyCleanup(db, claimed, { attemptId }));
    const still = readSandboxOpenInDoubt(settled?.metadata);
    logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, stopped: !still && settled?.status === "released", stops: still?.stops }, "asked again to stop a sandbox that was opened for its files");
  }
}

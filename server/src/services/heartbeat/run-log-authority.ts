import { and, eq } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { legacyControllerBootId } from "../legacy-controller-lease.js";
import { currentNativeControllerIdentity } from "../native-runtime/native-restart-recovery.js";

type Run = typeof heartbeatRuns.$inferSelect;
export type CheckLogRow = (row: Pick<Run, "logStore" | "logBytes" | "lastOutputBytes">) => void;
export type WriterAuthority = ((check?: CheckLogRow) => Promise<void>) & {
  /** The same question inside the transaction that names the log in the run's row. Locks the lease, then the run. */
  insideWrite?: (tx: Db, check: CheckLogRow) => Promise<void>;
};
/** The run's row says that this log is not, or no longer, this start's. Any other error only says that a query failed. */
export class RunLogRefusedError extends Error {
  constructor(message = "run_log_writer_authority_lost") { super(message); }
}

const ownerColumns = {
  runId: nativeRunFinalizations.runId, leaseOwner: nativeRunFinalizations.leaseOwner,
  bootId: nativeRunFinalizations.controllerBootId, expiresAt: nativeRunFinalizations.leaseExpiresAt,
};

export function createRunLogWriterAuthority(
  db: Db,
  admitted: typeof heartbeatRuns.$inferSelect,
  nativeLeaseOwner?: string,
): WriterAuthority {
  const lease = and(eq(nativeRunFinalizations.runId, admitted.id), eq(nativeRunFinalizations.companyId, admitted.companyId));
  const ask = async (check?: CheckLogRow, tx?: Db) => {
    if (tx) await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(lease).for("update");
    const query = (tx ?? db)
      .select({
        id: heartbeatRuns.id,
        runtimeMode: heartbeatRuns.runtimeMode,
        controllerBootId: heartbeatRuns.controllerBootId,
        leaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt,
        logStore: heartbeatRuns.logStore,
        logRef: heartbeatRuns.logRef,
        logBytes: heartbeatRuns.logBytes, lastOutputBytes: heartbeatRuns.lastOutputBytes,
        owner: ownerColumns,
      })
      .from(heartbeatRuns)
      .leftJoin(nativeRunFinalizations, lease)
      .where(
        and(
          eq(heartbeatRuns.id, admitted.id),
          eq(heartbeatRuns.companyId, admitted.companyId),
          eq(heartbeatRuns.agentId, admitted.agentId),
          eq(heartbeatRuns.status, "running"),
        ),
      );
    const [run] = await (tx ? query.for("update", { of: heartbeatRuns }) : query);
    if (!run) throw new RunLogRefusedError();
    if (run.runtimeMode !== "native") {
      if (
        run.controllerBootId !== legacyControllerBootId ||
        !run.leaseExpiresAt ||
        run.leaseExpiresAt <= new Date()
      )
        throw new RunLogRefusedError();
      return check?.(run);
    }
    // A run's first lease has no row that the lock above could hold. If another server commits it while this waits for the run's row,
    // PostgreSQL reads only the run's row again, not the lease. So look once more, now that nobody else can add one.
    const owner = run.owner ?? (tx && (await tx.select(ownerColumns).from(nativeRunFinalizations).where(lease))[0]);
    if (!owner && !run.logStore && !run.logRef && !admitted.logStore && !admitted.logRef) return check?.(run);
    const identity = await currentNativeControllerIdentity();
    if (
      !owner ||
      owner.bootId !== identity.bootId ||
      !owner.expiresAt ||
      owner.expiresAt <= new Date() ||
      (nativeLeaseOwner !== undefined && owner.leaseOwner !== nativeLeaseOwner)
    )
      throw new RunLogRefusedError();
    check?.(run);
  };
  return Object.assign((check?: CheckLogRow) => ask(check), { insideWrite: (tx: Db, check: CheckLogRow) => ask(check, tx) });
}

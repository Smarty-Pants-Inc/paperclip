import { and, eq, sql } from "drizzle-orm";
import { agents, chatEndpoints, companies, toolConnections, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";

/**
 * The company's status while it is being deleted. From the moment `deleteCompany` has checked that the company has no run and
 * has set it, no first run is admitted for the company, no message is accepted for it, and no other change of status lifts it
 * unless nothing irreversible has happened (see `companyDeletionIsStillReversible`).
 */
export const COMPANY_DELETING_STATUS = "deleting";

type Reader = Pick<Db, "select">;

/**
 * Whether the company is being deleted, read under a KEY SHARE lock on its row. Run admission calls this inside the
 * transaction that inserts the run, after its own locks: the deletion's fence holds the row FOR UPDATE while it checks for runs
 * and sets the status, so an admission either committed its run before that check (and the deletion is refused) or waits here
 * and then reads the committed status. A KEY SHARE lock is the one the insert's own foreign key takes on the company row, so
 * this adds no new lock order.
 */
export async function companyIsBeingDeleted(tx: Reader, companyId: string): Promise<boolean> {
  const [company] = await tx.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, companyId)).for("key share");
  return company?.status === COMPANY_DELETING_STATUS;
}

/**
 * For the transaction that accepts a person's message or an intent to wake an agent: refuses visibly, before anything is
 * acknowledged, while the company is being deleted. Work accepted before the fence is erased with a completed deletion.
 */
export async function assertCompanyAcceptsWork(tx: Reader, companyId: string): Promise<void> {
  if (await companyIsBeingDeleted(tx, companyId)) {
    throw conflict("This organization is being deleted.", { code: "company_deleting" });
  }
}

/**
 * What a deletion cannot take back. Retiring a Photon endpoint clears its credential for good, and an agent's termination
 * revokes its keys and clears its primary: both commit on their own. Everything else a deletion does either is the fence status
 * or happens in the final transaction, which is atomic.
 */
export type DeletionSnapshot = { endpoints: Map<string, string>; agents: Map<string, string> };

async function readDeletionState(db: Reader, companyId: string): Promise<DeletionSnapshot> {
  const endpointRows = await db.select({
    id: chatEndpoints.id,
    status: chatEndpoints.status,
    enabled: toolConnections.enabled,
    connectionStatus: toolConnections.status,
    credentials: toolConnections.credentialSecretRefs,
  }).from(chatEndpoints)
    .leftJoin(toolConnections, eq(toolConnections.id, chatEndpoints.connectionId))
    .where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.provider, "imessage-photon")));
  const agentRows = await db.select({ id: agents.id, status: agents.status, lifecycleState: agents.lifecycleState })
    .from(agents).where(eq(agents.companyId, companyId));
  return {
    endpoints: new Map(endpointRows.map(row =>
      [row.id, `${row.status}|${row.enabled}|${row.connectionStatus}|${row.credentials?.length ?? "none"}`])),
    agents: new Map(agentRows.map(row => [row.id, `${row.status}|${row.lifecycleState}`])),
  };
}

export const takeDeletionSnapshot = readDeletionState;

/** Whether anything a deletion cannot take back has happened since the snapshot. */
export async function irreversibleChangeSince(db: Reader, companyId: string, snapshot: DeletionSnapshot): Promise<boolean> {
  const now = await readDeletionState(db, companyId);
  for (const [id, was] of snapshot.endpoints) if (now.endpoints.get(id) !== was) return true;
  for (const [id, was] of snapshot.agents) if (now.agents.get(id) !== was) return true;
  return false;
}

/**
 * The same question without a snapshot, for a person who finds a company stuck in deleting after a crash. It cannot tell an
 * endpoint or an agent that was retired or terminated before the deletion from one the deletion did, so it counts every one:
 * it fails closed, and the way forward is then to delete again.
 */
export async function companyDeletionIsStillReversible(db: Reader, companyId: string): Promise<boolean> {
  const state = await readDeletionState(db, companyId);
  for (const signature of state.endpoints.values()) {
    const [status, , connectionStatus, credentials] = signature.split("|");
    if (status === "archived" || connectionStatus === "archived" || credentials === "0") return false;
  }
  for (const signature of state.agents.values()) {
    const lifecycleState = signature.split("|")[1];
    if (lifecycleState === "terminating" || lifecycleState === "cleaning_up" || lifecycleState === "terminated") return false;
  }
  return true;
}

const ownershipKey = (companyId: string) => sql`hashtextextended(${`company-deletion:${companyId}`}, 0)`;

export type DeletionOwnership = {
  /** Whether this deletion still holds the lock on its own session: a lost session means another deleter may have started. */
  stillHeld(): Promise<boolean>;
};

/**
 * One deleter per company. The lock is a session lock on a dedicated connection that lives as long as the deletion and is
 * released before the connection goes back: a deletion is a bounded foreground operation, and a crash drops the lock by
 * itself, so no stale lease can stand in the way of a retry. A second deleter is refused.
 */
export async function withCompanyDeletionOwnership<T>(
  db: Db, companyId: string, action: (ownership: DeletionOwnership) => Promise<T>,
): Promise<T> {
  const inProgress = () => conflict("This organization is already being deleted.", { code: "company_deletion_in_progress" });
  const run = (dedicated: Db) => async () => {
    const [locked] = await dedicated.execute<{ locked: boolean }>(sql`select pg_try_advisory_lock(${ownershipKey(companyId)}) as locked`);
    if (!locked?.locked) throw inProgress();
    try {
      return await action({
        async stillHeld() {
          try {
            const [held] = await dedicated.execute<{ held: boolean }>(sql`select exists (
              select 1 from pg_locks where locktype = 'advisory' and granted and pid = pg_backend_pid()
                and ((classid::bigint << 32) | objid::bigint) = ${ownershipKey(companyId)}) as held`);
            return held?.held === true;
          } catch { return false; }
        },
      });
    } finally {
      await dedicated.execute(sql`select pg_advisory_unlock(${ownershipKey(companyId)})`).catch(() => undefined);
    }
  };
  try {
    return await withDedicatedDbConnection(db, dedicated => run(dedicated)());
  } catch (error) {
    // A client that was not made with createDb has no dedicated connection: the deletion goes on without the lock.
    if (error instanceof Error && error.message === "dedicated_connection_requires_create_db") {
      return action({ stillHeld: async () => true });
    }
    throw error;
  }
}

/** For a status change by a person: whether another deleter is running now (a transaction-scoped try, held to the commit). */
export async function deletionRunsElsewhere(tx: Pick<Db, "execute">, companyId: string): Promise<boolean> {
  const [free] = await tx.execute<{ free: boolean }>(sql`select pg_try_advisory_xact_lock(${ownershipKey(companyId)}) as free`);
  return free?.free !== true;
}

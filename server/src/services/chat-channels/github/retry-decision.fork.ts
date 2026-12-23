import { withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { withWorkspaceLockKeepalive } from "../../native-runtime/native-workspace-lock-keepalive.js";

const key = (companyId: string, issueId: string) => `chat-retry-decision:${companyId}:${issueId}`;

// Fork: a terminal run and its successor commit separately. Signal an active
// decision across processes without locking either row or borrowing a second
// connection from the pool used for settlement. Concurrent recoveries share
// the lock. A rollback or a lost database session releases it too.
export async function withGitHubRetryDecision<T>(
  db: Db,
  run: { companyId: string; contextSnapshot: Record<string, unknown> | null },
  decide: () => Promise<T>,
) {
  const context = run.contextSnapshot;
  const issueId = context?.issueId ?? context?.taskId;
  if (typeof issueId !== "string" || context?.source !== "chat:github") return decide();
  return withDedicatedDbConnection(db, connection => connection.transaction(async tx => {
    const [lock] = await tx.execute(sql`
      select pg_advisory_xact_lock_shared(hashtextextended(${key(run.companyId, issueId)}, 0)),
        (select setting from pg_settings where name = 'idle_in_transaction_session_timeout') as idle_timeout_ms`);
    return withWorkspaceLockKeepalive(tx, Number(lock?.idle_timeout_ms), decide);
  }));
}

// Probe before reading live retries: once settlement releases the lock the
// next statement's snapshot includes any successor it committed.
export async function githubRetryDecisionPending(db: Db, companyId: string, issueId: string) {
  const [row] = await db.execute<{ pending: boolean }>(
    sql`select not pg_try_advisory_xact_lock(hashtextextended(${key(companyId, issueId)}, 0)) as pending`,
  );
  return row.pending;
}

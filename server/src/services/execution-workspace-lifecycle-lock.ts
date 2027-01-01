import { executionWorkspaces, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { withWorkspaceLockKeepalive } from "./native-runtime/native-workspace-lock-keepalive.js";
import { isDeepStrictEqual } from "node:util";
import { workspaceSourceIdentities, withWorkspaceSourceLocks } from "./workspace-source-lock.js";
import { localWorkspaceSourcePaths } from "./execution-workspace-source-roots.js";
import {
  acquireAdvisoryLockOnHandle,
  getSessionAdvisoryLockTracker,
  tryAcquireAdvisoryLockOnHandle,
  withSingleAdvisoryLock,
} from "./session-advisory-lock.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

// A session keeper watches idle_session_timeout, which does not apply between
// BEGIN and COMMIT. Long filesystem/provider work needs the transaction's own
// setting. A timer is not proof of ownership: check again on the pinned handle
// before each destructive step, even when the timeout is disabled.
export function withWorkspaceLifecycleTransaction<T>(
  connection: Pick<Db, "transaction">,
  work: (tx: Transaction, assertHeld: () => Promise<void>) => Promise<T>,
): Promise<T> {
  const tracker = getSessionAdvisoryLockTracker(connection);
  return connection.transaction(async tx => {
    const [settings] = await tx.execute(sql`select setting::bigint as idle_ms from pg_settings
      where name = 'idle_in_transaction_session_timeout'`);
    const assertHeld = async () => {
      if (tracker) {
        if (!await tracker.assertHeld()) throw new Error("workspace_lifecycle_lock_lost");
      } else {
        // Transaction-scoped advisory locks cannot outlive or be released
        // independently of this transaction. Never probe through the pool.
        await tx.execute(sql`select 1`);
      }
    };
    return withWorkspaceLockKeepalive(tx, Number(settings?.idle_ms), () => work(tx, assertHeld));
  });
}

export async function acquireExecutionWorkspaceLifecycleLock(
  tx: Transaction,
  workspaceId: string,
) {
  await acquireAdvisoryLockOnHandle(tx, `execution_workspace_lifecycle:${workspaceId}`);
}

/** For a sweep over many workspaces: how long to wait for one that somebody else is working on, and how long this
 * process may stop inside the transaction before PostgreSQL ends it. */
export type LifecycleLockBounds = { waitMs: number; idleMs: number };

export async function withExecutionWorkspaceLifecycleLock<T>(
  db: Db,
  workspaceId: string,
  work: (tx: Transaction) => Promise<T>,
  bounds?: LifecycleLockBounds,
): Promise<T> {
  const [source] = await db.select({ companyId: executionWorkspaces.companyId, projectId: executionWorkspaces.projectId,
    providerType: executionWorkspaces.providerType, sourceIssueId: executionWorkspaces.sourceIssueId, cwd: executionWorkspaces.cwd, providerRef: executionWorkspaces.providerRef }).from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
  const sourceRoots = source ? await Promise.all(localWorkspaceSourcePaths(source)
    .map(cwd => workspaceSourceIdentities(source.companyId, cwd))) : [];
  const projectIds = [...new Set([...sourceRoots.flatMap(root => root.projectIds),
    source && ["local_fs", "git_worktree"].includes(source.providerType) ? source.projectId : null,
  ].filter((id): id is string => Boolean(id)))].sort();
  const issueIds = [...new Set([...sourceRoots.flatMap(root => root.issueIds),
    source && ["local_fs", "git_worktree"].includes(source.providerType) ? source.sourceIssueId : null,
  ].filter((id): id is string => Boolean(id)))].sort();
  const workWithLifecycle = () => withSingleAdvisoryLock(
    db,
    `execution_workspace_lifecycle:${workspaceId}`,
    // A sweep neither waits long for a workspace nor keeps it from the others when this process is held up.
    bounds ? { limits: { lockMs: bounds.waitMs, idleMs: bounds.idleMs } } : {},
    async ({ lock }) => {
      if ((projectIds.length || issueIds.length) && source) {
        const [fresh] = await lock.select({ companyId: executionWorkspaces.companyId, projectId: executionWorkspaces.projectId,
          providerType: executionWorkspaces.providerType, sourceIssueId: executionWorkspaces.sourceIssueId, cwd: executionWorkspaces.cwd, providerRef: executionWorkspaces.providerRef }).from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
        const freshRoots = fresh ? await Promise.all(localWorkspaceSourcePaths(fresh)
          .map(cwd => workspaceSourceIdentities(fresh.companyId, cwd))) : [];
        if (!fresh || fresh.companyId !== source.companyId || fresh.projectId !== source.projectId
          || fresh.providerType !== source.providerType || fresh.sourceIssueId !== source.sourceIssueId || !isDeepStrictEqual(freshRoots, sourceRoots)) {
          throw new Error("workspace_source_scope_changed");
        }
      }
      return work(lock as unknown as Transaction);
    },
  );
  return (projectIds.length || issueIds.length) && source
    ? withWorkspaceSourceLocks(db, { companyId: source.companyId, projectIds, issueIds }, workWithLifecycle, false,
      bounds && { waitMs: bounds.waitMs })
    : workWithLifecycle();
}

export async function tryAcquireExecutionWorkspaceLifecycleLock(tx: Transaction, workspaceId: string) {
  return tryAcquireAdvisoryLockOnHandle(tx, `execution_workspace_lifecycle:${workspaceId}`);
}

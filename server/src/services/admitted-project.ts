/**
 * The project a run was admitted under.
 *
 * Admission is the one moment Paperclip decides what a run may do: it stores the task's project then, and the run's
 * tool access, project environment (secrets) and managed gateways all follow it. A task can be moved to another
 * project while its run is queued or running, and preparation then re-reads the LIVE project into `context.projectId`
 * so the run works in the moved-to project's workspace. That live value must not carry authority: P2's grants and
 * secrets would replace P1's, and P1's blocks would vanish.
 *
 * So the admission project is its own key. It is minted from the stored task at admission (heartbeat/queue.ts) and
 * nowhere else: a caller-supplied value is dropped, and a later wake coalescing into the run never replaces it
 * (mergeCoalescedContextSnapshot). The live project only ADDS restrictions (tool-access-policy `movedToProjectId`).
 * A run admitted before this key existed has none and keeps its saved `projectId`.
 */
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";

export const ADMITTED_PROJECT_ID_KEY = "admittedProjectId";

/** The admitted project of a saved run context, else its saved project (a run that predates the key). */
export function admittedProjectIdOf(context: Record<string, unknown> | null | undefined): string | null {
  for (const key of [ADMITTED_PROJECT_ID_KEY, "projectId"]) {
    const value = context?.[key];
    if (typeof value === "string" && value.trim()) return value;
  }
  return null;
}

type RunInsert = typeof heartbeatRuns.$inferInsert;
type RunWriter = Pick<Db, "select" | "insert">;

/**
 * The snapshot of a NEW run, with its admission project minted from the task as it is now. A new run copies the
 * context of an earlier run or wake (a retry, a promoted deferred wake, a recovery run), and with it that run's
 * admission project, which the task may have left since. Only a re-attach to, or a coalesce into, the SAME run keeps the
 * project it was admitted with; every new run is admitted under the task's current project.
 */
export async function withMintedAdmittedProject(db: Pick<Db, "select">, companyId: string, issueId: string | null | undefined,
  snapshot: Record<string, unknown> | null | undefined): Promise<Record<string, unknown> | null | undefined> {
  if (!snapshot) return snapshot;
  const { [ADMITTED_PROJECT_ID_KEY]: _previous, ...rest } = snapshot;
  const id = issueId ?? (typeof snapshot.issueId === "string" ? snapshot.issueId : typeof snapshot.taskId === "string" ? snapshot.taskId : null);
  if (!id || !isUuidLike(id)) return rest;
  const [issue] = await db.select({ projectId: issues.projectId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, id)));
  return issue?.projectId ? { ...rest, [ADMITTED_PROJECT_ID_KEY]: issue.projectId } : rest;
}

/**
 * `tx.insert(heartbeatRuns)` for a run created from an earlier run's or wake's context: mints the admission project of
 * the new run first (withMintedAdmittedProject). The insert and its `returning()` are otherwise the builder's.
 */
export function insertHeartbeatRun(tx: RunWriter) {
  return {
    values(values: RunInsert) {
      // The builder is boxed: a drizzle builder is itself thenable, and returning it from an async function would run it.
      const prepare = async () => ({ builder: tx.insert(heartbeatRuns).values({
        ...values,
        contextSnapshot: await withMintedAdmittedProject(tx, values.companyId, values.issueId, values.contextSnapshot as Record<string, unknown> | null | undefined),
      }) });
      return {
        returning: async (): Promise<Array<typeof heartbeatRuns.$inferSelect>> => (await prepare()).builder.returning(),
        then: <R1 = void, R2 = never>(resolve?: ((value: void) => R1 | PromiseLike<R1>) | null, reject?: ((reason: unknown) => R2 | PromiseLike<R2>) | null) =>
          prepare().then(async ({ builder }) => { await builder; }).then(resolve, reject),
      };
    },
  };
}

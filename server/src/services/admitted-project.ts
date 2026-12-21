/**
 * The project a run was admitted under.
 *
 * Admission is the one moment Paperclip decides what a run may do: it stores the task's project then, and the run's
 * tool access, project environment (secrets) and managed gateways all follow it. A task can be moved to another
 * project while its run is queued or running, and preparation then re-reads the LIVE project into `context.projectId`
 * so the run works in the moved-to project's workspace. That live value must not carry authority: P2's grants and
 * secrets would replace P1's, and P1's blocks would vanish.
 *
 * So the admission project is its own key. It is minted from the stored task in three places, and only there:
 *  - when a run is queued (heartbeat/queue.ts), where a caller-supplied value is dropped;
 *  - when a run row is inserted from an earlier run's or wake's context (`insertHeartbeatRun` below);
 *  - when a run starts fresh: preparation admits it again under the task's project as it reads it, and saves that
 *    with an SQL merge before setup (heartbeat.ts), so a run whose task moved while it was queued runs in that project.
 * Every other write of a run's whole context goes through `runContextKeepingAdmission`, which keeps the admission the
 * row stores when the write lands: a wake coalescing into the run (mergeCoalescedContextSnapshot) or any writer that
 * read the context before the start's save cannot put the old admission back. The live project only ADDS
 * restrictions (tool-access-policy `movedToProjectId`). A run admitted before this key existed has none and keeps its
 * saved `projectId`.
 */
import { and, eq, is, sql, SQL } from "drizzle-orm";
import type { PgInsertValue } from "drizzle-orm/pg-core";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";

export const ADMITTED_PROJECT_ID_KEY = "admittedProjectId";

/**
 * The project a saved run context was admitted under: a project id; `null` when the task had NO project at admission
 * (the key is saved as null, which is not the same as the key being absent); `undefined` for a run that predates the key.
 */
export function admittedProjectOf(context: Record<string, unknown> | null | undefined): string | null | undefined {
  if (!context || !Object.hasOwn(context, ADMITTED_PROJECT_ID_KEY)) return undefined;
  const value = context[ADMITTED_PROJECT_ID_KEY];
  return typeof value === "string" && value.trim() ? value : null;
}

/**
 * The value for a whole-context write of an existing run (`update(heartbeatRuns).set({ contextSnapshot })`): the
 * written value, except that the admission the row stores NOW (its key and, with it, `projectId`) is kept. A writer
 * reads the context before it writes; a run's start can save a new admission in between (heartbeat.ts), and the
 * stale copy must not put the old one back. Only an insert and the start's own merge write the admission.
 */
export function runContextKeepingAdmission(value: unknown): SQL {
  // A value may already be an SQL expression (runContextWithRedactionHistory keeps the row's redaction arrays the same way).
  const next = is(value, SQL) ? sql`(${value})` : sql`${JSON.stringify(value ?? {})}::jsonb`;
  const stored = heartbeatRuns.contextSnapshot;
  return sql`(case when jsonb_typeof(${stored}) = 'object' and ${stored} ? 'admittedProjectId'
    then (${next} - 'admittedProjectId' - 'projectId')
      || jsonb_build_object('admittedProjectId', ${stored} -> 'admittedProjectId')
      || (case when ${stored} ? 'projectId' then jsonb_build_object('projectId', ${stored} -> 'projectId') else '{}'::jsonb end)
    else ${next} end)`;
}

/** The admitted project of a saved run context, else (a run that predates the key) its saved project. */
export function admittedProjectIdOf(context: Record<string, unknown> | null | undefined): string | null {
  const admitted = admittedProjectOf(context);
  if (admitted !== undefined) return admitted;
  const legacy = context?.projectId;
  return typeof legacy === "string" && legacy.trim() ? legacy : null;
}

/**
 * The stored project of a task, as the admission reads it before it takes the task's lock (heartbeat/queue.ts): a project
 * id, `null` for a task with no project, `undefined` when the company has no such task. The insert of the run re-mints it
 * from the locked row (insertHeartbeatRun), so an edit committed in between is not lost.
 */
export async function readStoredTaskProject(db: Pick<Db, "select">, companyId: string, issueId: string): Promise<string | null | undefined> {
  const [stored] = await db.select({ projectId: issues.projectId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  return stored ? stored.projectId ?? null : undefined;
}

// What drizzle's own insert accepts (a column may be an SQL expression), so a caller's values pass through unchanged.
type RunInsert = PgInsertValue<typeof heartbeatRuns>;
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
  // Neither the copied admission project nor the copied project names the new run's project: both come from the task now.
  const { [ADMITTED_PROJECT_ID_KEY]: _previous, projectId: _copiedProjectId, ...rest } = snapshot;
  const id = issueId ?? (typeof snapshot.issueId === "string" ? snapshot.issueId : typeof snapshot.taskId === "string" ? snapshot.taskId : null);
  // A run with no task keeps what its admission minted (a routine or project run has no task row to read).
  if (!id || !isUuidLike(id)) return snapshot;
  const [issue] = await db.select({ projectId: issues.projectId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, id)));
  if (!issue) return snapshot;
  // A task with no project is admitted under NO project (an explicit null), and the stale project name is dropped: a
  // run must not fall back to the project the task has left.
  return issue.projectId ? { ...rest, projectId: issue.projectId, [ADMITTED_PROJECT_ID_KEY]: issue.projectId } : { ...rest, [ADMITTED_PROJECT_ID_KEY]: null };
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
        contextSnapshot: typeof values.companyId === "string" && (values.issueId === undefined || values.issueId === null || typeof values.issueId === "string")
          ? await withMintedAdmittedProject(tx, values.companyId, values.issueId, values.contextSnapshot as Record<string, unknown> | null | undefined)
          : values.contextSnapshot,
      }) });
      return {
        returning: async (): Promise<Array<typeof heartbeatRuns.$inferSelect>> => (await prepare()).builder.returning(),
        then: <R1 = void, R2 = never>(resolve?: ((value: void) => R1 | PromiseLike<R1>) | null, reject?: ((reason: unknown) => R2 | PromiseLike<R2>) | null) =>
          prepare().then(async ({ builder }) => { await builder; }).then(resolve, reject),
      };
    },
  };
}

import { sql } from "drizzle-orm";
import { parseHiddenSettingsList, SETTINGS_OPERATOR_MANAGED_ERROR_CODE } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { forbidden, HttpError } from "../errors.js";

/** Reads the environment itself: settings-visibility.ts logs, and the log's own policy asks this question. */
export function newPrivateRootsDisabled(): boolean {
  return parseHiddenSettingsList(process.env.PAPERCLIP_HIDDEN_SETTINGS).hidden.includes("tasks.privacy");
}

export function operatorRefusal(message: string) {
  // The second field carries the refusal through a plugin's worker as a 403, not a worker fault.
  return Object.assign(forbidden(message, { code: SETTINGS_OPERATOR_MANAGED_ERROR_CODE }),
    { hostCallPolicyRefusal: SETTINGS_OPERATOR_MANAGED_ERROR_CODE });
}

export function isOperatorRefusal(error: unknown): boolean {
  return error instanceof HttpError && (error.details as { code?: unknown } | undefined)?.code === SETTINGS_OPERATOR_MANAGED_ERROR_CODE;
}

export function assertNewPrivateRootAllowed(kind: "task" | "project" | "channel"): void {
  if (!newPrivateRootsDisabled()) return;
  throw operatorRefusal(`Private ${kind}s are turned off by the hosting operator. Send it again without the private mark.`);
}

type Ids = Array<string | null | undefined>;
const CLOSED_PLACE_MESSAGES = {
  project: "This project is archived and private, so it takes no new tasks. Pick another project.",
  task: "The task it comes from is in an archived private project, so no new task can come from it.",
};

/**
 * With tasks.privacy set, an archived private project is closed: the work in it stays as it is, and nothing new goes in.
 * Says what closes the way for a new or moved task: a project it names, or a task that it would sit under or take its
 * privacy from. `homeProjectId` is the project that a moved task is in already.
 */
export async function closedPlace(db: Pick<Db, "execute">, companyId: string,
  named: { projectIds?: Ids; taskIds?: Ids; homeProjectId?: string | null }): Promise<keyof typeof CLOSED_PLACE_MESSAGES | null> {
  const list = (ids: Ids = []) => ids.filter((id): id is string => Boolean(id)).map((id) => sql`${id}::uuid`);
  const [projectIds, taskIds] = [list(named.projectIds), list(named.taskIds)];
  if (!newPrivateRootsDisabled() || projectIds.length + taskIds.length === 0) return null;
  const any = (ids: typeof projectIds) => ids.length ? sql.join(ids, sql`, `) : sql`null::uuid`;
  const [closed] = await db.execute(sql`
    select id in (select project_id from issues where company_id = ${companyId}::uuid and id in (${any(taskIds)})) as by_task
      from projects
      where company_id = ${companyId}::uuid and visibility = 'private' and archived_at is not null
        and id is distinct from ${named.homeProjectId ?? null}::uuid
        and (id in (${any(projectIds)})
          or id in (select project_id from issues where company_id = ${companyId}::uuid and id in (${any(taskIds)})))
      order by by_task desc nulls last limit 1`);
  if (!closed) return null;
  return closed.by_task ? "task" : "project";
}

export async function assertPlacesOpen(...asked: Parameters<typeof closedPlace>): Promise<void> {
  const closed = await closedPlace(...asked);
  if (closed) throw operatorRefusal(CLOSED_PLACE_MESSAGES[closed]);
}

/** Only a move to somewhere new is refused: old work in a closed project can still be edited, closed and taken out. */
export async function assertMoveAllowed(db: Pick<Db, "execute">,
  task: { companyId: string; projectId: string | null; parentId: string | null; privacyParentIssueId: string | null },
  to: { projectId?: string | null; parentIds?: Ids }): Promise<void> {
  await assertPlacesOpen(db, task.companyId, {
    projectIds: [to.projectId],
    taskIds: to.parentIds?.filter((id) => id !== task.parentId && id !== task.privacyParentIssueId),
    homeProjectId: task.projectId,
  });
}

/**
 * For a request that saves something before its marked task: refuse the mark now, unless the parent or project it names
 * is private. The task's own create still decides; this only keeps a refusal from leaving something behind.
 */
export async function assertNamedPrivacy(db: Pick<Db, "execute">, companyId: string,
  named: { parentId?: string | null; projectId?: string | null }): Promise<void> {
  if (!newPrivateRootsDisabled()) return;
  const [found] = await db.execute(sql`
    select 1 from projects
      where id = ${named.projectId ?? null}::uuid and company_id = ${companyId}::uuid and visibility = 'private'
    union all
    select 1 from issues i
      left join projects p on p.id = i.project_id and p.company_id = i.company_id
      left join channels c on c.id = i.channel_id and c.company_id = i.company_id
      where i.id = ${named.parentId ?? null}::uuid and i.company_id = ${companyId}::uuid
        and 'private' in (i.visibility, p.visibility, c.visibility)
    limit 1`);
  if (!found) assertNewPrivateRootAllowed("task");
}

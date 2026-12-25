import { sql } from "drizzle-orm";
import { parseHiddenSettingsList, SETTINGS_OPERATOR_MANAGED_ERROR_CODE } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { forbidden } from "../errors.js";

/** Reads the environment itself: settings-visibility.ts logs, and the log's own policy asks this question. */
export function newPrivateRootsDisabled(): boolean {
  return parseHiddenSettingsList(process.env.PAPERCLIP_HIDDEN_SETTINGS).hidden.includes("tasks.privacy");
}

export function assertNewPrivateRootAllowed(kind: "task" | "project" | "channel"): void {
  if (!newPrivateRootsDisabled()) return;
  // The second field carries the refusal through a plugin's worker as a 403, not a worker fault.
  throw Object.assign(
    forbidden(`Private ${kind}s are turned off by the hosting operator. Send it again without the private mark.`,
      { code: SETTINGS_OPERATOR_MANAGED_ERROR_CODE }),
    { hostCallPolicyRefusal: SETTINGS_OPERATOR_MANAGED_ERROR_CODE });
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

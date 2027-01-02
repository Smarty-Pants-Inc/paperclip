import { sql, type SQL } from "drizzle-orm";

/** The tasks above `issueId` and itself: a pause on any of them holds it (getActivePauseHoldGate). */
export const taskAndAbove = (issueId: SQL) => sql`(with recursive up(id, path) as (select ${issueId}::uuid, array[${issueId}::uuid] union all
  select parent.parent_id, up.path || parent.parent_id from up join issues parent on parent.id = up.id where parent.parent_id is not null and cardinality(up.path) < 100 and not parent.parent_id = any(up.path)) select id from up)`;

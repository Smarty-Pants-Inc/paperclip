import { sql, type SQL } from "drizzle-orm";
import { activityLog, issues, scheduledBoardPosts } from "@paperclipai/db";
import { textAsUuid } from "../database-id-filter.js";
import { visibleIssueCondition } from "./issue-visibility.js";

/** Schedule events identify a schedule, not its task. Resolve its current audience
 * before limiting either the feed or the summary. Channel-only posts have no task. */
export function scheduledActivityVisibility(readCondition?: SQL<boolean>) {
  return sql<boolean>`exists (
    select 1 from ${scheduledBoardPosts}
    where ${scheduledBoardPosts.companyId} = ${activityLog.companyId}
      and ${scheduledBoardPosts.id} = ${textAsUuid(activityLog.entityId)}
      and (${scheduledBoardPosts.issueId} is null or exists (
        select 1 from ${issues}
        where ${issues.companyId} = ${scheduledBoardPosts.companyId}
          and ${issues.id} = ${scheduledBoardPosts.issueId}
          and ${visibleIssueCondition()}
          and (${readCondition ?? sql<boolean>`false`})
      ))
  )`;
}

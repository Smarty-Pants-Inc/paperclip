import { sql, type SQL } from "drizzle-orm";
import { approvals, issueThreadInteractions } from "@paperclipai/db";
import { RUN_CONTENT_DELETED_MARKER } from "./tool-access/connections/run-session-reset.js";

export type ItemForPerson = {
  companyId: string;
  /** The run that answers, and the person it answers for. Their own verdicts on a card with many items do not count as a change. */
  runId: string;
  forUserId: string;
  source: { kind: "card" | "approval"; id: string; payload?: unknown };
};

/**
 * Whether the card or approval was there, as it is now, before `moment`, so that a person could have seen it when they wrote
 * then. Equal or unknown times say no. `moment` is read to the millisecond too.
 *
 * - An approval counts from the later of its two dates: one that is sent in again keeps the date it was made.
 * - A card too: the few places that change an open card (its addressee, a server's own line in its summary, a
 *   connection's card that is asked again) set its second date. Text that goes with a removed connection leaves its own
 *   date in the payload. The answer to one item of a card with many sets the second date as well. When this run gave the
 *   last one for P, the date the card was made counts: the run could give it only while nothing newer was there. After any
 *   other answer to an item, the card counts as changed.
 * - Read to the millisecond, the shortest step that every one of these dates keeps.
 */
export function itemStoodBefore({ companyId, runId, forUserId, source }: ItemForPerson, moment: SQL): SQL {
  const payload = source.payload && typeof source.payload === "object" ? source.payload as Record<string, unknown> : {};
  const textRemoved = source.kind === "card" ? payload[RUN_CONTENT_DELETED_MARKER] : undefined;
  const removedAt = textRemoved === undefined ? null : Date.parse(String(textRemoved));
  if (removedAt !== null && Number.isNaN(removedAt)) return sql`false`;
  const cardItems = sql`case when jsonb_typeof(${issueThreadInteractions.result} -> 'items') = 'array'
    then ${issueThreadInteractions.result} -> 'items' else '[]'::jsonb end`;
  const since = source.kind === "approval"
    ? sql`(select greatest(${approvals.createdAt}, ${approvals.updatedAt}) from ${approvals}
        where ${approvals.companyId} = ${companyId} and ${approvals.id} = ${source.id})`
    : sql`(select case when date_trunc('milliseconds', ${issueThreadInteractions.updatedAt})
            = (select max((item ->> 'resolvedAt')::timestamptz) from jsonb_array_elements(${cardItems}) item
                where item ->> 'resolvedByRunId' = ${runId} and item ->> 'resolvedForUserId' = ${forUserId})
          then ${issueThreadInteractions.createdAt}
          else greatest(${issueThreadInteractions.createdAt}, ${issueThreadInteractions.updatedAt}) end
        from ${issueThreadInteractions}
        where ${issueThreadInteractions.companyId} = ${companyId} and ${issueThreadInteractions.id} = ${source.id})`;
  return sql`date_trunc('milliseconds', ${since}) < ${moment}
    ${removedAt === null ? sql`` : sql`and ${moment} > ${new Date(removedAt).toISOString()}::timestamptz`}`;
}

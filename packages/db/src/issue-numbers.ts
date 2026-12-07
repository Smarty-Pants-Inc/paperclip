import { sql } from "drizzle-orm";
import type { Db } from "./client.js";
import { companies } from "./schema/companies.js";
import { issues } from "./schema/issues.js";

type Statements = Pick<Db, "execute">;

/** The last task number a company has given out: the highest one in use, or the
 * floor in companies.issue_counter when that is higher. Creating a task does not
 * write that column any more, because run admission locks and reads the company
 * row; it only rises when a task is deleted (see keepIssueNumberOf). */
export const currentIssueCounter = sql<number>`greatest(${companies.issueCounter},
  (select coalesce(max(${issues.issueNumber}), 0) from ${issues} where ${issues.companyId} = ${companies.id}))`;

/** Every writer of task numbers holds this lock from before it reserves until it
 * commits. It is the company's privacy-tree lock, which a create takes anyway. */
export async function lockIssueNumbers(tx: Statements, companyId: string): Promise<void> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${companyId}`}, 0))`);
}

/** Reserve `count` consecutive task numbers and return the last one, or null when
 * the company does not exist. Nothing is written: the rows the caller inserts
 * before it commits take the numbers, so a rollback returns them. The caller must
 * hold lockIssueNumbers and read at READ COMMITTED; the unique identifier index
 * refuses a duplicate from a writer that does not. */
export async function reserveIssueNumbers(tx: Statements, companyId: string, count = 1): Promise<number | null> {
  const rows = await tx.execute<{ last: number }>(
    sql`select ${currentIssueCounter} as last from ${companies} where ${companies.id} = ${companyId}`);
  return rows[0] ? rows[0].last + count : null;
}

/** Call before a task is deleted, so its number is not given out again: raises the
 * company's floor to that number when it is higher. */
export async function keepIssueNumberOf(db: Statements, issueId: string): Promise<void> {
  await db.execute(sql`update ${companies} set issue_counter = ${issues.issueNumber} from ${issues}
    where ${issues.id} = ${issueId} and ${companies.id} = ${issues.companyId} and ${companies.issueCounter} < ${issues.issueNumber}`);
}

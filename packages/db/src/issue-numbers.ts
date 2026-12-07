import { sql } from "drizzle-orm";
import type { Db } from "./client.js";
import { companies } from "./schema/companies.js";
import { companyIssueCounters } from "./schema/company_issue_counters.js";
import { issues } from "./schema/issues.js";

/** The last reserved task number: the counter row once it exists, else the
 * company's old counter. */
export const currentIssueCounter = sql<number>`coalesce((select ${companyIssueCounters.counter} from ${companyIssueCounters}
  where ${companyIssueCounters.companyId} = ${companies.id}), ${companies.issueCounter})`;

/** Reserve `count` consecutive task numbers in the caller's transaction and
 * return the last one, or null when the company does not exist. One statement:
 * the first use creates the row from the company's old counter, and the
 * counter never falls below the highest number already used. Its row lock
 * lasts until commit, so numbers stay consecutive and a rollback returns them. */
export async function reserveIssueNumbers(tx: Pick<Db, "execute">, companyId: string, count = 1): Promise<number | null> {
  const used = sql`(select coalesce(max(${issues.issueNumber}), 0) from ${issues} where ${issues.companyId} = ${companyId})`;
  const rows = await tx.execute<{ counter: number }>(sql`
    insert into ${companyIssueCounters} as reserved (company_id, counter)
    select ${companies.id}, greatest(${companies.issueCounter}, ${used}) + ${count}::integer
      from ${companies} where ${companies.id} = ${companyId}
    on conflict (company_id) do update set counter = greatest(reserved.counter, ${used}) + ${count}::integer
    returning counter`);
  return rows[0]?.counter ?? null;
}

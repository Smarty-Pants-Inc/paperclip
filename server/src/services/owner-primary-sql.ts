import { agents, companyMemberships, instanceUserRoles, userCompanyPreferences } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";

// Correlate to the agent being authorized, never to the person running it.
export function ownerPrimaryRows(companyId: SQL | string, agentId: SQL | string) {
  return sql`
    from ${companyMemberships} m
    join ${userCompanyPreferences} p on p.company_id = m.company_id and p.user_id = m.principal_id
    where m.principal_type = 'user' and m.status = 'active'
      and p.company_id = ${companyId} and p.primary_agent_id = ${agentId}
      and (m.membership_role = 'owner' or exists (
        select 1 from ${instanceUserRoles} r where r.user_id = p.user_id and r.role = 'instance_admin'
      ))`;
}

const binding = ownerPrimaryRows(sql`${agents}.company_id`, sql`${agents}.id`);
export const ownerPrimary = sql<boolean>`exists (select 1 ${binding})`;

// A short-lived cache discriminator, not a durable version. Reassigning the same
// agent changes the preference row version even if both edits share a timestamp.
export const ownerPrimaryGeneration = sql<string | null>`(
  select string_agg(p.id::text || ':' || p.xmin::text || ':' || m.xmin::text, ',' order by p.id)
  ${binding}
)`;

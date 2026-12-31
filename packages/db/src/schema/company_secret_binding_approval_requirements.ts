import { index, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { companySecrets } from "./company_secrets.js";

/**
 * Company secrets that a company admin marked as holding a client's or another
 * party's data. An agent's binding proposal for a marked secret always waits for
 * a person, whatever the company's agent secret binding policy says. The mark
 * follows the secret record: it goes with a deleted secret and a recreated secret
 * is a new, unmarked record. It lives apart from `company_secrets` so the secret
 * list every board member reads does not show it; only company admins read it.
 */
export const companySecretBindingApprovalRequirements = pgTable(
  "company_secret_binding_approval_requirements",
  {
    secretId: uuid("secret_id").primaryKey().references(() => companySecrets.id, { onDelete: "cascade" }),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    createdByUserId: text("created_by_user_id"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    companyIdx: index("company_secret_binding_approval_requirements_company_idx").on(table.companyId),
  }),
);

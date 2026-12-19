import { index, pgTable, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { companySecrets } from "./company_secrets.js";

/**
 * Company secrets that already existed when the agent secret binding policy
 * was installed (migration 0567 fills it once) and that no company admin has
 * sorted yet. An agent's binding proposal for one of them waits for a person,
 * whatever the company's policy says, until a company admin sorts it once: as
 * fine for agents (the row goes) or as holding a client's or another party's
 * data (the row goes and the secret is marked in
 * `company_secret_binding_approval_requirements`, in the same transaction).
 * A secret made after the install, and every secret of a company made after
 * it, never has a row. Only company admins read it.
 */
export const companySecretBindingUnsortedSecrets = pgTable(
  "company_secret_binding_unsorted_secrets",
  {
    secretId: uuid("secret_id").primaryKey().references(() => companySecrets.id, { onDelete: "cascade" }),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    companyIdx: index("company_secret_binding_unsorted_secrets_company_idx").on(table.companyId),
  }),
);

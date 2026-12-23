import { index, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { agents } from "./agents.js";
import { companies } from "./companies.js";
import { companySecretProposals } from "./company_secret_proposals.js";
import { companySecrets } from "./company_secrets.js";

/**
 * Agent bindings that the company's agent secret binding policy applied with
 * no person: the receiving agent, the config path, the secret, and the request
 * the policy applied. A row is written in the transaction that applies the
 * binding, for a secret of any provider. It goes when a person approves a
 * binding for that agent and path, and when the binding at that path is
 * removed or pointed at another secret. A delivery through a binding that a
 * row matches (agent, path and secret) is a no-card route, so it is checked
 * again at each delivery.
 */
export const companySecretPolicyBindings = pgTable(
  "company_secret_policy_bindings",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    agentId: uuid("agent_id").notNull().references(() => agents.id, { onDelete: "cascade" }),
    configPath: text("config_path").notNull(),
    secretId: uuid("secret_id").notNull().references(() => companySecrets.id, { onDelete: "cascade" }),
    proposalId: uuid("proposal_id").references(() => companySecretProposals.id, { onDelete: "set null" }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    agentPathUq: uniqueIndex("company_secret_policy_bindings_agent_path_uq").on(table.companyId, table.agentId, table.configPath),
    secretIdx: index("company_secret_policy_bindings_secret_idx").on(table.companyId, table.secretId),
  }),
);

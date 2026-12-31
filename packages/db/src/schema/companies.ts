import type { AgentIdentityPolicy, AiBillingPolicy, InteractionResolverGovernance } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { check, numeric, pgTable, uuid, text, integer, timestamp, boolean, jsonb, uniqueIndex } from "drizzle-orm/pg-core";

export const companies = pgTable(
  "companies",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    name: text("name").notNull(),
    description: text("description"),
    status: text("status").notNull().default("active"),
    // While connection content deletion is off: the bytes of saved responses a claimed company deletion's teardown will
    // queue and keep, one entry per claim whose teardown has not finished ({ claimId: bytes }); an entry outlives its
    // teardown if the server stops during it, its release fails, or a restore copies it. Each claim's teardown removes
    // its own entry when it stops, and the teardown that finishes deletes the company row with them all; nothing else
    // changes them.
    // Counted against the kept-storage limit, whatever the company's status, at the largest entry (kept-storage.ts).
    deletionReservations: jsonb("deletion_reservations").$type<Record<string, number>>(),
    pauseReason: text("pause_reason"),
    pausedAt: timestamp("paused_at", { withTimezone: true }),
    lastResumedAt: timestamp("last_resumed_at", { withTimezone: true }),
    stopReason: text("stop_reason"),
    stoppedAt: timestamp("stopped_at", { withTimezone: true }),
    aiBillingPolicy: text("ai_billing_policy").$type<AiBillingPolicy>().notNull().default("allow_paid"),
    issuePrefix: text("issue_prefix").notNull().default("PAP"),
    issueCounter: integer("issue_counter").notNull().default(0),
    budgetMonthlyCents: integer("budget_monthly_cents").notNull().default(0),
    spendMonthUtc: text("spend_month_utc"),
    spentMonthlyCents: numeric("spent_monthly_cents", { precision: 24, scale: 7, mode: "number" }).notNull().default(0),
    defaultResponsibleUserId: text("default_responsible_user_id"),
    // PAP-749 task 1d-lite: the company's default decision owner. When set,
    // ownerless "Needs You" cards route to this user's "For you" list instead of
    // the claimable Unassigned pool. Attribution (`defaultResponsibleUserId`) is
    // deliberately NOT reused for this — the plan forbids routing by
    // responsibility, so decision ownership is its own setting.
    defaultDecisionOwnerUserId: text("default_decision_owner_user_id"),
    // PAP-749 task 1d: the budget owner. A budget hard stop also goes to this
    // user's "For you" list (Raise limit / Keep paused) while the Company view
    // keeps showing it. Placement only; it grants no authority.
    budgetOwnerUserId: text("budget_owner_user_id"),
    serviceAccountUserIds: text("service_account_user_ids").array().notNull().default(sql`'{}'::text[]`),
    requireBoardApprovalForNewAgents: boolean("require_board_approval_for_new_agents")
      .notNull()
      .default(false),
    // Board-owned text put first in every new agent's entry instructions file (null or empty = off).
    instructionsPrefix: text("instructions_prefix"),
    interactionResolverGovernance: jsonb("interaction_resolver_governance")
      .$type<InteractionResolverGovernance>()
      .notNull()
      .default({}),
    feedbackDataSharingEnabled: boolean("feedback_data_sharing_enabled")
      .notNull()
      .default(false),
    feedbackDataSharingConsentAt: timestamp("feedback_data_sharing_consent_at", { withTimezone: true }),
    feedbackDataSharingConsentByUserId: text("feedback_data_sharing_consent_by_user_id"),
    feedbackDataSharingTermsVersion: text("feedback_data_sharing_terms_version"),
    agentIdentityPolicy: text("agent_identity_policy").$type<AgentIdentityPolicy>(),
    // Whether each person's primary agent here may message that person's primary agents in their other
    // companies. On by default, for every company. Only a signed-in owner or instance admin changes it,
    // through its own route; the general settings update never does.
    primaryAgentsCrossCompanyEnabled: boolean("primary_agents_cross_company_enabled").notNull().default(true),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    issuePrefixUniqueIdx: uniqueIndex("companies_issue_prefix_idx").on(table.issuePrefix),
    agentIdentityPolicyCheck: check(
      "companies_agent_identity_policy_check",
      sql`${table.agentIdentityPolicy} is null or ${table.agentIdentityPolicy} in ('open_local_profiles', 'delegated_profiles', 'strict_agent_keys')`,
    ),
    aiBillingPolicyCheck: check(
      "companies_ai_billing_policy_check",
      sql`${table.aiBillingPolicy} in ('allow_paid', 'subscription_only')`,
    ),
  }),
);

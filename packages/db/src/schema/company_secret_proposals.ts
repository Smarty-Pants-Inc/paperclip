import { sql } from "drizzle-orm";
import { type AnyPgColumn, check, index, integer, jsonb, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { agents } from "./agents.js";
import { companies } from "./companies.js";
import { companySecrets } from "./company_secrets.js";
import { heartbeatRuns } from "./heartbeat_runs.js";
import { issues } from "./issues.js";
import { issueThreadInteractions } from "./issue_thread_interactions.js";

export const companySecretProposals = pgTable(
  "company_secret_proposals",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id),
    kind: text("kind").notNull(),
    status: text("status").notNull().default("pending"),
    proposedName: text("proposed_name"),
    proposedKey: text("proposed_key"),
    proposedDescription: text("proposed_description"),
    justification: text("justification").notNull(),
    valueCiphertext: jsonb("value_ciphertext").$type<Record<string, unknown> | null>(),
    valueFingerprintSha256: text("value_fingerprint_sha256"),
    valueLength: integer("value_length"),
    // Binding proposals require exactly one source reference (shape check), so
    // they go with the secret they reference, like secretProposalId below.
    secretId: uuid("secret_id").references(() => companySecrets.id, { onDelete: "cascade" }),
    secretProposalId: uuid("secret_proposal_id").references((): AnyPgColumn => companySecretProposals.id, { onDelete: "cascade" }),
    targetType: text("target_type"),
    targetId: uuid("target_id").references(() => agents.id, { onDelete: "cascade" }),
    configPath: text("config_path"),
    projectionClass: text("projection_class").notNull().default("unclassified"),
    bindingTargetPolicySnapshot: text("binding_target_policy_snapshot"),
    proposerAncestorIdsSnapshot: jsonb("proposer_ancestor_ids_snapshot").$type<string[] | null>(),
    targetAncestorIdsSnapshot: jsonb("target_ancestor_ids_snapshot").$type<string[] | null>(),
    proposedByAgentId: uuid("proposed_by_agent_id").notNull().references(() => agents.id, { onDelete: "cascade" }),
    originIssueId: uuid("origin_issue_id").references(() => issues.id, { onDelete: "set null" }),
    originRunId: uuid("origin_run_id").notNull().references(() => heartbeatRuns.id, { onDelete: "cascade" }),
    // Whose authority a binding was requested under: the task its run held (or
    // else the run's own) and the person the run worked for, null for a run
    // without one. A waiting binding is checked against these, because its run
    // may have ended or work for somebody else by then. Kept when the task is
    // deleted, so the binding expires as on a closed task.
    requestedOnIssueId: uuid("requested_on_issue_id"),
    requestedForUserId: text("requested_for_user_id"),
    interactionId: uuid("interaction_id").references(() => issueThreadInteractions.id, { onDelete: "set null" }),
    resolvedByUserId: text("resolved_by_user_id"),
    // The company policy that approved the proposal; null when a person decided.
    resolvedByPolicy: text("resolved_by_policy"),
    // Set while the company policy will apply a pending binding by itself once
    // its target holds no kept conversation; null when a person decides.
    waitsFor: text("waits_for"),
    // Set when a binding that waited for its target turns into a person's card
    // (the policy no longer applies it): the card keeps the hold, so a person's
    // approval writes the binding only once the target holds no kept
    // conversation or unfinished run; null otherwise.
    approvalWaitsFor: text("approval_waits_for"),
    // The proposer's own binding a policy request named by sourceConfigPath:
    // its config path, and the version it selected when the policy decided.
    // A waiting binding applies at that version while the proposer's
    // configuration still binds the same secret at that path with that
    // version, however often it is saved meanwhile; once the path is gone or
    // names another secret or version, a person decides.
    sourceConfigPath: text("source_config_path"),
    sourceVersionSelector: text("source_version_selector"),
    resolvedAt: timestamp("resolved_at", { withTimezone: true }),
    resolutionReason: text("resolution_reason"),
    createdSecretId: uuid("created_secret_id").references(() => companySecrets.id, { onDelete: "set null" }),
    appliedBindingConfigPath: text("applied_binding_config_path"),
    ciphertextScrubbedAt: timestamp("ciphertext_scrubbed_at", { withTimezone: true }),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    companyStatusIdx: index("company_secret_proposals_company_status_idx").on(table.companyId, table.status),
    proposerStatusIdx: index("company_secret_proposals_proposer_status_idx").on(table.proposedByAgentId, table.status),
    expiryIdx: index("company_secret_proposals_expiry_idx").on(table.status, table.expiresAt),
    secretProposalIdx: index("company_secret_proposals_secret_proposal_idx").on(table.secretProposalId),
    interactionIdx: index("company_secret_proposals_interaction_idx").on(table.interactionId),
    kindCheck: check("company_secret_proposals_kind_check", sql`${table.kind} in ('secret', 'binding')`),
    statusCheck: check("company_secret_proposals_status_check", sql`${table.status} in ('pending', 'approved', 'rejected', 'withdrawn', 'expired')`),
    projectionCheck: check("company_secret_proposals_projection_check", sql`${table.projectionClass} = 'unclassified'`),
    resolvedByPolicyCheck: check(
      "company_secret_proposals_resolved_by_policy_check",
      sql`${table.resolvedByPolicy} is null or ${table.resolvedByPolicy} = 'automatic'`,
    ),
    waitsForCheck: check(
      "company_secret_proposals_waits_for_check",
      sql`${table.waitsFor} is null or ${table.waitsFor} = 'target_conversations'`,
    ),
    approvalWaitsForCheck: check(
      "company_secret_proposals_approval_waits_for_check",
      sql`${table.approvalWaitsFor} is null or ${table.approvalWaitsFor} = 'target_conversations'`,
    ),
    shapeCheck: check("company_secret_proposals_shape_check", sql`(
      ${table.kind} = 'secret'
      and ${table.proposedName} is not null
      and ${table.proposedKey} is not null
      and ${table.secretId} is null
      and ${table.secretProposalId} is null
      and ${table.targetType} is null
      and ${table.targetId} is null
      and ${table.configPath} is null
    ) or (
      ${table.kind} = 'binding'
      and ((${table.secretId} is not null)::int + (${table.secretProposalId} is not null)::int) = 1
      and ${table.targetType} = 'agent'
      and ${table.targetId} is not null
      and ${table.configPath} is not null
    )`),
  }),
);

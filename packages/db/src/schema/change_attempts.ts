import { sql } from "drizzle-orm";
import {
  check,
  foreignKey,
  index,
  integer,
  jsonb,
  pgTable,
  text,
  timestamp,
  unique,
  uniqueIndex,
  uuid,
} from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { issues } from "./issues.js";

/**
 * The retry rule's watch record (off|watch only). One epoch per company at a
 * time, opened and ended by the controller's reconcile. Every row carries its
 * epoch; a row of an ended epoch is never written again.
 *
 * No key to agents, runs, work products or the review tables: those ids are
 * historical references, so their retention or deletion never rewrites or
 * blocks this record. Task keys use SET NULL with an immutable `*_ref` copy, so
 * a deleted task never frees a bound head or a change for re-binding.
 */
export const changeWatchEpochs = pgTable(
  "change_watch_epochs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    mode: text("mode").notNull(),
    configDigest: text("config_digest").notNull(),
    /** The canonical configuration the digest was taken over, kept for read-back after rotation. */
    config: jsonb("config").$type<Record<string, unknown>>().notNull(),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull().defaultNow(),
    endedAt: timestamp("ended_at", { withTimezone: true }),
    endReason: text("end_reason"),
  },
  (t) => [
    uniqueIndex("change_watch_epochs_open_uq").on(t.companyId).where(sql`${t.endedAt} is null`),
    unique("change_watch_epochs_company_id_uq").on(t.companyId, t.id),
    check("change_watch_epochs_mode_check", sql`${t.mode} = 'watch'`),
  ],
);

/** One change: one pull request in one pinned repository during one epoch, bound to one owner task. */
export const changeRecords = pgTable(
  "change_records",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    epochId: uuid("epoch_id").notNull(),
    repository: text("repository").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number").notNull(),
    changeIssueId: uuid("change_issue_id").references(() => issues.id, { onDelete: "set null" }),
    /** Immutable: the owner task bound at the first hand-in. */
    changeIssueRef: uuid("change_issue_ref").notNull(),
    /** Immutable: the writer task bound at the first hand-in (the owner or its verified direct child). */
    writerIssueRef: uuid("writer_issue_ref").notNull(),
    branch: text("branch").notNull(),
    nextGeneration: integer("next_generation").notNull().default(1),
    appliedGeneration: integer("applied_generation").notNull().default(0),
    /** `contested`, `order_anomaly`: set once, never cleared; such a change is excluded from trusted figures. */
    flags: jsonb("flags").$type<Record<string, unknown>>().notNull().default({}),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.epochId], foreignColumns: [changeWatchEpochs.companyId, changeWatchEpochs.id],
      name: "change_records_epoch_fk" }).onDelete("cascade"),
    // Tenant key beside the SET NULL key; NO ACTION so deletion clears only change_issue_id.
    foreignKey({ columns: [t.companyId, t.changeIssueId], foreignColumns: [issues.companyId, issues.id],
      name: "change_records_company_issue_fk" }),
    uniqueIndex("change_records_pull_uq").on(t.epochId, t.repositoryId, t.pullNumber),
    uniqueIndex("change_records_task_repository_uq").on(t.epochId, t.changeIssueRef, t.repositoryId),
    unique("change_records_company_id_uq").on(t.companyId, t.id),
    check("change_records_pull_number_check", sql`${t.pullNumber} > 0`),
  ],
);

/** Immutable once inserted: a writer's explicit hand-in, captured in the work-product POST transaction. */
export const changeHandIns = pgTable(
  "change_hand_ins",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    epochId: uuid("epoch_id").notNull(),
    /** Null when quarantined before a change could be named. */
    changeId: uuid("change_id"),
    /** Set only on a bound hand-in. */
    generation: integer("generation"),
    disposition: text("disposition").notNull(),
    workProductId: uuid("work_product_id").notNull(),
    writerIssueId: uuid("writer_issue_id").references(() => issues.id, { onDelete: "set null" }),
    writerIssueRef: uuid("writer_issue_ref").notNull(),
    writerParentIssueId: uuid("writer_parent_issue_id"),
    changeIssueRef: uuid("change_issue_ref"),
    agentId: uuid("agent_id").notNull(),
    agentRole: text("agent_role"),
    runId: uuid("run_id").notNull(),
    requestedPair: jsonb("requested_pair").$type<Record<string, unknown> | null>(),
    policySha256: text("policy_sha256"),
    policyRow: text("policy_row"),
    issueStatusVersion: integer("issue_status_version"),
    issueStatus: text("issue_status"),
    repository: text("repository").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number").notNull(),
    branch: text("branch").notNull(),
    headSha: text("head_sha").notNull(),
    treeSha: text("tree_sha"),
    /** The writer's declared predecessor, and the bound hand-in and processed failure it was verified against. */
    repairsHeadSha: text("repairs_head_sha"),
    repairsHandInId: uuid("repairs_hand_in_id"),
    repairsActionId: uuid("repairs_action_id"),
    /** How the writer task relates to the owner: `owner`, or the delivered delegation effect it was verified by. */
    delegation: jsonb("delegation").$type<Record<string, unknown> | null>(),
    /** `registration_only` until a trusted authorship receipt exists. */
    authorship: text("authorship").notNull().default("registration_only"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.epochId], foreignColumns: [changeWatchEpochs.companyId, changeWatchEpochs.id],
      name: "change_hand_ins_epoch_fk" }).onDelete("cascade"),
    foreignKey({ columns: [t.companyId, t.changeId], foreignColumns: [changeRecords.companyId, changeRecords.id],
      name: "change_hand_ins_change_fk" }).onDelete("cascade"),
    foreignKey({ columns: [t.companyId, t.writerIssueId], foreignColumns: [issues.companyId, issues.id],
      name: "change_hand_ins_company_issue_fk" }),
    uniqueIndex("change_hand_ins_generation_uq").on(t.changeId, t.generation),
    uniqueIndex("change_hand_ins_bound_head_uq").on(t.epochId, t.repositoryId, t.headSha)
      .where(sql`${t.disposition} = 'bound'`),
    index("change_hand_ins_change_idx").on(t.changeId, t.generation),
    check("change_hand_ins_generation_check",
      sql`(${t.disposition} = 'bound') = (${t.generation} is not null and ${t.changeId} is not null)`),
  ],
);

/** An attempt: one writer's run of bound hand-ins in generation order. Closed once, by a guarded write. */
export const changeAttempts = pgTable(
  "change_attempts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    epochId: uuid("epoch_id").notNull(),
    changeId: uuid("change_id").notNull(),
    attemptNo: integer("attempt_no").notNull(),
    writerAgentId: uuid("writer_agent_id").notNull(),
    writerIssueRef: uuid("writer_issue_ref").notNull(),
    firstGeneration: integer("first_generation").notNull(),
    lastGeneration: integer("last_generation").notNull(),
    /** `open` takes new heads; `ending` (a later attempt exists) still closes `failed` on its own heads' failure. */
    state: text("state").notNull().default("open"),
    outcome: text("outcome"),
    failedHandInId: uuid("failed_hand_in_id"),
    failedActionId: uuid("failed_action_id"),
    failedReviewId: uuid("failed_review_id"),
    failedHead: text("failed_head"),
    failedPair: jsonb("failed_pair").$type<Record<string, unknown> | null>(),
    rungAtClose: integer("rung_at_close"),
    choice: jsonb("choice").$type<Record<string, unknown> | null>(),
    choiceInputs: jsonb("choice_inputs").$type<Record<string, unknown> | null>(),
    version: integer("version").notNull().default(0),
    openedAt: timestamp("opened_at", { withTimezone: true }).notNull().defaultNow(),
    closedAt: timestamp("closed_at", { withTimezone: true }),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.epochId], foreignColumns: [changeWatchEpochs.companyId, changeWatchEpochs.id],
      name: "change_attempts_epoch_fk" }).onDelete("cascade"),
    foreignKey({ columns: [t.companyId, t.changeId], foreignColumns: [changeRecords.companyId, changeRecords.id],
      name: "change_attempts_change_fk" }).onDelete("cascade"),
    uniqueIndex("change_attempts_number_uq").on(t.changeId, t.attemptNo),
    uniqueIndex("change_attempts_open_uq").on(t.changeId).where(sql`${t.state} = 'open'`),
    // A candidate failure closes at most one attempt, in any epoch or change.
    uniqueIndex("change_attempts_failed_action_uq").on(t.companyId, t.failedActionId)
      .where(sql`${t.failedActionId} is not null`),
    check("change_attempts_state_check", sql`${t.state} in ('open', 'ending', 'closed')`),
    check("change_attempts_outcome_check",
      sql`(${t.state} = 'closed') = (${t.outcome} is not null) and (${t.outcome} is null or ${t.outcome} = 'failed')`),
  ],
);

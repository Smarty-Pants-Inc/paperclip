import { sql } from "drizzle-orm";
import {
  bigint,
  bigserial,
  check,
  foreignKey,
  index,
  integer,
  jsonb,
  pgTable,
  text,
  timestamp,
  uniqueIndex,
  uuid,
} from "drizzle-orm/pg-core";
import { chatEndpoints } from "./chat_channels.js";

/**
 * Paperclip Review's native release step. Every table is written only for a
 * repository whose release mode is not `off`, so an endpoint that never opts
 * in has no rows here.
 */

const LIVE = sql.raw(`('issuing', 'announced', 'standing', 'suspended', 'withdrawing')`);

/** One row per release generation. The id in GitHub is `release_key`. */
export const chatGitHubReleases = pgTable(
  "chat_github_releases",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    repository: text("repository").notNull(),
    pullNumber: integer("pull_number").notNull(),
    headSha: text("head_sha").notNull(),
    baseRef: text("base_ref").notNull(),
    path: text("path").notNull(),
    /** `<PR>-<head 12 hex>-<n>`, n from 50000001 up. */
    releaseKey: text("release_key").notNull(),
    sequence: integer("sequence").notNull(),
    policyRevision: text("policy_revision").notNull(),
    policyEpoch: integer("policy_epoch").notNull(),
    transferEpoch: integer("transfer_epoch").notNull(),
    required: jsonb("required").$type<string[]>().notNull(),
    appId: text("app_id").notNull(),
    releaserUserId: text("releaser_user_id").notNull(),
    /** The edge position this generation rests on. */
    edgePosition: bigint("edge_position", { mode: "number" }).notNull(),
    state: text("state").notNull().default("issuing"),
    /** The next step of an issuing or withdrawing generation. */
    step: text("step").notNull().default("release_run"),
    reason: text("reason"),
    blocking: integer("blocking").notNull().default(0),
    version: integer("version").notNull().default(0),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_releases_key_uq").on(t.endpointId, t.repositoryId, t.releaseKey),
    uniqueIndex("chat_github_releases_live_pull_uq").on(t.endpointId, t.repositoryId, t.pullNumber)
      .where(sql`${t.state} in ${LIVE}`),
    uniqueIndex("chat_github_releases_live_head_uq").on(t.endpointId, t.repositoryId, t.headSha)
      .where(sql`${t.state} in ${LIVE}`),
    index("chat_github_releases_pull_idx").on(t.endpointId, t.repositoryId, t.pullNumber, t.createdAt),
    check("chat_github_releases_state_check",
      sql`${t.state} in ('issuing', 'announced', 'standing', 'suspended', 'withdrawing', 'withdrawn')`),
  ],
);

/**
 * A durable intent for every release-side mutation. It is committed before
 * the one provider call, and only the outcome moves it on.
 */
export const chatGitHubReleaseIntents = pgTable(
  "chat_github_release_intents",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number").notNull(),
    headSha: text("head_sha").notNull(),
    releaseId: uuid("release_id"),
    /** release_run, label_remove, labels_add, ready, failure_run, draft, suspend_run, resume_run, handoff_run, policy_ack. */
    kind: text("kind").notNull(),
    /** Stable per intent: the provider marker for a run, the label for a label write. */
    target: text("target").notNull(),
    authorityRevision: text("authority_revision").notNull(),
    /** What was read before the send. */
    readBefore: jsonb("read_before").$type<Record<string, unknown>>().notNull().default({}),
    /** sending, landed, rejected, not_sent, unknown, resolved. */
    state: text("state").notNull().default("sending"),
    outcome: jsonb("outcome").$type<Record<string, unknown>>(),
    investigations: integer("investigations").notNull().default(0),
    nextReadAt: timestamp("next_read_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    index("chat_github_release_intents_pull_idx").on(t.endpointId, t.repositoryId, t.pullNumber, t.state),
    index("chat_github_release_intents_release_idx").on(t.releaseId, t.kind),
    check("chat_github_release_intents_state_check",
      sql`${t.state} in ('sending', 'landed', 'rejected', 'not_sent', 'unknown', 'resolved')`),
  ],
);

/** One ordered log per repository and PR. The position orders it. */
export const chatGitHubReleaseEdges = pgTable(
  "chat_github_release_edges",
  {
    position: bigserial("position", { mode: "number" }).primaryKey(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number").notNull(),
    headSha: text("head_sha"),
    /** issue_event or pcr. */
    source: text("source").notNull(),
    /** Issue event name, or pcr_intent, pcr_pass, pcr_non_pass, pcr_not_landed, pcr_unknown, pcr_resolved. */
    kind: text("kind").notNull(),
    /** GitHub's event id, or the PCR attempt key with its phase. */
    sourceKey: text("source_key").notNull(),
    actorId: text("actor_id"),
    detail: jsonb("detail").$type<Record<string, unknown>>().notNull().default({}),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_release_edges_source_uq").on(t.endpointId, t.repositoryId, t.pullNumber, t.source, t.sourceKey),
    index("chat_github_release_edges_pull_idx").on(t.endpointId, t.repositoryId, t.pullNumber, t.position),
    index("chat_github_release_edges_head_idx").on(t.endpointId, t.repositoryId, t.headSha, t.position),
  ],
);

/**
 * The database's write token for a head. In `release` mode a PR takes it
 * before its first Paperclip Review write on the head, and only that PR's
 * own reconcile gives it up, once nothing of the PR's is in flight there.
 */
export const chatGitHubReleaseHeadClaims = pgTable(
  "chat_github_release_head_claims",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    headSha: text("head_sha").notNull(),
    pullNumber: integer("pull_number").notNull(),
    endedAt: timestamp("ended_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_release_head_claims_live_uq").on(t.endpointId, t.repositoryId, t.headSha)
      .where(sql`${t.endedAt} is null`),
  ],
);

/**
 * One application per policy-changing commit on the default branch. Its
 * epoch orders it; a repository's epoch is its greatest. An application is
 * acknowledged only after every PR the database holds was queued again.
 */
export const chatGitHubReleasePolicyApplications = pgTable(
  "chat_github_release_policy_applications",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    commitSha: text("commit_sha").notNull(),
    epoch: integer("epoch").notNull(),
    /** baseline, pending, applied, acknowledged. */
    state: text("state").notNull().default("pending"),
    /** The revision of the tip the application was applied against. */
    appliedRevision: text("applied_revision"),
    appliedTipSha: text("applied_tip_sha"),
    acknowledgedAt: timestamp("acknowledged_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_release_policy_epoch_uq").on(t.endpointId, t.repositoryId, t.epoch),
    uniqueIndex("chat_github_release_policy_commit_uq").on(t.endpointId, t.repositoryId, t.commitSha),
    check("chat_github_release_policy_state_check",
      sql`${t.state} in ('baseline', 'pending', 'applied', 'acknowledged')`),
  ],
);

/**
 * Ownership of a PR between releasers. Each change of owner opens a new
 * epoch; the departing owner closes it only after draining every write it
 * made on the PR, across heads.
 */
export const chatGitHubReleaseTransfers = pgTable(
  "chat_github_release_transfers",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number").notNull(),
    epoch: integer("epoch").notNull(),
    fromReleaser: text("from_releaser").notNull(),
    toReleaser: text("to_releaser").notNull(),
    /** open or drained. */
    state: text("state").notNull().default("open"),
    drainedAt: timestamp("drained_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_release_transfers_epoch_uq").on(t.endpointId, t.repositoryId, t.pullNumber, t.epoch),
  ],
);

/** A stored alarm with its owner. Delivery belongs to the alarm channel. */
export const chatGitHubReleaseAlarms = pgTable(
  "chat_github_release_alarms",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull(),
    endpointId: uuid("endpoint_id").notNull(),
    repositoryId: text("repository_id").notNull(),
    pullNumber: integer("pull_number"),
    releaseId: uuid("release_id"),
    intentId: uuid("intent_id"),
    owner: text("owner").notNull(),
    code: text("code").notNull(),
    /** Deduplicates one alarm per obligation. */
    alarmKey: text("alarm_key").notNull(),
    detail: jsonb("detail").$type<Record<string, unknown>>().notNull().default({}),
    resolvedAt: timestamp("resolved_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({ columns: [t.companyId, t.endpointId], foreignColumns: [chatEndpoints.companyId, chatEndpoints.id] })
      .onDelete("cascade"),
    uniqueIndex("chat_github_release_alarms_key_uq").on(t.endpointId, t.alarmKey),
  ],
);

import { and, eq, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, heartbeatRuns, projects } from "@paperclipai/db";
import {
  LOW_TRUST_REVIEW_PRESET,
  type SourceTrustMetadata,
} from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { readObject } from "../lib/objects.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

export const LOW_TRUST_QUARANTINED_BODY =
  "[Quarantined low-trust output omitted from higher-trust agent context. A trusted reviewer can inspect and promote a sanitized artifact.]";

export type SourceTrustActor = {
  actorType: "agent" | "user";
  actorId: string;
  agentId: string | null;
  runId: string | null;
};

export type SourceTrustIssueContext = {
  id: string;
  companyId: string;
  projectId?: string | null;
  executionPolicy?: unknown;
};

export function isLowTrustQuarantined(sourceTrust: SourceTrustMetadata | null | undefined): boolean {
  return sourceTrust?.preset === LOW_TRUST_REVIEW_PRESET && sourceTrust.disposition === "quarantined";
}

export type SourceTrustCommentShape = {
  body: string;
  presentation?: unknown;
  metadata?: unknown;
  actorProfile?: unknown;
  kvLabels?: unknown;
  schemaBlocks?: unknown;
  sourceTrust?: SourceTrustMetadata | null;
};

export type SourceTrustDocumentShape = {
  body?: string | null;
  title?: string | null;
  changeSummary?: string | null;
  sourceTrust?: SourceTrustMetadata | null;
};

export function redactQuarantinedBodyForHigherTrust<T extends { body?: string | null; sourceTrust?: SourceTrustMetadata | null }>(
  value: T,
): T {
  if (!isLowTrustQuarantined(value.sourceTrust)) return value;
  return {
    ...value,
    body: LOW_TRUST_QUARANTINED_BODY,
  } as T;
}

/** Shape projection for a comment returned to a reader that may not see quarantined low-trust output raw. */
export function redactComment<T extends SourceTrustCommentShape>(comment: T): T {
  if (!isLowTrustQuarantined(comment.sourceTrust)) return comment;
  return {
    ...comment,
    body: LOW_TRUST_QUARANTINED_BODY,
    presentation: null,
    metadata: null,
    actorProfile: null,
    kvLabels: {},
    schemaBlocks: [],
  } as T;
}

/** Shape projection for a document returned to a reader that may not see quarantined low-trust output raw. */
export function redactDocument<T extends SourceTrustDocumentShape>(document: T): T {
  if (!isLowTrustQuarantined(document.sourceTrust)) return document;
  return {
    ...document,
    body: LOW_TRUST_QUARANTINED_BODY,
    title: null,
    changeSummary: null,
  } as T;
}

export type SourceTrustWorkProductShape = {
  title?: string | null;
  summary?: string | null;
  url?: string | null;
  externalId?: string | null;
  metadata?: unknown;
  sourceTrust?: SourceTrustMetadata | null;
};

/** Shape projection for a work product returned to a reader that may not see quarantined low-trust output raw. */
export function redactWorkProduct<T extends SourceTrustWorkProductShape>(workProduct: T): T {
  if (!isLowTrustQuarantined(workProduct.sourceTrust)) return workProduct;
  return {
    ...workProduct,
    title: LOW_TRUST_QUARANTINED_BODY,
    summary: LOW_TRUST_QUARANTINED_BODY,
    url: null,
    externalId: null,
    metadata: null,
  } as T;
}

export function sanitizeQuarantinedCommentForHigherTrust<
  T extends SourceTrustCommentShape,
>(comment: T): T {
  return redactComment(comment);
}

export const LOW_TRUST_ATTACHMENT_QUARANTINED_CODE = "low_trust_attachment_quarantined";

export type SourceTrustAttachmentShape = {
  sourceTrust?: SourceTrustMetadata | null;
};

/** Whether an attachment's bytes must be withheld from this reader. */
export function attachmentContentWithheldFromReader(
  sourceTrust: SourceTrustMetadata | null | undefined,
  reader: SourceTrustReader,
): boolean {
  return !reader.allowsRaw && isLowTrustQuarantined(sourceTrust);
}

/**
 * Adds the quarantine marker to attachment metadata. A reader that may not see
 * quarantined low-trust output still sees the metadata row and marker, but
 * never the attachment content.
 */
export function attachmentTrustView<T extends SourceTrustAttachmentShape>(
  attachment: T,
  reader: SourceTrustReader,
): T & { quarantined: boolean; contentTrust?: "quarantined" } {
  const quarantined = isLowTrustQuarantined(attachment.sourceTrust);
  if (!quarantined) return { ...attachment, quarantined: false };
  return reader.allowsRaw
    ? { ...attachment, quarantined: true }
    : { ...attachment, quarantined: true, contentTrust: "quarantined" };
}

export type SourceTrustReaderMode = "raw" | "redact";

export interface SourceTrustReader {
  readonly mode: SourceTrustReaderMode;
  readonly allowsRaw: boolean;
}

export const RAW_READER: SourceTrustReader = Object.freeze({
  mode: "raw",
  allowsRaw: true,
});

export const REDACT_READER: SourceTrustReader = Object.freeze({
  mode: "redact",
  allowsRaw: false,
});

/** Internal system reads that legitimately need raw comment/document shapes. */
export const SYSTEM_READER: SourceTrustReader = RAW_READER;

/**
 * SQL predicate for a `source_trust` jsonb column. It is true when the row may
 * be matched/returned to the reader. Readers that may see raw output skip the
 * predicate; all other readers exclude quarantined low-trust rows before any
 * text matching so the query cannot probe quarantined text.
 */
export function sourceTrustVisibleToReaderSql(
  column: SQL,
  reader: SourceTrustReader,
): SQL<boolean> {
  if (reader.allowsRaw) return sql<boolean>`true`;
  return sql<boolean>`(
    coalesce(${column}->>'preset', '') <> ${LOW_TRUST_REVIEW_PRESET}
    OR coalesce(${column}->>'disposition', '') <> 'quarantined'
  )`;
}

/**
 * Builds the single actor-aware read policy for quarantined low-trust output.
 * Board/user actors and a positively established low-trust reader of its own
 * boundary see raw output; every other agent reader -- including an
 * unverifiable or mismatched run -- fails closed to redaction.
 */
export async function buildSourceTrustReader(input: {
  db: Db;
  issue: SourceTrustIssueContext;
  actor: SourceTrustActor;
}): Promise<SourceTrustReader> {
  if (input.actor.actorType !== "agent") return RAW_READER;
  if (!input.actor.agentId) return REDACT_READER;
  const resolved = await resolveActorSourceTrustStateForIssue(input);
  if (resolved.kind !== "low_trust_review") return REDACT_READER;
  // A task's low-trust execution policy does not make every reader of that task
  // low trust. Raw stays only for a reader positively established low-trust by
  // its own agent or run policy; every other agent reader fails closed.
  const own = await resolveActorSourceTrustState(input, { ignoreIssueExecutionPolicy: true });
  return own.kind === "low_trust_review" ? RAW_READER : REDACT_READER;
}

export const sourceTrustReaderForIssue = buildSourceTrustReader;

export function buildLowTrustSourceTrust(input: {
  issueId: string;
  runId?: string | null;
  agentId?: string | null;
}): SourceTrustMetadata {
  return {
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
    sourceIssueId: input.issueId,
    sourceRunId: input.runId ?? null,
    sourceAgentId: input.agentId ?? null,
  };
}

export function buildPromotedSourceTrust(input: {
  sourceIssueId: string;
  sourceArtifactKind: "comment" | "document" | "work_product" | "issue";
  sourceArtifactId: string;
  promotedByActorType: "agent" | "user" | "system";
  promotedByActorId: string;
  promotedAt?: Date;
}): SourceTrustMetadata {
  return {
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "promoted",
    sourceIssueId: input.sourceIssueId,
    promotedFrom: {
      artifactKind: input.sourceArtifactKind,
      artifactId: input.sourceArtifactId,
      issueId: input.sourceIssueId,
    },
    promotedByActorType: input.promotedByActorType,
    promotedByActorId: input.promotedByActorId,
    promotedAt: (input.promotedAt ?? new Date()).toISOString(),
  };
}

export type ActorSourceTrustResolution =
  | { kind: "standard"; sourceTrust: null }
  | {
      kind: "low_trust_review";
      sourceTrust: SourceTrustMetadata;
      /** True when the actor's own agent or run policy establishes low trust, not only the issue or project. */
      actorPositiveLowTrust: boolean;
    }
  | { kind: "unverified_run"; sourceTrust: SourceTrustMetadata };

export async function resolveActorSourceTrustStateForIssue(input: {
  db: Db;
  issue: SourceTrustIssueContext;
  actor: SourceTrustActor;
}): Promise<ActorSourceTrustResolution> {
  return resolveActorSourceTrustState(input);
}

async function resolveActorSourceTrustState(
  input: {
    db: Db;
    issue: SourceTrustIssueContext;
    actor: SourceTrustActor;
  },
  options: { ignoreIssueExecutionPolicy?: boolean } = {},
): Promise<ActorSourceTrustResolution> {
  if (input.actor.actorType !== "agent" || !input.actor.agentId) {
    return { kind: "standard", sourceTrust: null };
  }

  const [agent, project, run] = await Promise.all([
    input.db
      .select({
        companyId: agents.companyId,
        permissions: agents.permissions,
      })
      .from(agents)
      .where(and(eq(agents.id, input.actor.agentId), eq(agents.companyId, input.issue.companyId)))
      .then((rows) => rows[0] ?? null),
    input.issue.projectId
      ? input.db
          .select({
            companyId: projects.companyId,
            executionWorkspacePolicy: projects.executionWorkspacePolicy,
          })
          .from(projects)
          .where(and(eq(projects.id, input.issue.projectId), eq(projects.companyId, input.issue.companyId)))
          .then((rows) => rows[0] ?? null)
      : Promise.resolve(null),
    input.actor.runId
      ? input.db
          .select({
            companyId: heartbeatRuns.companyId,
            agentId: heartbeatRuns.agentId,
            contextSnapshot: heartbeatRuns.contextSnapshot,
          })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, input.actor.runId), eq(heartbeatRuns.companyId, input.issue.companyId)))
          .then((rows) => rows[0] ?? null)
      : Promise.resolve(null),
  ]);

  if (input.actor.runId && (!run || run.agentId !== input.actor.agentId)) {
    // Fail closed on writes: an unknown or mismatched run cannot prove higher trust, so tag the write as quarantined.
    // Callers on read paths use `kind` via `isPositivelyLowTrustReaderForIssue` so unverifiable runs also fail closed.
    return {
      kind: "unverified_run",
      sourceTrust: buildLowTrustSourceTrust({
        issueId: input.issue.id,
        runId: input.actor.runId,
        agentId: input.actor.agentId,
      }),
    };
  }

  const runContext = readObject(run?.contextSnapshot);
  const runExecutionPolicy = readObject(runContext?.executionPolicy);

  const resolution = resolveCoreTrustPreset({
    companyId: input.issue.companyId,
    agent,
    project,
    issue: {
      companyId: input.issue.companyId,
      executionPolicy: options.ignoreIssueExecutionPolicy ? null : input.issue.executionPolicy,
    },
    run: run
      ? {
          companyId: run.companyId,
          executionPolicy: runExecutionPolicy,
        }
      : null,
  });

  if (resolution.kind === "denied") {
    throw forbidden(resolution.detail);
  }
  if (resolution.kind !== "low_trust_review") {
    return { kind: "standard", sourceTrust: null };
  }
  const actorOnlyResolution = resolveCoreTrustPreset({
    companyId: input.issue.companyId,
    agent,
    run: run
      ? {
          companyId: run.companyId,
          executionPolicy: runExecutionPolicy,
        }
      : null,
  });
  return {
    kind: "low_trust_review",
    sourceTrust: buildLowTrustSourceTrust({
      issueId: input.issue.id,
      runId: input.actor.runId,
      agentId: input.actor.agentId,
    }),
    actorPositiveLowTrust: actorOnlyResolution.kind === "low_trust_review",
  };
}

export async function resolveActorSourceTrustForIssue(input: {
  db: Db;
  issue: SourceTrustIssueContext;
  actor: SourceTrustActor;
}): Promise<SourceTrustMetadata | null> {
  const resolved = await resolveActorSourceTrustStateForIssue(input);
  return resolved.sourceTrust;
}

export async function isPositivelyLowTrustReaderForIssue(input: {
  db: Db;
  issue: SourceTrustIssueContext;
  actor: SourceTrustActor;
}): Promise<boolean> {
  const resolved = await resolveActorSourceTrustStateForIssue(input);
  return resolved.kind === "low_trust_review" && resolved.actorPositiveLowTrust;
}

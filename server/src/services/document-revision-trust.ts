import { and, eq, inArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, authUsers, documentRevisions, heartbeatRuns, issues, projects } from "@paperclipai/db";
import type { SourceTrustMetadata } from "@paperclipai/shared";
import { isLowTrustQuarantined, LOW_TRUST_QUARANTINED_BODY } from "./source-trust.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

export const UNKNOWN_DOCUMENT_REVISION_BODY =
  "[Document revision content omitted: historical source trust could not be established.]";

export type DocumentRevisionTrustDocument = {
  id: string;
  companyId: string;
  issueId?: string | null;
  latestRevisionId: string | null;
  sourceTrust?: SourceTrustMetadata | null;
};

export type DocumentRevisionTrustRevision = {
  id: string | null;
  documentId: string;
};

export type DocumentRevisionTrustDisposition = "visible" | "quarantined" | "unknown";

export type DocumentRevisionTrustDecision = {
  revisionId: string | null;
  documentId: string;
  disposition: DocumentRevisionTrustDisposition;
  /** True when this revision must be withheld from the reader. */
  quarantined: boolean;
  /** Replacement body when withheld; null when the revision is visible. */
  withheldBody: string | null;
};

export type DocumentRevisionTrustSourceIssue = {
  companyId: string;
  projectId: string | null;
  executionPolicy?: unknown;
};

/**
 * Judges each document revision by its own provenance, not only by the
 * document's latest-revision `sourceTrust`. Shared by the runner tool and the
 * document service revision readers so both redact the same revisions.
 */
export async function resolveDocumentRevisionTrust(input: {
  db: Pick<Db, "select">;
  companyId: string;
  sourceIssueId: string;
  document: DocumentRevisionTrustDocument | null;
  revisions: DocumentRevisionTrustRevision[];
  museRuntime?: boolean;
  /** Optional already-loaded source issue row, used to keep a caller's read snapshot. */
  sourceIssue?: DocumentRevisionTrustSourceIssue | null;
}): Promise<DocumentRevisionTrustDecision[]> {
  const { db, companyId, sourceIssueId, document, revisions, museRuntime = false } = input;
  if (revisions.length === 0) return [];

  const ids = revisions.flatMap(revision => revision.id ? [revision.id] : []);
  const [provenance, sourceIssue] = await Promise.all([
    ids.length === 0
      ? Promise.resolve([])
      : db
          .select({
            id: documentRevisions.id,
            documentId: documentRevisions.documentId,
            createdByAgentId: documentRevisions.createdByAgentId,
            createdByUserId: documentRevisions.createdByUserId,
            createdByRunId: documentRevisions.createdByRunId,
            userId: authUsers.id,
            writerCompanyId: agents.companyId,
            writerPermissions: agents.permissions,
            runId: heartbeatRuns.id,
            runCompanyId: heartbeatRuns.companyId,
            runAgentId: heartbeatRuns.agentId,
            runIssueId: heartbeatRuns.nativeIssueId,
            runExecutionPolicy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`,
          })
          .from(documentRevisions)
          .leftJoin(authUsers, eq(authUsers.id, documentRevisions.createdByUserId))
          .leftJoin(agents, and(eq(agents.id, documentRevisions.createdByAgentId), eq(agents.companyId, companyId)))
          .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, documentRevisions.createdByRunId), eq(heartbeatRuns.companyId, companyId)))
          .where(and(eq(documentRevisions.companyId, companyId), inArray(documentRevisions.id, ids))),
    input.sourceIssue !== undefined
      ? Promise.resolve(input.sourceIssue)
      : db
          .select({
            companyId: issues.companyId,
            projectId: issues.projectId,
            executionPolicy: issues.executionPolicy,
          })
          .from(issues)
          .where(and(eq(issues.id, sourceIssueId), eq(issues.companyId, companyId)))
          .then(rows => rows[0] ?? null),
  ]);

  const sourceProject = sourceIssue?.projectId
    ? await db
        .select({
          companyId: projects.companyId,
          executionWorkspacePolicy: projects.executionWorkspacePolicy,
        })
        .from(projects)
        .where(and(eq(projects.id, sourceIssue.projectId), eq(projects.companyId, companyId)))
        .then(rows => rows[0] ?? null)
    : null;

  const byRevision = new Map(provenance.map(row => [row.id, row]));
  const matchingDocument = document
    && document.companyId === companyId
    && document.issueId === sourceIssueId
    ? document
    : null;

  const visible = (revision: DocumentRevisionTrustRevision): DocumentRevisionTrustDecision => ({
    revisionId: revision.id,
    documentId: revision.documentId,
    disposition: "visible",
    quarantined: false,
    withheldBody: null,
  });

  const withheld = (
    revision: DocumentRevisionTrustRevision,
    disposition: "quarantined" | "unknown",
  ): DocumentRevisionTrustDecision => ({
    revisionId: revision.id,
    documentId: revision.documentId,
    disposition,
    quarantined: true,
    withheldBody: disposition === "quarantined"
      ? LOW_TRUST_QUARANTINED_BODY
      : UNKNOWN_DOCUMENT_REVISION_BODY,
  });

  return revisions.map(revision => {
    const currentDocument = matchingDocument && matchingDocument.id === revision.documentId
      ? matchingDocument
      : null;
    const original = revision.id ? byRevision.get(revision.id) : undefined;
    const current = Boolean(currentDocument && currentDocument.latestRevisionId === revision.id);
    if (current && currentDocument && isLowTrustQuarantined(currentDocument.sourceTrust)) {
      return withheld(revision, "quarantined");
    }
    if (current && currentDocument && currentDocument.sourceTrust?.disposition === "promoted"
      && currentDocument.sourceTrust.promotedFrom?.artifactKind === "document"
      && currentDocument.sourceTrust.promotedFrom.artifactId === currentDocument.id) {
      return visible(revision);
    }
    if (museRuntime) {
      if (!currentDocument || !original || original.documentId !== currentDocument.id) {
        return withheld(revision, "unknown");
      }
      if (original.createdByUserId && original.userId === original.createdByUserId
        && !original.createdByAgentId && !original.createdByRunId) return visible(revision);
      if (!original.createdByAgentId || !original.createdByRunId || original.runId !== original.createdByRunId
        || original.writerCompanyId !== companyId || original.runCompanyId !== companyId
        || original.runAgentId !== original.createdByAgentId
        || original.runIssueId !== sourceIssueId) {
        return withheld(revision, "unknown");
      }
      const policy = original.runExecutionPolicy;
      if (policy !== null && policy !== undefined && (typeof policy !== "object" || Array.isArray(policy))) {
        return withheld(revision, "unknown");
      }
      const trust = resolveCoreTrustPreset({
        companyId,
        agent: original.writerCompanyId
          ? { companyId: original.writerCompanyId, permissions: original.writerPermissions }
          : null,
        project: sourceProject,
        issue: sourceIssue ? { companyId: sourceIssue.companyId, executionPolicy: sourceIssue.executionPolicy } : null,
        run: { companyId: original.runCompanyId, executionPolicy: policy },
      });
      if (trust.kind === "low_trust_review") return withheld(revision, "quarantined");
      if (trust.kind === "standard" && ((current && currentDocument.sourceTrust === null)
        || trust.sourcePresets.run === trust.preset)) return visible(revision);
      return withheld(revision, "unknown");
    }
    if (!original) {
      return currentDocument && isLowTrustQuarantined(currentDocument.sourceTrust)
        ? withheld(revision, "quarantined")
        : visible(revision);
    }
    if (original.createdByUserId && original.userId === original.createdByUserId
      && !original.createdByAgentId && !original.createdByRunId) return visible(revision);
    if (original.createdByRunId && (
      original.runId !== original.createdByRunId
      || original.runCompanyId !== companyId
      || (original.createdByAgentId && original.runAgentId !== original.createdByAgentId)
    )) {
      return withheld(revision, "quarantined");
    }
    if (original.createdByAgentId || original.createdByRunId) {
      const policy = original.runExecutionPolicy;
      if (policy !== null && policy !== undefined && (typeof policy !== "object" || Array.isArray(policy))) {
        return withheld(revision, "quarantined");
      }
      const trust = resolveCoreTrustPreset({
        companyId,
        agent: original.writerCompanyId
          ? { companyId: original.writerCompanyId, permissions: original.writerPermissions }
          : null,
        project: sourceProject,
        issue: sourceIssue ? { companyId: sourceIssue.companyId, executionPolicy: sourceIssue.executionPolicy } : null,
        run: original.runId && original.runCompanyId
          ? { companyId: original.runCompanyId, executionPolicy: policy }
          : null,
      });
      if (trust.kind === "low_trust_review" || trust.kind === "denied") {
        return withheld(revision, "quarantined");
      }
    }
    return visible(revision);
  });
}

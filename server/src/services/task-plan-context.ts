import { and, eq, isNull } from "drizzle-orm";
import {
  documentRevisions,
  documents,
  issueDocuments,
  issues,
  type Db,
} from "@paperclipai/db";
import { redactQuarantinedBodyForHigherTrust } from "./source-trust.js";
import { agentDocumentRevisionBody } from "./agent-comment-body.js";

/** Read the task's durable plan before constructing any provider's assignment. */
export async function getTaskPlanContext(input: {
  db: Db;
  companyId: string;
  issueId: string;
  approvedRevisionId?: string | null;
  exposeLowTrustRaw?: boolean;
}) {
  const { db, companyId, issueId } = input;
  const plan = await db
    .select({
      documentId: documents.id,
      revisionId: documentRevisions.id,
      revisionNumber: documentRevisions.revisionNumber,
      body: documentRevisions.body,
      bodyFormat: documentRevisions.bodyFormat,
      format: documentRevisions.format, createdByUserId: documentRevisions.createdByUserId,
      createdByAgentId: documentRevisions.createdByAgentId, createdByRunId: documentRevisions.createdByRunId,
      sourceTrust: documents.sourceTrust,
    })
    .from(issueDocuments)
    .innerJoin(issues, eq(issues.id, issueDocuments.issueId))
    .innerJoin(documents, eq(documents.id, issueDocuments.documentId))
    .innerJoin(
      documentRevisions,
      and(
        eq(documentRevisions.documentId, documents.id),
        input.approvedRevisionId
          ? eq(documentRevisions.id, input.approvedRevisionId)
          : eq(documentRevisions.id, documents.latestRevisionId),
      ),
    )
    .where(
      and(
        eq(issues.id, issueId),
        eq(issues.companyId, companyId),
        eq(issueDocuments.companyId, companyId),
        eq(documents.companyId, companyId),
        eq(documentRevisions.companyId, companyId),
        eq(issueDocuments.key, "plan"),
        isNull(issues.conversationAgentId),
      ),
    )
    .then((rows) => rows[0] ?? null);
  if (!plan) return null;
  const { format, createdByUserId, createdByAgentId, createdByRunId, ...context } = plan;
  const safe = !input.exposeLowTrustRaw ? redactQuarantinedBodyForHigherTrust(context) : context;
  return { ...safe, body: agentDocumentRevisionBody({ ...safe, format, createdByUserId, createdByAgentId, createdByRunId }) };
}

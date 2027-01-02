import { and, eq } from "drizzle-orm";
import { agents, type Db } from "@paperclipai/db";
import { agentInteractionPermissionsSchema, QUARANTINED_RESULT_DOCUMENT_KEY, type SourceTrustMetadata } from "@paperclipai/shared";

/**
 * Whether a person has named this agent as a reader of a low-trust agent's
 * quarantined `result`. It opens that one document, on a task its author
 * holds, to a direct read by key. Lists, revisions, wakes and comments stay
 * redacted, and the document stays quarantined for everybody else.
 */
export async function isNamedQuarantinedResultReader(
  db: Db,
  reader: Express.Request["actor"],
  issue: { companyId: string; assigneeAgentId: string | null },
  document: { key: string; sourceTrust?: SourceTrustMetadata | null },
): Promise<boolean> {
  if (reader.type !== "agent" || !reader.agentId || (reader.keyScope && reader.keyScope.kind !== "standard")) return false;
  const authorId = document.sourceTrust?.sourceAgentId;
  if (document.key !== QUARANTINED_RESULT_DOCUMENT_KEY || !authorId || issue.assigneeAgentId !== authorId) return false;
  const [author] = await db.select({ permissions: agents.permissions }).from(agents)
    .where(and(eq(agents.id, authorId), eq(agents.companyId, issue.companyId)));
  const saved = agentInteractionPermissionsSchema.safeParse(author?.permissions.interactions ?? {});
  return saved.success && Boolean(saved.data.quarantinedResultReaderAgentIds?.includes(reader.agentId));
}

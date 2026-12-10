import { createHash } from "node:crypto";
import { sql } from "drizzle-orm";
import { issueComments as c } from "@paperclipai/db";
import { continuationMessageRevisions, normalizePaperclipWakePayload } from "@paperclipai/adapter-utils/server-utils";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { piCommentRevisionSql, type PiCommentRevision as Revision } from "./pi-comment-revision.js";

export function ordinaryPiOpeningRevisionSql() {
  return sql<string | null>`case when ${c.origin} = 'comment' and ${c.authorType} = 'user' and ${c.authorUserId} is not null
    and ${c.authorAgentId} is null and ${c.derivedAuthorAgentId} is null and ${c.derivedCreatedByRunId} is null
    and ${c.createdByRunId} is null and ${c.onBehalfOfUserId} is null and ${c.deletedAt} is null and ${c.sourceTrust} is null
    and coalesce(${c.metadata}->>'sourceChannel', '') = '' and coalesce(${c.presentation}->>'kind', 'message') = 'message'
    and ${c.schemaBlocks} = '[]'::jsonb then ${piCommentRevisionSql()} end`;
}

export type PiOpeningWakeCommentRow = Pick<typeof c.$inferSelect,
  "id" | "companyId" | "issueId" | "body" | "origin" | "authorType" | "authorAgentId" | "authorUserId" |
  "presentation" | "metadata" | "deletedAt" | "deletedByType" | "deletedByAgentId" | "deletedByUserId" |
  "deletedByRunId" | "sourceTrust" | "createdAt"
> & { piOpeningRevision?: string | null };
type Binding = Pick<NativeExecutionInput["binding"], "companyId" | "issueId" | "agentId" | "runId">;
const sources = new WeakMap<object, { binding: Binding; comments: Map<string, Revision & { authorId: string }> }>();
const hash = (body: string) => createHash("sha256").update(body, "utf8").digest("hex");
const bindingKey = (b: Binding) => JSON.stringify([b.companyId, b.issueId, b.agentId, b.runId]);

export function rememberPiOpeningSources<T extends { comments: Array<Record<string, unknown>>; commentWindow: { cutAttachmentCount: number }; externalChatProvider: unknown }>(
  payload: T, rows: readonly PiOpeningWakeCommentRow[], scope: Pick<Binding, "companyId" | "issueId"> & { agentId?: string | null; runId?: string | null },
): T {
  if (!scope.agentId || !scope.runId || payload.externalChatProvider || payload.commentWindow.cutAttachmentCount !== 0) return payload;
  const comments = new Map<string, Revision & { authorId: string }>();
  for (const row of rows) {
    if (!row.piOpeningRevision || !row.authorUserId || row.companyId !== scope.companyId || row.issueId !== scope.issueId ||
        !row.body.trim() || row.body !== row.body.trimEnd() || row.body.trim() === "/new") continue;
    const safe = payload.comments.find(comment => comment.id === row.id);
    if (safe?.body !== row.body || safe.bodyTruncated !== false || safe.deletedAt !== null || safe.attachments !== undefined) continue;
    comments.set(row.id, { revision: row.piOpeningRevision, bodySha256: hash(row.body), authorId: row.authorUserId });
  }
  if (comments.size) sources.set(payload, { binding: { ...scope, agentId: scope.agentId, runId: scope.runId }, comments });
  return payload;
}

export type PiOpeningRenderReporter = (prepared: { binding: Binding; session: { normalizedSessionId: string | null }; continuationPrompt?: string | null },
  bootstrapWake: unknown, boundedHistory: ExecutionContinuationEnvelope | null) => void;

export function createPiOpeningSelection(payload: object | null) {
  const source = payload ? sources.get(payload) : undefined;
  const bySession = new Map<string, Record<string, Revision>>();
  const report: PiOpeningRenderReporter = (prepared, bootstrapWake, boundedHistory) => {
    const sessionId = prepared.session.normalizedSessionId;
    if (!sessionId) return;
    bySession.delete(sessionId);
    if (!source || prepared.continuationPrompt || bindingKey(source.binding) !== bindingKey(prepared.binding)) return;
    const wake = normalizePaperclipWakePayload(bootstrapWake);
    if (wake?.issue?.id !== source.binding.issueId || wake.externalChatProvider) return;
    const history = boundedHistory?.issueId === wake.issue.id ? boundedHistory.messages : [];
    const admitted: Record<string, Revision> = {};
    for (const { id, issueId, body, bodyTruncated, authorType, authorId } of wake.comments) {
      const sourceComment = id ? source.comments.get(id) : undefined;
      if (!id || !sourceComment || issueId !== source.binding.issueId || bodyTruncated || authorType !== "user" ||
          authorId !== sourceComment.authorId || hash(body) !== sourceComment.bodySha256) continue;
      const message = history.find(entry => entry.id === id);
      if (message && (message.body !== body || body !== body.trim() || message.authorType !== "user" ||
          message.createdByRunId || !Object.hasOwn(continuationMessageRevisions([message]), id))) continue;
      const { revision, bodySha256 } = sourceComment;
      admitted[id] = { revision, bodySha256 };
    }
    if (wake.comments.length === wake.commentIds.length && wake.comments.length === Object.keys(admitted).length &&
        wake.commentIds.every(id => Object.hasOwn(admitted, id))) bySession.set(sessionId, admitted);
  };
  return { report: source ? report : undefined,
    profileFields(lockedProfile: Record<string, unknown>, run: { id: string; companyId: string; agentId: string }, execution: NativeExecutionInput | null) {
      if (!source || lockedProfile.nativeExecutionInput != null || Object.hasOwn(lockedProfile, "admittedPiOpening") ||
          execution?.provider.kind !== "pi_rpc" || ("continuationPrompt" in execution && execution.continuationPrompt) ||
          bindingKey(source.binding) !== bindingKey(execution.binding) ||
          bindingKey(source.binding) !== bindingKey({ ...run, runId: run.id, issueId: execution.binding.issueId })) return {};
      const sessionId = execution.session.normalizedSessionId;
      const admitted = sessionId ? bySession.get(sessionId) : undefined;
      return admitted && Object.keys(admitted).length ? { admittedPiOpening: admitted } : {};
    },
  };
}

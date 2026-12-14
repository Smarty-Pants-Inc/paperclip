import { and, eq, inArray, sql } from "drizzle-orm";
import { companies, heartbeatRunEvents, issueComments, type Db } from "@paperclipai/db";
import { matchRunAnswers, type RunFinalOccurrence, type RunSavedComment } from "@paperclipai/shared/run-answer-matching";
import { instancePublicOrigin } from "./agent-invented-host-links.js";
import { instanceSettingsService } from "./instance-settings.js";
import { redactCurrentUserText } from "../log-redaction.js";

type RunSummary = { runId: string; resultJson: Record<string, unknown> | null };

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/**
 * The progress notes of these runs that carry one of their run's finals
 * (matchRunAnswers, the same pairing the thread uses). Such a note is that
 * final's saved form, not progress.
 */
export async function progressNotesCarryingFinals(
  db: Db,
  input: { companyId: string; issueId: string; runs: readonly RunSummary[] },
): Promise<Map<string, Set<string>>> {
  const runs = input.runs.filter(run => Array.isArray(run.resultJson?.progressCommentIds) &&
    (run.resultJson!.progressCommentIds as unknown[]).length > 0);
  const carried = new Map<string, Set<string>>();
  if (runs.length === 0) return carried;
  const runIds = runs.map(run => run.runId);
  const [finalRows, commentRows, company, settings] = await Promise.all([
    db.select({
      runId: heartbeatRunEvents.runId,
      seq: heartbeatRunEvents.seq,
      sourceEventId: heartbeatRunEvents.sourceEventId,
      itemId: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,itemId}'`,
      text: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,text}'`,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      inArray(heartbeatRunEvents.runId, runIds),
      eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' in ('agentMessage', 'assistant_message')`,
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,channel}' in ('final', 'unknown')`,
    )).orderBy(heartbeatRunEvents.seq),
    db.select({ id: issueComments.id, runId: issueComments.createdByRunId, body: issueComments.body,
      clientRequestId: issueComments.clientRequestId, createdAt: issueComments.createdAt })
      .from(issueComments).where(and(
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, input.issueId),
        inArray(issueComments.createdByRunId, runIds),
      )).orderBy(issueComments.createdAt, issueComments.id),
    db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, input.companyId)).then(rows => rows[0] ?? null),
    instanceSettingsService(db).getGeneral({ db }),
  ]);
  const form = {
    companyPrefix: company?.issuePrefix ?? null,
    ownOrigin: instancePublicOrigin(),
    redact: (text: string) => redactCurrentUserText(text, { enabled: settings.censorUsernameInLogs }),
  };
  for (const run of runs) {
    const result = record(run.resultJson);
    const recorded = (commentId: string) => {
      const ids: string[] = [];
      for (const key of ["presentationSource", "presentationDecision", "stoppedFinalReceipt", "boardResponseReply"]) {
        const value = record(result[key]);
        if (value.commentId !== commentId) continue;
        if (typeof value.sourceEventId === "string") ids.push(value.sourceEventId);
        if (Array.isArray(value.sourceEventIds)) ids.push(...value.sourceEventIds.filter((id): id is string => typeof id === "string"));
      }
      return ids;
    };
    const replies = record(result.continuousReplies);
    const comments: RunSavedComment[] = commentRows.filter(row => row.runId === run.runId).map(row => ({
      id: row.id,
      body: row.body,
      sourceEventIds: recorded(row.id),
      itemIds: [
        ...(row.clientRequestId?.startsWith(`native-final:${run.runId}:`) ? [row.clientRequestId.slice(`native-final:${run.runId}:`.length)] : []),
        ...Object.entries(replies).flatMap(([itemId, reply]) => record(reply).commentId === row.id ? [itemId] : []),
      ],
    }));
    const finals: RunFinalOccurrence[] = finalRows.filter(row => row.runId === run.runId && row.text).map(row => ({
      key: row.sourceEventId ?? `${run.runId}:${row.seq}`, sourceEventId: row.sourceEventId, itemId: row.itemId, text: row.text!,
    }));
    const { finalsByComment } = matchRunAnswers(finals, comments, form);
    const progress = new Set((result.progressCommentIds as unknown[]).filter((id): id is string => typeof id === "string"));
    carried.set(run.runId, new Set([...progress].filter(id => finalsByComment.has(id))));
  }
  return carried;
}

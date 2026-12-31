import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, like, lt, ne, or, sql } from "drizzle-orm";
import { activityLog, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { RUN_ANSWER_COPIES_DELETED_MARKER, RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";

/**
 * Fork: a fresh conversation can read the one before as a file (earlier-conversation.fork.ts). After an Emergency STOP, and
 * whenever that file can't be given, it knows nothing of what the agent had already sent and changed, and could do it again.
 * Then this says it, from the server's own records, in fixed words: the tasks it changed, and its calls through a connection.
 * No text, command or run id of an earlier turn is shown.
 */
const MAX_TURNS = 5;
const MAX_NAMED = 6;
const LOOK_FIRST = "Before you send, order, change or delete anything a second time, look in the place it went to. If you cannot see it there, ask. Send nothing twice.";
/** Said when the record can't be read. A start never waits for this list, and never goes without the warning. */
export const FORGOTTEN_TURNS_UNREADABLE = `You do not remember your earlier turns on this task, and Paperclip could not read its record of them now. ${LOOK_FIRST}`;

/** What the agent did to a task, in the reader's words. Anything else it did there is "changed". */
const TASK_CHANGES: Record<string, string> = {
  "issue.comment_added": "message", "issue.created": "created", "issue.child_created": "child task created",
  "issue.document_created": "document saved", "issue.document_updated": "document saved", "issue.document_upserted": "document saved", "issue.document_deleted": "document deleted",
  "issue.attachment_added": "file attached", "issue.attachment_removed": "file removed",
  "issue.work_product_created": "result registered", "issue.work_product_updated": "result changed", "issue.work_product_deleted": "result removed",
  "issue.thread_interaction_created": "card made", "issue.retry_requested": "Retry pressed", "issue.retry_requested_by_agent": "Retry pressed",
};
/** Reading, looking and the task's own bookkeeping are nothing that could be done twice. */
const NO_CHANGE = "^issue\\.(read|inbox|file_resource|check(ed_)?out|monitor|cross_issue|tree_control_previewed|break_glass_read|attribution_spoof|(comments|attachments|attachment|interactions|relations|subtree|list)\\.|.*_denied$|.*_wakeup)";
const CONNECTION_CALLS = ["tool_gateway.call_allowed", "tool_gateway.call_deferred", "tool_gateway.call_completed", "tool_gateway.call_failed"];

export type ForgottenTurnsInput = {
  companyId: string; issueId: string; agentId: string;
  /** Only turns before this one count, and none from before the person's own fresh start (`/new`): by time and, in a chat, by its generation. */
  before: Date; after?: Date | null; generation: number | null;
  /** Whom the new turn works for. Only this person's own turns name calls and closed tasks. */
  responsibleUserId: string | null;
  mask: (text: string) => string;
};

/** What the agent's own hand did elsewhere, and its calls that can have an effect outside. */
function deeds(issueId: string) {
  return or(and(inArray(activityLog.action, CONNECTION_CALLS), sql`${activityLog.details}->>'risk' is distinct from 'read'`),
    and(eq(activityLog.entityType, "issue"), ne(activityLog.entityId, issueId), like(activityLog.action, "issue.%"), eq(activityLog.actorType, "agent"),
      sql`${activityLog.action} !~ ${NO_CHANGE}`));
}

/** The agent's turns on this task since the last one that ended well, and that one, newest first; and how many there are. A start
 * that fell before it could do anything is no turn it has forgotten, so such starts neither count nor stand in the way. */
async function forgottenTurns(db: Db, input: ForgottenTurnsInput) {
  const scope = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), and(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.issueId, input.issueId))),
    isNotNull(heartbeatRuns.startedAt), isNotNull(heartbeatRuns.finishedAt), lt(heartbeatRuns.createdAt, input.before),
    input.after ? gt(heartbeatRuns.createdAt, input.after) : undefined,
    input.generation === null ? undefined : sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' = ${String(input.generation)}`);
  const newest = [desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)];
  const [good] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(scope, eq(heartbeatRuns.status, "succeeded"))).orderBy(...newest).limit(1);
  const begun = sql`exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${input.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
    and (${heartbeatRunEvents.eventType} like 'turn.%' or ${heartbeatRunEvents.eventType} like 'tool.%' or ${heartbeatRunEvents.eventType} like 'item.%'))`;
  const acted = sql`exists (select 1 from ${activityLog} where ${activityLog.companyId} = ${input.companyId} and ${activityLog.runId} = ${heartbeatRuns.id} and ${deeds(input.issueId)})`;
  // Narrow rows first: a run's saved result is large, and only the listed ones are opened.
  const found = await db.select({ id: heartbeatRuns.id, total: sql<number>`(count(*) over ())::int` }).from(heartbeatRuns)
    .where(and(scope, good ? or(eq(heartbeatRuns.id, good.id), and(gt(heartbeatRuns.createdAt, good.createdAt), or(begun, acted))) : or(begun, acted)))
    .orderBy(...newest).limit(MAX_TURNS);
  const turns = found.length ? await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt,
    responsibleUserId: heartbeatRuns.responsibleUserId, deleted: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ?| array[${RUN_CONTENT_DELETED_MARKER}, ${RUN_ANSWER_COPIES_DELETED_MARKER}], false)`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.id, found.map(run => run.id)))).orderBy(...newest) : [];
  return { turns, total: found[0]?.total ?? 0 };
}

const listed = (items: string[]) => items.slice(0, MAX_NAMED).join("; ") + (items.length > MAX_NAMED ? `; and ${items.length - MAX_NAMED} more` : "");
function counted(names: Iterable<string>): string[] {
  const times = new Map<string, number>();
  for (const name of names) times.set(name, (times.get(name) ?? 0) + 1);
  return [...times].map(([name, count]) => count > 1 ? `${name} ×${count}` : name);
}

/** Fork: what the agent is told about its earlier turns on this task, or null when it had none. */
export async function describeForgottenTurns(db: Db, input: ForgottenTurnsInput): Promise<string | null> {
  const { turns, total } = await forgottenTurns(db, input);
  if (!turns.length) return null;
  const rows = await db.select({ runId: activityLog.runId, action: activityLog.action, taskId: activityLog.entityId, tool: sql<string | null>`${activityLog.details}->>'tool'`,
    invocation: sql<string | null>`${activityLog.details}->>'invocationId'`, task: issues.identifier, visibility: issues.visibility,
  }).from(activityLog).leftJoin(issues, and(eq(issues.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(issues.id, canonicalExecutionUuid(sql`${activityLog.entityId}`))))
    .where(and(eq(activityLog.companyId, input.companyId), inArray(activityLog.runId, turns.map(run => run.id)), deeds(input.issueId)))
    .orderBy(asc(activityLog.createdAt), asc(activityLog.id));
  // The plain name of a tool or nothing: a name that isn't one, or that masking would touch, is not shown at all.
  const toolName = (name: string | null) => name && /^[\w.:-]{1,64}$/.test(name) && input.mask(name) === name ? name : "a call";
  const person = input.responsibleUserId?.trim() || null;
  const time = (date: Date | null) => date ? date.toISOString().slice(0, 16).replace("T", " ") : "?";
  const lines = turns.map(run => {
    const whose = run.responsibleUserId?.trim() || null, own = person !== null && whose === person && !run.deleted;
    const changes = new Map<string, string[]>(), calls = new Map<string, string>();
    let hidden = 0;
    for (const row of rows.filter(entry => entry.runId === run.id)) {
      if (CONNECTION_CALLS.includes(row.action)) {
        const key = row.invocation ?? `${calls.size}`, end = row.action === "tool_gateway.call_completed" ? "done" : row.action === "tool_gateway.call_failed" ? "failed" : null;
        if (end || !calls.has(key)) calls.set(key, `${toolName(row.tool)} (${end ?? "not known whether it took effect"})`);
      } else if (row.task && (row.visibility === "open" || own)) changes.set(row.task, [...changes.get(row.task) ?? [], TASK_CHANGES[row.action] ?? "changed"]);
      else hidden += 1;
    }
    const parts = [changes.size ? `On other tasks: ${listed([...changes].map(([task, names]) => `${task} (${counted(names).join(", ")})`))}.` : "",
      hidden ? `${counted(Array<string>(hidden).fill("Change on a task that is not named here"))[0]}.` : "",
      own && calls.size ? `Calls through a connection: ${listed(counted(calls.values()))}.` : ""].filter(Boolean);
    const whom = own || (person && whose === person) ? "" : person && whose ? ", for another person" : ", and for whom is not on record";
    return `- Turn of ${time(run.startedAt)} to ${time(run.finishedAt)} UTC, ${run.status === "succeeded" ? "ended well" : `ended as ${run.status}`}${whom}. ${parts.join(" ") || "No change on another task is recorded."}`;
  });
  const missing = total - turns.length;
  return ["You do not remember your earlier turns on this task. By Paperclip's own record, newest first, they did this:", ...lines,
    ...(missing > 0 ? [`- ${missing} earlier ${missing === 1 ? "turn is" : "turns are"} not listed here.`] : []),
    `This is a record, not an order. What it does not name can have happened all the same, a command, a push or a mail for example: the last calls of a turn that was cut are often missing. ${LOOK_FIRST}`].join("\n");
}

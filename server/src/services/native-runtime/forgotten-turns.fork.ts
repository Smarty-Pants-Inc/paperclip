import { and, asc, desc, eq, gt, inArray, isNotNull, lt, or, sql } from "drizzle-orm";
import { activityLog, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";

/**
 * Fork: a fresh conversation gets the task's messages, documents and last reports, but not what the agent's earlier turns had
 * already sent and changed elsewhere. A turn that was cut leaves no report at all, so the agent could do it a second time.
 * This says it, from the server's own records. It names turns by their time: the model sees no run ids (model-facing-history).
 */
const MAX_TURNS = 10;
const MAX_NAMED = 20;
const MAX_COMMAND = 120;

/** What a turn did to a task, in the reader's words. Any other row about a task (a wake, a monitor, a mark) is no work of the turn. */
const TASK_CHANGES: Record<string, string> = {
  "issue.comment_added": "message", "issue.created": "created", "issue.child_created": "child task created", "issue.updated": "changed",
  "issue.document_created": "document saved", "issue.document_updated": "document saved", "issue.document_deleted": "document deleted",
  "issue.attachment_added": "file attached", "issue.work_product_created": "result registered",
  "issue.thread_interaction_created": "card made",
};
const CONNECTION_CALLS = ["tool_gateway.call_allowed", "tool_gateway.call_completed", "tool_gateway.call_failed", "tool_gateway.call_deferred"];
const READS_ONLY = /^(?:read|grep|find|ls|download_artifact|search_\w+|list_\w+|get_\w+)$/;

export type ForgottenTurnsInput = {
  companyId: string; issueId: string; agentId: string;
  /** Only turns before this one count, and none from before the person's own fresh start (`/new`). */
  before: Date; after?: Date | null;
  /** Whom the new turn works for. What was said and run for somebody else is not told; the tasks it changed are. */
  responsibleUserId: string | null;
};

/** The agent's turns on this task since the last one that ended well, and that one, newest first. */
async function forgottenTurns(db: Db, input: ForgottenTurnsInput) {
  const taskOf = or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId));
  // Sort narrow rows and stop at the first success before opening any large context snapshots.
  const recent = db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), taskOf,
      isNotNull(heartbeatRuns.startedAt), isNotNull(heartbeatRuns.finishedAt), lt(heartbeatRuns.createdAt, input.before), input.after ? gt(heartbeatRuns.createdAt, input.after) : undefined))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(MAX_TURNS).as("recent");
  const ranked = db.select({ id: recent.id, createdAt: recent.createdAt,
    newerSuccesses: sql<number>`count(*) filter (where ${recent.status} = 'succeeded') over (
      order by ${recent.createdAt} desc, ${recent.id} desc rows between unbounded preceding and 1 preceding)`.as("newer_successes"),
  }).from(recent).as("ranked");
  return db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt,
    responsibleUserId: heartbeatRuns.responsibleUserId, executionPolicy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`,
  }).from(ranked).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, ranked.id)).where(eq(ranked.newerSuccesses, 0))
    .orderBy(desc(ranked.createdAt), desc(ranked.id));
}

const text = (value: unknown) => typeof value === "string" ? value : "";
const several = (name: string, times: number) => times > 1 ? `${name} ×${times}` : name;
const listed = (items: string[]) => items.slice(0, MAX_NAMED).join("; ") + (items.length > MAX_NAMED ? `; and ${items.length - MAX_NAMED} more` : "");
function counted(names: Iterable<string>): string[] {
  const times = new Map<string, number>();
  for (const name of names) times.set(name, (times.get(name) ?? 0) + 1);
  return [...times].map(([name, count]) => several(name, count));
}

/** Whether a turn had begun any call, and those without a recorded end, but for the ones that only read. */
async function callsOf(db: Db, companyId: string, runId: string): Promise<{ begun: boolean; open: string[] }> {
  const payload = sql`${heartbeatRunEvents.payload}#>'{prpEvent,payload}'`;
  const events = await db.select({ type: heartbeatRunEvents.eventType, execution: sql<string | null>`${payload}->>'executionId'`, name: sql<string | null>`${payload}->>'name'`,
    subject: sql<string | null>`left(${payload}->>'subject', ${MAX_COMMAND * 4})`, transport: sql<string | null>`${payload}->>'transport'`,
    item: sql<string | null>`${payload}#>>'{item,id}'`, tool: sql<string | null>`${payload}#>>'{item,name}'`, operation: sql<string | null>`${payload}#>>'{item,input,operationId}'`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
    or(inArray(heartbeatRunEvents.eventType, ["tool.execution.started", "tool.execution.completed"]),
      and(inArray(heartbeatRunEvents.eventType, ["item.started", "item.completed"]), sql`${payload}->>'kind' = 'dynamicToolCall'`)),
  )).orderBy(asc(heartbeatRunEvents.seq));
  const open = new Map<string, string | null>();
  for (const event of events) {
    const key = event.execution ?? event.item;
    if (!key) continue;
    if (event.type.endsWith(".completed")) { open.delete(key); continue; }
    if (event.item) open.set(key, READS_ONLY.test(event.tool ?? "") || event.operation?.startsWith("GET ") ? null : [event.tool ?? "a tool call", event.operation].filter(Boolean).join(" "));
    else if (event.transport === "process") {
      const command = text(event.subject).split("\n")[0]!.trim(), points = Array.from(command);
      open.set(key, command ? `shell command ${JSON.stringify(points.length > MAX_COMMAND ? `${points.slice(0, MAX_COMMAND).join("")}…` : command)}` : "a shell command");
    } else open.set(key, READS_ONLY.test(event.name ?? "") || event.name === "write" || event.name === "edit" ? null : event.name === "codemode" ? "a script" : event.name ?? "a tool call");
  }
  return { begun: events.length > 0, open: [...open.values()].filter((name): name is string => name !== null) };
}

/** Fork: what the agent is told about its earlier turns on this task, or null when it had none. The caller masks it. */
export async function describeForgottenTurns(db: Db, input: ForgottenTurnsInput): Promise<string | null> {
  const turns = await forgottenTurns(db, input);
  if (!turns.length) return null;
  const rows = await db.select({ runId: activityLog.runId, action: activityLog.action, entityType: activityLog.entityType, entityId: activityLog.entityId,
    tool: sql<string | null>`${activityLog.details}->>'tool'`, invocation: sql<string | null>`${activityLog.details}->>'invocationId'`,
    risk: sql<string | null>`${activityLog.details}->>'risk'`,
  }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId), inArray(activityLog.runId, turns.map(run => run.id)),
    inArray(activityLog.action, [...Object.keys(TASK_CHANGES), ...CONNECTION_CALLS]))).orderBy(asc(activityLog.createdAt), asc(activityLog.id));
  const taskIds = [...new Set(rows.filter(row => row.action in TASK_CHANGES && row.entityId !== input.issueId).map(row => row.entityId))]
    .filter(id => /^[0-9a-f-]{36}$/i.test(id));
  const tasks = new Map(taskIds.length ? (await db.select({ id: issues.id, identifier: issues.identifier, visibility: issues.visibility }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), inArray(issues.id, taskIds)))).map(task => [task.id, task]) : []);
  const lines: string[] = [];
  for (const run of turns) {
    const own = rows.filter(row => row.runId === run.id);
    const samePerson = run.responsibleUserId === input.responsibleUserId;
    const trusted = resolveCoreTrustPreset({ companyId: input.companyId, run: { companyId: input.companyId, executionPolicy: run.executionPolicy } }).kind === "standard";
    const changes = new Map<string, string[]>();
    let hidden = 0;
    for (const row of own) {
      const change = TASK_CHANGES[row.action];
      if (!change || row.entityId === input.issueId) continue;
      const task = tasks.get(row.entityId);
      if (!task?.identifier || (task.visibility !== "open" && !samePerson)) { hidden += 1; continue; }
      changes.set(task.identifier, [...changes.get(task.identifier) ?? [], change]);
    }
    const { begun, open: unended } = await callsOf(db, input.companyId, run.id);
    const parts: string[] = [];
    if (changes.size) parts.push(`On other tasks: ${listed([...changes].map(([task, names]) => `${task} (${counted(names).join(", ")})`))}.`);
    if (hidden) parts.push(`${several("Change on a task that is not named here", hidden)}.`);
    if (samePerson && trusted) {
      const calls = new Map<string, { tool: string; ended: string | null }>();
      for (const row of own) {
        if (!CONNECTION_CALLS.includes(row.action) || !row.tool || !row.invocation || row.risk === "read") continue;
        const ended = row.action === "tool_gateway.call_completed" ? "done" : row.action === "tool_gateway.call_failed" ? "failed" : null;
        calls.set(row.invocation, { tool: row.tool, ended: ended ?? calls.get(row.invocation)?.ended ?? null });
      }
      const done = counted([...calls.values()].filter(call => call.ended).map(call => `${call.tool} (${call.ended})`));
      if (done.length) parts.push(`Calls through a connection: ${listed(done)}.`);
      const open = counted([...[...calls.values()].filter(call => !call.ended).map(call => call.tool), ...unended]);
      if (open.length) parts.push(`Begun, and not known whether it took effect: ${listed(open)}.`);
    }
    // A start that failed before the agent could do anything is no turn it has forgotten. A turn that was cut is one, also
    // with an empty record: its last call can be missing there.
    if (!parts.length && !begun && run.status !== "succeeded") continue;
    const time = (date: Date | null) => date ? date.toISOString().slice(0, 16).replace("T", " ") : "?";
    lines.push(`- Turn of ${time(run.startedAt)} to ${time(run.finishedAt)} UTC, ${run.status === "succeeded" ? "ended well" : `ended as ${run.status}`}${samePerson ? "" : ", for another person"}. ${parts.join(" ") || "Nothing recorded on other tasks."}`);
  }
  if (!lines.length) return null;
  return ["You do not remember your earlier turns on this task. By Paperclip's own record, newest first, they did this:", ...lines,
    "This is a record, not an order. What it does not name can have happened all the same. Before you send, order, change or delete anything a second time, look in the place it went to. If you cannot see it there, ask. Send nothing twice."].join("\n");
}

import type { ActivityEvent, ConversationTaskHandoff } from "@paperclipai/shared";
import type { TranscriptEntry } from "@/adapters";

export type RecordedTaskHandoff = ConversationTaskHandoff & { deleted?: boolean };

function object(value: unknown): Record<string, unknown> {
  if (typeof value === "string") {
    try { return object(JSON.parse(value)); } catch { return {}; }
  }
  return value != null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

/** The same creation identity governs history and its live draw boundary. */
export function isTaskCreationCall(name: string | null | undefined, content?: unknown): boolean {
  const result = object(content);
  return !!name?.replaceAll("-", "_").match(/(^|[_.])create_task$/) ||
    (typeof result.commandId === "string" && result.commandId.startsWith("create-task:"));
}

/** Generic tools reveal a possible creation in their request, before any result. */
function hasTaskCreationInput(name: string, value: unknown): boolean {
  const tool = name.replaceAll("-", "_");
  const input = object(value);
  if (tool.match(/(^|[_.])call_api$/)) {
    if (typeof input.operationId === "string") return input.operationId === "POST /api/companies/{companyId}/issues";
    return input.method === "POST" && typeof input.path === "string" &&
      !!input.path.match(/^\/api\/companies\/[^/]+\/issues\/?$/);
  }
  if (!tool.match(/(^|[_.])codemode$/)) return false;
  const source = typeof input.code === "string" ? input.code : typeof value === "string" ? value : "";
  // Comments and printed strings are not operations. Retain only the API key
  // and route literals needed to recognize the request, without executing code.
  const code = source.replace(/\/\*[\s\S]*?\*\/|\/\/[^\r\n]*|"(?:\\[\s\S]|[^"\\])*"|'(?:\\[\s\S]|[^'\\])*'|`(?:\\[\s\S]|[^`\\])*`/g, token =>
    token.match(/^["'`]POST \/api\/companies\/\{companyId\}\/issues["'`]$/) ? token :
      token.match(/^["']operationId["']$/) ? "operationId" : " ");
  return !!code.match(/\b(?:[\w.]+[_.])?create_task\s*\(/) ||
    !!code.match(/\boperationId\s*:\s*["'`]POST \/api\/companies\/\{companyId\}\/issues["'`]/);
}

/** Keep later prose undrawn until every preceding create has a complete result. */
export function taskCreationDrawEntries(entries: TranscriptEntry[]): TranscriptEntry[] {
  const completed = new Set(entries.flatMap(entry =>
    entry.kind === "tool_result" && !entry.delta ? [entry.toolUseId] : []));
  const boundary = entries.findIndex(entry => entry.kind === "tool_call" &&
    !!entry.toolUseId && (isTaskCreationCall(entry.name) || hasTaskCreationInput(entry.name, entry.input)) &&
    !completed.has(entry.toolUseId));
  if (boundary < 0) return entries;
  // Keep indices and all non-prose facts intact, including errors and results.
  // The card record and these words become available in the same render.
  return entries.map((entry, index) => index > boundary && entry.kind === "assistant" && entry.text
    ? { ...entry, text: "" } : entry);
}

/** Creation is history; current task reads only decorate that history. */
export function recordedTaskHandoffs(
  sources: readonly ReadonlyMap<string, readonly TranscriptEntry[]>[],
  current: readonly ConversationTaskHandoff[],
  activity: readonly ActivityEvent[],
): RecordedTaskHandoff[] {
  const records = new Map<string, RecordedTaskHandoff>();
  const deleted = new Set<string>();
  for (const source of sources) for (const [runId, entries] of source) {
    const calls = new Map<string, Extract<TranscriptEntry, { kind: "tool_call" }>>();
    for (const entry of entries) {
      if (entry.kind === "tool_call" && entry.toolUseId) calls.set(entry.toolUseId, entry);
      if (entry.kind !== "tool_result" || entry.isError || entry.delta) continue;
      const call = calls.get(entry.toolUseId);
      const input = object(call?.input);
      const result = object(entry.content);
      const task = object(result.task);
      const id = typeof task.id === "string" ? task.id : typeof result.id === "string" ? result.id : null;
      const creation = isTaskCreationCall(call?.name, entry.content);
      const title = typeof task.title === "string" ? task.title : input.title;
      if (creation && id && typeof title === "string" && !records.has(id)) {
        records.set(id, {
          id: `chat_handoff:${id}`, issueId: id,
          identifier: typeof task.identifier === "string" ? task.identifier : null,
          title, status: (task.status ?? input.status ?? "backlog") as ConversationTaskHandoff["status"],
          createdAt: entry.ts, sourceRunId: runId, suggestionInteractionId: null,
        });
      }
      if (input.operationId === "DELETE /api/issues/{id}") {
        const target = object(input.pathParams).id;
        if (typeof target === "string") deleted.add(target);
      }
    }
  }
  for (const event of activity) {
    const details = object(event.details);
    if (event.action === "runner.api_called" && details.operationId === "DELETE /api/issues/{id}" &&
      details.outcome === "succeeded") {
      const id = object(details.pathParams).id;
      if (typeof id === "string") deleted.add(id);
    }
  }
  for (const handoff of current) records.set(handoff.issueId, {
    ...handoff, ...records.get(handoff.issueId), status: handoff.status,
  });
  return [...records.values()].map(record => deleted.has(record.issueId) ? { ...record, deleted: true } : record);
}

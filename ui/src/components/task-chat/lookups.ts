/**
 * Ours: an agent that asks for something long saves the answer as a file (`save_api_response`, or `call_api` when the
 * answer is too long to show) and then fetches that file (`download_artifact`). For a person that is one look-up, not a
 * file saved and a file downloaded. The two calls belong together only when the run log says so: the download names the
 * same file ID that the earlier answer in this turn was saved under. Nothing is guessed from order, names or folders.
 * A request that hands out a stored file (an attachment, an asset) is no look-up at all, so a real file keeps its rows.
 * The one row stands where the latest of those calls stands, so the chat's compact line follows that call, also when
 * another save or the agent's words came in between.
 */
import type { TaskChatFileCall, TaskChatItem, TaskChatLookup, TaskChatProviderActivityItem, TaskChatToolItem } from "./task-chat-model";
import { mcpToolIdentity } from "./tool-taxonomy";

type Call = TaskChatToolItem | TaskChatProviderActivityItem;

const FILE_TOOLS = new Set<TaskChatFileCall["tool"]>(["save_api_response", "call_api", "download_artifact"]);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
/** Routes that hand out a stored file as it is: asset, attachment and transfer content, images, exports. */
const FILE_ROUTE = /(\/(content|download|file|image|logo)|\.(csv|jsonl))$|\/agent-avatars\//;
const JSON_TYPE = /^application\/([\w.-]+\+)?json\b/i;

/** One of the three tools above, under the name a provider reports it. An app's tool of the same name is not one. */
function fileTool(name: unknown, namespace?: unknown): TaskChatFileCall["tool"] | undefined {
  if (typeof name !== "string") return undefined;
  const mcp = mcpToolIdentity(name);
  const from = mcp?.namespace ?? (typeof namespace === "string" ? namespace : "");
  if (from && from.toLowerCase() !== "paperclip") return undefined;
  const tool = (mcp?.name ?? name) as TaskChatFileCall["tool"];
  return FILE_TOOLS.has(tool) ? tool : undefined;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** A tool result as the log keeps it: the object itself, its JSON text, or that text inside a provider's content list. */
function answer(value: unknown, depth = 0): Record<string, unknown> {
  if (depth > 3) return {};
  if (typeof value === "string") {
    if (!/^\s*[[{]/.test(value)) return {};
    try { return answer(JSON.parse(value), depth + 1); } catch { return {}; }
  }
  const content = Array.isArray(value) ? value : record(value).content ?? record(value).contentItems;
  if (!Array.isArray(content)) return record(value);
  const text = content.map(part => record(part).text).find(part => typeof part === "string");
  return answer(text, depth + 1);
}

const uuid = (value: unknown) => typeof value === "string" && UUID.test(value) ? value.toLowerCase() : undefined;
const text = (value: unknown) => typeof value === "string" && value ? value : undefined;

/** What one call's arguments and result say about the saved file. Only facts that are there are set. */
export function fileCallFacts(source: { name: unknown; namespace?: unknown; input?: unknown; result?: unknown }): TaskChatFileCall | undefined {
  const tool = fileTool(source.name, source.namespace);
  if (!tool) return undefined;
  const input = record(source.input);
  const outer = answer(source.result);
  // `call_api` can arrive wrapped, with the answer under `result`. The log's copy of a wrapper keeps the file ID on top.
  const result = outer.operationId === "call_api" && outer.result ? record(outer.result) : outer;
  const operation = text(result.apiOperationId) ?? (tool === "download_artifact" ? undefined : text(input.operationId));
  // The run log keeps the ID as `savedArtifactId`; a result that did not pass through it names the file itself.
  const saved = tool === "download_artifact" ? undefined : uuid(result.savedArtifactId) ?? uuid(record(result.artifact).artifactId);
  const fetched = tool === "download_artifact" ? uuid(input.artifactId) ?? uuid(result.artifactId) : undefined;
  // A file route names itself; any other answer that is not JSON is a file too. A refusal is neither.
  const type = text(result.contentType);
  const ofFile = tool !== "download_artifact"
    && (FILE_ROUTE.test(operation ?? "") || Boolean(type && result.ok !== false && !JSON_TYPE.test(type)));
  return {
    tool,
    ...(operation ? { operation } : {}),
    ...(saved ? { saved } : {}),
    ...(fetched ? { fetched } : {}),
    ...(ofFile ? { ofFile: true as const } : {}),
    ...(result.ok === false ? { refused: true as const } : {}),
    ...(result.ok === false && typeof result.status === "number" ? { httpStatus: result.status } : {}),
  };
}

export function mergeFileCalls(previous: TaskChatFileCall | undefined, incoming: TaskChatFileCall | undefined) {
  return previous && incoming ? { ...previous, ...incoming } : incoming ?? previous;
}

function isCall(item: TaskChatItem): item is Call {
  return item.kind === "tool" || (item.kind === "protocol" && item.surface === "provider_activity" && item.family === "tool_execution");
}

const running = (item: Call) => item.status === "pending" || item.status === "in_progress" || item.status === "running";

/** One row in the making: a saved answer (or a further try to fetch it) and the downloads that belong to it. */
interface LookupRow { row: Call; operation?: string; fetches: Call[] }

/**
 * Marks, over one turn's items, the rows that are look-ups and the downloads that are part of one. It only adds facts:
 * what is drawn from them is the display's choice ("Show tools: Full" ignores them).
 */
export function linkLookups(items: TaskChatItem[]): TaskChatItem[] {
  const bySaved = new Map<string, LookupRow[]>();
  const rows = new Map<Call, LookupRow>();
  const partOf = new Map<Call, Call>();
  const lookups = new Map<Call, TaskChatLookup>();
  for (const item of items) {
    if (!isCall(item) || !item.fileCall || item.fileCall.ofFile) continue;
    const { tool, saved, fetched, operation } = item.fileCall;
    if (tool !== "download_artifact") {
      const own = { row: item, operation, fetches: [] };
      rows.set(item, own);
      // Only a read is a look-up: a long answer to a change stays a change.
      if (saved && /^(GET|HEAD) /.test(operation ?? "")) bySaved.set(saved, [...bySaved.get(saved) ?? [], own]);
    } else if (fetched) {
      // Two equal answers are saved as one file: each download goes to the first of them that has none yet.
      const saves = bySaved.get(fetched);
      const save = saves?.find(entry => !entry.fetches.length) ?? saves?.at(-1);
      if (!save) continue;
      // A failed try and another try never share a row, so neither hides the other.
      if (save.fetches.length && (item.status === "failed" || save.fetches.some(call => call.status === "failed"))) {
        const again = { row: item, operation: save.operation, fetches: [item] };
        rows.set(item, again);
        saves!.push(again);
      } else {
        save.fetches.push(item);
      }
    }
  }
  for (const { row, operation, fetches } of rows.values()) {
    if (row.kind === "tool" && row.blockedReason) continue;
    const { tool, saved, refused, httpStatus } = row.fileCall!;
    // A saved answer is a look-up by itself. A turn from before the log kept the file's ID shows its calls as it did.
    const isLookup = tool === "save_api_response" ? Boolean(saved || refused || fetches.length) || row.status !== "completed"
      : fetches.length > 0;
    if (!isLookup) continue;
    const calls = [row, ...fetches];
    const state = refused || calls.some(call => call.status === "failed") ? "failed" as const
      : calls.some(running) ? "running" as const
        : calls.some(call => call.status === "interrupted") ? "stopped" as const
          : "done" as const;
    const shown = fetches.at(-1) ?? row;
    lookups.set(shown, { state, ...(operation ? { operation } : {}), ...(httpStatus ? { httpStatus } : {}) });
    for (const call of calls) if (call !== shown) partOf.set(call, shown);
  }
  return items.map(item => {
    if (!isCall(item)) return item;
    const shown = partOf.get(item);
    if (shown) return { ...item, partOfLookup: shown.id, lookup: lookups.get(shown)! };
    const lookup = lookups.get(item);
    return lookup ? { ...item, lookup } : item;
  });
}

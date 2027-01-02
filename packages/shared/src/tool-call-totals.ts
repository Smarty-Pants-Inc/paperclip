import { createBridgeCallPairing } from "./bridge-call-pairing.js";

/** One stored tool event of a run, in the run's order. Only ids, names and sizes: no arguments and no output. */
export interface ToolCallEvent {
  /** `tool.execution.started`, `tool.execution.progressed`, `tool.execution.completed`, or `item.started` for a bridge call. */
  eventType: string;
  id: string;
  name: string | null;
  namespace?: string | null;
  /** The real size of what the tool sent back, also where its stored text is cut. Known once the call has ended. */
  outputBytes?: number | null;
}

export interface ToolCallTotals {
  calls: number;
  bytes: number;
}

/** A tool that runs a script of other tool calls. Once one of them began, those calls count, and the script doesn't. */
const CODE_TOOL = "codemode";
/** How a run reports its own end. The person asked for none of it, and it can come after the answer. */
const REPORTS = new Set(["paperclip_finish", "paperclip_block"]);

export const isCodeTool = (name: string | null | undefined) => name?.toLowerCase() === CODE_TOOL;

/**
 * How many tools a run called, and how much they sent back. The page counts a running turn with it and the server a
 * finished one, so the numbers under an answer stay the same when the turn ends and after a reload.
 */
export function toolCallTotals(events: Iterable<ToolCallEvent>): ToolCallTotals {
  const pairing = createBridgeCallPairing();
  const calls = new Set<string>();
  const scripts = new Set<string>();
  const openScripts = new Set<string>();
  const bytes = new Map<string, number>();
  const begin = (id: string, name: string | null) => {
    if (calls.has(id) || (name && REPORTS.has(name))) return;
    for (const script of openScripts) { calls.delete(script); scripts.add(script); }
    openScripts.clear();
    if (scripts.has(id)) return;
    calls.add(id);
  };
  for (const event of events) {
    if (!event.id) continue;
    if (event.eventType === "item.started") {
      if (!pairing.bridgeCall(event.id, event.name)) begin(event.id, event.name);
      continue;
    }
    pairing.execution(event.eventType, { executionId: event.id, name: event.name, namespace: event.namespace });
    const known = calls.has(event.id) || scripts.has(event.id);
    if (!known) begin(event.id, event.name);
    if (event.eventType === "tool.execution.completed") {
      openScripts.delete(event.id);
      if (event.outputBytes && event.outputBytes > 0 && !(event.name && REPORTS.has(event.name))) bytes.set(event.id, event.outputBytes);
    } else if (!known && isCodeTool(event.name)) openScripts.add(event.id);
  }
  let sum = 0;
  for (const size of bytes.values()) sum += size;
  return { calls: calls.size, bytes: sum };
}

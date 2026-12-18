/** Tool items a native run completes mid-turn. Pi reports its builtin and bash calls as commandExecution or
 * builtinToolCall; Paperclip's and assigned MCP tools as dynamicToolCall or mcpToolCall. */
const TOOL_ITEM_KINDS = new Set(["commandExecution", "builtinToolCall", "dynamicToolCall", "mcpToolCall", "fileChange"]);

/** A committed run event that ends one tool call: a tool boundary of the live turn. */
export function isToolCompletedEvent(event: { eventType: string; payload?: unknown }): boolean {
  // The Runner reports each tool call it ends (Bash, builtin, dynamic and MCP tools) as its own event.
  if (event.eventType === "tool.execution.completed") return true;
  if (event.eventType !== "item.completed") return false;
  const kind = (event.payload as { kind?: unknown } | null | undefined)?.kind;
  return typeof kind === "string" && TOOL_ITEM_KINDS.has(kind);
}

/**
 * At most one call per key per window, and never a lost one: the first call runs at once; calls inside the window
 * fold into one more run at the window's end. A steer that was unavailable when its message was saved (no active
 * turn at that instant) is retried at the next tool boundary of the live turn, not at the next turn event, which in
 * a long turn is the next run.
 */
export function createKeyedTrailingThrottle(windowMs: number, run: (key: string) => void) {
  const state = new Map<string, { lastAt: number; timer: NodeJS.Timeout | null }>();
  return (key: string) => {
    const now = Date.now();
    if (state.size > 1000) for (const [other, item] of state) if (!item.timer && now - item.lastAt > windowMs) state.delete(other);
    const entry = state.get(key) ?? { lastAt: 0, timer: null };
    state.set(key, entry);
    if (entry.timer) return;
    const wait = entry.lastAt + windowMs - now;
    if (wait <= 0) { entry.lastAt = now; run(key); return; }
    entry.timer = setTimeout(() => { entry.timer = null; entry.lastAt = Date.now(); run(key); }, wait);
    entry.timer.unref?.();
  };
}

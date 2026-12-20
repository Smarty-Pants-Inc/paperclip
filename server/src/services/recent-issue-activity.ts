// Ours (fork): the recent window of a task's activity, as a chat reads it before its first frame
// (`GET /issues/:id/activity?view=recent` and the `recentActivity` of both chat-bootstrap forms).
//
// A tool gateway row carries the call's audit record in its details: the redacted result, arguments and
// headers, the execution record, the prompt-injection verdict and a dozen ids. On a long chat those rows are
// most of the bootstrap (one long chat, Dec 2026: 34 of the 50 newest rows, 123 of 141 KB). The chat page reads none of it:
// its readers of this window select the task's own actions (comments, steers, sessions, answers, task
// creation, status and work-mode changes), and a tool row is only ever named, from the keys kept below
// (`formatActivityVerb` in ui/src/lib/activity-format.ts). The full read (`GET /issues/:id/activity`), the
// company activity and the tools audit keep every field.
const TOOL_GATEWAY_RECENT_DETAIL_KEYS = ["tool", "upstreamToolName", "toolTitle", "source", "decision", "reasonCode"] as const;

type ActivityRow = { action: string; details: Record<string, unknown> | null };

function isScalar(value: unknown) {
  return value === null || typeof value === "string" || typeof value === "number" || typeof value === "boolean";
}

/** The recent window's rows, each tool gateway row's details reduced to the keys that name the call. Order and rows are kept. */
export function projectRecentIssueActivity<T extends ActivityRow>(rows: T[]): T[] {
  return rows.map((row) => {
    if (!row.action.startsWith("tool_gateway.") || !row.details) return row;
    const details: Record<string, unknown> = {};
    for (const key of TOOL_GATEWAY_RECENT_DETAIL_KEYS) {
      if (Object.hasOwn(row.details, key) && isScalar(row.details[key])) details[key] = row.details[key];
    }
    return { ...row, details };
  });
}

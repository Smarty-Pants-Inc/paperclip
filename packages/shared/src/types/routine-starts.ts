/** What became of one event, or of one time a schedule came due. */
export const ROUTINE_START_RESULTS = ["new_task", "added", "skipped", "could_not_start", "rejected"] as const;
export type RoutineStartResult = (typeof ROUTINE_START_RESULTS)[number];

/** How many days the list looks back, today included. */
export const ROUTINE_START_DAYS = 7;

export interface RoutineStartDay {
  /** The calendar day in the list's time zone, `YYYY-MM-DD`. */
  day: string;
  /** Null for a day before this start was set up: nothing could come in then. */
  counts: Record<RoutineStartResult, number> | null;
}

/** One way in which work starts by itself: an event from outside, or a time. */
export interface RoutineStart {
  /** The routine trigger's id, or the GitHub connection's endpoint id. */
  id: string;
  kind: "event" | "time";
  /** Who sends the event: the webhook's label, or the service its mode belongs to. Null for a time, and for a webhook that names nobody. */
  sender: string | null;
  /** Set for a time only. */
  schedule: { cronExpression: string | null; timezone: string | null; nextRunAt: string | null } | null;
  /** Set for a GitHub connection only: what its rules let start by itself, and where. */
  github: { events: string[]; repositories: string[] } | null;
  /** This start's own switch. A routine that is paused starts nothing, whatever its starts say. */
  enabled: boolean;
  /** Events count as tests and start nothing. */
  setupPending: boolean;
  setUpAt: string;
  /** The latest one that this person may see. For a GitHub connection, within the days of the list. */
  last: { at: string; result: RoutineStartResult } | null;
  /** The oldest day first, today last. */
  days: RoutineStartDay[];
  /** Whether this person may switch it on or off. The route that does it decides again. */
  canChange: boolean;
}

export interface RoutineStartRow {
  kind: "routine" | "github_review";
  /** The routine's id, or the GitHub connection's endpoint id. */
  id: string;
  title: string;
  /** The routine's status, or the GitHub connection's. */
  status: string;
  agent: { id: string; name: string } | null;
  /** Empty for a routine that starts only when somebody runs it. */
  starts: RoutineStart[];
  /** Whether this person may change the routine or the connection. */
  canChange: boolean;
}

/** Everything in a company that starts by itself: each routine that is not archived, and each GitHub review connection. */
export interface RoutineStartList {
  timeZone: string;
  days: string[];
  rows: RoutineStartRow[];
}

export interface RoutineStartActivityItem {
  id: string;
  at: string;
  result: RoutineStartResult;
  /** Why it was skipped or could not start: a code, or the message that was recorded. */
  reason: string | null;
  task: { id: string; identifier: string | null; title: string; status: string } | null;
}

/** What came in at one start on one day, the newest first. */
export interface RoutineStartActivity {
  timeZone: string;
  day: string;
  /** Attempts with a wrong key. Their contents are not kept, so there is nothing more to say about each. */
  rejected: { count: number; firstAt: string; lastAt: string } | null;
  items: RoutineStartActivityItem[];
  /** Pass it as `cursor` for the next page; null at the end. */
  nextCursor: string | null;
}

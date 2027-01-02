import { normalizeTaskViewKey, type TaskViewKey } from "@/lib/task-views";

/** The four views of Float's Tasks page. */
export const FLOAT_TASK_VIEWS = [
  { value: "mine", label: "Mine" },
  { value: "active", label: "Active" },
  { value: "done", label: "Done" },
  { value: "all", label: "All" },
] as const;
export type FloatTaskViewKey = (typeof FLOAT_TASK_VIEWS)[number]["value"];

/** Every view the app knows has an address. The ones that left the page open the nearest of the four. */
const NEAREST: Record<TaskViewKey, FloatTaskViewKey> = {
  mine: "mine",
  unread: "mine",
  recent: "mine",
  needs_attention: "mine",
  active: "active",
  blocked: "active",
  done: "done",
  all: "all",
  everything: "all",
  archived: "all",
  backlog: "all",
};

/**
 * The view an address opens. A link that names none but filters the list opens All; otherwise the view this person
 * last had, and Active the first time.
 */
export function floatTaskView(requested: string | null, filtered: boolean, saved: TaskViewKey, savedUnder: string): FloatTaskViewKey {
  const asked = normalizeTaskViewKey(requested);
  if (asked) return NEAREST[asked];
  if (filtered) return "all";
  try {
    return localStorage.getItem(savedUnder) ? NEAREST[saved] : "active";
  } catch {
    return "active";
  }
}

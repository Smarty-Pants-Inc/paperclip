// The inline open recorder (hard-open.fork.ts) and the app share only this event.
// The app announces a route replacement that keeps the same, already loaded task.
export const SAME_TASK_ROUTE = "paperclip:same-task-route";

export type SameTaskRoute = { from: string; to: string };

export function announceSameTaskRoute(from: string, to: string) {
  if (typeof window === "undefined" || from === to) return;
  window.dispatchEvent(new CustomEvent<SameTaskRoute>(SAME_TASK_ROUTE, { detail: { from, to } }));
}

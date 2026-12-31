// Fork: what the page says about a person's message that waits (server: services/person-message-alarm.ts).
import type { ActivityEvent } from "@paperclipai/shared";
import { formatDateTime } from "./utils";

/** Who paused it and since when, for example "Paused by Ann on Dec 30, 2026, 4:12 PM." Without a name it still says when. */
export function pausedLine(pause: { at?: Date | string | null; by?: string | null } | null | undefined): string | null {
  if (!pause?.at) return null;
  return `Paused ${pause.by ? `by ${pause.by} ` : ""}on ${formatDateTime(pause.at)}.`;
}

/** Why each message that rang still waits, by its id: the last thing the server wrote about it, unless a turn received it since. */
export function waitingReasons(activity: readonly ActivityEvent[]): ReadonlyMap<string, string> {
  const last = new Map<string, ActivityEvent>();
  for (const event of activity) {
    if (event.action !== "issue.person_message_waiting" && event.action !== "issue.person_message_received") continue;
    const id = event.details?.messageId, before = typeof id === "string" ? last.get(id) : undefined;
    if (typeof id === "string" && (!before || new Date(event.createdAt).getTime() >= new Date(before.createdAt).getTime())) last.set(id, event);
  }
  return new Map([...last].flatMap(([id, { action, createdAt, details }]) => {
    if (action !== "issue.person_message_waiting" || typeof details?.reason !== "string") return [];
    const at = formatDateTime(typeof details.askedAt === "string" ? details.askedAt : createdAt);
    // The server writes its hours in UTC; whoever reads the page gets their own.
    const reason = details.reason.replace(/(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}) UTC/g, (_all, day: string, hour: string) => formatDateTime(`${day}T${hour}Z`));
    return [[id, details.brokeOff === true ? reason : `Not read yet. ${reason}${details.askedAgain === true ? ` It was asked for again on ${at}.`
      : details.step === "couldnt" ? ` It couldn't be started by ${at}.` : ""}`] as const];
  }));
}

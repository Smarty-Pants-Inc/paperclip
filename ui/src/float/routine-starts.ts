import type { RoutineListItem } from "@paperclipai/shared";
import { describeSchedule } from "@/components/ScheduleEditor";

type Trigger = Pick<RoutineListItem["triggers"][number], "kind" | "enabled" | "label" | "cronExpression" | "timezone">;

export type StartedBy = "event" | "time" | "both" | "neither";

/** What starts a routine on its own. A trigger that is switched off doesn't count, and a standing check starts no run. */
export function startedBy(triggers: readonly Pick<Trigger, "kind" | "enabled">[]): StartedBy {
  const on = triggers.filter((trigger) => trigger.enabled);
  const time = on.some((trigger) => trigger.kind === "schedule");
  const event = on.some((trigger) => trigger.kind === "webhook" || trigger.kind === "api");
  return time && event ? "both" : time ? "time" : event ? "event" : "neither";
}

/** Places that the browser still gives their old name. */
const NEW_NAMES: Record<string, string> = {
  Asmera: "Asmara", Calcutta: "Kolkata", Enderbury: "Kanton", Faeroe: "Faroe", Godthab: "Nuuk", Katmandu: "Kathmandu", Kiev: "Kyiv",
  Ponape: "Pohnpei", Rangoon: "Yangon", Saigon: "Ho Chi Minh", Truk: "Chuuk",
};

/** The server takes a zone in any spelling, as "etc/gmt+5", and keeps it. The browser knows its usual one. */
function usual(timezone: string) {
  try { return new Intl.DateTimeFormat("en", { timeZone: timezone }).resolvedOptions().timeZone; } catch { return timezone; }
}

/**
 * The zone by its place, only when the schedule runs in another zone than this browser's. A short name such as "GMT+1"
 * is right for half the year only, so it isn't used.
 */
function otherZone(timezone: string | null) {
  if (!timezone) return "";
  const zone = usual(timezone);
  if (zone === Intl.DateTimeFormat().resolvedOptions().timeZone) return "";
  // These zones name their offset the other way round: "Etc/GMT+5" runs five hours behind UTC. A true minus sign,
  // because a line may break after a hyphen.
  const [, sign, hours] = /^Etc\/GMT([+-])(\d+)$/i.exec(zone) ?? [];
  if (Number(hours)) return ` UTC${sign === "+" ? "\u2212" : "+"}${Number(hours)}`;
  if (/^(Etc\/)?(GMT|UTC|UCT|Universal|Greenwich|Zulu)([+-]?0)?$/i.test(zone)) return " UTC";
  if (!zone.includes("/")) return ` ${zone}`;
  const place = zone.split("/").pop()!.replace(/_/g, " ");
  return ` ${NEW_NAMES[place] ?? place} time`;
}

function words(trigger: Trigger) {
  if (trigger.kind === "schedule") {
    return trigger.cronExpression ? `${describeSchedule(trigger.cronExpression)}${otherZone(trigger.timezone)}` : "On a schedule";
  }
  if (trigger.kind === "webhook") return trigger.label ? `Webhook: ${trigger.label}` : "Webhook";
  if (trigger.kind === "api") return "API call";
  return "Standing check";
}

/** "Every day at 6:00 AM", "Webhook: Online shop". Switched-off triggers are named only when none is on. */
export function startsInWords(triggers: readonly Trigger[]) {
  if (!triggers.length) return "Only when you start it";
  const on = triggers.filter((trigger) => trigger.enabled);
  return on.length ? on.map(words).join(", ") : `${triggers.map(words).join(", ")} (paused)`;
}

/** "6:00 AM" today, then "Yesterday", the weekday within a week, else the date. */
export function shortWhen(value: Date | string, now = new Date()) {
  const date = new Date(value);
  const day = (of: Date) => new Date(of.getFullYear(), of.getMonth(), of.getDate()).getTime();
  const days = Math.round((day(now) - day(date)) / 86_400_000);
  if (days === 0) return date.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" });
  if (days === 1) return "Yesterday";
  if (days > 1 && days < 7) return date.toLocaleDateString(undefined, { weekday: "long" });
  return date.toLocaleDateString(undefined, {
    month: "short",
    day: "numeric",
    ...(date.getFullYear() === now.getFullYear() ? {} : { year: "numeric" }),
  });
}

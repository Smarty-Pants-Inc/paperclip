import { isFloat } from "./float";

/** When a turn began, beside its name: the time today, the day before that. Only in the Float look. */
export function TurnTime({ at }: { at?: string | number | Date | null }) {
  if (at == null || !isFloat()) return null;
  const date = new Date(at);
  if (Number.isNaN(date.getTime())) return null;
  const now = new Date();
  const text = date.toDateString() === now.toDateString()
    ? date.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" })
    : date.toLocaleDateString(undefined, { month: "short", day: "numeric", ...(date.getFullYear() === now.getFullYear() ? {} : { year: "numeric" }) });
  return <time data-float-turn-time="" className="ml-2 inline-block whitespace-nowrap text-xs font-normal text-muted-foreground" dateTime={date.toISOString()} title={date.toLocaleString()}>{text}</time>;
}

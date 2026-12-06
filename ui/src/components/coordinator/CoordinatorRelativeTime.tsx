import { memo, useMemo, useSyncExternalStore } from "react";

const exactTimeFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "long" });
const shortDateFormat = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric" });
const fullDateFormat = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", year: "numeric" });

const listeners = new Set<() => void>();
let now = Date.now();
let timer: ReturnType<typeof setInterval> | undefined;
function subscribe(listener: () => void) {
  listeners.add(listener);
  if (!timer) {
    now = Date.now();
    timer = setInterval(() => { now = Date.now(); listeners.forEach(notify => notify()); }, 30_000);
  }
  return () => {
    listeners.delete(listener);
    if (!listeners.size && timer) { clearInterval(timer); timer = undefined; }
  };
}
export function useCoordinatorRelativeClock() {
  return useSyncExternalStore(subscribe, () => now, () => now);
}
export function coordinatorRelativeLabel(value: string | Date, clock: number) {
  const timestamp = new Date(value).getTime();
  if (!Number.isFinite(timestamp)) return null;
  const elapsed = Math.max(0, clock - timestamp);
  if (elapsed < 60_000) return "Just now";
  if (elapsed < 3_600_000) return `${Math.floor(elapsed / 60_000)}m ago`;
  if (elapsed < 86_400_000) return `${Math.floor(elapsed / 3_600_000)}h ago`;
  if (elapsed < 604_800_000) return `${Math.floor(elapsed / 86_400_000)}d ago`;
  const date = new Date(timestamp);
  return (date.getFullYear() !== new Date(clock).getFullYear() ? fullDateFormat : shortDateFormat).format(date);
}
export const CoordinatorRelativeTime = memo(function CoordinatorRelativeTime({ value, className }: { value: string | Date; className?: string }) {
  const clock = useCoordinatorRelativeClock();
  const timestamp = new Date(value).getTime();
  const details = useMemo(() => {
    if (!Number.isFinite(timestamp)) return null;
    const date = new Date(timestamp);
    return { exact: exactTimeFormat.format(date), iso: date.toISOString() };
  }, [timestamp]);
  const label = coordinatorRelativeLabel(value, clock);
  if (!label || !details) return null;
  return <time dateTime={details.iso} title={details.exact} aria-label={details.exact} tabIndex={0} className={className}>{label}</time>;
});

import { useEffect, useState, type ReactNode } from "react";
import { cn } from "@/lib/utils";

/** Fork. What public/sw.js says on a whole page that is asked for while the server is away. Keep the two alike. */
export const SERVER_AWAY_TEXT = {
  title: "We’ll be right back",
  soon: "This page opens again by itself. You don’t need to reload it.",
  long: "This is taking longer than usual. We keep trying, and this page opens as soon as we’re back.",
  saved: "Your messages are saved, and so is the one you were typing.",
};
// A page also reloads itself for a new version, in a moment. Say nothing of being away until it takes longer.
export const SERVER_AWAY_AFTER_MS = 2_000;
export const SERVER_AWAY_LONG_MS = 120_000;

/** Stands where a part of the app is missing, until the page has reloaded itself: on the whole page as large as in
 * public/sw.js, else, beside the menu, as large as the app's empty places. It depends on nothing that may be missing. */
export function ServerAwayNotice({ first, wholePage = false }: { first: ReactNode; wholePage?: boolean }) {
  const [text, setText] = useState<string | null>(null);
  useEffect(() => {
    const timers = [
      setTimeout(() => setText(SERVER_AWAY_TEXT.soon), SERVER_AWAY_AFTER_MS),
      setTimeout(() => setText(SERVER_AWAY_TEXT.long), SERVER_AWAY_LONG_MS),
    ];
    return () => timers.forEach(clearTimeout);
  }, []);
  if (text === null) return first;
  const line = cn("text-balance text-muted-foreground", wholePage ? "max-w-lg text-[0.9375rem]" : "max-w-md text-sm");
  return (
    <div role="status" className={cn("flex flex-col items-center justify-center px-6 py-10 text-center", wholePage ? "min-h-screen gap-4" : "min-h-full gap-1.5")}>
      <h1 className={cn("text-balance font-semibold", wholePage ? "text-[1.75rem] leading-tight tracking-tight" : "text-base")}>{SERVER_AWAY_TEXT.title}</h1>
      <p className={line}>{text}</p>
      <p className={line}>{SERVER_AWAY_TEXT.saved}</p>
    </div>
  );
}

import { useCallback, useEffect, useState } from "react";
import { Timer, Trash2 } from "lucide-react";
import { chatOpen } from "@/lib/open-timing-store.fork";
import { Button } from "@/components/ui/button";

type OpenTiming = Awaited<ReturnType<typeof chatOpen.read>>[number];

const PAGE_LABELS: Record<OpenTiming["page"], string> = { chat: "Chat", task: "Task" };
const NAVIGATION_LABELS: Record<OpenTiming["navigation"], string> = { direct: "New page", reload: "Refresh" };
const OUTCOME_LABELS: Record<string, string> = {
  complete: "Complete",
  hidden: "Tab hidden",
  "navigated-away": "Left early",
  "reload-before-quiet": "Refreshed early",
  timeout: "Over 30 s",
  missing: "Not finished",
};
const KINDS = [
  ["chat", "direct"],
  ["chat", "reload"],
  ["task", "direct"],
  ["task", "reload"],
] as const;
const ROWS_SHOWN = 20;

function seconds(ms: number): string {
  return ms < 0 ? "–" : (ms / 1000).toFixed(2);
}

// A complete open can still miss a milestone (-1). Each median counts only the
// values it uses, so the shown count is that median's own.
function median(values: number[]): { ms: number; count: number } {
  const sorted = values.filter((value) => value >= 0).sort((a, b) => a - b);
  if (sorted.length === 0) return { ms: -1, count: 0 };
  const middle = Math.floor(sorted.length / 2);
  const ms = sorted.length % 2 ? sorted[middle]! : Math.round((sorted[middle - 1]! + sorted[middle]!) / 2);
  return { ms, count: sorted.length };
}

function medianText(value: { ms: number; count: number }): string {
  return value.count === 0 ? "not seen" : `${seconds(value.ms)} s (median of ${value.count})`;
}

/**
 * Lists the open times that the page's own recorder (hard-open.fork.ts) keeps in
 * this browser's timing store. This section only reads and clears that store;
 * nothing is sent to the server.
 */
export function OpenTimesSection() {
  const [rows, setRows] = useState<OpenTiming[] | null>(null);

  const load = useCallback(() => {
    void chatOpen.read().then(setRows);
  }, []);

  useEffect(() => {
    load();
    // Another tab can add an open while this page stays open.
    const onVisible = () => {
      if (!document.hidden) load();
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => document.removeEventListener("visibilitychange", onVisible);
  }, [load]);

  async function clear() {
    await chatOpen.clear();
    load();
  }

  const recent = (rows ?? []).slice(-ROWS_SHOWN).reverse();
  // A kind with only interrupted opens stays in the list, as "not seen".
  const medians = KINDS.map(([page, navigation]) => {
    const opens = (rows ?? []).filter((row) => row.page === page && row.navigation === navigation);
    const complete = opens.filter((row) => row.outcome === "complete");
    return {
      key: `${page}-${navigation}`,
      label: `${PAGE_LABELS[page]}, ${NAVIGATION_LABELS[navigation].toLowerCase()}`,
      opens: opens.length,
      newest: median(complete.map((row) => row.newestMs)),
      editable: median(complete.map((row) => row.editableMs)),
    };
  }).filter((entry) => entry.opens > 0);

  return (
    <section className="min-w-0 max-w-full space-y-3" aria-labelledby="open-times-heading" data-testid="open-times">
      <div className="flex items-center gap-2">
        <Timer className="size-4 text-muted-foreground" />
        <h2 id="open-times-heading" className="text-base font-semibold">Open times on this browser</h2>
      </div>
      <p className="max-w-2xl text-sm text-muted-foreground">
        Each time you open a chat or a task as a new page, or refresh it, this browser times it: from the start of the
        load until the newest message is in view, and until the message box is ready. This browser keeps its last 64
        opens, for every account signed in here, and never sends them to the server. Opens from inside the app are not
        timed. The medians use every kept open that ran to the end; the list shows the latest 20. Clear removes them
        all.
      </p>
      {rows === null ? null : rows.length === 0 ? (
        <p className="text-sm text-muted-foreground">No opens timed on this browser yet.</p>
      ) : (
        <>
          {medians.length > 0 ? (
            <ul className="flex flex-wrap gap-x-6 gap-y-1 text-sm" aria-label="Median times of complete opens">
              {medians.map((entry) => (
                <li key={entry.key} data-testid="open-times-median">
                  {entry.label}: newest message <span className="font-medium">{medianText(entry.newest)}</span>, message
                  box <span className="font-medium">{medianText(entry.editable)}</span>
                </li>
              ))}
            </ul>
          ) : null}
          <div className="min-w-0 overflow-x-auto">
            <table className="w-full text-left text-sm" aria-label="Recent opens">
              <thead className="text-muted-foreground">
                <tr>
                  <th className="py-1 pr-4 font-medium">Page</th>
                  <th className="py-1 pr-4 font-medium">Open</th>
                  <th className="py-1 pr-4 font-medium">Outcome</th>
                  <th className="py-1 pr-4 font-medium">Newest message (s)</th>
                  <th className="py-1 pr-4 font-medium">Message box (s)</th>
                  <th className="py-1 pr-4 font-medium">Long tasks</th>
                  <th className="py-1 pr-4 font-medium">Build</th>
                </tr>
              </thead>
              <tbody>
                {recent.map((row, index) => (
                  <tr key={index} className="border-t border-border/70" data-testid="open-time-row">
                    <td className="py-1 pr-4">{PAGE_LABELS[row.page]}</td>
                    <td className="py-1 pr-4">{NAVIGATION_LABELS[row.navigation]}</td>
                    <td className="py-1 pr-4">{OUTCOME_LABELS[row.outcome] ?? row.outcome}</td>
                    <td className="py-1 pr-4 font-medium">{seconds(row.newestMs)}</td>
                    <td className="py-1 pr-4">{seconds(row.editableMs)}</td>
                    <td className="py-1 pr-4">
                      {row.longTaskCount < 0 ? "–" : `${row.longTaskCount} (${seconds(row.longTaskMs)} s)`}
                    </td>
                    <td className="py-1 pr-4 font-mono text-xs">{row.build?.slice(0, 8) ?? "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <Button type="button" variant="outline" onClick={() => void clear()}>
            <Trash2 className="size-4" />
            Clear
          </Button>
        </>
      )}
    </section>
  );
}

import { useEffect, useState } from "react";
import { Copy, Timer, Trash2 } from "lucide-react";
import {
  CHAT_OPEN_TIMES_STORAGE_KEY,
  clearChatOpenTimes,
  readChatOpenTimes,
  subscribeChatOpenTimes,
  type ChatOpenKind,
  type ChatOpenRecord,
} from "@/lib/chat-open-clock";
import { Button } from "@/components/ui/button";

const KIND_LABELS: Record<ChatOpenKind, string> = {
  "new-page": "New page",
  refresh: "Refresh",
  "back-forward": "Back or forward",
  "in-app": "In app",
};
const KIND_ORDER: ChatOpenKind[] = ["new-page", "refresh", "back-forward", "in-app"];
const ROWS_SHOWN = 20;

function seconds(ms: number | null): string {
  return ms === null ? "–" : (ms / 1000).toFixed(2);
}

function yesNo(value: boolean | null): string {
  return value === null ? "–" : value ? "yes" : "no";
}

function median(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle]! : Math.round((sorted[middle - 1]! + sorted[middle]!) / 2);
}

function asText(records: ChatOpenRecord[]): string {
  const header = ["at", "kind", "saved copy", "code cached", "new build", "build", "signed in s", "shown s", "newest s"];
  const rows = records.map((record) => [
    record.at, KIND_LABELS[record.kind] ?? record.kind, yesNo(record.savedCopy), yesNo(record.codeCached),
    yesNo(record.newBuild), record.build?.slice(0, 8) ?? "–", seconds(record.signedInMs), seconds(record.shownMs),
    seconds(record.newestMs),
  ]);
  return [header, ...rows].map((row) => row.join("\t")).join("\n");
}

/**
 * The chat page's own open times on this browser (chat-open-clock.ts). They are
 * read from this browser's storage and never sent to the server.
 */
export function ChatOpenTimesSection() {
  const [records, setRecords] = useState<ChatOpenRecord[]>(() => readChatOpenTimes());
  const [copied, setCopied] = useState<"copied" | "failed" | null>(null);

  useEffect(() => {
    const reload = () => setRecords(readChatOpenTimes());
    const onStorage = (event: StorageEvent) => {
      if (event.key === null || event.key === CHAT_OPEN_TIMES_STORAGE_KEY) reload();
    };
    window.addEventListener("storage", onStorage);
    const unsubscribe = subscribeChatOpenTimes(reload);
    return () => {
      window.removeEventListener("storage", onStorage);
      unsubscribe();
    };
  }, []);

  const recent = records.slice(-ROWS_SHOWN).reverse();
  const medians = KIND_ORDER.map((kind) => {
    const ofKind = records.filter((record) => record.kind === kind).slice(-ROWS_SHOWN);
    return { kind, count: ofKind.length, newest: median(ofKind.map((record) => record.newestMs)) };
  }).filter((entry) => entry.count > 0);

  async function copy() {
    try {
      await navigator.clipboard.writeText(asText(records));
      setCopied("copied");
    } catch {
      setCopied("failed");
    }
  }

  return (
    <section className="min-w-0 max-w-full space-y-3" aria-labelledby="chat-open-times-heading" data-testid="chat-open-times">
      <div className="flex items-center gap-2">
        <Timer className="size-4 text-muted-foreground" />
        <h2 id="chat-open-times-heading" className="text-base font-semibold">Chat open times on this browser</h2>
      </div>
      <p className="max-w-2xl text-sm text-muted-foreground">
        The chat page times each open, from the moment you open it until its newest message from the server is in view.
        The times stay in this browser and are never sent to the server.
      </p>
      <p className="max-w-2xl text-sm text-muted-foreground">
        &ldquo;In app&rdquo; is an open from another page of the app, including back and forward. A new chat with no
        messages yet, and an open you start typing into before the chat shows, are not timed.
      </p>
      {records.length === 0 ? (
        <p className="text-sm text-muted-foreground">No chat opens timed on this browser yet.</p>
      ) : (
        <>
          <ul className="flex flex-wrap gap-x-6 gap-y-1 text-sm" aria-label="Median time to newest message">
            {medians.map((entry) => (
              <li key={entry.kind}>
                {KIND_LABELS[entry.kind]}: <span className="font-medium">{seconds(entry.newest)} s</span>
                <span className="text-muted-foreground"> (median of {entry.count})</span>
              </li>
            ))}
          </ul>
          <div className="min-w-0 overflow-x-auto">
            <table className="w-full text-left text-sm" aria-label="Recent chat opens">
              <thead className="text-muted-foreground">
                <tr>
                  <th className="py-1 pr-4 font-medium">When</th>
                  <th className="py-1 pr-4 font-medium">Open</th>
                  <th className="py-1 pr-4 font-medium">Saved copy</th>
                  <th className="py-1 pr-4 font-medium">Code cached</th>
                  <th className="py-1 pr-4 font-medium">New build</th>
                  <th className="py-1 pr-4 font-medium">Signed in (s)</th>
                  <th className="py-1 pr-4 font-medium">Shown (s)</th>
                  <th className="py-1 pr-4 font-medium">Newest (s)</th>
                </tr>
              </thead>
              <tbody>
                {recent.map((record, index) => (
                  <tr key={`${record.at}-${index}`} className="border-t border-border/70" data-testid="chat-open-time-row">
                    <td className="py-1 pr-4">{new Date(record.at).toLocaleString()}</td>
                    <td className="py-1 pr-4" data-testid="chat-open-kind">{KIND_LABELS[record.kind] ?? record.kind}</td>
                    <td className="py-1 pr-4">{yesNo(record.savedCopy)}</td>
                    <td className="py-1 pr-4">{yesNo(record.codeCached)}</td>
                    <td className="py-1 pr-4">{yesNo(record.newBuild)}</td>
                    <td className="py-1 pr-4" data-testid="chat-open-signed-in">{seconds(record.signedInMs)}</td>
                    <td className="py-1 pr-4" data-testid="chat-open-shown">{seconds(record.shownMs)}</td>
                    <td className="py-1 pr-4 font-medium" data-testid="chat-open-newest">{seconds(record.newestMs)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button type="button" variant="outline" onClick={() => void copy()}>
              <Copy className="size-4" />
              Copy all
            </Button>
            <Button type="button" variant="outline" onClick={() => { clearChatOpenTimes(); setCopied(null); }}>
              <Trash2 className="size-4" />
              Clear
            </Button>
            {copied ? (
              <span role="status" className={copied === "failed" ? "text-sm text-destructive" : "text-sm text-muted-foreground"}>
                {copied === "failed" ? "Could not copy." : "Copied."}
              </span>
            ) : null}
          </div>
        </>
      )}
    </section>
  );
}
